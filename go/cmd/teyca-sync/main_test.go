package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/db"
	"github.com/Nikita-Silent/teyca-sync/go/internal/httpapi"
)

// serve с неверными настройками падает до миграций; с верными сам применяет миграции (контейнер в Arcane
// один) и только потом открывает порт. Занятый порт: serve падает до запуска воркеров, событие в inbox не трогается.
func TestServeBusyPortStartsNoWorkers(t *testing.T) {
	admin := os.Getenv("TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	ap, err := pgxpool.New(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	defer ap.Close()
	name := fmt.Sprintf("m_%d", time.Now().UnixNano())
	if _, err := ap.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = ap.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)") }()
	u, _ := url.Parse(admin)
	u.Path = "/" + name
	t.Setenv("DATABASE_URL", u.String())
	t.Setenv("TEYCA_TOKEN", "tok")
	t.Setenv("TEYCA_API_KEY", "key")
	t.Setenv("WEBHOOK_AUTH_TOKEN", "0123456789abcdef0123456789abcdef")
	t.Setenv("TEYCA_SYNC_HTTP_BIND", "127.0.0.1:8000")
	t.Setenv("WEBHOOK", "/a//b")
	t.Setenv("EXPORT_DB_URL", "postgresql://u:p@h:notaport/db")
	if err := run([]string{"serve"}, "127.0.0.1:0"); err == nil || !strings.Contains(err.Error(), "EXPORT_DB_URL") {
		t.Fatalf("serve with bad config: %v", err)
	}
	var migrated bool
	t.Setenv("EXPORT_DB_URL", "")
	if err := run([]string{"serve"}, "127.0.0.1:0"); err == nil || !strings.Contains(err.Error(), "WEBHOOK") {
		t.Fatalf("serve with bad WEBHOOK: %v", err)
	}
	t.Setenv("WEBHOOK", "")
	p, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// База Python-прода: схема на замороженной ревизии Alembic, без goose_db_version.
	schema, err := os.ReadFile("../../internal/db/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, string(schema)+`; CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY);
		INSERT INTO alembic_version VALUES ('`+db.AlembicHead+`')`); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, `INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at)
		VALUES ('e1', 'CREATE', '{"type":"CREATE","pass":{"user_id":1}}', 'pending', 0, now(), now())`); err != nil {
		t.Fatal(err)
	}
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = busy.Close() }()
	err = run([]string{"serve"}, busy.Addr().String())
	if err == nil || !strings.Contains(err.Error(), "listen") {
		t.Fatalf("err = %v", err)
	}
	if err := p.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM goose_db_version WHERE version_id = 2 AND is_applied)`).Scan(&migrated); err != nil || !migrated {
		t.Fatalf("serve did not migrate: %v, %v", migrated, err)
	}
	var status string
	if err := p.QueryRow(ctx, `SELECT status FROM webhook_inbox`).Scan(&status); err != nil || status != "pending" {
		t.Fatalf("status = %q, %v", status, err)
	}
}

func TestParseReplaySince(t *testing.T) {
	// --since — как datetime.fromisoformat: без зоны — UTC.
	for in, want := range map[string]string{"2026-08-28": "2026-08-28T00:00:00Z", "2026-08-28 10:00:00": "2026-08-28T10:00:00Z",
		"2026-08-28T10:00:00.5": "2026-08-28T10:00:00.5Z", "2026-08-28T10:00:00+03:00": "2026-08-28T07:00:00Z"} {
		r, err := parseReplay([]string{"--since", in})
		if err != nil || r.since.UTC().Format(time.RFC3339Nano) != want {
			t.Fatalf("--since %s: %v %v", in, r, err)
		}
	}
}

// replay-dead: план без --apply ничего не меняет; с --apply в pending уходят только dead-строки
// под фильтрами --since и --event-type, с чистым счётчиком попыток.
func TestReplayDead(t *testing.T) {
	admin := os.Getenv("TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	ap, err := pgxpool.New(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	defer ap.Close()
	name := fmt.Sprintf("m_%d", time.Now().UnixNano())
	if _, err := ap.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = ap.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)") }()
	u, _ := url.Parse(admin)
	u.Path = "/" + name
	t.Setenv("DATABASE_URL", u.String())
	if err := run([]string{"migrate"}, ""); err != nil {
		t.Fatal(err)
	}
	p, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.Exec(ctx, `INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, last_error, created_at, updated_at)
		VALUES ('old', 'CREATE', '{}', 'dead', 25, 'x', '2026-01-01Z', now()), ('new', 'CREATE', '{}', 'dead', 25, 'x', '2026-07-01Z', now()),
			('upd', 'UPDATE', '{}', 'dead', 25, 'x', '2026-07-01Z', now()), ('live', 'CREATE', '{}', 'failed', 3, 'x', '2026-07-01Z', now())`); err != nil {
		t.Fatal(err)
	}
	state := func() string {
		var s string
		if err := p.QueryRow(ctx, `SELECT string_agg(source_event_id || ':' || status || ':' || attempts || ':' || coalesce(last_error, '-'),
			',' ORDER BY source_event_id) FROM webhook_inbox`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := state()
	args := []string{"replay-dead", "--since", "2026-06-01T00:00:00", "--event-type", "CREATE"}
	if err := run(args, ""); err != nil || state() != before {
		t.Fatalf("dry run: %v, %s", err, state())
	}
	if err := run(append(args, "--apply"), ""); err != nil {
		t.Fatal(err)
	}
	if got := state(); got != "live:failed:3:x,new:pending:0:-,old:dead:25:x,upd:dead:25:x" {
		t.Fatalf("state = %s", got)
	}
	for _, bad := range [][]string{{"replay-dead", "--event-type", "X"}, {"replay-dead", "--since", "вчера"},
		{"replay-dead", "--batch-size", "0"}, {"replay-dead", "extra"}, {"serve", "--apply"}} {
		if err := run(bad, ""); err == nil {
			t.Fatalf("%v accepted", bad)
		}
	}
}

// Медленное тело: сервер не ждёт его дольше readTimeout и отвечает 408, вставки нет.
func TestServeSlowBodyTimesOut(t *testing.T) {
	old := readTimeout
	readTimeout = 300 * time.Millisecond
	defer func() { readTimeout = old }()
	var inserted atomic.Bool
	h := httpapi.Handler(httpapi.Options{Webhook: "/webhook", AuthToken: "t", MaxBodyBytes: 1000, Ping: func(context.Context) error { return nil },
		Insert: func(context.Context, string, string, []byte, string) (bool, error) {
			inserted.Store(true)
			return true, nil
		}})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, ln, h) }()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_, _ = io.WriteString(c, "POST /webhook HTTP/1.1\r\nHost: x\r\nAuthorization: t\r\nContent-Type: application/json\r\nContent-Length: 50\r\n\r\n{\"type\":")
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusRequestTimeout || inserted.Load() {
		t.Fatalf("status = %d, inserted = %v", resp.StatusCode, inserted.Load())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
