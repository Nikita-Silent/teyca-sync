package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/db"
)

// healthcheck: 200 на /health — успех, иначе и без ответа — ошибка (Docker перезапустит контейнер).
func TestHealthcheck(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(status)
	}))
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	t.Setenv("SERVICE_ADDR", "0.0.0.0:"+port) // адрес привязки: проверка идёт на 127.0.0.1
	if err := run([]string{"healthcheck"}, ":1"); err != nil {
		t.Fatal(err)
	}
	status = http.StatusServiceUnavailable
	if err := run([]string{"healthcheck"}, ":1"); err == nil {
		t.Fatal("503 accepted")
	}
	srv.Close()
	if err := run([]string{"healthcheck"}, ":1"); err == nil {
		t.Fatal("no server accepted")
	}
}

// Флаги takeover проверяются до обращения к БД.
func TestTakeoverArgs(t *testing.T) {
	ta, err := parseTakeover([]string{"--not-sent", "consent:1, merge:2"})
	if err != nil || len(ta.notSent) != 2 || !ta.notSent["merge:2"] || !ta.notSent["consent:1"] {
		t.Fatalf("takeover = %+v, %v", ta, err)
	}
	for _, bad := range [][]string{{"--bogus"}, {"extra"}, {"--apply"}, {"--import", "x"}} {
		if _, err := parseTakeover(bad); err == nil {
			t.Fatalf("%v accepted", bad)
		}
	}
	for _, gone := range []string{"rollback-export", "--help"} {
		if err := run([]string{gone, "--out", "x"}, ""); err == nil || !strings.Contains(err.Error(), "usage") {
			t.Fatalf("%s: %v", gone, err)
		}
	}
}

// План takeover работает до migrate (Python-схема без goose) и отказывает после: миграция 0002 уже приняла
// задачи, и строки Go pending выглядели бы кандидатами.
func TestTakeoverPlanBeforeMigrateOnly(t *testing.T) {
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
	name := fmt.Sprintf("x_%d", time.Now().UnixNano())
	if _, err := ap.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = ap.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)") }()
	u, _ := url.Parse(admin)
	u.Path = "/" + name
	t.Setenv("DATABASE_URL", u.String())
	p, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// Python-прод до переключения: схема на замороженной ревизии Alembic, без goose_db_version.
	schema, err := os.ReadFile("../../internal/db/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, string(schema)+`;
		CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY);
		INSERT INTO alembic_version VALUES ('`+db.AlembicHead+`');
		INSERT INTO users (user_id, created_at, updated_at, version) VALUES (1, now(), now(), 1);
		INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'email_consent', 'email_consent:1', 'processing', '{"bonus_done": false}', now(), now() - interval '1 hour')`); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"takeover"}, ""); err != nil {
		t.Fatalf("plan before migrate: %v", err)
	}
	var state *string
	if err := p.QueryRow(ctx, `SELECT payload->>'state' FROM bonus_accrual_log`).Scan(&state); err != nil || state != nil {
		t.Fatalf("plan wrote: %v, %v", state, err)
	}
	if err := run([]string{"migrate"}, ""); err != nil {
		t.Fatal(err)
	}
	if err := p.QueryRow(ctx, `SELECT payload->>'state' FROM bonus_accrual_log`).Scan(&state); err != nil || state == nil || *state != "needs_review" {
		t.Fatalf("migrate takeover: %v, %v", state, err)
	}
	if err := run([]string{"takeover"}, ""); err == nil || !strings.Contains(err.Error(), "already applied") {
		t.Fatalf("plan after migrate: %v", err)
	}
}
