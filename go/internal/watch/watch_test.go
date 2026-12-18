package watch

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/Nikita-Silent/teyca-sync/go/internal/db"
)

// Watchdog срабатывает, только когда цикл молчит дольше watchdogFactor·limit; отметка его спасает.
func TestWatchdog(t *testing.T) {
	b := New()
	beat := b.Add("a", 40*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stop := make(chan struct{})
	go func() { // отметки чаще порога: выхода нет
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
				beat()
			}
		}
	}()
	fired := make(chan struct{}, 1)
	go b.Watchdog(ctx, 10*time.Millisecond, func() { fired <- struct{}{} })
	select {
	case <-fired:
		t.Fatal("fired while beating")
	case <-time.After(300 * time.Millisecond):
	}
	if s := b.silent(1, false); len(s) != 0 {
		t.Fatalf("silent = %v", s)
	}
	close(stop)
	time.Sleep(60 * time.Millisecond)
	if s := b.silent(1, false); len(s) != 1 || s[0] != "a" {
		t.Fatalf("silent = %v", s)
	}
	select {
	case <-fired:
	case <-ctx.Done():
		t.Fatal("not fired")
	}
}

// Отметка успеха видна /health, но watchdog по ней не срабатывает: перезапуск не лечит внешний сбой.
func TestSuccessBeatHealthOnly(t *testing.T) {
	b := New()
	b.AddSuccess("sync_success", time.Millisecond)
	time.Sleep(5 * time.Millisecond)
	if s := b.silent(1, false); len(s) != 1 || s[0] != "sync_success" {
		t.Fatalf("health silent = %v", s)
	}
	if s := b.silent(watchdogFactor, true); len(s) != 0 {
		t.Fatalf("watchdog silent = %v", s)
	}
}

// /health: зелёный на пустой базе; красный по каждой причине О1 отдельно, со счётчиками.
func TestHealth(t *testing.T) {
	admin := os.Getenv("TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	ap, err := pgxpool.New(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ap.Close)
	name := fmt.Sprintf("w_%d", time.Now().UnixNano())
	if _, err := ap.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(admin)
	u.Path = "/" + name
	pool, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = ap.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
	})
	if err := db.Migrate(ctx, stdlib.OpenDBFromPool(pool)); err != nil {
		t.Fatal(err)
	}
	exec := func(q string) {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	l := Limits{OutboxMaxAge: time.Hour, InboxMaxAge: 15 * time.Minute, DeadWindow: 24 * time.Hour}
	b := New()
	b.Add("loop", time.Hour)
	check := func(want string) map[string]any {
		t.Helper()
		d, err := Health(ctx, pool, l, b)
		if got := fmt.Sprint(err); (want == "" && err != nil) || (want != "" && !strings.Contains(got, want)) {
			t.Fatalf("err = %v, want %q; details = %v", err, want, d)
		}
		return d
	}
	check("")
	exec(`INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at)
		VALUES ('a', 'CREATE', '{}', 'pending', 0, now(), now() - interval '20 minutes')`)
	if d := check("inbox pending too old"); d["inbox_oldest_idle_seconds"].(*int64) == nil || *d["inbox_oldest_idle_seconds"].(*int64) < 1200 {
		t.Fatalf("details = %v", d)
	}
	// failed, ждущая повтора: возраст считается от next_retry_at, а не от последней попытки.
	exec(`UPDATE webhook_inbox SET status = 'failed', next_retry_at = now() - interval '1 minute'`)
	check("")
	exec(`UPDATE webhook_inbox SET status = 'dead'`)
	if d := check("recent dead rows"); d["inbox_dead_recent"] != int64(1) {
		t.Fatalf("details = %v", d)
	}
	exec(`UPDATE webhook_inbox SET updated_at = now() - interval '2 days'`)
	check("")
	exec(`INSERT INTO external_call_outbox (operation, dedupe_key, user_id, payload, status, attempts, created_at, updated_at)
		VALUES ('listmonk_upsert', 'k', 1, '{}', 'dead', 25, now(), now())`)
	if d := check("recent dead rows"); d["outbox_dead_recent"] != int64(1) {
		t.Fatalf("details = %v", d)
	}
	exec(`DELETE FROM external_call_outbox`)
	b.Add("stuck", time.Millisecond)
	time.Sleep(5 * time.Millisecond)
	if d := check("silent tasks: stuck"); fmt.Sprint(d["silent_tasks"]) != "[stuck]" {
		t.Fatalf("details = %v", d)
	}
}
