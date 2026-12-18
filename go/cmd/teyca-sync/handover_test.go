package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/handover"
)

// healthcheck: 200 на /live — успех, иначе и без ответа — ошибка (Docker перезапустит контейнер).
func TestHealthcheck(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/live" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(status)
	}))
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	if err := run([]string{"healthcheck"}, ":"+port); err != nil {
		t.Fatal(err)
	}
	status = http.StatusServiceUnavailable
	if err := run([]string{"healthcheck"}, ":"+port); err == nil {
		t.Fatal("503 accepted")
	}
	srv.Close()
	if err := run([]string{"healthcheck"}, ":"+port); err == nil {
		t.Fatal("no server accepted")
	}
}

// Флаги takeover и rollback-export проверяются до обращения к БД.
func TestHandoverArgs(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "export.jsonl")
	if err := os.WriteFile(good, []byte(`{"format":"teyca-sync-rollback-export/2"}`+"\n"+
		`{"key":"merge:2","reason":"merge_old_db","user_id":2,"state":"sending"}`+"\n"+`{"records":1}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ta, err := parseTakeover([]string{"--not-sent", "consent:1, merge:2", "--import", good, "--apply"})
	if err != nil || !ta.apply || len(ta.notSent) != 2 || !ta.notSent["merge:2"] || len(ta.imported) != 1 {
		t.Fatalf("takeover = %+v, %v", ta, err)
	}
	for _, bad := range [][]string{{"--bogus"}, {"extra"}, {"--import", filepath.Join(dir, "missing")}} {
		if _, err := parseTakeover(bad); err == nil {
			t.Fatalf("%v accepted", bad)
		}
	}
	if _, err := parseExport(nil); err == nil {
		t.Fatal("rollback-export without --out accepted")
	}
	// Существующая выгрузка не затирается.
	if err := (&exportArgs{out: good}).run(t.Context(), nil); err == nil {
		t.Fatal("existing export overwritten")
	}
}

// rollback-export: файл появляется под итоговым именем только целиком, .partial не остаётся; повтор в тот
// же файл отказывает; оставшийся от сбоя .partial не даёт писать молча.
func TestRollbackExportAtomic(t *testing.T) {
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
	if err := run([]string{"migrate"}, ""); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "rollback.jsonl")
	if err := run([]string{"rollback-export", "--out", out}, ""); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := handover.ReadExport(f); err != nil {
		t.Fatalf("export unreadable: %v", err)
	}
	if _, err := os.Stat(out + ".partial"); !os.IsNotExist(err) {
		t.Fatalf(".partial left: %v", err)
	}
	if err := run([]string{"rollback-export", "--out", out}, ""); err == nil {
		t.Fatal("existing export overwritten")
	}
	other := filepath.Join(filepath.Dir(out), "other.jsonl")
	if err := os.WriteFile(other+".partial", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"rollback-export", "--out", other}, ""); err == nil {
		t.Fatal("stale .partial ignored")
	}
	if _, err := os.Stat(other); !os.IsNotExist(err) {
		t.Fatalf("export published despite stale .partial: %v", err)
	}
}
