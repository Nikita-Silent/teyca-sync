package main

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Занятый порт: serve падает до запуска воркеров, событие в inbox не трогается.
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
	// migrate не зависит от настроек serve.
	t.Setenv("WEBHOOK", "/a//b")
	t.Setenv("EXPORT_DB_URL", "postgresql://u:p@h:notaport/db")
	if err := run([]string{"migrate"}, ""); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"serve"}, "127.0.0.1:0"); err == nil || !strings.Contains(err.Error(), "EXPORT_DB_URL") {
		t.Fatalf("serve with bad config: %v", err)
	}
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
	var status string
	if err := p.QueryRow(ctx, `SELECT status FROM webhook_inbox`).Scan(&status); err != nil || status != "pending" {
		t.Fatalf("status = %q, %v", status, err)
	}
}
