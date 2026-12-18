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

	"github.com/Nikita-Silent/teyca-sync/go/internal/httpapi"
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

// Медленное тело: сервер не ждёт его дольше readTimeout и отвечает 408, вставки нет.
func TestServeSlowBodyTimesOut(t *testing.T) {
	old := readTimeout
	readTimeout = 300 * time.Millisecond
	defer func() { readTimeout = old }()
	var inserted atomic.Bool
	h := httpapi.Handler(httpapi.Options{Webhook: "/webhook", MaxBodyBytes: 1000, Ping: func(context.Context) error { return nil },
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
	_, _ = io.WriteString(c, "POST /webhook HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 50\r\n\r\n{\"type\":")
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
