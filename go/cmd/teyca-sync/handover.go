package main

import (
	"context"
	"database/sql"
	"flag"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/handover"
)

// healthcheck — GET /health служебного порта своего serve (SERVICE_ADDR); код выхода — для HEALTHCHECK Docker.
// Статус контейнера (healthy/unhealthy) читает Uptime Kuma; перезапуск при зависании — watchdog (Н7), не healthcheck.
func healthcheck(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return diag.Safef("healthcheck: bad address")
	}
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		host = "127.0.0.1"
	}
	c := &http.Client{Timeout: 5 * time.Second}
	resp, err := c.Get("http://" + net.JoinHostPort(host, port) + "/health")
	if err != nil {
		return diag.Safef("healthcheck: no answer")
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return diag.Safef("healthcheck: status %d", resp.StatusCode)
	}
	return nil
}

type takeoverArgs struct{ notSent map[string]bool }

// parseTakeover: --not-sent consent:12,merge:15 — кандидаты с полным доказательством «запроса не было».
// Команда только показывает план; записывает миграция 0002 при migrate (список — TAKEOVER_NOT_SENT).
func parseTakeover(args []string) (*takeoverArgs, error) {
	fs := flag.NewFlagSet("takeover", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	notSent := fs.String("not-sent", "", "")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 {
		return nil, diag.Safef("takeover: bad arguments")
	}
	return &takeoverArgs{notSent: handover.ParseNotSent(*notSent)}, nil
}

// run — план: только SELECT в транзакции для чтения; ничего не блокирует (Python ещё может работать).
// После миграции 0002 план бессмыслен: pending-строки Go выглядели бы кандидатами.
func (t *takeoverArgs) run(ctx context.Context, conn *sql.DB) error {
	var goose bool
	if err := conn.QueryRowContext(ctx, `SELECT to_regclass('public.goose_db_version') IS NOT NULL`).Scan(&goose); err != nil {
		return err
	}
	applied := false
	if goose {
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM public.goose_db_version
			WHERE version_id = 2 AND is_applied)`).Scan(&applied); err != nil {
			return err
		}
	}
	if applied {
		return diag.Safef("takeover: already applied by migrate (goose version 2)")
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	r, err := handover.Takeover(ctx, tx, t.notSent, false)
	if err != nil {
		return err
	}
	handover.Log(r, t.notSent, false)
	return nil
}
