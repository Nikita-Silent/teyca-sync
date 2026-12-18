// Command teyca-sync: migrate — миграции схемы; serve — HTTP и воркеры.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/Nikita-Silent/teyca-sync/go/internal/config"
	"github.com/Nikita-Silent/teyca-sync/go/internal/db"
	"github.com/Nikita-Silent/teyca-sync/go/internal/httpapi"
	"github.com/Nikita-Silent/teyca-sync/go/internal/inbox"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(os.Args[1:]); err != nil {
		slog.Error("fatal", "error", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) != 1 || (args[0] != "migrate" && args[0] != "serve") {
		return errors.New("usage: teyca-sync migrate|serve")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	conn := stdlib.OpenDBFromPool(pool)
	defer func() { _ = conn.Close() }()
	if args[0] == "migrate" {
		return db.Migrate(ctx, conn)
	}
	if err := db.CheckSchema(ctx, conn); err != nil {
		return err
	}

	old := oldb.New(cfg.ExportDBURL)
	defer old.Close()
	worker := &inbox.Worker{
		H:           &inbox.Handler{Pool: pool, OldDB: old, MX: inbox.NewMXChecker(), ListIDs: cfg.ListmonkListIDs},
		Concurrency: cfg.InboxConcurrency,
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		worker.Run(ctx)
	}()
	defer wg.Wait() // при остановке начатые события дорабатываются

	return serve(ctx, ":8000", httpapi.Handler(httpapi.Options{
		Webhook: cfg.Webhook, AuthEnabled: cfg.AuthEnabled, AuthToken: cfg.AuthToken, MaxBodyBytes: cfg.MaxBodyBytes,
		Ping: pool.Ping,
		Insert: func(ctx context.Context, sourceEventID, eventType string, payload []byte, traceID string) (bool, error) {
			return inbox.Insert(ctx, pool, sourceEventID, eventType, payload, traceID)
		},
	}))
}

func serve(ctx context.Context, addr string, h http.Handler) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	slog.Info("serve_started", "addr", addr)
	select {
	case err := <-errc:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
