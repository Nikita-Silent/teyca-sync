// Command teyca-sync: migrate — миграции схемы; serve — HTTP и воркеры.
package main

import (
	"context"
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
	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/httpapi"
	"github.com/Nikita-Silent/teyca-sync/go/internal/inbox"
	"github.com/Nikita-Silent/teyca-sync/go/internal/listmonk"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
	"github.com/Nikita-Silent/teyca-sync/go/internal/outbox"
	lmsync "github.com/Nikita-Silent/teyca-sync/go/internal/sync"
	"github.com/Nikita-Silent/teyca-sync/go/internal/teyca"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(os.Args[1:], ":8000"); err != nil {
		slog.Error("fatal", "error", diag.String(err))
		os.Exit(1)
	}
}

func run(args []string, addr string) error {
	if len(args) != 1 || (args[0] != "migrate" && args[0] != "serve") {
		return diag.Safef("usage: teyca-sync migrate|serve")
	}
	// migrate зависит только от DATABASE_URL; настройки HTTP и старой БД проверяет serve.
	dbURL, err := config.DatabaseURL()
	if err != nil {
		return diag.Safe(err) // тексты config — имя параметра и причина, без значения
	}
	var cfg config.Config
	if args[0] == "serve" {
		if cfg, err = config.Load(); err != nil {
			return diag.Safe(err)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dbURL)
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

	// Маршруты и порт — до запуска воркеров: при ошибке события не обрабатываются без HTTP.
	handler := httpapi.Handler(httpapi.Options{
		Webhook: cfg.Webhook, AuthEnabled: cfg.AuthEnabled, AuthToken: cfg.AuthToken, MaxBodyBytes: cfg.MaxBodyBytes,
		Ping: pool.Ping,
		Health: func(ctx context.Context) (map[string]any, error) {
			return outbox.Health(ctx, pool, cfg.PendingMaxAge) // красный при needs_review и старой очереди
		},
		Insert: func(ctx context.Context, sourceEventID, eventType string, payload []byte, traceID string) (bool, error) {
			return inbox.Insert(ctx, pool, sourceEventID, eventType, payload, traceID)
		},
	})
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return diag.Safef("listen %s: %w", addr, err)
	}
	old := oldb.New(cfg.ExportDBURL)
	defer old.Close()
	worker := &inbox.Worker{
		H:           &inbox.Handler{Pool: pool, OldDB: old, MX: inbox.NewMXChecker(), ListIDs: cfg.ListmonkListIDs},
		Concurrency: cfg.InboxConcurrency,
	}
	if cfg.ListmonkURL == "" || len(cfg.ListmonkListIDs) == 0 { // как Python: не обязательны, но listmonk_upsert без них уйдёт в dead
		slog.Warn("listmonk_not_configured", "url_set", cfg.ListmonkURL != "", "list_ids", len(cfg.ListmonkListIDs))
	}
	dispatcher := &outbox.Dispatcher{
		Pool:   pool,
		Teyca:  &teyca.Client{BaseURL: cfg.TeycaBaseURL, Token: cfg.TeycaToken, APIKey: cfg.TeycaAPIKey, HTTP: &http.Client{Timeout: 30 * time.Second}},
		Budget: &teyca.Budget{Pool: pool, Limits: cfg.TeycaLimits},
		OldDB:  old,
		Listmonk: &listmonk.Client{BaseURL: cfg.ListmonkURL, User: cfg.ListmonkUser, Password: cfg.ListmonkPassword,
			HTTP: &http.Client{Timeout: cfg.ListmonkTimeout}},
		ConsentBonus: cfg.ConsentBonus,
	}
	syncer := &lmsync.Runner{Pool: pool, Listmonk: dispatcher.Listmonk, ListIDs: cfg.ListmonkListIDs, BatchSize: cfg.SyncBatchSize}
	wctx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		lmsync.Loop(wctx, "consent_sync", cfg.ConsentInterval, syncer.Consent)
	}()
	go func() {
		defer wg.Done()
		lmsync.Loop(wctx, "listmonk_reconcile", cfg.ReconcileInterval, syncer.Reconcile)
	}()
	go func() {
		defer wg.Done()
		worker.Run(wctx)
	}()
	go func() {
		defer wg.Done()
		if err := dispatcher.Run(wctx); err != nil {
			slog.Error("outbox_dispatcher_stopped", "error", diag.String(err))
			stop() // без outbox сервис неполноценен — останавливаемся целиком
		}
	}()
	defer wg.Wait()     // начатые события дорабатываются в пределах срока события
	defer stopWorkers() // любой выход из HTTP останавливает воркеры (defer — в обратном порядке)

	return serve(ctx, ln, handler)
}

// readTimeout — срок чтения запроса вместе с телом. Меньше срока остановки (30 с): начатый при SIGTERM
// запрос либо дочитывается и записывается, либо получает 408 и повторяется Teyca. var — для теста.
var readTimeout = 20 * time.Second

func serve(ctx context.Context, ln net.Listener, h http.Handler) error {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: readTimeout}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	slog.Info("serve_started", "addr", ln.Addr().String())
	select {
	case err := <-errc:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
