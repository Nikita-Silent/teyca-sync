// Command teyca-sync: migrate — миграции схемы; serve — HTTP и воркеры; replay-dead — вернуть dead-строки
// webhook_inbox в очередь; takeover и rollback-export — переключение и откат (спека, раздел 5);
// healthcheck — проверка /live для Docker (в образе distroless нет curl).
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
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
	"github.com/Nikita-Silent/teyca-sync/go/internal/watch"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(os.Args[1:], ":8000"); err != nil {
		slog.Error("fatal", "error", diag.String(err))
		os.Exit(1)
	}
}

func run(args []string, addr string) error {
	usage := diag.Safef("usage: teyca-sync migrate|serve|healthcheck|replay-dead|takeover|rollback-export [flags]")
	if len(args) == 0 {
		return usage
	}
	var tool func(context.Context, *pgxpool.Pool) error // разовая команда над БД
	switch args[0] {
	case "migrate", "serve":
		if len(args) != 1 {
			return usage
		}
	case "healthcheck":
		return healthcheck(addr)
	case "replay-dead":
		r, err := parseReplay(args[1:])
		if err != nil {
			return err
		}
		tool = r.run
	case "takeover":
		t, err := parseTakeover(args[1:])
		if err != nil {
			return err
		}
		tool = t.run
	case "rollback-export":
		e, err := parseExport(args[1:])
		if err != nil {
			return err
		}
		tool = e.run
	default:
		return usage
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
	if tool != nil {
		return tool(ctx, pool)
	}

	// Пороги молчания: самый долгий прогон цикла плюс пауза между прогонами.
	beats := watch.New()
	// Маршруты и порт — до запуска воркеров: при ошибке события не обрабатываются без HTTP.
	handler := httpapi.Handler(httpapi.Options{
		Webhook: cfg.Webhook, AuthEnabled: cfg.AuthEnabled, AuthToken: cfg.AuthToken, MaxBodyBytes: cfg.MaxBodyBytes,
		Ping: pool.Ping,
		Health: func(ctx context.Context) (map[string]any, error) {
			return watch.Health(ctx, pool, watch.Limits{OutboxMaxAge: cfg.PendingMaxAge, InboxMaxAge: cfg.InboxMaxAge,
				DeadWindow: cfg.DeadWindow}, beats)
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
		Beat:        beats.Add("webhook_inbox", 2*time.Minute),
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
		Beat:         beats.Add("outbox", 10*time.Minute),
	}
	syncer := &lmsync.Runner{Pool: pool, Listmonk: dispatcher.Listmonk, ListIDs: cfg.ListmonkListIDs, BatchSize: cfg.SyncBatchSize}
	wctx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	consentBeat := beats.Add("consent_sync", cfg.ConsentInterval+30*time.Minute)
	reconcileBeat := beats.Add("listmonk_reconcile", cfg.ReconcileInterval+30*time.Minute)
	wg.Add(5)
	go func() {
		defer wg.Done()
		lmsync.Loop(wctx, "consent_sync", cfg.ConsentInterval, consentBeat, syncer.Consent)
	}()
	go func() {
		defer wg.Done()
		lmsync.Loop(wctx, "listmonk_reconcile", cfg.ReconcileInterval, reconcileBeat, syncer.Reconcile)
	}()
	go func() {
		defer wg.Done()
		beats.Watchdog(wctx, 30*time.Second, os.Exit)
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

func serve(ctx context.Context, ln net.Listener, h http.Handler) error {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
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

type replayArgs struct {
	since     *time.Time
	eventType string
	batch     int
	apply     bool
}

// parseReplay — флаги run_replay_dead_webhook_inbox.py; --since без зоны считается UTC, как там.
func parseReplay(args []string) (*replayArgs, error) {
	fs := flag.NewFlagSet("replay-dead", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	since := fs.String("since", "", "")
	r := &replayArgs{}
	fs.StringVar(&r.eventType, "event-type", "", "")
	fs.IntVar(&r.batch, "batch-size", 200, "")
	fs.BoolVar(&r.apply, "apply", false, "")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 {
		return nil, diag.Safef("replay-dead: bad arguments")
	}
	if r.batch < 1 {
		return nil, diag.Safef("replay-dead: --batch-size must be positive")
	}
	switch r.eventType {
	case "", "CREATE", "UPDATE", "DELETE":
	default:
		return nil, diag.Safef("replay-dead: --event-type must be CREATE, UPDATE or DELETE")
	}
	if *since != "" {
		t, err := time.Parse(time.RFC3339, *since)
		if err != nil {
			if t, err = time.ParseInLocation("2006-01-02T15:04:05", *since, time.UTC); err != nil {
				return nil, diag.Safef("replay-dead: --since must be ISO 8601")
			}
		}
		r.since = &t
	}
	return r, nil
}

func (r *replayArgs) run(ctx context.Context, pool *pgxpool.Pool) error {
	rows, replayed, err := inbox.ReplayDead(ctx, pool, r.since, r.eventType, r.batch, r.apply)
	if err != nil {
		return err
	}
	slog.Info("replay_dead_webhook_inbox_plan", "candidates", len(rows))
	for _, row := range rows {
		slog.Info("replay_dead_webhook_inbox_candidate", "inbox_id", row.ID, "event_type", row.EventType,
			"attempts", row.Attempts, "created_at", row.CreatedAt)
	}
	if !r.apply {
		slog.Info("replay_dead_webhook_inbox_dry_run_complete", "candidates", len(rows))
		return nil
	}
	slog.Info("replay_dead_webhook_inbox_apply_complete", "candidates", len(rows), "replayed", replayed)
	return nil
}
