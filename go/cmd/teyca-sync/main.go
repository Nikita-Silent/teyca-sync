// Command teyca-sync: migrate — миграции схемы; serve — миграции, затем HTTP и воркеры; replay-dead — вернуть dead-строки
// webhook_inbox в очередь; takeover — план разового приёма задач у Python (записывает migrate, спека, раздел 5);
// healthcheck — проверка /health служебного порта для Docker (в образе distroless нет curl).
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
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
	usage := diag.Safef("usage: teyca-sync migrate|serve|healthcheck|replay-dead|takeover [flags]")
	if len(args) == 0 {
		return usage
	}
	var tool func(context.Context, *pgxpool.Pool) error // разовая команда над БД
	var plan *takeoverArgs                              // план takeover: до migrate, пока Python работает
	switch args[0] {
	case "migrate", "serve":
		if len(args) != 1 {
			return usage
		}
	case "healthcheck":
		return healthcheck(config.ServiceAddr())
	case "replay-dead":
		r, err := parseReplay(args[1:])
		if err != nil {
			return err
		}
		tool = r.run
	case "takeover":
		var err error
		if plan, err = parseTakeover(args[1:]); err != nil {
			return err
		}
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
	// serve применяет миграции сам (в Arcane нет отдельного контейнера migrate): порт открывается только после
	// них, а takeover при первом запуске на базе Python выполняется до приёма событий.
	if args[0] == "migrate" || args[0] == "serve" {
		if err := db.Migrate(ctx, conn); err != nil || args[0] == "migrate" {
			return err
		}
	}
	if plan != nil {
		return plan.run(ctx, conn)
	}
	if err := db.CheckSchema(ctx, conn); err != nil {
		return err
	}
	if tool != nil {
		return tool(ctx, pool)
	}

	old := oldb.New(cfg.ExportDBURL)
	defer old.Close()
	// Закрепление записей старой БД за прежними слияниями — до приёма событий: без него перенос по такой
	// записи мог бы уйти новой карте. Один раз на базу, ошибка — выход, как у миграций.
	if err := inbox.BackfillLegacyClaims(ctx, pool, old); err != nil {
		return diag.Stage("legacy_claims", err)
	}

	// Пороги молчания: самый долгий прогон цикла плюс пауза между прогонами.
	beats := watch.New()
	// Маршруты и порт — до запуска воркеров: при ошибке события не обрабатываются без HTTP.
	opts := httpapi.Options{
		Webhook: cfg.Webhook, AuthToken: cfg.AuthToken, MaxBodyBytes: cfg.MaxBodyBytes,
		Ping: pool.Ping,
		Health: func(ctx context.Context) (map[string]any, error) {
			return watch.Health(ctx, pool, watch.Limits{OutboxMaxAge: cfg.PendingMaxAge, InboxMaxAge: cfg.InboxMaxAge,
				DeadWindow: cfg.DeadWindow}, beats)
		},
		Insert: func(ctx context.Context, sourceEventID, eventType string, payload []byte, traceID string) (bool, error) {
			return inbox.Insert(ctx, pool, sourceEventID, eventType, payload, traceID)
		},
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return diag.Safef("listen %s: %w", addr, err)
	}
	svcLn, err := net.Listen("tcp", cfg.ServiceAddr)
	if err != nil {
		_ = ln.Close()
		return diag.Safef("listen service %s: %w", cfg.ServiceAddr, err)
	}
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
		Teyca:  &teyca.Client{BaseURL: cfg.TeycaBaseURL, Token: cfg.TeycaToken, APIKey: cfg.TeycaAPIKey, HTTP: tlsClient(30 * time.Second)},
		Budget: &teyca.Budget{Pool: pool, Limits: cfg.TeycaLimits},
		Listmonk: &listmonk.Client{BaseURL: cfg.ListmonkURL, User: cfg.ListmonkUser, Password: cfg.ListmonkPassword,
			HTTP: tlsClient(cfg.ListmonkTimeout)},
		ConsentBonus: cfg.ConsentBonus,
		Beat:         beats.Add("outbox", 10*time.Minute),
		OldDB:        old,
		EventPhone: func(ctx context.Context, sourceEventID string, userID int64) (string, error) {
			return inbox.EventPhone(ctx, pool, sourceEventID, userID)
		},
	}
	syncer := &lmsync.Runner{Pool: pool, Listmonk: dispatcher.Listmonk, ListIDs: cfg.ListmonkListIDs, BatchSize: cfg.SyncBatchSize}
	wctx, stopWorkers := context.WithCancel(ctx)
	var watchdogFired atomic.Bool
	var wg sync.WaitGroup
	consentBeat := beats.Add("consent_sync", cfg.ConsentInterval+30*time.Minute)
	reconcileBeat := beats.Add("listmonk_reconcile", cfg.ReconcileInterval+30*time.Minute)
	// Последний успешный прогон: при постоянно недоступном Listmonk цикл жив, но /health красный.
	consentOK := beats.AddSuccess("consent_sync_success", cfg.ConsentInterval+30*time.Minute)
	reconcileOK := beats.AddSuccess("listmonk_reconcile_success", cfg.ReconcileInterval+30*time.Minute)
	wg.Add(6)
	go func() {
		defer wg.Done()
		if err := serve(ctx, svcLn, httpapi.Service(opts)); err != nil {
			slog.Error("service_serve_failed", "error", diag.String(err))
			stop() // без служебного порта healthcheck контейнера красный — останавливаемся сразу
		}
	}()
	go func() {
		defer wg.Done()
		lmsync.Loop(wctx, "consent_sync", cfg.ConsentInterval, consentBeat, consentOK, syncer.Consent)
	}()
	go func() {
		defer wg.Done()
		lmsync.Loop(wctx, "listmonk_reconcile", cfg.ReconcileInterval, reconcileBeat, reconcileOK, syncer.Reconcile)
	}()
	go func() {
		defer wg.Done()
		beats.Watchdog(wctx, 30*time.Second, func() {
			// Сначала штатная остановка: HTTP закрывается, outbox дорабатывает захваченную задачу (≤ opTimeout),
			// иначе посреди POST бонуса запись журнала ушла бы в needs_review. Если цикл завис намертво — жёсткий выход.
			watchdogFired.Store(true)
			time.AfterFunc(watchdogHardExit, func() { os.Exit(1) })
			stop()
		})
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

	err = serve(ctx, ln, httpapi.Handler(opts))
	if watchdogFired.Load() {
		return diag.Safef("watchdog: silent task, restart") // код 1 — Docker перезапустит
	}
	return err
}

// tlsClient — HTTP-клиент внешних API с TLS не ниже 1.2 (схему URL проверяет config).
func tlsClient(timeout time.Duration) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	return &http.Client{Timeout: timeout, Transport: t}
}

// watchdogHardExit — сколько ждать штатной остановки после срабатывания watchdog: срок задачи outbox
// (2 мин) и закрытие HTTP (30 с) с запасом.
const watchdogHardExit = 3 * time.Minute

// readTimeout — срок чтения запроса вместе с телом. Меньше срока остановки (30 с): начатый при SIGTERM
// запрос либо дочитывается и записывается, либо получает 408 и повторяется Teyca. var — для теста.
var readTimeout = 20 * time.Second

// Лимиты сервера: maxConns — открытых соединений (лишние ждут в очереди ядра); writeTimeout — от заголовков
// до конца ответа: чтение тела (readTimeout), ожидание места (5 с) и запись в inbox (10 с) с запасом.
const (
	maxConns       = 256
	writeTimeout   = 45 * time.Second
	idleTimeout    = 60 * time.Second
	maxHeaderBytes = 16 << 10
)

func serve(ctx context.Context, ln net.Listener, h http.Handler) error {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: readTimeout,
		WriteTimeout: writeTimeout, IdleTimeout: idleTimeout, MaxHeaderBytes: maxHeaderBytes}
	ln = &limitListener{Listener: ln, sem: make(chan struct{}, maxConns)}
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

// limitListener — не больше cap(sem) открытых соединений: следующее принимается, когда закроется одно из них.
type limitListener struct {
	net.Listener
	sem chan struct{}
}

func (l *limitListener) Accept() (net.Conn, error) {
	l.sem <- struct{}{}
	c, err := l.Listener.Accept()
	if err != nil {
		<-l.sem
		return nil, err
	}
	return &limitConn{Conn: c, release: sync.OnceFunc(func() { <-l.sem })}, nil
}

type limitConn struct {
	net.Conn
	release func()
}

func (c *limitConn) Close() error {
	err := c.Conn.Close()
	c.release()
	return err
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
		// Раскладки datetime.fromisoformat из Python: с зоной, без неё (UTC), с дробью секунд, только дата.
		for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999", "2006-01-02"} {
			if t, err := time.ParseInLocation(layout, *since, time.UTC); err == nil {
				r.since = &t
				break
			}
		}
		if r.since == nil {
			return nil, diag.Safef("replay-dead: --since must be ISO 8601")
		}
	}
	return r, nil
}

func (r *replayArgs) run(ctx context.Context, pool *pgxpool.Pool) error {
	rows, replayed, err := inbox.ReplayDead(ctx, pool, r.since, r.eventType, r.batch, r.apply)
	if err != nil {
		return err
	}
	skipped := 0
	for _, row := range rows {
		if row.DeletedLater {
			skipped++
		}
	}
	candidates := len(rows) - skipped
	slog.Info("replay_dead_webhook_inbox_plan", "candidates", candidates, "skipped_deleted_user", skipped)
	for _, row := range rows {
		if row.DeletedLater {
			slog.Warn("replay_dead_webhook_inbox_skipped_deleted_user", "inbox_id", row.ID, "event_type", row.EventType,
				"attempts", row.Attempts, "created_at", row.CreatedAt)
			continue
		}
		slog.Info("replay_dead_webhook_inbox_candidate", "inbox_id", row.ID, "event_type", row.EventType,
			"attempts", row.Attempts, "created_at", row.CreatedAt)
	}
	if !r.apply {
		slog.Info("replay_dead_webhook_inbox_dry_run_complete", "candidates", candidates)
		return nil
	}
	slog.Info("replay_dead_webhook_inbox_apply_complete", "candidates", candidates, "replayed", replayed)
	return nil
}
