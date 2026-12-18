// Package watch — отметки фоновых циклов, watchdog (Н7) и /health (О1, О4).
package watch

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/outbox"
)

// watchdogFactor — во сколько раз дольше порога /health цикл может молчать до перезапуска:
// сначала Uptime Kuma видит «молчит», и только если цикл не ожил — выход процесса.
const watchdogFactor = 3

// Beats — время последней отметки каждого цикла.
type Beats struct {
	mu         sync.Mutex
	last       map[string]time.Time
	limit      map[string]time.Duration
	healthOnly map[string]bool
}

// New — пустой набор циклов.
func New() *Beats {
	return &Beats{last: map[string]time.Time{}, limit: map[string]time.Duration{}, healthOnly: map[string]bool{}}
}

// Add регистрирует цикл и возвращает его отметку; limit — сколько цикл может молчать для /health.
func (b *Beats) Add(name string, limit time.Duration) func() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.last[name], b.limit[name] = time.Now(), limit
	return func() {
		b.mu.Lock()
		b.last[name] = time.Now()
		b.mu.Unlock()
	}
}

// AddSuccess — отметка последнего успешного прогона: видна в /health, но watchdog по ней процесс не
// перезапускает (перезапуск не лечит недоступный Listmonk, а цикл при этом жив).
func (b *Beats) AddSuccess(name string, limit time.Duration) func() {
	beat := b.Add(name, limit)
	b.mu.Lock()
	b.healthOnly[name] = true
	b.mu.Unlock()
	return beat
}

// silent — циклы, молчащие дольше factor·limit, по имени; watchdog — без отметок только для /health.
func (b *Beats) silent(factor time.Duration, watchdog bool) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := []string{}
	for name, at := range b.last {
		if watchdog && b.healthOnly[name] {
			continue
		}
		if time.Since(at) > factor*b.limit[name] {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// Watchdog раз в every проверяет циклы; если какой-то молчит дольше watchdogFactor·limit, вызывает
// onSilent один раз и выходит. onSilent останавливает сервис и завершает процесс с кодом 1 —
// Docker перезапустит контейнер (Н7, restart у сервиса go-app в compose).
func (b *Beats) Watchdog(ctx context.Context, every time.Duration, onSilent func()) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		if s := b.silent(watchdogFactor, true); len(s) > 0 {
			slog.Error("watchdog_task_silent_exit", "tasks", s)
			onSilent()
			return
		}
	}
}

// Limits — пороги /health.
type Limits struct {
	OutboxMaxAge time.Duration // самая старая pending/failed задача outbox без движения
	InboxMaxAge  time.Duration // то же для webhook_inbox
	DeadWindow   time.Duration // dead за это время делает /health красным
}

// Health — состояние для Uptime Kuma (О1): 503, если есть needs_review, новые dead в inbox или
// outbox, слишком старая очередь или молчит цикл. Счётчики отдаются и при ошибке (О4).
func Health(ctx context.Context, pool *pgxpool.Pool, l Limits, b *Beats) (map[string]any, error) {
	details, err := outbox.Health(ctx, pool, l.OutboxMaxAge)
	if details == nil {
		return nil, err
	}
	var problems []string
	if err != nil {
		problems = append(problems, err.Error())
	}
	var inboxAge *int64
	var deadInbox, deadOutbox int64
	if err := pool.QueryRow(ctx, `SELECT
		(SELECT floor(extract(epoch FROM now() - min(greatest(updated_at, coalesce(next_retry_at, updated_at)))))::bigint
			FROM webhook_inbox WHERE status IN ('pending', 'failed')),
		(SELECT count(*) FROM webhook_inbox WHERE status = 'dead' AND updated_at > now() - make_interval(secs => $1)),
		(SELECT count(*) FROM external_call_outbox WHERE status = 'dead' AND updated_at > now() - make_interval(secs => $1))`,
		l.DeadWindow.Seconds()).Scan(&inboxAge, &deadInbox, &deadOutbox); err != nil {
		return nil, err
	}
	silent := b.silent(1, false)
	details["inbox_oldest_idle_seconds"] = inboxAge
	details["inbox_pending_max_age_seconds"] = int64(l.InboxMaxAge.Seconds())
	details["dead_window_seconds"] = int64(l.DeadWindow.Seconds())
	details["inbox_dead_recent"], details["outbox_dead_recent"] = deadInbox, deadOutbox
	details["silent_tasks"] = silent
	if inboxAge != nil && time.Duration(*inboxAge)*time.Second > l.InboxMaxAge {
		problems = append(problems, "inbox pending too old")
	}
	if deadInbox+deadOutbox > 0 {
		problems = append(problems, "recent dead rows")
	}
	if len(silent) > 0 {
		problems = append(problems, "silent tasks: "+strings.Join(silent, ","))
	}
	if len(problems) > 0 {
		return details, diag.Safef("%s", strings.Join(problems, "; "))
	}
	return details, nil
}
