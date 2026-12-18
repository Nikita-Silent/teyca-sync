package inbox

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Политики повтора — значения по умолчанию прода (app/config.py:20-32).
type retryPolicy struct {
	maxAttempts int
	base, max   time.Duration
}

var (
	retryDefault  = retryPolicy{25, time.Second, 15 * time.Minute}
	retryLockBusy = retryPolicy{5, time.Second, 30 * time.Second}
	retryInvalid  = retryPolicy{1, time.Second, 15 * time.Minute} // схема не прошла — сразу dead
)

const (
	pollInterval = time.Second
	staleClaim   = 300 * time.Second
)

// Worker — N параллельных циклов «захватить строку → обработать».
type Worker struct {
	H           *Handler
	Concurrency int
}

// Run работает до отмены ctx; начатое событие дорабатывается.
func (w *Worker) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < max(1, w.Concurrency); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx)
		}()
	}
	wg.Wait()
}

func (w *Worker) loop(ctx context.Context) {
	for ctx.Err() == nil {
		// Захват и обработка не прерываются сигналом остановки: строка доводится до done/failed.
		worked, err := w.RunOnce(context.WithoutCancel(ctx))
		if err != nil {
			slog.Error("webhook_inbox_loop_error", "error", err)
		}
		if worked && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(pollInterval):
		}
	}
}

// RunOnce берёт одну строку и обрабатывает её. false — строк нет (тогда возвращаются зависшие захваты).
func (w *Worker) RunOnce(ctx context.Context) (bool, error) {
	pool := w.H.Pool
	c := Claim{Token: rand.Text()} // токен захвата (Н2)
	err := pool.QueryRow(ctx, `UPDATE webhook_inbox SET status = 'processing', locked_at = now(), locked_by = $1, updated_at = now()
		WHERE id = (SELECT id FROM webhook_inbox WHERE status IN ('pending', 'failed')
			AND (next_retry_at IS NULL OR next_retry_at <= now())
			ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id, payload, attempts, created_at`, c.Token).Scan(&c.ID, &c.Payload, &c.Attempts, &c.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, w.releaseStale(ctx)
		}
		return false, err
	}
	err = w.H.Process(ctx, c)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, errClaimLost) {
		slog.Warn("webhook_inbox_claim_lost", "inbox_id", c.ID)
		return true, nil
	}
	pol := retryDefault
	switch {
	case errors.Is(err, ErrInvalid):
		pol = retryInvalid
	case errors.Is(err, errLockBusy):
		pol = retryLockBusy
	}
	attempts := c.Attempts + 1
	status := "failed"
	var next *time.Time
	if attempts >= pol.maxAttempts {
		status = "dead"
	} else {
		t := time.Now().Add(retryDelay(attempts, pol.base, pol.max))
		next = &t
	}
	_, mErr := pool.Exec(ctx, `UPDATE webhook_inbox SET status = $3, attempts = $4, next_retry_at = $5, last_error = $6,
		locked_at = NULL, locked_by = NULL, updated_at = now()
		WHERE id = $1 AND status = 'processing' AND locked_by = $2`, c.ID, c.Token, status, attempts, next, err.Error())
	slog.Error("webhook_inbox_retry_scheduled", "inbox_id", c.ID, "attempts", attempts, "status", status, "error", err)
	return true, mErr
}

// Insert пишет принятое событие в webhook_inbox; false — source_event_id уже был (повтор доставки).
func Insert(ctx context.Context, pool *pgxpool.Pool, sourceEventID, eventType string, payload []byte, traceID string) (bool, error) {
	tag, err := pool.Exec(ctx, `INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts,
		next_retry_at, locked_at, locked_by, last_error, trace_id, processed_at, created_at, updated_at)
		VALUES ($1, $2, $3, 'pending', 0, NULL, NULL, NULL, NULL, $4, NULL, now(), now())
		ON CONFLICT ON CONSTRAINT uq_webhook_inbox_source_event_id DO NOTHING`, sourceEventID, eventType, string(payload), traceID)
	return tag.RowsAffected() > 0, err
}

// releaseStale возвращает в очередь строки, зависшие в processing дольше staleClaim.
func (w *Worker) releaseStale(ctx context.Context) error {
	tag, err := w.H.Pool.Exec(ctx, `UPDATE webhook_inbox SET status = 'pending', locked_at = NULL, locked_by = NULL, updated_at = now()
		WHERE status = 'processing' AND locked_at < now() - make_interval(secs => $1)`, staleClaim.Seconds())
	if err != nil {
		return err
	}
	if n := tag.RowsAffected(); n > 0 {
		slog.Warn("webhook_inbox_stale_claims_released", "count", n)
	}
	return nil
}
