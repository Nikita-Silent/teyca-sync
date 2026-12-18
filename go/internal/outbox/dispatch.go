package outbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"math/big"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
	"github.com/Nikita-Silent/teyca-sync/go/internal/teyca"
)

// OpTeycaBlockConsent — key1=blocked по отписке из consent-sync.
const OpTeycaBlockConsent = "teyca_block_consent"

// teycaOps — операции этого шага; все вызывают Teyca. Операции Listmonk — шаг 4.
var teycaOps = []string{OpTeycaBlockInvalidEmail, OpMergeFinalize, OpTeycaBlockConsent, OpTeycaEmailRepairSync}

const (
	maxAttempts  = 25
	retryBase    = time.Second
	retryMax     = 15 * time.Minute
	pollInterval = 5 * time.Second
	staleClaim   = 300 * time.Second
	reapInterval = 30 * time.Second
	markTimeout  = 10 * time.Second
)

// opTimeout — общий срок на задачу. Истёк во время POST — исход неизвестен, журнал уйдёт в needs_review. var — для теста.
var opTimeout = 2 * time.Minute

// errClaimLost — токен захвата сменился (enqueue_latest, reaper): результат не пишем, вызовов не делаем (Н2).
var errClaimLost = errors.New("outbox claim lost")

// Dispatcher — один последовательный цикл outbox (Н2).
type Dispatcher struct {
	Pool     *pgxpool.Pool
	Teyca    *teyca.Client
	Budget   *teyca.Budget
	OldDB    *oldb.Repo
	lastReap time.Time
}

type claim struct {
	ID          int64
	Token       string
	Op          string
	UserID      int64
	Payload     map[string]any
	Attempts    int
	TraceID     *string
	SourceEvent *string
}

// Run работает до отмены ctx. Записи журнала в sending остались от прерванного процесса —
// исход их POST неизвестен, поэтому они уходят на разбор (Н1).
func (d *Dispatcher) Run(ctx context.Context) error {
	if err := d.reviewInterrupted(ctx); err != nil {
		return err
	}
	for ctx.Err() == nil {
		worked, err := d.RunOnce(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Error("outbox_loop_error", "error", diag.String(err))
		}
		if worked && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(pollInterval):
		}
	}
	return nil
}

// reviewInterrupted отправляет на разбор записи журнала в sending: их POST прервал прошлый процесс.
func (d *Dispatcher) reviewInterrupted(ctx context.Context) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'needs_review', updated_at = now(),
		payload = payload || '{"state":"needs_review"}' WHERE payload->>'state' = 'sending'`)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		slog.Error("bonus_sending_found_at_start", "count", tag.RowsAffected())
	}
	return nil
}

// RunOnce берёт одну задачу и выполняет её. false — задач нет или бюджет Teyca исчерпан.
// Захваченная задача выполняется и после отмены ctx (остановка), но не дольше opTimeout.
func (d *Dispatcher) RunOnce(ctx context.Context) (bool, error) {
	if time.Since(d.lastReap) >= reapInterval { // по времени, а не по пустой очереди
		if err := d.releaseStale(ctx); err != nil {
			return false, diag.Stage("reaper", err)
		}
		d.lastReap = time.Now()
	}
	if left, err := d.Budget.Remaining(ctx); err != nil || left <= 0 {
		return false, err // при пустом бюджете Teyca-задачи не захватываются
	}
	c := claim{Token: rand.Text()}
	var payload []byte
	err := d.Pool.QueryRow(ctx, `UPDATE external_call_outbox SET status = 'processing', locked_at = now(), locked_by = $1, updated_at = now()
		WHERE id = (SELECT id FROM external_call_outbox WHERE operation = ANY($2) AND status IN ('pending', 'failed')
			AND (next_retry_at IS NULL OR next_retry_at <= now())
			ORDER BY CASE operation WHEN 'teyca_block_invalid_email' THEN 0 WHEN 'teyca_block_consent' THEN 2
				WHEN 'teyca_email_repair_sync' THEN 2 ELSE 1 END, created_at, id
			LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id, operation, user_id, coalesce(payload, '{}'), attempts, trace_id, source_event_id`,
		c.Token, teycaOps).Scan(&c.ID, &c.Op, &c.UserID, &payload, &c.Attempts, &c.TraceID, &c.SourceEvent)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, diag.Stage("claim", err)
	}
	octx, cancel := context.WithTimeout(context.WithoutCancel(ctx), opTimeout)
	defer cancel()
	if err := decodePayload(payload, &c.Payload); err != nil {
		return true, d.retry(ctx, c, diag.Safef("payload is not a JSON object"))
	}
	log := slog.With("outbox_id", c.ID, "operation", c.Op, "user_id", c.UserID)
	switch err = d.process(octx, c); {
	case err == nil:
		log.Info("outbox_done")
		return true, nil
	case errors.Is(err, errClaimLost):
		log.Warn("outbox_claim_lost")
		return true, nil
	default:
		log.Error("outbox_failed", "attempts", c.Attempts+1, "error", diag.String(err))
		return true, d.retry(ctx, c, err)
	}
}

func (d *Dispatcher) process(ctx context.Context, c claim) error {
	switch c.Op {
	case OpTeycaBlockInvalidEmail, OpTeycaBlockConsent:
		return d.block(ctx, c)
	case OpTeycaEmailRepairSync:
		return d.emailRepair(ctx, c)
	case OpMergeFinalize:
		return d.mergeFinalize(ctx, c)
	}
	return diag.Safef("unsupported operation %q", c.Op)
}

// retry: бюджет занят — отложить на время окна с расходом попытки (как defer в проде),
// прочее — backoff base·2^(n-1); после maxAttempts — dead.
func (d *Dispatcher) retry(ctx context.Context, c claim, cause error) error {
	attempts := c.Attempts + 1
	var next *time.Time
	status := "failed"
	var busy *teyca.BusyError
	switch {
	case attempts >= maxAttempts:
		status = "dead"
	case errors.As(cause, &busy):
		t := time.Now().Add(busy.RetryAfter)
		status, next = "pending", &t
	default:
		delay := retryBase
		for i := 1; i < attempts && delay < retryMax; i++ {
			delay *= 2
		}
		t := time.Now().Add(min(delay, retryMax))
		next = &t
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), markTimeout) // срок задачи мог истечь
	defer cancel()
	_, err := d.Pool.Exec(ctx, `UPDATE external_call_outbox SET status = $3, attempts = $4, next_retry_at = $5, last_error = $6,
		locked_at = NULL, locked_by = NULL, updated_at = now() WHERE id = $1 AND status = 'processing' AND locked_by = $2`,
		c.ID, c.Token, status, attempts, next, diag.String(cause))
	return diag.Stage("mark_retry", err)
}

func (d *Dispatcher) releaseStale(ctx context.Context) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE external_call_outbox SET status = 'pending', locked_at = NULL, locked_by = NULL, updated_at = now()
		WHERE status = 'processing' AND locked_at < now() - make_interval(secs => $1)`, staleClaim.Seconds())
	if err == nil && tag.RowsAffected() > 0 {
		slog.Warn("outbox_stale_claims_released", "count", tag.RowsAffected())
	}
	return err
}

// guard перепроверяет токен перед внешним вызовом (Н2).
func (d *Dispatcher) guard(ctx context.Context, q pgx.Tx, c claim) error {
	var ok bool
	var err error
	const sql = `SELECT EXISTS(SELECT 1 FROM external_call_outbox WHERE id = $1 AND status = 'processing' AND locked_by = $2)`
	if q != nil {
		err = q.QueryRow(ctx, sql, c.ID, c.Token).Scan(&ok)
	} else {
		err = d.Pool.QueryRow(ctx, sql, c.ID, c.Token).Scan(&ok)
	}
	if err != nil {
		return err
	}
	if !ok {
		return errClaimLost
	}
	return nil
}

// finish закрывает задачу с токеном; payload nil — не менять.
func (d *Dispatcher) finish(ctx context.Context, c claim, payload map[string]any) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE external_call_outbox SET status = 'done', locked_at = NULL, locked_by = NULL,
		last_error = NULL, next_retry_at = NULL, processed_at = now(), updated_at = now(), payload = coalesce($3, payload)
		WHERE id = $1 AND status = 'processing' AND locked_by = $2`, c.ID, c.Token, payload)
	if err == nil && tag.RowsAffected() != 1 {
		return errClaimLost
	}
	return err
}

// saveProgress сохраняет флаги шагов в payload задачи (Python читает их при откате).
func (d *Dispatcher) saveProgress(ctx context.Context, c claim) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE external_call_outbox SET payload = $3, updated_at = now()
		WHERE id = $1 AND status = 'processing' AND locked_by = $2`, c.ID, c.Token, c.Payload)
	if err == nil && tag.RowsAffected() != 1 {
		return errClaimLost
	}
	return err
}

// callTeyca: резерв бюджета → проверка токена → вызов. Для идемпотентных PUT ошибка — обычный повтор.
func (d *Dispatcher) callTeyca(ctx context.Context, c claim, call func() error) error {
	if err := d.Budget.Reserve(ctx); err != nil {
		return err
	}
	if err := d.guard(ctx, nil, c); err != nil {
		return err
	}
	return call()
}

// sendKeyIfChanged: PUT key1/key2 только если такое значение ещё не отправлялось (users.teyca_keyN_sent).
func (d *Dispatcher) sendKeyIfChanged(ctx context.Context, c claim, key, value string) error {
	col := map[string]string{"key1": "teyca_key1_sent", "key2": "teyca_key2_sent"}[key]
	var last *string
	err := d.Pool.QueryRow(ctx, `SELECT `+col+` FROM users WHERE user_id = $1`, c.UserID).Scan(&last)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if last != nil && *last == value {
		return nil
	}
	if err := d.callTeyca(ctx, c, func() error { return d.Teyca.UpdatePass(ctx, c.UserID, map[string]any{key: value}) }); err != nil {
		return err
	}
	_, err = d.Pool.Exec(ctx, `UPDATE users SET `+col+` = $2, updated_at = now() WHERE user_id = $1`, c.UserID, value)
	return err
}

func (d *Dispatcher) userExists(ctx context.Context, userID int64) (bool, error) {
	var ok bool
	err := d.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE user_id = $1)`, userID).Scan(&ok)
	return ok, err
}

func payloadString(p map[string]any, key string) string {
	s, _ := p[key].(string)
	return s
}

// decodePayload читает payload с json.Number: суммы и ID не проходят через float64.
func decodePayload(raw []byte, dst *map[string]any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if *dst == nil {
		return errors.New("null payload")
	}
	return nil
}

func payloadNumber(p map[string]any, key string) (*big.Rat, bool) {
	n, ok := p[key].(json.Number)
	if !ok {
		return nil, false
	}
	return new(big.Rat).SetString(n.String())
}

func payloadInt(p map[string]any, key string) (int64, bool) {
	r, ok := payloadNumber(p, key)
	if !ok || !r.IsInt() || !r.Num().IsInt64() {
		return 0, false
	}
	return r.Num().Int64(), true
}

func payloadBool(p map[string]any, key string) bool {
	b, _ := p[key].(bool)
	return b
}
