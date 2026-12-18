package outbox

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/teyca"
)

// Состояния записи журнала bonus_accrual_log.payload.state (Н1).
const (
	statePending     = "pending"
	stateSending     = "sending"
	stateDone        = "done"
	stateNeedsReview = "needs_review"
)

// errJournalMoved — CAS pending→sending не прошёл при сохранённом захвате: журнал сменили.
var errJournalMoved = errors.New("journal state changed")

// moneyStep — один денежный вызов, который нельзя повторить вслепую (бонус или запись сумм).
type moneyStep struct {
	key, reason string
	// pythonFlag: Python знает о шаге только по bonus_done в payload merge_finalize — держим его в том же состоянии
	// и сверяемся с ним до каждого POST (Go → Python → Go).
	pythonFlag bool
	// amount — известная заранее сумма (бонус): пишется в строку уже при создании (Н1). nil — станет известна в prepare.
	amount any
	// prepare делает всё, что нужно до смены состояния: резерв бюджета, чтение карты. Возвращает amount.
	prepare func(ctx context.Context) (any, error)
	send    func(ctx context.Context, amount any) error
}

// runMoneyStep проводит шаг по протоколу Н1. nil — шаг в done или needs_review (дальше идут
// следующие шаги, как у Python с bonus_done=true); ошибка — задача повторится.
func (d *Dispatcher) runMoneyStep(ctx context.Context, c claim, s moneyStep) error {
	for range 2 { // второй круг — только если журнал сменили между чтением и CAS
		err := d.moneyAttempt(ctx, c, s)
		if !errors.Is(err, errJournalMoved) {
			return err
		}
	}
	return diag.Safef("journal %s keeps changing", s.reason)
}

func (d *Dispatcher) moneyAttempt(ctx context.Context, c claim, s moneyStep) error {
	state, err := d.loadState(ctx, c, s)
	if err != nil || state != statePending {
		return err
	}
	amount, err := s.prepare(ctx)
	if err != nil {
		return err // состояние не менялось, вызова не было
	}
	amountJSON, err := json.Marshal(amount)
	if err != nil {
		return diag.Safef("journal %s: amount encode failed", s.reason)
	}
	attempt := rand.Text() // идентификатор попытки: результат пишется только в свою попытку
	pythonDone := false
	err = d.fenced(ctx, c, func(tx pgx.Tx, payload map[string]any) error {
		// Флаг Python в задаче читается под блокировкой строки: Python мог начислить, пока работал он.
		if s.pythonFlag && payloadBool(payload, "bonus_done") {
			pythonDone = true
			_, err := tx.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'done', processed_at = now(), updated_at = now(),
				payload = payload || '{"state":"done","bonus_done":true,"resolution":"python_bonus_done"}'
				WHERE idempotency_key = $1 AND payload->>'state' = 'pending'`, s.key)
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'sending', updated_at = now(),
			payload = payload || jsonb_build_object('state', 'sending', 'bonus_done', true, 'amount', $2::jsonb,
				'attempt_id', $3::text, 'attempt_started_at', now()) WHERE idempotency_key = $1 AND payload->>'state' = 'pending'`,
			s.key, string(amountJSON), attempt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errJournalMoved // захват наш, а журнал сменили — POST не отправляем, перечитываем
		}
		if s.pythonFlag {
			_, err = tx.Exec(ctx, `UPDATE external_call_outbox SET payload = payload || '{"bonus_done":true}', updated_at = now()
				WHERE id = $1 AND locked_by = $2`, c.ID, c.Token)
		}
		return err
	})
	if err != nil || pythonDone {
		if pythonDone {
			slog.Warn("money_step_done_by_python", "key", s.key, "user_id", c.UserID)
			c.Payload["bonus_done"] = true
		}
		return err
	}
	if s.pythonFlag {
		c.Payload["bonus_done"] = true
	}

	sendErr := s.send(ctx, amount)
	var te *teyca.Error
	switch {
	case sendErr == nil:
		return d.finishAttempt(ctx, s.key, attempt, stateDone, "")
	case errors.As(sendErr, &te) && te.NotSent:
		// Доказано, что запрос не ушёл: pending и bonus_done=false в обеих записях одной транзакцией.
		// Захват потерян — флаг задачи не вернуть, и pending с bonus_done=true выглядел бы как
		// начисление Python; такую запись оставляем на разбор.
		err := d.fenced(ctx, c, func(tx pgx.Tx, _ map[string]any) error {
			tag, err := tx.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'pending', updated_at = now(),
				payload = payload || '{"state":"pending","bonus_done":false}'
				WHERE idempotency_key = $1 AND payload->>'state' = 'sending' AND payload->>'attempt_id' = $2`, s.key, attempt)
			if err != nil || tag.RowsAffected() != 1 || !s.pythonFlag {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE external_call_outbox SET payload = payload || '{"bonus_done":false}', updated_at = now()
				WHERE id = $1 AND locked_by = $2`, c.ID, c.Token)
			return err
		})
		if errors.Is(err, errClaimLost) {
			return errors.Join(err, d.finishAttempt(ctx, s.key, attempt, stateNeedsReview, "not sent, claim lost"))
		}
		if s.pythonFlag && err == nil {
			c.Payload["bonus_done"] = false
		}
		return errors.Join(sendErr, err)
	default:
		// Любой другой исход (обрыв после отправки, таймаут, 3xx, 4xx, 429, 5xx): деньги могли дойти.
		slog.Error("money_step_needs_review", "key", s.key, "user_id", c.UserID, "error", diag.String(sendErr))
		return d.finishAttempt(ctx, s.key, attempt, stateNeedsReview, diag.String(sendErr))
	}
}

// finishAttempt записывает исход своей попытки. Условие на attempt_id и sending: ручное решение
// и чужую попытку не перезаписываем. Это правда о деньгах, поэтому пишется и без захвата задачи.
func (d *Dispatcher) finishAttempt(ctx context.Context, key, attempt, state, errText string) error {
	_, err := d.Pool.Exec(ctx, `UPDATE bonus_accrual_log SET status = $2::text, error_text = NULLIF($3::text, ''), updated_at = now(),
		processed_at = CASE WHEN $2::text = 'done' THEN now() ELSE processed_at END,
		payload = payload || jsonb_build_object('state', $2::text, 'bonus_done', true)
		WHERE idempotency_key = $1 AND payload->>'state' = 'sending' AND payload->>'attempt_id' = $4`, key, state, errText, attempt)
	return err
}

// loadState читает или создаёт запись журнала. Строка Python без state: bonus_done=true — done,
// иначе Python мог отправить POST — needs_review. sending вне активной попытки — тоже needs_review.
func (d *Dispatcher) loadState(ctx context.Context, c claim, s moneyStep) (string, error) {
	var raw []byte
	err := d.Pool.QueryRow(ctx, `SELECT coalesce(payload, '{}') FROM bonus_accrual_log WHERE idempotency_key = $1`, s.key).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		if s.pythonFlag && payloadBool(c.Payload, "bonus_done") {
			return stateDone, nil // шаг уже сделал Python
		}
		initial := map[string]any{"state": statePending, "bonus_done": false, "key1_done": false}
		if s.amount != nil {
			initial["amount"] = s.amount
		}
		b, err := json.Marshal(initial)
		if err != nil {
			return "", diag.Safef("journal %s: payload encode failed", s.reason)
		}
		_, err = d.Pool.Exec(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
			VALUES ($1, $2, $3, 'pending', $4, now(), now())
			ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO NOTHING`, c.UserID, s.reason, s.key, string(b))
		if err != nil {
			return "", err
		}
		return d.loadState(ctx, c, moneyStep{key: s.key})
	}
	if err != nil {
		return "", err
	}
	var p map[string]any
	if err := json.Unmarshal(raw, &p); err != nil {
		return "", diag.Safef("journal payload is not an object")
	}
	state, hasState := p["state"].(string)
	switch {
	case !hasState && payloadBool(p, "bonus_done"):
		return stateDone, nil
	case !hasState, state == stateSending:
		const why = "unknown outcome of an earlier attempt"
		slog.Error("money_step_needs_review", "key", s.key, "user_id", c.UserID, "reason", why)
		_, err := d.Pool.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'needs_review', error_text = $2, updated_at = now(),
			payload = payload || '{"state":"needs_review","bonus_done":true}'
			WHERE idempotency_key = $1 AND (payload->>'state' IS NULL OR payload->>'state' = 'sending')`, s.key, why)
		return stateNeedsReview, err
	}
	return state, nil
}

// NeedsReview — число записей журнала на ручном разборе (Н1: /health красный, пока они есть).
func NeedsReview(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var n int64
	err := pool.QueryRow(ctx, `SELECT count(*) FROM bonus_accrual_log WHERE payload->>'state' = 'needs_review'`).Scan(&n)
	return n, err
}
