package outbox

import (
	"context"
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

// moneyStep — один денежный вызов, который нельзя повторить вслепую (бонус или запись сумм).
type moneyStep struct {
	key, reason string
	// pythonFlag: Python знает о шаге только по bonus_done в payload merge_finalize — держим его в том же состоянии.
	pythonFlag bool
	// prepare делает всё, что нужно до смены состояния: резерв бюджета, чтение карты. Возвращает amount.
	prepare func(ctx context.Context) (any, error)
	send    func(ctx context.Context, amount any) error
}

// runMoneyStep проводит шаг по протоколу Н1. nil — шаг в done или needs_review (дальше идут
// следующие шаги, как у Python с bonus_done=true); ошибка — задача повторится.
func (d *Dispatcher) runMoneyStep(ctx context.Context, c claim, s moneyStep) error {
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
		return err
	}
	err = pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
		if err := d.guard(ctx, tx, c); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'sending', updated_at = now(),
			payload = payload || jsonb_build_object('state', 'sending', 'bonus_done', true, 'amount', $2::jsonb,
				'attempt_started_at', now()) WHERE idempotency_key = $1 AND payload->>'state' = 'pending'`, s.key, string(amountJSON))
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errClaimLost // состояние сменил кто-то другой — POST не отправляем
		}
		if s.pythonFlag {
			_, err = tx.Exec(ctx, `UPDATE external_call_outbox SET payload = payload || '{"bonus_done":true}', updated_at = now()
				WHERE id = $1`, c.ID)
		}
		return err
	})
	if err != nil {
		return err
	}
	if s.pythonFlag {
		c.Payload["bonus_done"] = true
	}

	sendErr := s.send(ctx, amount)
	var te *teyca.Error
	switch {
	case sendErr == nil:
		return d.setState(ctx, s.key, stateDone, "")
	case errors.As(sendErr, &te) && te.NotSent:
		// Запрос не ушёл в сеть — Teyca ничего не получила, возвращаем pending в обеих записях.
		err = pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'pending', updated_at = now(),
				payload = payload || '{"state":"pending","bonus_done":false}' WHERE idempotency_key = $1`, s.key); err != nil {
				return err
			}
			if !s.pythonFlag {
				return nil
			}
			_, err := tx.Exec(ctx, `UPDATE external_call_outbox SET payload = payload || '{"bonus_done":false}', updated_at = now()
				WHERE id = $1`, c.ID)
			return err
		})
		if s.pythonFlag {
			c.Payload["bonus_done"] = false
		}
		return errors.Join(sendErr, err)
	default:
		// Любой другой исход (обрыв после отправки, таймаут, 4xx, 429, 5xx): деньги могли дойти.
		slog.Error("money_step_needs_review", "key", s.key, "user_id", c.UserID, "error", diag.String(sendErr))
		return d.setState(ctx, s.key, stateNeedsReview, diag.String(sendErr))
	}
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
		_, err = d.Pool.Exec(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
			VALUES ($1, $2, $3, 'pending', '{"state":"pending","bonus_done":false}', now(), now())
			ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO NOTHING`, c.UserID, s.reason, s.key)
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
		return "", err
	}
	state, hasState := p["state"].(string)
	switch {
	case !hasState && payloadBool(p, "bonus_done"):
		return stateDone, nil
	case !hasState, state == stateSending:
		slog.Error("money_step_needs_review", "key", s.key, "user_id", c.UserID, "reason", "unknown outcome of an earlier attempt")
		return stateNeedsReview, d.setState(ctx, s.key, stateNeedsReview, "unknown outcome of an earlier attempt")
	}
	return state, nil
}

func (d *Dispatcher) setState(ctx context.Context, key, state, errText string) error {
	_, err := d.Pool.Exec(ctx, `UPDATE bonus_accrual_log SET status = $2::text, error_text = NULLIF($3::text, ''), updated_at = now(),
		processed_at = CASE WHEN $2::text = 'done' THEN now() ELSE processed_at END,
		payload = coalesce(payload, '{}') || jsonb_build_object('state', $2::text, 'bonus_done', true)
		WHERE idempotency_key = $1`, key, state, errText)
	return err
}

// NeedsReview — число записей журнала на ручном разборе (Н1: /health красный, пока они есть).
func NeedsReview(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var n int64
	err := pool.QueryRow(ctx, `SELECT count(*) FROM bonus_accrual_log WHERE payload->>'state' = 'needs_review'`).Scan(&n)
	return n, err
}
