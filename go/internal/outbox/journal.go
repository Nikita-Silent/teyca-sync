package outbox

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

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

// errNotSent — денежный запрос не отправлен: перед HTTP захват или попытка оказались не нашими
// либо окно бюджета, в котором зарезервирован слот, уже закончилось.
var errNotSent = errors.New("money request skipped: claim, attempt or budget window changed")

// errJournalMoved — CAS pending→sending не прошёл при сохранённом захвате: журнал сменили.
var errJournalMoved = errors.New("journal state changed")

// moneyStep — один денежный вызов, который нельзя повторить вслепую (бонус или запись сумм).
type moneyStep struct {
	key, reason string
	// pythonFlag: до переключения Python отмечал шаг только флагом bonus_done в payload merge_finalize
	// (takeover ставит его же кандидатам на разбор). Флаг стоит — шаг сделан, строку журнала не создаём.
	pythonFlag bool
	// amount — известная заранее сумма (бонус): пишется в строку уже при создании (Н1). nil — станет известна в prepare.
	amount any
	// prepare делает всё, что нужно до смены состояния (чтение карты) и возвращает amount.
	// Слот бюджета на сам денежный вызов резервирует runMoneyStep.
	prepare func(ctx context.Context) (any, error)
	send    func(ctx context.Context, amount any) error
	// waitSlot: prepare уже потратил вызов Teyca (GET карты). Слот на денежный вызов ждём в пределах срока
	// задачи: иначе при одном вызове на окно каждая попытка снова начиналась бы с GET и не доходила до PUT.
	waitSlot bool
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

// slotFits — ожидание слота оставляет на сам вызов не меньше половины оставшегося срока задачи.
func slotFits(ctx context.Context, wait time.Duration) bool {
	dl, ok := ctx.Deadline()
	return ok && 2*wait < time.Until(dl)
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
	// Слот — как можно ближе к отправке. Окно сменилось, пока ждали блокировок, — запрос не уходит.
	until, err := d.Budget.Reserve(ctx, 1)
	var busy *teyca.BusyError
	for s.waitSlot && errors.As(err, &busy) && slotFits(ctx, busy.RetryAfter) {
		time.Sleep(busy.RetryAfter)
		until, err = d.Budget.Reserve(ctx, 1)
	}
	if err != nil {
		return err
	}
	amountJSON, err := json.Marshal(amount)
	if err != nil {
		return diag.Safef("journal %s: amount encode failed", s.reason)
	}
	attempt := rand.Text() // идентификатор попытки: результат пишется только в свою попытку
	err = d.fenced(ctx, c, func(tx pgx.Tx, _ map[string]any) error {
		tag, err := tx.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'sending', updated_at = now(),
			payload = payload || jsonb_build_object('state', 'sending', 'amount', $2::jsonb,
				'attempt_id', $3::text, 'attempt_started_at', now()) WHERE idempotency_key = $1 AND payload->>'state' = 'pending'`,
			s.key, string(amountJSON), attempt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errJournalMoved // захват наш, а журнал сменили — POST не отправляем, перечитываем
		}
		return nil
	})
	if err != nil {
		return err
	}

	// Перед HTTP — ещё раз захват и своя попытка (Н1): после коммита CAS их могли сменить.
	// Сменили — запрос не отправляется и дальше идёт как «не ушёл».
	var live bool
	sendErr := d.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM external_call_outbox WHERE id = $1 AND status = 'processing'
		AND locked_by = $2) AND EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key = $3
		AND payload->>'state' = 'sending' AND payload->>'attempt_id' = $4)`, c.ID, c.Token, s.key, attempt).Scan(&live)
	switch {
	case sendErr != nil: // проверка не удалась — запрос не отправлялся
		sendErr = errors.Join(errNotSent, sendErr)
	case !live, !time.Now().Before(until):
		sendErr = errNotSent
	default:
		sendErr = s.send(ctx, amount)
	}
	var te *teyca.Error
	switch {
	case sendErr == nil:
		return d.finishAttempt(ctx, s.key, attempt, stateDone, "")
	case errors.Is(sendErr, errNotSent), errors.As(sendErr, &te) && te.NotSent:
		// Доказано, что запрос не ушёл: своя попытка возвращается в pending. Захват для этого не нужен —
		// журнал единственная запись, а условие на attempt_id не тронет чужую попытку и ручное решение.
		_, err := d.Pool.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'pending', updated_at = now(),
			payload = payload || '{"state":"pending"}'
			WHERE idempotency_key = $1 AND payload->>'state' = 'sending' AND payload->>'attempt_id' = $2`, s.key, attempt)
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
		payload = payload || jsonb_build_object('state', $2::text)
		WHERE idempotency_key = $1 AND payload->>'state' = 'sending' AND payload->>'attempt_id' = $4`, key, state, errText, attempt)
	return err
}

// loadState создаёт запись журнала, если её нет, и читает состояние. Строка Python без state (до
// переключения): bonus_done=true — done, иначе Python мог отправить POST — needs_review. sending вне
// активной попытки — тоже needs_review.
func (d *Dispatcher) loadState(ctx context.Context, c claim, s moneyStep) (string, error) {
	if !s.pythonFlag || !payloadBool(c.Payload, "bonus_done") { // иначе шаг уже сделал Python: строку не создаём
		initial := map[string]any{"state": statePending, "key1_done": false}
		if s.amount != nil {
			initial["amount"] = s.amount
		}
		b, err := json.Marshal(initial)
		if err != nil {
			return "", diag.Safef("journal %s: payload encode failed", s.reason)
		}
		if _, err = d.Pool.Exec(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
			VALUES ($1, $2, $3, 'pending', $4, now(), now())
			ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO NOTHING`, c.UserID, s.reason, s.key, string(b)); err != nil {
			return "", err
		}
	}
	var state string
	err := d.fenced(ctx, c, func(tx pgx.Tx, _ map[string]any) error {
		var raw []byte
		err := tx.QueryRow(ctx, `SELECT coalesce(payload, '{}') FROM bonus_accrual_log WHERE idempotency_key = $1 FOR UPDATE`,
			s.key).Scan(&raw)
		switch {
		case errors.Is(err, pgx.ErrNoRows): // флаг Python стоит — строку не создавали
			state = stateDone
			return nil
		case err != nil:
			return err
		}
		var p map[string]any
		if err := json.Unmarshal(raw, &p); err != nil {
			return diag.Safef("journal payload is not an object")
		}
		st, hasState := p["state"].(string)
		state = st
		switch {
		case !hasState && payloadBool(p, "bonus_done"):
			state = stateDone
		case !hasState, st == stateSending:
			const why = "unknown outcome of an earlier attempt"
			slog.Error("money_step_needs_review", "key", s.key, "user_id", c.UserID, "reason", why)
			if _, err := tx.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'needs_review', error_text = $2, updated_at = now(),
				payload = payload || '{"state":"needs_review"}' WHERE idempotency_key = $1`, s.key, why); err != nil {
				return err
			}
			state = stateNeedsReview
		}
		return nil
	})
	return state, err
}

// NeedsReview — число записей журнала на ручном разборе (Н1: /health красный, пока они есть).
func NeedsReview(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var n int64
	err := pool.QueryRow(ctx, `SELECT count(*) FROM bonus_accrual_log WHERE payload->>'state' = 'needs_review'`).Scan(&n)
	return n, err
}
