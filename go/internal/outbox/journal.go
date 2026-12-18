package outbox

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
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
	// pythonFlag: Python знает о шаге только по bonus_done в payload merge_finalize — держим его в том же состоянии
	// и сверяемся с ним до каждого POST (Go → Python → Go).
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
		// Пользователя удалили (DELETE между чтением журнала и CAS) — POST по удалённой карте не шлём.
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE user_id = $1)`, c.UserID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return diag.Safef("journal %s: user deleted", s.reason)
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

	// Перед HTTP — ещё раз захват и своя попытка (Н1): после коммита CAS их могли сменить.
	// Сменили — запрос не отправляется и дальше идёт как «не ушёл».
	var live bool
	sendErr := d.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM external_call_outbox WHERE id = $1 AND status = 'processing'
		AND locked_by = $2) AND EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key = $3
		AND payload->>'state' = 'sending' AND payload->>'attempt_id' = $4)`, c.ID, c.Token, s.key, attempt).Scan(&live)
	switch {
	case sendErr != nil: // проверка не удалась — запрос не отправлялся
		sendErr = errors.Join(errNotSent, sendErr)
	case !live, !time.Now().Before(until), d.tooLate(ctx):
		sendErr = errNotSent
	default:
		sendErr = s.send(ctx, amount)
	}
	var te *teyca.Error
	switch {
	case sendErr == nil:
		return d.finishAttempt(ctx, s.key, attempt, stateDone, "")
	case errors.Is(sendErr, errNotSent), errors.As(sendErr, &te) && te.NotSent:
		// Доказано, что запрос не ушёл: pending и bonus_done=false в обеих записях одной транзакцией.
		// Без флага Python (бонус за согласие) захват не нужен: журнал — единственная запись, вернуть
		// его в pending по своей попытке можно всегда.
		if !s.pythonFlag {
			_, err := d.Pool.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'pending', updated_at = now(),
				payload = payload || '{"state":"pending","bonus_done":false}'
				WHERE idempotency_key = $1 AND payload->>'state' = 'sending' AND payload->>'attempt_id' = $2`, s.key, attempt)
			return errors.Join(sendErr, err)
		}
		// С флагом Python захват потерян — флаг задачи не вернуть, и pending с bonus_done=true выглядел
		// бы как начисление Python; такую запись оставляем на разбор.
		err := d.fenced(ctx, c, func(tx pgx.Tx, _ map[string]any) error {
			tag, err := tx.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'pending', updated_at = now(),
				payload = payload || '{"state":"pending","bonus_done":false}'
				WHERE idempotency_key = $1 AND payload->>'state' = 'sending' AND payload->>'attempt_id' = $2`, s.key, attempt)
			if err != nil || tag.RowsAffected() != 1 {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE external_call_outbox SET payload = payload || '{"bonus_done":false}', updated_at = now()
				WHERE id = $1 AND locked_by = $2`, c.ID, c.Token)
			return err
		})
		if errors.Is(err, errClaimLost) {
			return errors.Join(err, d.finishAttempt(ctx, s.key, attempt, stateNeedsReview, "not sent, claim lost"))
		}
		if err == nil {
			c.Payload["bonus_done"] = false
		}
		return errors.Join(sendErr, err)
	default:
		// Любой другой исход (обрыв после отправки, таймаут, 3xx, 4xx, 429, 5xx): деньги могли дойти.
		slog.Error("money_step_needs_review", "key", s.key, "user_id", c.UserID, "error", diag.String(sendErr))
		return d.finishAttempt(ctx, s.key, attempt, stateNeedsReview, diag.String(sendErr))
	}
}

// tooLate — до срока задачи не хватает таймаута HTTP-клиента Teyca: денежный запрос мог бы
// оборваться сроком задачи уже после записи в соединение, и исход стал бы неизвестен.
func (d *Dispatcher) tooLate(ctx context.Context) bool {
	dl, ok := ctx.Deadline()
	return ok && time.Until(dl) < d.Teyca.HTTP.Timeout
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

// loadState создаёт запись журнала, если её нет, и читает состояние. Строка Python без state:
// bonus_done=true — done, иначе Python мог отправить POST — needs_review. sending вне активной
// попытки — тоже needs_review. Для шага с флагом Python done и needs_review в той же транзакции
// ставят bonus_done=true в задаче: иначе Python после отката отправит POST по ложному флагу.
func (d *Dispatcher) loadState(ctx context.Context, c claim, s moneyStep) (string, error) {
	if !s.pythonFlag || !payloadBool(c.Payload, "bonus_done") { // иначе шаг уже сделал Python: строку не создаём
		initial := map[string]any{"state": statePending, "bonus_done": false, "key1_done": false}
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
	err := d.fenced(ctx, c, func(tx pgx.Tx, task map[string]any) error {
		var raw []byte
		err := tx.QueryRow(ctx, `SELECT coalesce(payload, '{}') FROM bonus_accrual_log WHERE idempotency_key = $1 FOR UPDATE`,
			s.key).Scan(&raw)
		switch {
		case errors.Is(err, pgx.ErrNoRows): // флаг Python уже стоит (строки нет) или её удалил DELETE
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
				payload = payload || '{"state":"needs_review","bonus_done":true}' WHERE idempotency_key = $1`, s.key, why); err != nil {
				return err
			}
			state = stateNeedsReview
		}
		if !s.pythonFlag || state == statePending || payloadBool(task, "bonus_done") {
			return nil
		}
		_, err = tx.Exec(ctx, `UPDATE external_call_outbox SET payload = payload || '{"bonus_done":true}', updated_at = now()
			WHERE id = $1`, c.ID)
		return err
	})
	if err == nil && s.pythonFlag && state != statePending {
		c.Payload["bonus_done"] = true
	}
	return state, err
}

// NeedsReview — число записей журнала на ручном разборе (Н1: /health красный, пока они есть).
func NeedsReview(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var n int64
	err := pool.QueryRow(ctx, `SELECT count(*) FROM bonus_accrual_log WHERE payload->>'state' = 'needs_review'`).Scan(&n)
	return n, err
}

// Health — данные /health по outbox: записи журнала на разборе (Н1) и возраст самой старой задачи
// в очереди по операциям против порога (Н2, хвост с приоритетом 2). Ошибка — /health красный.
// Это возраст без движения (от updated_at), а не с постановки: повтор и enqueue_latest его сбрасывают,
// поэтому голодание хвоста он ловит, а «застряла в повторах» — нет (это проверка dead, шаг 6).
// failingAttempts — столько попыток подряд без успеха делают /health красным (backoff 1 с·2^n до 15 мин: ~1 ч).
const failingAttempts = 12

func Health(ctx context.Context, pool *pgxpool.Pool, maxAge time.Duration) (map[string]any, error) {
	n, err := NeedsReview(ctx, pool)
	if err != nil {
		return nil, err
	}
	// Возраст сбрасывается каждой попыткой, поэтому задача, которая падает с паузой меньше порога, по нему
	// не видна. Срок без прогресса — число попыток подряд: failingAttempts при штатном backoff — около часа.
	rows, err := pool.Query(ctx, `SELECT operation, floor(extract(epoch FROM now() - min(updated_at)))::bigint, max(attempts)
		FROM external_call_outbox WHERE status IN ('pending', 'failed') GROUP BY operation ORDER BY operation`)
	if err != nil {
		return nil, err
	}
	ages, tries := map[string]int64{}, map[string]int64{}
	var stale []string
	var op string
	var age, attempts int64
	if _, err := pgx.ForEachRow(rows, []any{&op, &age, &attempts}, func() error {
		ages[op], tries[op] = age, attempts
		if time.Duration(age)*time.Second > maxAge || attempts >= failingAttempts {
			stale = append(stale, op)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	details := map[string]any{"bonus_needs_review": n, "outbox_oldest_idle_seconds": ages, "outbox_max_attempts": tries,
		"outbox_pending_max_age_seconds": int64(maxAge.Seconds()), "outbox_failing_attempts": int64(failingAttempts)}
	switch {
	case n > 0:
		return details, diag.Safef("bonus_accrual_log needs_review: %d", n)
	case len(stale) > 0:
		return details, diag.Safef("outbox pending too old or failing: %s", strings.Join(stale, ","))
	}
	return details, nil
}
