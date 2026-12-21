package outbox

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
	// Слоты бюджета на prepare и денежный вызов резервирует runMoneyStep (slots).
	prepare func(ctx context.Context) (any, error)
	send    func(ctx context.Context, amount any) error
	// slots — сколько вызовов Teyca резервируется одним разом перед prepare: денежный вызов и вызовы
	// prepare (суммы: GET карты и PUT — 2). Вместе — значит в одном окне: GET не отбирает слот у PUT,
	// и при лимите окна не меньше 2 (config) свежее окно всегда даёт прогресс. 0 — один вызов.
	slots int
	// check — условие отправки, проверяемое в транзакции CAS; ошибка — запрос не уходит, шаг остаётся pending.
	check func(ctx context.Context, q queryer) error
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
	// Слоты — перед prepare и денежным вызовом, одним резервом. Окно сменилось, пока шли блокировки и
	// prepare, — запрос не уходит (until ниже).
	until, err := d.Budget.Reserve(ctx, max(1, s.slots))
	if err != nil {
		return err
	}
	amount, err := s.prepare(ctx)
	if err != nil {
		return err // состояние не менялось, денежного вызова не было
	}
	amountJSON, err := json.Marshal(amount)
	if err != nil {
		return diag.Safef("journal %s: amount encode failed", s.reason)
	}
	attempt := rand.Text() // идентификатор попытки: результат пишется только в свою попытку
	err = d.fenced(ctx, c, func(tx pgx.Tx, _ map[string]any) error {
		// Пользователя удалили (DELETE между чтением журнала и CAS) — POST по удалённой карте не шлём.
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE user_id = $1)`, c.UserID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return diag.Safef("journal %s: user deleted", s.reason)
		}
		if s.check != nil { // под блокировкой строки карты: событие inbox не сменит её до коммита CAS
			if err := s.check(ctx, tx); err != nil {
				return err
			}
		}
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
	case !live:
		sendErr = errNotSent
	default:
		// Окно бюджета и запас до срока — после lastCheck, непосредственно перед запросом: её запросы
		// могли пересечь границу окна или съесть запас времени.
		if sendErr = d.lastCheck(ctx, s); sendErr == nil {
			if !d.Budget.Now().Before(until) || d.tooLate(ctx) {
				sendErr = errNotSent
			} else {
				sendErr = s.send(ctx, amount)
			}
		}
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

// lastCheck — непосредственно перед запросом: условие шага ещё выполняется (событие inbox могло сменить карту
// после коммита CAS) и этот процесс всё ещё владелец цикла (сеанс блокировки не потерян, иначе новый владелец
// уже мог отправить на разбор нашу попытку). Все чтения — один снимок (REPEATABLE READ): между ними окна нет.
// Граница решения — коммит этой проверки; событие после него на уже начатый запрос не влияет (спека, Н5).
// Ошибка — запрос не уходит.
func (d *Dispatcher) lastCheck(ctx context.Context, s moneyStep) error {
	err := pgx.BeginTxFunc(ctx, d.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if d.ownerPID != 0 {
			var held bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND pid = $1 AND granted)`,
				int64(d.ownerPID)).Scan(&held); err != nil {
				return err
			}
			if !held {
				return diag.Safef("outbox owner lock lost")
			}
		}
		if s.check != nil {
			return s.check(ctx, tx)
		}
		return nil
	})
	if err != nil {
		return errors.Join(errNotSent, err)
	}
	return nil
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

// Health — данные /health по outbox: записи журнала на разборе (Н1) и возраст самой старой открытой задачи
// по операциям против порога (Н2, хвост с приоритетом 2). Ошибка — /health красный. Возраст считается
// от created_at (с какого момента задача ждёт, см. EnqueueLatest): повторы и отсрочки его не сбрасывают.
// failingAttempts — столько попыток подряд без успеха делают /health красным (backoff 1 с·2^n до 15 мин: ~1 ч).
const failingAttempts = 12

func Health(ctx context.Context, pool *pgxpool.Pool, maxAge time.Duration) (map[string]any, error) {
	n, err := NeedsReview(ctx, pool)
	if err != nil {
		return nil, err
	}
	var dead int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM external_call_outbox WHERE status = 'dead'`).Scan(&dead); err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, `SELECT operation, floor(extract(epoch FROM now() - min(created_at)))::bigint, max(attempts)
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
	details := map[string]any{"bonus_needs_review": n, "outbox_oldest_seconds": ages, "outbox_dead_total": dead, "outbox_max_attempts": tries,
		"outbox_pending_max_age_seconds": int64(maxAge.Seconds()), "outbox_failing_attempts": int64(failingAttempts)}
	switch {
	case n > 0:
		return details, diag.Safef("bonus_accrual_log needs_review: %d", n)
	case len(stale) > 0:
		return details, diag.Safef("outbox pending too old or failing: %s", strings.Join(stale, ","))
	}
	return details, nil
}

// Причины ручного разбора переноса истории старой БД (MergeReview).
const (
	ReviewAmbiguous      = "old_db_ambiguous" // по телефону несколько записей с историей, больше maxMatches или без ID
	ReviewClaimed        = "old_db_claimed"   // запись уже перенесена (или на разборе) у другой карты
	ReviewPhoneChanged   = "phone_changed"    // у карты сменился телефон: история могла стать чужой
	ReviewCardHeld       = "card_on_review"   // у карты уже есть разбор переноса: автоматически не переносим
	ReviewLegacyConflict = "legacy_conflict"  // запись перенесена до привязки к ID двум картам (закрепление при старте)
	ReviewLegacySource   = "legacy_no_source" // задача Python: запись старой БД по событию постановки не найти однозначно
)

// MergeReview ставит перенос истории старой БД на ручной разбор вместо начисления: строка журнала
// needs_review (/health красный). Ключ — карта и запись старой БД: повторные события строку не множат.
// Строка разбора — окончательное решение: пока она есть (в любом состоянии), автоматического переноса
// этой записи (любой карте) и этой карте (любой записи) нет; снять — только удалить строку (README).
func MergeReview(ctx context.Context, q interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, userID int64, oldID, why string, details map[string]any) error {
	if oldID == "" {
		oldID = "ambiguous"
	}
	p := map[string]any{"state": stateNeedsReview, "why": why, "old_id": oldID}
	for k, v := range details {
		p[k] = v
	}
	b, err := json.Marshal(p)
	if err != nil {
		return diag.Safef("merge review payload encode failed")
	}
	tag, err := q.Exec(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, error_text, created_at, updated_at)
		VALUES ($1, 'merge_old_db', $2, 'needs_review', $3, $4, now(), now())
		ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO NOTHING`,
		userID, fmt.Sprintf("merge_review:%d:%s", userID, oldID), string(b), why)
	if err == nil && tag.RowsAffected() > 0 {
		slog.Error("merge_needs_review", "user_id", userID, "old_id", oldID, "reason", why)
	}
	return err
}

type queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// LockOldRecord — блокировка записи старой БД до конца транзакции: постановка переноса (inbox) и резерв
// записи задачей Python (dispatcher) проверяют чужое занятие и занимают запись по очереди.
func LockOldRecord(ctx context.Context, tx pgx.Tx, oldID string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('merge_old:' || $1, 0))`, oldID)
	return err
}

// KeyMergeClaim — закрепление записи старой БД за картой, слитой до привязки к ID (Python, прежний Go).
func KeyMergeClaim(oldID string) string { return "merge_claim:old:" + oldID }

// MergeClaimedByOther — запись старой БД oldID занята другой картой: задачей слияния (освобождённая без денег —
// не в счёт), журналом, закреплением прежних слияний или строкой разбора, по которой оператор мог начислить
// вручную (кроме old_db_claimed: такая карта записи не получала, владелец — другая).
func MergeClaimedByOther(ctx context.Context, q queryer, userID int64, oldID string) (bool, error) {
	var other bool
	err := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM external_call_outbox WHERE dedupe_key = $2 AND user_id <> $1
			AND coalesce(payload->>'released', '') <> 'true')
		OR EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key IN ($3, $4, $5) AND user_id <> $1)
		OR EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key LIKE 'merge\_review:%' AND payload->>'old_id' = $6
			AND user_id <> $1 AND payload->>'why' <> 'old_db_claimed')`,
		userID, KeyMergeFinalizeOld(oldID), "merge:old:"+oldID, "merge_sums:old:"+oldID, KeyMergeClaim(oldID), oldID).Scan(&other)
	return other, err
}

// mergeReviewed — у карты есть строка разбора по записи oldID ("" — по любой записи).
func mergeReviewed(ctx context.Context, q queryer, userID int64, oldID string) (bool, error) {
	var held bool
	err := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key LIKE 'merge\_review:' || $1::bigint || ':%'
		AND ($2 = '' OR payload->>'old_id' = $2))`, userID, oldID).Scan(&held)
	return held, err
}

// MergeHeld — у карты есть разбор переноса: следующие события не ставят перенос автоматически (разбор липкий).
func MergeHeld(ctx context.Context, q queryer, userID int64) (bool, error) {
	return mergeReviewed(ctx, q, userID, "")
}
