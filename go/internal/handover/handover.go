// Package handover — передача фоновых задач между Python и Go (спека, раздел 5): этап 1 (takeover)
// и выгрузка записей на разбор при откате (export).
package handover

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
)

// Candidate — незавершённое начисление, которое Python мог отправить (этап 1, шаг 2).
type Candidate struct {
	Kind   string  // consent | merge
	UserID int64   //
	Amount *string // сумма merge; у consent nil
}

// ID — «kind:user_id», как в --not-sent.
func (c Candidate) ID() string { return fmt.Sprintf("%s:%d", c.Kind, c.UserID) }

// candidatesSQL — SELECT этапа 1 из спеки. consent в pending тоже кандидат: Go оставил её pending до отката,
// а Python смотрит только на bonus_done и мог отправить POST, не успев записать флаг.
const candidatesSQL = `SELECT 'consent' kind, user_id, NULL::numeric amount FROM bonus_accrual_log
	WHERE idempotency_key LIKE 'email_consent:%' -- строки Go merge: и merge_sums: тоже бывают в pending
	  AND coalesce((payload->>'bonus_done')::bool,false) = false AND coalesce(payload->>'state','pending') = 'pending'
	UNION ALL
	SELECT 'merge', user_id, (payload->>'old_bonus_value')::numeric FROM external_call_outbox
	WHERE operation='merge_finalize' AND status <> 'done'
	  AND coalesce((payload->>'bonus_done')::bool,false) = false
	  AND coalesce((payload->>'old_bonus_value')::numeric,0) > 0`

// Record — запись журнала на разборе или в sending: строка выгрузки отката.
type Record struct {
	Key       string          `json:"key"`
	Reason    string          `json:"reason"`
	UserID    int64           `json:"user_id"`
	State     string          `json:"state"`
	Amount    json.RawMessage `json:"amount,omitempty"`
	UpdatedAt time.Time       `json:"updated_at"`
}

// Report — итог takeover.
type Report struct {
	Candidates  []Candidate
	NeedsReview int // кандидатов на разбор
	Pending     int // кандидатов с доказательством «запроса не было»
	Reimported  int // записей из выгрузки отката снова на разборе
	Restored    int // из них восстановлено из выгрузки: строку удалил DELETE Python
	// Маркеры оплаченного (done) из выгрузки: строку удалил DELETE Python — восстановлена как done.
	MarkersRestored int
	// Оплачено Go до отката, а Python строку удалил, создал заново и снова начислил — на разбор.
	PythonRepaid int
}

// Takeover — этап 1, шаги 2–5, одной транзакцией. Все кандидаты становятся needs_review, кроме
// перечисленных в notSent («consent:12», «merge:15» — полное доказательство, что HTTP-запроса не было):
// они становятся pending. Записи выгрузки отката без решения владельца (resolution) снова на разборе.
// Без apply транзакция откатывается: Report — план.
func Takeover(ctx context.Context, pool *pgxpool.Pool, notSent map[string]bool, imported []Record, apply bool) (Report, error) {
	var r Report
	tx, err := pool.Begin(ctx)
	if err != nil {
		return r, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Python worker остановлен, Go ещё не запущен; блокировка — на случай ошибки в порядке шагов.
	// План только читает и блокировку не берёт: на этапе 0 Python ещё работает.
	if apply {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '5s'`); err != nil {
			return r, err
		}
		if _, err := tx.Exec(ctx, `LOCK TABLE bonus_accrual_log, external_call_outbox IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return r, err
		}
	}
	rows, err := tx.Query(ctx, candidatesSQL)
	if err != nil {
		return r, err
	}
	r.Candidates, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Candidate, error) {
		var c Candidate
		err := row.Scan(&c.Kind, &c.UserID, &c.Amount)
		return c, err
	})
	if err != nil {
		return r, err
	}
	known := map[string]bool{}
	for _, c := range r.Candidates {
		known[c.ID()] = true
	}
	for id := range notSent {
		if !known[id] {
			return r, diag.Safef("not-sent %s is not a candidate", id)
		}
	}
	for _, c := range r.Candidates {
		state := "needs_review"
		if notSent[c.ID()] {
			state = "pending"
		}
		changed, err := mark(ctx, tx, c, state)
		switch {
		case err != nil:
			return r, err
		case !changed: // строка уже done, на разборе или с решением владельца — план показывает правду
		case state == "pending":
			r.Pending++
		default:
			r.NeedsReview++
		}
	}
	for _, rec := range imported {
		if rec.State == "done" {
			if err := restoreMarker(ctx, tx, rec, &r); err != nil {
				return r, err
			}
			continue
		}
		// Python не знает state: строку мог переписать, а его DELETE — удалить (Go строки журнала хранит).
		// Удалённая строка восстанавливается из выгрузки. Решение владельца (resolution) не трогаем.
		var amount any
		if len(rec.Amount) > 0 && string(rec.Amount) != "null" {
			amount = string(rec.Amount)
		}
		var restored bool
		err := tx.QueryRow(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, error_text,
				created_at, updated_at)
			VALUES ($2, $3, $1, 'needs_review', jsonb_strip_nulls(jsonb_build_object('state', 'needs_review', 'bonus_done', true,
				'amount', $4::jsonb)), 'rollback export: unresolved', now(), now())
			ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO UPDATE SET status = 'needs_review', updated_at = now(),
				error_text = EXCLUDED.error_text,
				payload = coalesce(bonus_accrual_log.payload, '{}') || '{"state":"needs_review","bonus_done":true}'
			WHERE bonus_accrual_log.payload->>'resolution' IS NULL
			RETURNING xmax = 0`, rec.Key, rec.UserID, rec.Reason, amount).Scan(&restored)
		if errors.Is(err, pgx.ErrNoRows) {
			continue // решение владельца
		}
		if err != nil {
			return r, err
		}
		if restored {
			r.Restored++
		}
		// Флаг задачи merge здесь не нужен: открытая задача с bonus_done=false — уже кандидат выше.
		r.Reimported++
	}
	if !apply {
		return r, nil
	}
	return r, tx.Commit(ctx)
}

// mark — этап 1, шаг 4. consent: state в строке журнала (needs_review — и bonus_done=true).
// merge: строка merge:{user_id} с тем же состоянием (needs_review — и bonus_done=true в задаче).
// changed — строка журнала записана.
func mark(ctx context.Context, tx pgx.Tx, c Candidate, state string) (bool, error) {
	done := state == "needs_review"
	if c.Kind == "consent" {
		tag, err := tx.Exec(ctx, `UPDATE bonus_accrual_log SET status = $2::text, updated_at = now(),
			error_text = CASE WHEN $3 THEN 'takeover: python may have sent' END,
			payload = coalesce(payload, '{}') || jsonb_build_object('state', $2::text, 'bonus_done', $3::bool)
			WHERE user_id = $1 AND idempotency_key LIKE 'email_consent:%' AND coalesce(payload->>'state', 'pending') = 'pending'
				AND coalesce((payload->>'bonus_done')::bool, false) = false`,
			c.UserID, state, done)
		return tag.RowsAffected() > 0, err
	}
	// Строка merge:{user_id} могла остаться от прошлого периода Go (pending): Python после неё мог
	// отправить POST, поэтому она переписывается. done и решение владельца не трогаются.
	payload := map[string]any{"state": state, "bonus_done": done, "key1_done": false}
	if c.Amount != nil {
		payload["amount"] = json.Number(*c.Amount)
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return false, diag.Safef("takeover payload encode failed")
	}
	tag, err := tx.Exec(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, error_text,
			created_at, updated_at)
		VALUES ($1, 'merge_old_db', 'merge:' || $1::bigint, $2, $3, CASE WHEN $4 THEN 'takeover: python may have sent' END, now(), now())
		ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO UPDATE
			SET status = EXCLUDED.status, payload = bonus_accrual_log.payload || EXCLUDED.payload,
				error_text = EXCLUDED.error_text, updated_at = now()
			WHERE bonus_accrual_log.payload->>'state' IS DISTINCT FROM 'done'
				AND bonus_accrual_log.payload->>'resolution' IS NULL
				-- sending и needs_review Go в pending не понижаются: его POST мог уйти
				AND NOT (EXCLUDED.payload->>'state' = 'pending'
					AND bonus_accrual_log.payload->>'state' IN ('sending', 'needs_review'))`, c.UserID, state, string(b), done)
	if err != nil || !done {
		return tag.RowsAffected() > 0, err
	}
	_, err = tx.Exec(ctx, `UPDATE external_call_outbox SET payload = payload || '{"bonus_done":true}', updated_at = now()
		WHERE operation = 'merge_finalize' AND status <> 'done' AND user_id = $1`, c.UserID)
	return tag.RowsAffected() > 0, err
}

// restoreMarker — денежный маркер done из выгрузки (Н1: «операция + user_id» оплачена). Нет строки (DELETE
// Python) — восстанавливается done. Строка pending (Python создал заново, флаг не ставил; или --not-sent) —
// done: Go уже начислил. Строка Python без state с bonus_done=true — Python начислил второй раз: на разбор.
// sending, needs_review, done Go и решение владельца не трогаются.
func restoreMarker(ctx context.Context, tx pgx.Tx, rec Record, r *Report) error {
	var amount any
	if len(rec.Amount) > 0 && string(rec.Amount) != "null" {
		amount = string(rec.Amount)
	}
	var inserted bool
	var state string
	err := tx.QueryRow(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, error_text,
			processed_at, created_at, updated_at)
		VALUES ($2, $3, $1, 'done', jsonb_strip_nulls(jsonb_build_object('state', 'done', 'bonus_done', true, 'amount', $4::jsonb)),
			'rollback export: paid marker restored', now(), now(), now())
		ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO UPDATE SET updated_at = now(),
			status = CASE WHEN bonus_accrual_log.payload->>'state' IS NULL THEN 'needs_review' ELSE 'done' END,
			error_text = CASE WHEN bonus_accrual_log.payload->>'state' IS NULL
				THEN 'rollback export: paid by go, recreated and paid again by python' ELSE 'rollback export: paid by go' END,
			payload = coalesce(bonus_accrual_log.payload, '{}') || jsonb_build_object('bonus_done', true,
				'state', CASE WHEN bonus_accrual_log.payload->>'state' IS NULL THEN 'needs_review' ELSE 'done' END)
		WHERE bonus_accrual_log.payload->>'resolution' IS NULL AND (bonus_accrual_log.payload->>'state' = 'pending'
			OR bonus_accrual_log.payload->>'state' IS NULL AND coalesce((bonus_accrual_log.payload->>'bonus_done')::bool, false))
		RETURNING xmax = 0, payload->>'state'`, rec.Key, rec.UserID, rec.Reason, amount).Scan(&inserted, &state)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil
	case err != nil:
		return err
	case inserted:
		r.MarkersRestored++
	case state == "needs_review":
		r.PythonRepaid++
	}
	return nil
}

// exportFormat — первая строка выгрузки; последняя — {"records": N}. Без них файл неполный.
const exportFormat = "teyca-sync-rollback-export/2"

type exportHeader struct {
	Format string `json:"format"`
}

type exportFooter struct {
	Records *int `json:"records"`
}

// Export — откат, шаг 2: записи sending и needs_review и денежные маркеры done (оплаченное Go или Python —
// Python DELETE их удалит, а вернуть их нужно при возврате) строками JSON в w, с заголовком формата и
// итоговой строкой. Возвращает число записей на разборе (sending, needs_review) — сверить с SELECT count(*).
func Export(ctx context.Context, pool *pgxpool.Pool, w io.Writer) (int, error) {
	rows, err := pool.Query(ctx, `SELECT idempotency_key, reason, user_id, coalesce(payload->>'state', 'done'),
			payload->'amount', updated_at
		FROM bonus_accrual_log WHERE payload->>'state' IN ('sending', 'needs_review', 'done')
			OR payload->>'state' IS NULL AND coalesce((payload->>'bonus_done')::bool, false) ORDER BY id`)
	if err != nil {
		return 0, err
	}
	enc := json.NewEncoder(w)
	if err := enc.Encode(exportHeader{exportFormat}); err != nil {
		rows.Close()
		return 0, err
	}
	n, review := 0, 0
	var rec Record
	var amount []byte
	_, err = pgx.ForEachRow(rows, []any{&rec.Key, &rec.Reason, &rec.UserID, &rec.State, &amount, &rec.UpdatedAt}, func() error {
		rec.Amount = amount
		n++
		if rec.State != "done" {
			review++
		}
		return enc.Encode(rec)
	})
	if err != nil {
		return 0, err
	}
	return review, enc.Encode(exportFooter{&n})
}

// ReadExport читает выгрузку Export: заголовок формата, записи, итоговая строка с их числом.
func ReadExport(r io.Reader) ([]Record, error) {
	var lines [][]byte
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		if len(sc.Bytes()) > 0 {
			lines = append(lines, append([]byte(nil), sc.Bytes()...))
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	var h exportHeader
	if len(lines) < 2 || json.Unmarshal(lines[0], &h) != nil || h.Format != exportFormat {
		return nil, diag.Safef("export: unknown format or empty file (want %s)", exportFormat)
	}
	var f exportFooter
	if json.Unmarshal(lines[len(lines)-1], &f) != nil || f.Records == nil || *f.Records != len(lines)-2 {
		return nil, diag.Safef("export: incomplete file (no final line or wrong record count)")
	}
	out := make([]Record, 0, len(lines)-2)
	for i, l := range lines[1 : len(lines)-1] {
		var rec Record
		if err := json.Unmarshal(l, &rec); err != nil || rec.Key == "" {
			return nil, diag.Safef("export line %d: not a record", i+2)
		}
		out = append(out, rec)
	}
	return out, nil
}
