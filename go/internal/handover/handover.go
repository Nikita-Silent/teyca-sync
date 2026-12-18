// Package handover — разовый приём фоновых задач у Python (спека, раздел 5, этап 1). Отката на Python нет:
// takeover выполняется один раз, миграцией 0002 (Apply), перед первым запуском Go.
package handover

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"
	"time"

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

// candidatesSQL — SELECT этапа 1 из спеки: незавершённые начисления, которые Python мог отправить, не успев
// записать bonus_done. consent со state pending (из --not-sent прошлого плана или ручной правки) — тоже.
const candidatesSQL = `SELECT 'consent' kind, user_id, NULL::numeric amount FROM bonus_accrual_log
	WHERE idempotency_key LIKE 'email_consent:%' -- строки Go merge: и merge_sums: тоже бывают в pending
	  AND coalesce((payload->>'bonus_done')::bool,false) = false AND coalesce(payload->>'state','pending') = 'pending'
	UNION ALL
	SELECT 'merge', user_id, (payload->>'old_bonus_value')::numeric FROM external_call_outbox
	WHERE operation='merge_finalize' AND status <> 'done'
	  AND coalesce((payload->>'bonus_done')::bool,false) = false
	  AND coalesce((payload->>'old_bonus_value')::numeric,0) > 0`

// Report — итог takeover.
type Report struct {
	Candidates  []Candidate
	NeedsReview int // кандидатов на разбор
	Pending     int // кандидатов с доказательством «запроса не было»
}

// ParseNotSent — «consent:12, merge:15» (флаг --not-sent плана и TAKEOVER_NOT_SENT).
func ParseNotSent(s string) map[string]bool {
	m := map[string]bool{}
	for _, id := range strings.Split(s, ",") {
		if id = strings.TrimSpace(id); id != "" {
			m[id] = true
		}
	}
	return m
}

// Takeover — этап 1, шаги 2–4, в транзакции tx (фиксирует или откатывает вызывающий). Все кандидаты
// становятся needs_review, кроме перечисленных в notSent («consent:12», «merge:15» — полное доказательство,
// что HTTP-запроса не было): они становятся pending. Если у пользователя кандидаты обоих видов, «не ушло»
// не принимается: Python мог отправить оба в одном POST, а по сумме их не различить — оба на разбор.
func Takeover(ctx context.Context, tx *sql.Tx, notSent map[string]bool) (Report, error) {
	var r Report
	rows, err := tx.QueryContext(ctx, candidatesSQL)
	if err != nil {
		return r, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var c Candidate
		if err := rows.Scan(&c.Kind, &c.UserID, &c.Amount); err != nil {
			return r, err
		}
		r.Candidates = append(r.Candidates, c)
	}
	if err := rows.Err(); err != nil {
		return r, err
	}
	known, users := map[string]bool{}, map[int64]int{}
	for _, c := range r.Candidates {
		known[c.ID()] = true
		users[c.UserID]++
	}
	for _, c := range r.Candidates {
		if notSent[c.ID()] && users[c.UserID] > 1 {
			return r, diag.Safef("not-sent %s: user also has a candidate of the other kind (one POST may carry both)", c.ID())
		}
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
		case !changed: // строка уже done, на разборе или с решением владельца — отчёт показывает правду
		case state == "pending":
			r.Pending++
		default:
			r.NeedsReview++
		}
	}
	return r, nil
}

// Пульс Python worker: файлы задач в HEARTBEAT_DIR (volume heartbeat-data), которые Python переписывает
// каждые несколько секунд. app.json — пульс Python app: он принимает webhook до замены на Go и фоновых задач
// не ведёт. Каталог Python создаёт с правами 0700, поэтому migrate запускается от root. var — для теста.
var (
	pythonFresh = 90 * time.Second // пульс моложе — Python worker жив
	pythonWait  = 3 * time.Minute  // сколько ждать его остановки
	pythonPoll  = 5 * time.Second
)

// workerHeartbeatAge — возраст самого свежего файла задач Python worker; ok=false — файлов нет.
func workerHeartbeatAge(dir string) (time.Duration, bool, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, diag.Stage("takeover: read heartbeat dir", err)
	}
	var newest time.Time
	for _, e := range entries {
		if strings.Contains(e.Name(), "app.json") {
			continue
		}
		info, err := e.Info()
		if errors.Is(err, fs.ErrNotExist) { // временный файл уже переименован
			continue
		}
		if err != nil {
			return 0, false, diag.Stage("takeover: stat heartbeat", err)
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
	}
	if newest.IsZero() {
		return 0, false, nil
	}
	return time.Since(newest), true, nil
}

// waitPythonStopped ждёт, пока пульс Python worker не устареет. Нет каталога или файлов задач — Python здесь
// не работал.
func waitPythonStopped(ctx context.Context, dir string) error {
	deadline := time.Now().Add(pythonWait)
	for {
		age, found, err := workerHeartbeatAge(dir)
		if err != nil || !found || age >= pythonFresh {
			return err
		}
		if time.Now().After(deadline) {
			return diag.Safef("takeover: python worker is still running (heartbeat %ds old): stop it — docker compose up -d --remove-orphans", int(age.Seconds()))
		}
		slog.Warn("takeover_waiting_python_stop", "heartbeat_age_seconds", int(age.Seconds()))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pythonPoll):
		}
	}
}

// Apply — миграция 0002: takeover один раз и под блокировкой. Python worker к этому моменту должен быть
// остановлен (ждём устаревания пульса), а Go ещё не запущен: serve требует применённой 0002. Блокировка
// журнала и outbox ждёт открытых транзакций не дольше 5 с (55P03 — кто-то ещё пишет). Список «не ушло» —
// TAKEOVER_NOT_SENT; ошибка в нём (не кандидат) откатывает миграцию целиком.
func Apply(ctx context.Context, tx *sql.Tx) error {
	dir := os.Getenv("HEARTBEAT_DIR")
	if dir == "" {
		dir = "/var/run/teyca-sync"
	}
	if err := waitPythonStopped(ctx, dir); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout = '5s'`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `LOCK TABLE bonus_accrual_log, external_call_outbox IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		return err
	}
	notSent := ParseNotSent(os.Getenv("TAKEOVER_NOT_SENT"))
	r, err := Takeover(ctx, tx, notSent)
	if err != nil {
		return err
	}
	Log(r, notSent, true)
	return nil
}

// Log пишет кандидатов и итог: план (apply=false) и миграцию — одинаково.
func Log(r Report, notSent map[string]bool, apply bool) {
	for _, c := range r.Candidates {
		amount := ""
		if c.Amount != nil {
			amount = *c.Amount
		}
		slog.Info("takeover_candidate", "kind", c.Kind, "user_id", c.UserID, "amount", amount, "not_sent", notSent[c.ID()])
	}
	slog.Info("takeover_plan", "apply", apply, "candidates", len(r.Candidates), "needs_review", r.NeedsReview, "pending", r.Pending)
}

// mark — этап 1, шаг 4. consent: state в строке журнала (needs_review — и bonus_done=true).
// merge: строка merge:{user_id} с тем же состоянием (needs_review — и bonus_done=true в задаче).
// changed — строка журнала записана.
func mark(ctx context.Context, tx *sql.Tx, c Candidate, state string) (bool, error) {
	done := state == "needs_review"
	if c.Kind == "consent" {
		res, err := tx.ExecContext(ctx, `UPDATE bonus_accrual_log SET status = $2::text, updated_at = now(),
			error_text = CASE WHEN $3 THEN 'takeover: python may have sent' END,
			payload = coalesce(payload, '{}') || jsonb_build_object('state', $2::text, 'bonus_done', $3::bool)
			WHERE user_id = $1 AND idempotency_key LIKE 'email_consent:%' AND coalesce(payload->>'state', 'pending') = 'pending'
				AND coalesce((payload->>'bonus_done')::bool, false) = false`,
			c.UserID, state, done)
		return changed(res, err)
	}
	// Строка merge:{user_id} уже есть (ручная правка до переключения): pending переписывается — Python мог
	// отправить POST; done, sending, needs_review и решение владельца не трогаются.
	payload := map[string]any{"state": state, "bonus_done": done, "key1_done": false}
	if c.Amount != nil {
		payload["amount"] = json.Number(*c.Amount)
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return false, diag.Safef("takeover payload encode failed")
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, error_text,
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
		return changed(res, err)
	}
	_, err = tx.ExecContext(ctx, `UPDATE external_call_outbox SET payload = payload || '{"bonus_done":true}', updated_at = now()
		WHERE operation = 'merge_finalize' AND status <> 'done' AND user_id = $1`, c.UserID)
	if err != nil {
		return false, err
	}
	return changed(res, nil)
}

func changed(res sql.Result, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}
