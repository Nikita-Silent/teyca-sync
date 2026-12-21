package handover_test

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/Nikita-Silent/teyca-sync/go/internal/db"
	"github.com/Nikita-Silent/teyca-sync/go/internal/handover"
	"github.com/Nikita-Silent/teyca-sync/go/internal/inbox"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
	"github.com/Nikita-Silent/teyca-sync/go/internal/outbox"
	"github.com/Nikita-Silent/teyca-sync/go/internal/teyca"
)

type env struct {
	t    *testing.T
	pool *pgxpool.Pool
	conn *sql.DB
}

// takeover — handover.Takeover в своей транзакции: apply фиксирует её, план идёт в транзакции только для чтения.
func (e *env) takeover(notSent map[string]bool, apply bool) (handover.Report, error) {
	tx, err := e.conn.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: !apply}) // план — только чтение
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	r, err := handover.Takeover(context.Background(), tx, notSent, apply)
	if err == nil && apply {
		err = tx.Commit()
	}
	return r, err
}

func newEnv(t *testing.T) *env {
	t.Helper()
	pool, _ := tempDB(t)
	conn := stdlib.OpenDBFromPool(pool)
	t.Cleanup(func() { _ = conn.Close() })
	if err := db.Migrate(context.Background(), conn); err != nil {
		t.Fatal(err)
	}
	return &env{t: t, pool: pool, conn: conn}
}

// tempDB — пустая база на сервере TEST_DATABASE_URL, удаляется после теста.
func tempDB(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	admin := os.Getenv("TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	ap, err := pgxpool.New(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ap.Close)
	name := fmt.Sprintf("h_%d", time.Now().UnixNano())
	if _, err := ap.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(admin)
	u.Path = "/" + name
	pool, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = ap.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
	})
	return pool, u.String()
}

func (e *env) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), q, args...); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) val(q string) string {
	e.t.Helper()
	var v *string
	if err := e.pool.QueryRow(context.Background(), q).Scan(&v); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
	if v == nil {
		return "<nil>"
	}
	return *v
}

func (e *env) user(id int64) {
	e.exec(`INSERT INTO users (user_id, created_at, updated_at, version) VALUES ($1, now(), now(), 1)`, id)
}

// pyConsent — строка журнала Python (без state).
func (e *env) pyConsent(id int64, payload string) {
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES ($1, 'email_consent', 'email_consent:' || $1::bigint, 'processing', $2, now(), now())`, id, payload)
}

// mergeTask — задача merge_finalize Python.
func (e *env) mergeTask(id int64, status string, bonus any) {
	e.exec(`INSERT INTO external_call_outbox (operation, dedupe_key, user_id, payload, status, attempts, created_at, updated_at)
		VALUES ('merge_finalize', 'merge-finalize:' || $1::bigint, $1, jsonb_build_object('bonus_done', false, 'key2_done', false,
			'merge_logged', false, 'old_bonus_value', $3::numeric, 'merge_key2_value', 'merge 01.12.2026 10:00',
			'source_event_type', 'UPDATE'), $2, 0, now(), now())`, id, status, bonus)
}

func (e *env) journal() string {
	return e.val(`SELECT string_agg(idempotency_key || ':' || status || ':' || coalesce(payload->>'state', '-') || ':' ||
		coalesce(payload->>'bonus_done', '-'), ',' ORDER BY idempotency_key) FROM bonus_accrual_log`)
}

func (e *env) taskFlags() string {
	return e.val(`SELECT string_agg(user_id || ':' || (payload->>'bonus_done'), ',' ORDER BY user_id) FROM external_call_outbox`)
}

// Кандидаты — ровно SELECT спеки; план без --apply ничего не пишет; с --apply consent и merge на
// разбор с bonus_done=true (у merge — в задаче), а «не ушло» — pending без флага.
func TestTakeoverMarksCandidates(t *testing.T) {
	e := newEnv(t)
	for i := int64(1); i <= 8; i++ {
		e.user(i)
	}
	e.pyConsent(1, `{"bonus_done": false}`)                     // кандидат
	e.pyConsent(2, `{"bonus_done": true, "key1_done": true}`)   // Python начислил
	e.pyConsent(3, `{"state": "pending", "bonus_done": false}`) // кандидат: pending из прошлого плана, Python мог отправить POST
	e.pyConsent(4, `{"bonus_done": false}`)                     // кандидат, доказано «не ушло»
	e.mergeTask(5, "failed", 150)                               // кандидат
	e.mergeTask(6, "done", 150)
	e.mergeTask(7, "pending", 0)
	e.mergeTask(8, "pending", 30.5) // кандидат, доказано «не ушло»
	before := e.journal() + "|" + e.taskFlags()
	notSent := map[string]bool{"consent:4": true, "merge:8": true}
	r, err := e.takeover(notSent, false)
	if err != nil || len(r.Candidates) != 5 || r.NeedsReview != 3 || r.Pending != 2 {
		t.Fatalf("plan = %+v, %v", r, err)
	}
	if got := e.journal() + "|" + e.taskFlags(); got != before {
		t.Fatalf("plan wrote: %s", got)
	}
	if _, err := e.takeover(map[string]bool{"merge:6": true}, true); err == nil ||
		!strings.Contains(err.Error(), "not a candidate") {
		t.Fatalf("unknown not-sent: %v", err)
	}
	if _, err := e.takeover(notSent, true); err != nil {
		t.Fatal(err)
	}
	if got := e.journal(); got != "email_consent:1:needs_review:needs_review:true,email_consent:2:processing:-:true,"+
		"email_consent:3:needs_review:needs_review:true,email_consent:4:pending:pending:false,"+
		"merge:5:needs_review:needs_review:true,merge:8:pending:pending:false" {
		t.Fatalf("journal = %s", got)
	}
	if got := e.taskFlags(); got != "5:true,6:false,7:false,8:false" {
		t.Fatalf("tasks = %s", got)
	}
	if got := e.val(`SELECT payload->>'amount' FROM bonus_accrual_log WHERE idempotency_key = 'merge:5'`); got != "150" {
		t.Fatalf("amount = %s", got)
	}
	// Повтор без --not-sent: отпущенные в pending снова кандидаты и уходят на разбор (без доказательства — не POST).
	if r, err := e.takeover(nil, true); err != nil || len(r.Candidates) != 2 || r.NeedsReview != 2 {
		t.Fatalf("again = %+v, %v", r, err)
	}
	if got := e.val(`SELECT string_agg(payload->>'state', ',' ORDER BY idempotency_key) FROM bonus_accrual_log
		WHERE idempotency_key IN ('email_consent:4', 'merge:8')`); got != "needs_review,needs_review" {
		t.Fatalf("after a takeover without proof = %s", got)
	}
}

// Строка merge:{user_id} уже есть: pending переписывается на разбор (Python мог отправить POST после неё), а sending и needs_review в pending не понижаются; done и решение владельца не трогаются.
func TestTakeoverExistingMergeRows(t *testing.T) {
	e := newEnv(t)
	for i, state := range []string{"pending", "sending", "done", "needs_review"} {
		id := int64(i + 1)
		e.user(id)
		e.mergeTask(id, "failed", 100)
		extra := ""
		if state == "needs_review" {
			extra = `, "resolution": "owner_decision"`
		}
		e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
			VALUES ($1, 'merge_old_db', 'merge:' || $1::bigint, $2::text, ('{"state": "' || $2::text || '", "bonus_done": ' ||
				($2::text <> 'pending')::text || $3::text || '}')::jsonb, now(), now())`, id, state, extra)
	}
	// План показывает записанное: merge:2 в sending не стал pending, merge:3 и merge:4 не тронуты.
	if r, err := e.takeover(map[string]bool{"merge:2": true}, true); err != nil ||
		r.Pending != 0 || r.NeedsReview != 1 {
		t.Fatalf("report = %+v, %v", r, err)
	}
	if got := e.journal(); got != "merge:1:needs_review:needs_review:true,merge:2:sending:sending:true,"+
		"merge:3:done:done:true,merge:4:needs_review:needs_review:true" {
		t.Fatalf("journal = %s", got)
	}
}

// У пользователя кандидаты обоих видов: «не ушло» не принимается (Python мог отправить оба одним POST,
// по сумме их не различить) и ничего не пишется.
func TestTakeoverNotSentBothKindsRejected(t *testing.T) {
	e := newEnv(t)
	e.user(1)
	e.pyConsent(1, `{"bonus_done": false}`)
	e.mergeTask(1, "failed", 100)
	before := e.journal()
	for _, id := range []string{"consent:1", "merge:1"} {
		if _, err := e.takeover(map[string]bool{id: true}, true); err == nil || !strings.Contains(err.Error(), "other kind") {
			t.Fatalf("%s: %v", id, err)
		}
	}
	if got := e.journal(); got != before {
		t.Fatalf("rejected takeover wrote: %s", got)
	}
}

// Главное свойство этапа 1: после takeover Go не отправляет POST по кандидату на разборе,
// а по доказанному «не ушло» отправляет ровно один.
func TestDispatcherAfterTakeover(t *testing.T) {
	e := newEnv(t)
	e.user(1)
	e.user(2)
	e.mergeTask(1, "failed", 150)
	e.mergeTask(2, "failed", 70)
	if _, err := e.takeover(map[string]bool{"merge:2": true}, true); err != nil {
		t.Fatal(err)
	}
	e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL, status = 'pending', source_event_id = 'ev' || user_id;
		UPDATE users SET phone = '8900700000' || user_id;
		INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at)
		SELECT 'ev' || user_id, 'UPDATE', jsonb_build_object('type', 'UPDATE', 'pass', jsonb_build_object('user_id', user_id, 'phone', phone)),
			'done', 1, now(), now() FROM users`)
	// Источник задачи Python — запись старой БД по телефону события постановки (бонус-only: сумм нет).
	oldPool, oldURL := tempDB(t)
	if _, err := oldPool.Exec(context.Background(), `CREATE TABLE users (user_id bigint, phone text, balance bigint);
		INSERT INTO users VALUES (701, '89007000001', 15000), (702, '89007000002', 7000)`); err != nil {
		t.Fatal(err)
	}
	old := oldb.New(oldURL)
	defer old.Close()
	var posts [3]atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Method == http.MethodPost {
			for id := 1; id <= 2; id++ {
				if strings.Contains(r.URL.Path, fmt.Sprintf("/passes/%d/", id)) {
					posts[id].Add(1)
				}
			}
		}
		_, _ = io.WriteString(w, `{}`)
	}))
	defer srv.Close()
	d := &outbox.Dispatcher{Pool: e.pool,
		Teyca:  &teyca.Client{BaseURL: srv.URL, Token: "t", HTTP: &http.Client{Timeout: 5 * time.Second}},
		Budget: &teyca.Budget{Pool: e.pool, Limits: teyca.Limits{100, 100, 100, 100}}, OldDB: old,
		EventPhone: func(ctx context.Context, id string, uid int64) (string, error) {
			return inbox.EventPhone(ctx, e.pool, id, uid)
		}}
	for i := 0; i < 20; i++ { // до пустой очереди
		worked, err := d.RunOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !worked {
			break
		}
	}
	if got := e.val(`SELECT string_agg(status, ',' ORDER BY user_id) FROM external_call_outbox`); got != "done,done" {
		t.Fatalf("tasks = %s", got)
	}
	if posts[1].Load() != 0 || posts[2].Load() != 1 {
		t.Fatalf("POST: user 1 = %d, user 2 = %d", posts[1].Load(), posts[2].Load())
	}
	// Запись каждой задачи зарезервирована за картой до денежного шага.
	if got := e.journal(); got != "merge:1:needs_review:needs_review:true,merge:2:done:done:false,"+
		"merge_claim:old:701:done:done:-,merge_claim:old:702:done:done:-" {
		t.Fatalf("journal = %s", got)
	}
}

// Apply (миграция 0002): при свежих записях Python worker в базе отказывает, ничего не записав; дожидается
// тишины; после Apply Python не может взять задачу, Go — может. Берёт блокировку журнала и outbox и ждёт
// её не дольше lock_timeout; план (Takeover без Apply) блокировки не ждёт. TAKEOVER_NOT_SENT — из окружения.
func TestApplyLockTimeoutAndEnv(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	defer handover.SetPythonWait(time.Minute, 100*time.Millisecond, 10*time.Millisecond)()
	apply := func() error {
		tx, err := e.conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := handover.Apply(ctx, tx); err != nil {
			_ = tx.Rollback()
			return err
		}
		return tx.Commit()
	}
	e.user(9)
	e.pyConsent(9, `{"bonus_done": false}`)
	e.exec(`UPDATE bonus_accrual_log SET updated_at = now() - interval '1 hour'`)
	// свежий захват Python в inbox (его формат locked_by), сам журнал давно не менялся
	e.exec(`INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, locked_at, locked_by,
		created_at, updated_at) VALUES ('ev1', 'UPDATE', '{}', 'processing', 1, now(), 'webhook-inbox:abc', now(), now())`)
	if err := apply(); err == nil || !strings.Contains(err.Error(), "python worker is still running") {
		t.Fatalf("apply with live python = %v", err)
	}
	if got := e.journal(); got != "email_consent:9:processing:-:false" {
		t.Fatalf("journal after refusal = %s", got)
	}
	// Python остановился, пока migrate ждал: захват устарел.
	handover.SetPythonWait(time.Minute, 5*time.Second, 10*time.Millisecond)
	time.AfterFunc(200*time.Millisecond, func() {
		_, _ = e.pool.Exec(ctx, `UPDATE webhook_inbox SET locked_at = now() - interval '1 hour', updated_at = now() - interval '1 hour'`)
	})
	if err := apply(); err != nil {
		t.Fatalf("apply after python stopped: %v", err)
	}
	if got := e.journal(); got != "email_consent:9:needs_review:needs_review:true" {
		t.Fatalf("journal = %s", got)
	}
	// Барьер: захват в формате Python отклоняется в обеих очередях, Go-токен и снятие захвата — нет.
	e.exec(`INSERT INTO external_call_outbox (operation, dedupe_key, user_id, payload, status, attempts, created_at, updated_at)
		VALUES ('listmonk_upsert', 'k', 9, '{}', 'pending', 0, now(), now())`)
	for _, table := range []string{"webhook_inbox", "external_call_outbox"} {
		_, err := e.pool.Exec(ctx, `UPDATE `+table+` SET status = 'processing', locked_by = 'worker:def', locked_at = now()`)
		if err == nil || !strings.Contains(err.Error(), "python worker retired") {
			t.Fatalf("%s: python claim after takeover = %v", table, err)
		}
		e.exec(`UPDATE ` + table + ` SET status = 'pending', locked_by = NULL`)
		e.exec(`UPDATE ` + table + ` SET status = 'processing', locked_by = 'GOTOKEN', locked_at = now()`)
	}
	handover.SetPythonWait(0, 100*time.Millisecond, 10*time.Millisecond)
	e.exec(`DELETE FROM bonus_accrual_log`)
	tx, err := e.pool.Begin(ctx) // открытая транзакция Python с записью в журнал
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `LOCK TABLE bonus_accrual_log IN ROW EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	ptx, err := e.conn.BeginTx(pctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handover.Takeover(pctx, ptx, nil, false); err != nil {
		t.Fatalf("plan waited for the lock: %v", err)
	}
	_ = ptx.Rollback()
	atx, err := e.conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = handover.Apply(ctx, atx)
	took := time.Since(start)
	_ = atx.Rollback()
	_ = tx.Rollback(ctx)
	if err == nil || !strings.Contains(err.Error(), "55P03") || took > 8*time.Second {
		t.Fatalf("apply = %v after %s", err, took)
	}

	e.user(1)
	e.user(2)
	e.pyConsent(1, `{"bonus_done": false}`)
	e.pyConsent(2, `{"bonus_done": false}`)
	t.Setenv("TAKEOVER_NOT_SENT", "consent:2")
	atx, err = e.conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := handover.Apply(ctx, atx); err != nil {
		t.Fatal(err)
	}
	if err := atx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := e.journal(); got != "email_consent:1:needs_review:needs_review:true,email_consent:2:pending:pending:false" {
		t.Fatalf("journal = %s", got)
	}
}
