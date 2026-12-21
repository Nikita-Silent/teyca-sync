package inbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/Nikita-Silent/teyca-sync/go/internal/db"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
	"github.com/Nikita-Silent/teyca-sync/go/internal/outbox"
	"github.com/Nikita-Silent/teyca-sync/go/internal/teyca"
)

// freshPool создаёт пустую базу на сервере TEST_DATABASE_URL; migrate — накатить схему.
func freshPool(t *testing.T, migrate bool) (*pgxpool.Pool, string) {
	t.Helper()
	admin := os.Getenv("TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	adminPool, err := pgxpool.New(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(adminPool.Close)
	name := fmt.Sprintf("t_%d", time.Now().UnixNano())
	if _, err := adminPool.Exec(ctx, "CREATE DATABASE "+name); err != nil {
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
		_, _ = adminPool.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
	})
	if migrate {
		if err := db.Migrate(ctx, stdlib.OpenDBFromPool(pool)); err != nil {
			t.Fatal(err)
		}
	}
	return pool, u.String()
}

type env struct {
	t    *testing.T
	pool *pgxpool.Pool
	w    *Worker
}

func newEnv(t *testing.T, oldURL string) *env {
	pool, _ := freshPool(t, true)
	mx := &MXChecker{cache: map[string]mxEntry{}, lookup: func(context.Context, string) ([]*net.MX, error) {
		return []*net.MX{{Host: "mx.test."}}, nil
	}}
	h := &Handler{Pool: pool, OldDB: oldb.New(oldURL), MX: mx, ListIDs: []int64{3}}
	t.Cleanup(h.OldDB.Close)
	return &env{t: t, pool: pool, w: &Worker{H: h}}
}

// push кладёт событие в inbox: received — время приёма, created — порядок захвата.
func (e *env) push(typ string, pass map[string]any, received time.Time, created time.Time) int64 {
	e.t.Helper()
	body, _ := json.Marshal(map[string]any{"type": typ, "pass": pass, "trace_id": "tr", "source_event_id": fmt.Sprint(time.Now().UnixNano()),
		"received_at": received.UTC().Format("2006-01-02T15:04:05.000000-07:00")})
	var id int64
	if err := e.pool.QueryRow(context.Background(), `INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at)
		VALUES (md5(random()::text), $1, $2, 'pending', 0, $3, now()) RETURNING id`, typ, string(body), created).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	return id
}

func (e *env) run() {
	e.t.Helper()
	worked, err := e.w.RunOnce(context.Background())
	if err != nil || !worked {
		e.t.Fatalf("RunOnce = %v, %v", worked, err)
	}
}

func (e *env) val(q string, args ...any) any {
	e.t.Helper()
	var v any
	if err := e.pool.QueryRow(context.Background(), q, args...).Scan(&v); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
	return v
}

func (e *env) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), q, args...); err != nil {
		e.t.Fatal(err)
	}
}

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func TestCreateWritesUserAndListmonkTask(t *testing.T) {
	e := newEnv(t, "")
	id := e.push("CREATE", map[string]any{"user_id": 1, "email": " A@Ok.Test ", "phone": 79001234567, "tags": []any{1, nil}}, t0, t0)
	e.run()
	if got := e.val(`SELECT status FROM webhook_inbox WHERE id = $1`, id); got != "done" {
		t.Fatalf("inbox status = %v", got)
	}
	if got := e.val(`SELECT email || '|' || phone || '|' || tags::text || '|' || last_event_id FROM users WHERE user_id = 1`); got != fmt.Sprintf("a@ok.test|79001234567|[1]|%d", id) {
		t.Fatalf("users = %v", got)
	}
	got := e.val(`SELECT payload::text || queue_name FROM external_call_outbox WHERE dedupe_key = 'listmonk-sync:1' AND status = 'pending'`).(string)
	for _, want := range []string{`"list_ids": [3]`, `"email": " A@Ok.Test "`, `"user_id": 1`, `"subscriber_id": null`, `"event_type": "CREATE"`, "queue-create"} {
		if !strings.Contains(got, want) {
			t.Fatalf("outbox %s lacks %s", got, want)
		}
	}
}

func TestInvalidEmailBlocksAndClosesPendingUpsert(t *testing.T) {
	e := newEnv(t, "")
	e.push("UPDATE", map[string]any{"user_id": 1, "email": "a@ok.test"}, t0, t0)
	e.run()
	e.push("UPDATE", map[string]any{"user_id": 1, "email": "broken"}, t0.Add(time.Minute), t0.Add(time.Minute))
	e.run()
	if got := e.val(`SELECT status FROM external_call_outbox WHERE dedupe_key = 'listmonk-sync:1'`); got != "done" {
		t.Fatalf("listmonk_upsert status = %v, want closed", got)
	}
	if got := e.val(`SELECT payload->>'status' FROM external_call_outbox WHERE dedupe_key = 'invalid-email-block:1' AND status = 'pending'`); got != "blocked" {
		t.Fatalf("block payload = %v", got)
	}
}

func TestStaleEventsAreSkipped(t *testing.T) {
	e := newEnv(t, "")
	// UPDATE(t2) обработан раньше UPDATE(t1): t1 устарел.
	newer := e.push("UPDATE", map[string]any{"user_id": 1, "phone": "new"}, t0.Add(time.Minute), t0)
	older := e.push("UPDATE", map[string]any{"user_id": 1, "phone": "old"}, t0, t0.Add(time.Second))
	e.run()
	e.run()
	if got := e.val(`SELECT phone FROM users WHERE user_id = 1`); got != "new" {
		t.Fatalf("phone = %v", got)
	}
	if got := e.val(`SELECT status || '/' || last_error FROM webhook_inbox WHERE id = $1`, older); got != "done/stale" {
		t.Fatalf("older row = %v", got)
	}
	_ = newer

	// Одинаковое время приёма: решает inbox.id (10 позже 9).
	a := e.push("UPDATE", map[string]any{"user_id": 2, "phone": "first"}, t0, t0.Add(3*time.Second))
	b := e.push("UPDATE", map[string]any{"user_id": 2, "phone": "second"}, t0, t0.Add(2*time.Second)) // b > a, захвачен первым
	e.run()
	e.run()
	if got := e.val(`SELECT phone FROM users WHERE user_id = 2`); got != "second" {
		t.Fatalf("phone = %v (a=%d b=%d)", got, a, b)
	}

	// Устаревший DELETE пропускается целиком.
	e.push("DELETE", map[string]any{"user_id": 1}, t0.Add(-time.Hour), t0.Add(4*time.Second))
	e.run()
	if got := e.val(`SELECT count(*) FROM users WHERE user_id = 1`); got != int64(1) {
		t.Fatalf("stale DELETE removed the user")
	}
}

func TestUpdateWithoutTagsKeepsTags(t *testing.T) {
	e := newEnv(t, "")
	e.push("CREATE", map[string]any{"user_id": 1, "tags": []any{5, 6}}, t0, t0)
	e.run()
	e.push("UPDATE", map[string]any{"user_id": 1}, t0.Add(time.Minute), t0.Add(time.Minute))
	e.run()
	if got := e.val(`SELECT tags::text FROM users WHERE user_id = 1`); got != "[5, 6]" {
		t.Fatalf("tags = %v", got)
	}
	e.push("UPDATE", map[string]any{"user_id": 1, "tags": nil}, t0.Add(2*time.Minute), t0.Add(2*time.Minute))
	e.run()
	if got := e.val(`SELECT tags IS NULL FROM users WHERE user_id = 1`); got != true {
		t.Fatalf("explicit null must clear tags")
	}
}

func TestDeleteKeepsBonusJournalUnderReview(t *testing.T) {
	e := newEnv(t, "")
	e.push("CREATE", map[string]any{"user_id": 1, "email": "a@ok.test"}, t0, t0)
	e.run()
	e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, consent_pending) VALUES (1, 77, false)`)
	e.exec(`INSERT INTO merge_log (user_id) VALUES (1)`)
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at) VALUES
		(1, 'r', 'merge:1', 'pending', '{"state":"sending"}', now(), now()),
		(1, 'r', 'email_consent:1', 'done', '{"bonus_done":true}', now(), now())`)
	e.push("DELETE", map[string]any{"user_id": 1}, t0.Add(time.Minute), t0.Add(time.Minute))
	e.run()
	if got := e.val(`SELECT payload->>'subscriber_id' FROM external_call_outbox WHERE dedupe_key = 'listmonk-delete:1'`); got != "77" {
		t.Fatalf("listmonk_delete = %v", got)
	}
	if got := e.val(`SELECT (SELECT count(*) FROM users) + (SELECT count(*) FROM listmonk_users) + (SELECT count(*) FROM merge_log)`); got != int64(0) {
		t.Fatalf("rows left = %v", got)
	}
	if got := e.val(`SELECT string_agg(idempotency_key, ',' ORDER BY idempotency_key) FROM bonus_accrual_log`); got != "email_consent:1,merge:1" {
		t.Fatalf("journal = %v, want every money marker kept", got)
	}
}

// Запоздалый UPDATE после DELETE возвращает профиль (порядок проверять уже не по чему), но денежный
// маркер оплаченного бонуса за согласие остаётся, и повторного начисления нет.
func TestStaleUpdateAfterDeleteKeepsPaidMarker(t *testing.T) {
	e := newEnv(t, "")
	p := map[string]any{"user_id": 1, "email": "a@ok.test"}
	e.push("CREATE", p, t0, t0)
	e.run()
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'email_consent', 'email_consent:1', 'done', '{"state":"done","bonus_done":true}', now(), now())`)
	e.push("DELETE", p, t0.Add(2*time.Minute), t0.Add(time.Minute))
	e.run()
	e.push("UPDATE", p, t0.Add(time.Minute), t0.Add(2*time.Minute))
	e.run()
	if got := e.val(`SELECT payload->>'state' || ':' || status FROM bonus_accrual_log WHERE idempotency_key = 'email_consent:1'`); got != "done:done" {
		t.Fatalf("marker = %v", got)
	}
}

func TestEmailConflict(t *testing.T) {
	e := newEnv(t, "")
	e.push("CREATE", map[string]any{"user_id": 2, "email": "x@ok.test", "phone": "p2", "date_last": "2020-01-01"}, t0, t0)
	e.run()
	// Свежий date_last у user 1 — он забирает email, user 2 очищается и получает ремонт.
	e.push("CREATE", map[string]any{"user_id": 1, "email": "X@ok.test", "phone": "p1", "date_last": "2026-01-01"}, t0.Add(time.Minute), t0.Add(time.Minute))
	e.run()
	if got := e.val(`SELECT coalesce((SELECT email FROM users WHERE user_id = 2), 'null') || '|' || (SELECT email FROM users WHERE user_id = 1)`); got != "null|x@ok.test" {
		t.Fatalf("emails = %v", got)
	}
	if got := e.val(`SELECT o.user_id::text || '|' || (o.payload->>'mark_bad_email') || '|' || r.status FROM external_call_outbox o
		JOIN email_repair_log r ON o.dedupe_key = 'email-repair-sync:' || r.id`); got != "2|true|db_applied" {
		t.Fatalf("repair = %v", got)
	}
	// Старый date_last у user 3 — проигрыш: email не пишется, задач Listmonk нет.
	e.push("CREATE", map[string]any{"user_id": 3, "email": "x@ok.test", "phone": "p1", "date_last": "2019-01-01"}, t0.Add(2*time.Minute), t0.Add(2*time.Minute))
	e.run()
	if got := e.val(`SELECT (SELECT email IS NULL FROM users WHERE user_id = 3) AND NOT EXISTS
		(SELECT 1 FROM external_call_outbox WHERE dedupe_key = 'listmonk-sync:3')`); got != true {
		t.Fatalf("loser must have no email and no listmonk task")
	}
	if got := e.val(`SELECT payload->>'mark_bad_email' FROM external_call_outbox WHERE operation = 'teyca_email_repair_sync' AND user_id = 3`); got != "false" {
		t.Fatalf("same phone must not mark bad email, got %v", got)
	}
}

func TestMergeEnqueuedWithoutSummingUsers(t *testing.T) {
	oldPool, oldURL := freshPool(t, false)
	if _, err := oldPool.Exec(context.Background(), `CREATE TABLE users (phone text, balance bigint, summ numeric, summ_all text, check_count int, id serial);
		INSERT INTO users VALUES ('+7 (900) 123-45-67', 12345, 1000.50, '+0012.50', 4), ('+7 (900) 000-00-02', NULL, NULL, '1e-002', NULL)`); err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, oldURL)
	e.push("CREATE", map[string]any{"user_id": 1, "email": "a@ok.test", "phone": "89001234567", "summ": 50}, t0, t0)
	e.run()
	if got := e.val(`SELECT summ FROM users WHERE user_id = 1`); got != 50.0 {
		t.Fatalf("users.summ = %v, want Teyca value only (В2)", got)
	}
	p := e.val(`SELECT payload::text FROM external_call_outbox WHERE dedupe_key = 'merge-finalize:old:1'`).(string)
	for _, want := range []string{`"old_bonus_value": 123`, `"summ": 1000.50`, `"summ_all": 12.5`, `"visits": 4`, `"bonus_done": false`, `"merge_key2_value": "merge `} {
		if !strings.Contains(p, want) {
			t.Fatalf("merge payload %s lacks %s", p, want)
		}
	}
	// Экспонента с ведущими нулями — как float('1e-002') в Python.
	e.push("CREATE", map[string]any{"user_id": 2, "email": "b@ok.test", "phone": "89000000002"}, t0, t0)
	e.run()
	if got := e.val(`SELECT payload->'old_sums'->>'summ_all' FROM external_call_outbox WHERE dedupe_key = 'merge-finalize:old:2'`); got != "0.01" {
		t.Fatalf("old_sums.summ_all = %v", got)
	}
	// После merge_log история больше не читается и задача не ставится заново.
	e.exec(`DELETE FROM external_call_outbox; INSERT INTO merge_log (user_id) VALUES (1)`)
	e.push("UPDATE", map[string]any{"user_id": 1, "email": "a@ok.test", "phone": "89001234567"}, t0.Add(time.Minute), t0.Add(time.Minute))
	e.run()
	if got := e.val(`SELECT count(*) FROM external_call_outbox WHERE operation = 'merge_finalize'`); got != int64(0) {
		t.Fatalf("merge_finalize enqueued after merge_log")
	}
}

func TestRetryPolicies(t *testing.T) {
	e := newEnv(t, "")
	ctx := context.Background()
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx, _ := conn.Begin(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1)`); err != nil {
		t.Fatal(err)
	}
	busy := e.push("UPDATE", map[string]any{"user_id": 1}, t0, t0)
	e.run()
	_ = tx.Rollback(ctx)
	conn.Release()
	if got := e.val(`SELECT status || '/' || attempts || '/' || (last_error LIKE 'user_lock_busy%') FROM webhook_inbox WHERE id = $1`, busy); got != "failed/1/true" {
		t.Fatalf("lock busy row = %v", got)
	}
	bad := e.push("UPDATE", map[string]any{"user_id": 2, "bonus": "abc"}, t0, t0.Add(-time.Hour))
	e.run()
	if got := e.val(`SELECT status FROM webhook_inbox WHERE id = $1`, bad); got != "dead" {
		t.Fatalf("invalid payload row = %v, want dead at once", got)
	}
}

func TestLostClaimRollsBack(t *testing.T) {
	e := newEnv(t, "")
	id := e.push("CREATE", map[string]any{"user_id": 1}, t0, t0)
	e.exec(`UPDATE webhook_inbox SET status = 'processing', locked_by = 'other', locked_at = now() WHERE id = $1`, id)
	var payload []byte
	_ = e.pool.QueryRow(context.Background(), `SELECT payload FROM webhook_inbox WHERE id = $1`, id).Scan(&payload)
	err := e.w.H.Process(context.Background(), Claim{ID: id, Token: "mine", Payload: payload, CreatedAt: t0})
	if !errors.Is(err, errClaimLost) {
		t.Fatalf("err = %v, want errClaimLost", err)
	}
	if got := e.val(`SELECT count(*) FROM users`); got != int64(0) {
		t.Fatalf("users written despite lost claim")
	}
}

func TestInsertDedupesBySourceEventID(t *testing.T) {
	pool, _ := freshPool(t, true)
	ctx := context.Background()
	for i, want := range []bool{true, false} {
		ok, err := Insert(ctx, pool, "ev-1", "CREATE", []byte(`{"type":"CREATE","pass":{"user_id":1}}`), "tr")
		if err != nil || ok != want {
			t.Fatalf("insert %d = %v, %v", i, ok, err)
		}
	}
}

func TestReaperRunsDespiteBacklog(t *testing.T) {
	e := newEnv(t, "")
	stuck := e.push("CREATE", map[string]any{"user_id": 1}, t0, t0)
	e.exec(`UPDATE webhook_inbox SET status = 'processing', locked_by = 'dead-worker', locked_at = now() - interval '10 minutes' WHERE id = $1`, stuck)
	for i := range 3 {
		e.push("CREATE", map[string]any{"user_id": 10 + i}, t0, t0.Add(time.Duration(i+1)*time.Second))
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.w.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(10 * time.Second)
	for e.val(`SELECT count(*) FROM webhook_inbox WHERE status <> 'done'`) != int64(0) {
		if time.Now().After(deadline) {
			t.Fatalf("stuck claim not released while backlog was processed")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestLockWaitBoundedOnShutdown(t *testing.T) {
	e := newEnv(t, "")
	ctx := context.Background()
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	tx, _ := conn.Begin(ctx)
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1)`); err != nil {
		t.Fatal(err)
	}
	id := e.push("UPDATE", map[string]any{"user_id": 1}, t0, t0)
	e.exec(`UPDATE webhook_inbox SET attempts = 1 WHERE id = $1`, id) // повтор ждёт блокировку
	old := eventTimeout
	eventTimeout = 500 * time.Millisecond
	defer func() { eventTimeout = old }()
	rctx, cancel := context.WithCancel(ctx)
	time.AfterFunc(100*time.Millisecond, cancel) // SIGTERM во время ожидания блокировки
	start := time.Now()
	if _, err := e.w.RunOnce(rctx); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("RunOnce took %v", d)
	}
	if got := e.val(`SELECT status || '/' || last_error FROM webhook_inbox WHERE id = $1`, id); got != "failed/lock: timeout" {
		t.Fatalf("row = %v", got)
	}
}

func TestPythonNumbersReachUsersAndOutbox(t *testing.T) {
	e := newEnv(t, "")
	e.push("CREATE", map[string]any{"user_id": 1, "email": "a@ok.test", "bonus": "+2", "visits": 12.0}, t0, t0)
	e.run()
	if got := e.val(`SELECT bonus::text || '/' || visits FROM users WHERE user_id = 1`); got != "2/12" {
		t.Fatalf("users = %v", got)
	}
	if got := e.val(`SELECT (payload->'attributes'->>'bonus') || '/' || (payload->'attributes'->>'visits') FROM external_call_outbox
		WHERE dedupe_key = 'listmonk-sync:1'`); got != "2/12" {
		t.Fatalf("attributes = %v", got)
	}
}

func TestStaleEventSkipsUnavailableOldDB(t *testing.T) {
	e := newEnv(t, "postgres://nobody:secret@127.0.0.1:1/none?connect_timeout=1")
	e.exec(`INSERT INTO users (user_id, last_event_ts, last_event_id, created_at, updated_at, version)
		VALUES (1, $1, '999', now(), now(), 1)`, t0.Add(time.Hour))
	stale := e.push("UPDATE", map[string]any{"user_id": 1, "phone": "89001234567"}, t0, t0)
	e.run()
	if got := e.val(`SELECT status || '/' || last_error FROM webhook_inbox WHERE id = $1`, stale); got != "done/stale" {
		t.Fatalf("stale row = %v", got)
	}
	// Свежее событие с недоступной старой БД — повтор; в last_error этап, без email и телефона.
	fresh := e.push("CREATE", map[string]any{"user_id": 2, "email": "pii@ok.test", "phone": "89001234567"}, t0, t0.Add(time.Second))
	e.run()
	le := e.val(`SELECT last_error FROM webhook_inbox WHERE id = $1`, fresh).(string)
	if !strings.HasPrefix(le, "old_db: ") || strings.Contains(le, "pii") || strings.Contains(le, "9001234567") || strings.Contains(le, "secret") {
		t.Fatalf("last_error = %q", le)
	}
}

func TestEmailConflictTrimmedAndConditional(t *testing.T) {
	e := newEnv(t, "")
	// Строка Python-эпохи с пробелами: индекс lower(trim(email)) её видит.
	e.exec(`INSERT INTO users (user_id, email, phone, date_last, created_at, updated_at, version)
		VALUES (2, '  X@ok.test ', 'p2', '2020-01-01', now(), now(), 1), (3, NULL, 'p3', NULL, now(), now(), 1)`)
	e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, email, status, consent_pending, created_at, updated_at)
		VALUES (3, 30, 'x@ok.test', 'active', false, now(), now())`)
	e.push("CREATE", map[string]any{"user_id": 1, "email": "x@ok.test", "phone": "p1", "date_last": "2026-01-01"}, t0, t0)
	e.run()
	if got := e.val(`SELECT coalesce((SELECT email FROM users WHERE user_id = 2), 'null')`); got != "null" {
		t.Fatalf("loser with spaces kept email %v", got)
	}
	// Входящий проигравший: email убирается и из users, и из listmonk_users (§1.2).
	e.push("UPDATE", map[string]any{"user_id": 3, "email": "x@ok.test", "phone": "p3", "date_last": "2019-01-01"}, t0, t0.Add(time.Second))
	e.run()
	if got := e.val(`SELECT (SELECT email IS NULL FROM users WHERE user_id = 3) AND (SELECT email IS NULL FROM listmonk_users WHERE user_id = 3)`); got != true {
		t.Fatalf("incoming loser email not cleared in both tables")
	}
}

// Токен сменился, пока событие ждало: отметка повтора ничего не пишет и логируется как потеря захвата.
func TestRetryMarkWithLostClaimIsLogged(t *testing.T) {
	e := newEnv(t, "")
	ctx := context.Background()
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	tx, _ := conn.Begin(ctx)
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1)`); err != nil {
		t.Fatal(err)
	}
	id := e.push("UPDATE", map[string]any{"user_id": 1}, t0, t0)
	e.exec(`UPDATE webhook_inbox SET attempts = 1 WHERE id = $1`, id)
	old := eventTimeout
	eventTimeout = 500 * time.Millisecond
	defer func() { eventTimeout = old }()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(prev)
	time.AfterFunc(200*time.Millisecond, func() {
		_, _ = e.pool.Exec(ctx, `UPDATE webhook_inbox SET locked_by = 'other' WHERE id = $1`, id)
	})
	if _, err := e.w.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "webhook_inbox_claim_lost") || strings.Contains(buf.String(), "retry_scheduled") {
		t.Fatalf("log = %s", buf.String())
	}
	if got := e.val(`SELECT status || '/' || attempts || '/' || locked_by FROM webhook_inbox WHERE id = $1`, id); got != "processing/1/other" {
		t.Fatalf("row = %v", got)
	}
}

// Схема старой БД владельца: в old_sums уходят check_sum (в summ и summ_all) и check_count (в visits),
// average_check — нет; без ошибок и повторов.
func TestMergeWithOwnerOldSchema(t *testing.T) {
	oldPool, oldURL := freshPool(t, false)
	if _, err := oldPool.Exec(context.Background(), `CREATE TABLE users (user_id bigint, phone varchar, email varchar,
		average_check integer, balance integer, check_count integer, check_sum integer, base_coefficient numeric,
		coefficient numeric, withdraw_percent integer, last_visit_date timestamp, osmi_setup boolean);
		INSERT INTO users (user_id, phone, average_check, balance, check_count, check_sum, base_coefficient)
		VALUES (41, '+7 (900) 123-45-67', 450, 15099, 7, 3150, 1.5)`); err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, oldURL)
	id := e.push("CREATE", map[string]any{"user_id": 1, "email": "a@ok.test", "phone": "89001234567"}, t0, t0)
	e.run()
	if got := e.val(`SELECT status FROM webhook_inbox WHERE id = $1`, id); got != "done" {
		t.Fatalf("inbox = %v", got)
	}
	if got := e.val(`SELECT (payload->'old_sums')::text || '|' || (payload->>'old_bonus_value') FROM external_call_outbox
		WHERE dedupe_key = 'merge-finalize:old:41'`); got != `{"summ": 3150, "visits": 7, "summ_all": 3150, "visits_all": 7}|150` {
		t.Fatalf("merge payload = %v", got)
	}
}

// DELETE берёт users раньше зависимых строк — тот же порядок, что у записи результата outbox
// (users, задача, listmonk_users). Встречное завершение блокировки email не даёт deadlock.
func TestDeleteLockOrderWithOutboxBlock(t *testing.T) {
	e := newEnv(t, "")
	ctx := context.Background()
	e.push("CREATE", map[string]any{"user_id": 1, "email": "a@ok.test"}, t0, t0)
	e.run()
	e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, consent_pending) VALUES (1, 77, false)`)
	e.exec(`DELETE FROM external_call_outbox`)
	err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		return outbox.EnqueueLatest(ctx, tx, outbox.Task{Operation: outbox.OpTeycaBlockInvalidEmail,
			DedupeKey: outbox.KeyInvalidEmailBlock(1), UserID: 1, Payload: map[string]any{"status": "blocked"}})
	})
	if err != nil {
		t.Fatal(err)
	}
	// DELETE держит строку listmonk_users секунду: диспетчер успевает дойти до записи результата.
	e.exec(`CREATE FUNCTION slow() RETURNS trigger AS $$ BEGIN PERFORM pg_sleep(1); RETURN OLD; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER slow AFTER DELETE ON listmonk_users FOR EACH ROW EXECUTE FUNCTION slow()`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, `{}`) }))
	defer srv.Close()
	d := &outbox.Dispatcher{Pool: e.pool,
		Teyca:  &teyca.Client{BaseURL: srv.URL, Token: "t", HTTP: &http.Client{Timeout: 5 * time.Second}},
		Budget: &teyca.Budget{Pool: e.pool, Limits: teyca.Limits{100, 100, 100, 100}}}
	e.push("DELETE", map[string]any{"user_id": 1}, t0.Add(time.Minute), t0.Add(time.Minute))
	inboxErr := make(chan error, 1)
	go func() { _, err := e.w.RunOnce(ctx); inboxErr <- err }()
	time.Sleep(200 * time.Millisecond)
	if _, err := d.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-inboxErr; err != nil {
		t.Fatal(err)
	}
	got := e.val(`SELECT (SELECT string_agg(status || ':' || coalesce(last_error, ''), ',') FROM webhook_inbox WHERE event_type = 'DELETE')
		|| '|' || (SELECT status || ':' || coalesce(last_error, '') FROM external_call_outbox WHERE operation = 'teyca_block_invalid_email')`)
	if got != "done:|done:" {
		t.Fatalf("inbox|outbox = %v", got)
	}
}

// Цикл отмечается для watchdog и /health и на пустой очереди.
func TestWorkerBeats(t *testing.T) {
	e := newEnv(t, "")
	var n atomic.Int32
	e.w.Beat = func() { n.Add(1) }
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	e.w.Run(ctx)
	if n.Load() < 2 {
		t.Fatalf("beats = %d", n.Load())
	}
}

// Перенос старого баланса уникален по записи старой БД: вторая карта с тем же телефоном, смена телефона
// на чужой, DELETE и новая карта не получают денег второй раз — только ручной разбор.
func TestMergeUniqueByOldRecord(t *testing.T) {
	oldPool, oldURL := freshPool(t, false)
	if _, err := oldPool.Exec(context.Background(), `CREATE TABLE users (user_id bigint, phone text, balance bigint, check_sum int);
		INSERT INTO users VALUES (501, '+7 (900) 111-11-11', 10000, 1), (502, '89002222222', 20000, 2),
			(503, '89003333333', 30000, 3), (504, '89003333333', 40000, 4), (505, '89005555555', 0, 0)`); err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, oldURL)
	at := t0
	ev := func(typ string, uid int, phone string) {
		t.Helper()
		at = at.Add(time.Minute)
		e.push(typ, map[string]any{"user_id": uid, "email": fmt.Sprintf("u%d@ok.test", uid), "phone": phone}, at, at)
		e.run()
	}
	tasks := func() any {
		return e.val(`SELECT coalesce(string_agg(dedupe_key || '>' || user_id, ',' ORDER BY id), '') FROM external_call_outbox
			WHERE operation = 'merge_finalize'`)
	}
	reviews := func() any {
		return e.val(`SELECT coalesce(string_agg(idempotency_key || '=' || (payload->>'why'), ',' ORDER BY id), '')
			FROM bonus_accrual_log WHERE payload->>'state' = 'needs_review'`)
	}

	ev("CREATE", 1, "89001111111")
	if got := tasks(); got != "merge-finalize:old:501>1" {
		t.Fatalf("first card: tasks = %v", got)
	}
	// Вторая карта с тем же телефоном.
	ev("CREATE", 2, "79001111111")
	if got := tasks(); got != "merge-finalize:old:501>1" {
		t.Fatalf("second card must not get a merge task: %v", got)
	}
	if got := reviews(); got != "merge_review:2:501=old_db_claimed" {
		t.Fatalf("second card: reviews = %v", got)
	}
	// Смена телефона на чужой: и на уже перенесённую запись, и на свободную.
	ev("CREATE", 3, "89005555555") // запись без истории — переноса нет
	ev("UPDATE", 3, "89001111111")
	ev("UPDATE", 3, "89002222222")
	if got := tasks(); got != "merge-finalize:old:501>1" {
		t.Fatalf("phone change must not enqueue merge: %v", got)
	}
	// Второй сменённый номер — уже под разбором карты (разбор липкий).
	if got := reviews(); got != "merge_review:2:501=old_db_claimed,merge_review:3:501=phone_changed,merge_review:3:502=card_on_review" {
		t.Fatalf("phone change: reviews = %v", got)
	}
	// DELETE и повторный CREATE той же карты — без второй задачи; новая карта после DELETE — разбор.
	ev("DELETE", 1, "89001111111")
	ev("CREATE", 1, "89001111111")
	ev("CREATE", 4, "89001111111")
	if got := tasks(); got != "merge-finalize:old:501>1" {
		t.Fatalf("after DELETE: tasks = %v", got)
	}
	if got := e.val(`SELECT count(*) FROM bonus_accrual_log WHERE idempotency_key LIKE 'merge_review:1:%'`); got != int64(0) {
		t.Fatalf("re-created card must not go to review")
	}
	if got := e.val(`SELECT payload->>'why' FROM bonus_accrual_log WHERE idempotency_key = 'merge_review:4:501'`); got != "old_db_claimed" {
		t.Fatalf("new card after DELETE: %v", got)
	}
	// Несколько записей с историей по одному телефону — разбор без задачи; повтор события строку не множит.
	ev("CREATE", 5, "89003333333")
	ev("UPDATE", 5, "89003333333")
	if got := e.val(`SELECT count(*)::text || (SELECT count(*) FROM external_call_outbox WHERE user_id = 5 AND operation = 'merge_finalize')
		FROM bonus_accrual_log WHERE idempotency_key = 'merge_review:5:ambiguous'`); got != "10" {
		t.Fatalf("ambiguous: reviews|tasks = %v", got)
	}
}

// Слияния до привязки к ID: своя старая задача не дублируется, чужая карта с тем же телефоном — разбор
// (запись закреплена за слитой картой при первом переносе).
func TestMergeRespectsLegacyKeys(t *testing.T) {
	oldPool, oldURL := freshPool(t, false)
	if _, err := oldPool.Exec(context.Background(), `CREATE TABLE users (user_id bigint, phone text, balance bigint, check_sum int);
		INSERT INTO users VALUES (501, '89001111111', 10000, 1)`); err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, oldURL)
	e.exec(`INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (7, '+79001111111', now(), now(), 1);
		INSERT INTO merge_log (user_id) VALUES (7);
		INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'merge_old_db', 'merge:1', 'done', '{"state":"done"}', now(), now())`)
	e.backfill()
	e.push("CREATE", map[string]any{"user_id": 1, "email": "a@ok.test", "phone": "89001111111"}, t0, t0)
	e.run()
	e.push("CREATE", map[string]any{"user_id": 2, "email": "b@ok.test", "phone": "89001111111"}, t0, t0)
	e.run()
	if got := e.val(`SELECT count(*) FROM external_call_outbox WHERE operation = 'merge_finalize'`); got != int64(0) {
		t.Fatalf("legacy merges must block new tasks")
	}
	if got := e.val(`SELECT string_agg(idempotency_key || '=' || (payload->>'why'), ',') FROM bonus_accrual_log
		WHERE payload->>'state' = 'needs_review'`); got != "merge_review:2:501=old_db_claimed" {
		t.Fatalf("reviews = %v", got)
	}
}

// oldHistory создаёт старую БД с таблицей users (user_id, phone, balance, check_sum) и строками rows.
func oldHistory(t *testing.T, rows string) string {
	t.Helper()
	oldPool, oldURL := freshPool(t, false)
	if _, err := oldPool.Exec(context.Background(), `CREATE TABLE users (user_id bigint, phone text, balance bigint, check_sum int);
		INSERT INTO users VALUES `+rows); err != nil {
		t.Fatal(err)
	}
	return oldURL
}

func (e *env) ev(typ string, uid int, phone any) {
	e.t.Helper()
	at := time.Now()
	pass := map[string]any{"user_id": uid, "email": fmt.Sprintf("u%d@ok.test", uid)}
	if phone != nil {
		pass["phone"] = phone
	}
	e.push(typ, pass, at, at)
	e.run()
}

// backfill — закрепление прежних слияний, как при старте serve.
func (e *env) backfill() {
	e.t.Helper()
	if err := BackfillLegacyClaims(context.Background(), e.pool, e.w.H.OldDB); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) claims() any {
	return e.val(`SELECT coalesce(string_agg(substr(idempotency_key, 17) || '>' || user_id || ':' || (payload->>'proof'), ','
		ORDER BY idempotency_key), '') FROM bonus_accrual_log WHERE idempotency_key LIKE 'merge\_claim:old:%'`)
}

func (e *env) mergeTasks() any {
	return e.val(`SELECT coalesce(string_agg(dedupe_key || '>' || user_id, ',' ORDER BY id), '') FROM external_call_outbox
		WHERE operation = 'merge_finalize'`)
}

func (e *env) reviews() any {
	return e.val(`SELECT coalesce(string_agg(idempotency_key || '=' || (payload->>'why'), ',' ORDER BY id), '')
		FROM bonus_accrual_log WHERE idempotency_key LIKE 'merge\_review:%'`)
}

// Разбор липкий: следующий UPDATE с тем же телефоном (и после закрытия строки разбора) не ставит перенос,
// а запись под разбором не уходит другой карте. Первое заполнение телефона — не смена: обычный перенос.
func TestMergeReviewIsSticky(t *testing.T) {
	e := newEnv(t, oldHistory(t, `(601, '89006000001', 10000, 1), (602, '89006000002', 20000, 2)`))
	e.ev("CREATE", 3, "89009999999") // по этому номеру истории нет
	e.ev("UPDATE", 3, "89006000002")
	e.ev("UPDATE", 3, "89006000002")
	if got, rv := e.mergeTasks(), e.reviews(); got != "" || rv != "merge_review:3:602=phone_changed" {
		t.Fatalf("repeated UPDATE: tasks = %v, reviews = %v", got, rv)
	}
	e.exec(`UPDATE bonus_accrual_log SET status = 'done', payload = payload || '{"state":"done","resolution":"credited_manually"}'
		WHERE idempotency_key = 'merge_review:3:602'`)
	e.ev("UPDATE", 3, "89006000002")
	if got := e.mergeTasks(); got != "" {
		t.Fatalf("resolved review must not let auto transfer: %v", got)
	}
	e.ev("CREATE", 4, "89006000002")
	if got, rv := e.mergeTasks(), e.reviews(); got != "" || rv != "merge_review:3:602=phone_changed,merge_review:4:602=old_db_claimed" {
		t.Fatalf("record under review taken by another card: tasks = %v, reviews = %v", got, rv)
	}
	// Карта без телефона получает его впервые — обычный перенос.
	e.ev("CREATE", 5, nil)
	e.ev("UPDATE", 5, "89006000001")
	if got := e.mergeTasks(); got != "merge-finalize:old:601>5" {
		t.Fatalf("first phone: tasks = %v", got)
	}
}

// Запись, перенесённая до привязки к ID (Python, прежний Go), не переносится снова: ни после DELETE слитой
// карты (users, merge_log и журнал Python удалены), ни после смены её телефона.
func TestLegacyMergeClaimsSurviveDelete(t *testing.T) {
	e := newEnv(t, oldHistory(t, `(501, '89005000001', 10000, 1), (502, '89005000002', 20000, 2), (503, '89005000003', 30000, 3),
		(504, '89005000004', 40000, 4)`))
	// Карта 7: слита Python и удалена — остались задача и её событие в inbox. Карта 8: слита, потом сменила
	// телефон (событие слияния — в merge_log). Карта 9: слита, телефон прежний, события нет.
	e.exec(`INSERT INTO external_call_outbox (operation, dedupe_key, user_id, status, payload, attempts, source_event_id, created_at, updated_at)
			VALUES ('merge_finalize', 'merge-finalize:7', 7, 'done', '{"bonus_done":true,"merge_logged":true}', 1, 'h7', now(), now());
		INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at) VALUES
			('h7', 'CREATE', '{"type":"CREATE","pass":{"user_id":7,"phone":"+7 900 500-00-01"}}', 'done', 1, now(), now()),
			('h8', 'CREATE', '{"type":"CREATE","pass":{"user_id":"8","phone":"89005000002"}}', 'done', 1, now(), now());
		INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (8, '89008888888', now(), now(), 1),
			(9, '89005000003', now(), now(), 1);
		INSERT INTO merge_log (user_id, source_event_id) VALUES (8, 'h8'), (9, NULL)`)
	e.backfill()
	if got := e.claims(); got != "501>7:source_event,502>8:source_event,503>9:candidate" {
		t.Fatalf("claims = %v", got)
	}
	e.ev("CREATE", 10, "89005000001")
	e.ev("CREATE", 11, "89005000002")
	e.ev("CREATE", 12, "89005000003")
	e.ev("CREATE", 13, "89005000004") // запись ничья — обычный перенос
	if got, rv := e.mergeTasks(), e.reviews(); got != "merge-finalize:7>7,merge-finalize:old:504>13" ||
		rv != "merge_review:10:501=old_db_claimed,merge_review:11:502=old_db_claimed,merge_review:12:503=old_db_claimed" {
		t.Fatalf("tasks = %v, reviews = %v", got, rv)
	}
	// Повторный CREATE слитой карты — без переноса и без разбора.
	e.ev("CREATE", 7, "89005000001")
	if got, rv := e.mergeTasks(), e.reviews(); got != "merge-finalize:7>7,merge-finalize:old:504>13" || strings.Contains(rv.(string), ":7:") {
		t.Fatalf("re-created legacy card: tasks = %v, reviews = %v", got, rv)
	}
	if got := e.val(`SELECT count(*) FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim_backfill:v2'`); got != int64(1) {
		t.Fatalf("backfill marker = %v", got)
	}
}

// Задача, закрытая без денег (карту удалили до переноса), освобождает запись: её получает следующая карта.
func TestReleasedMergeTaskRearmed(t *testing.T) {
	e := newEnv(t, oldHistory(t, `(501, '89005000001', 10000, 1)`))
	e.ev("CREATE", 1, "89005000001")
	e.ev("DELETE", 1, nil)
	e.exec(`UPDATE external_call_outbox SET status = 'done', payload = payload || '{"released":true}'
		WHERE dedupe_key = 'merge-finalize:old:501'`) // так закрывает dispatcher (outbox: TestMergeReleasedWithoutMoney)
	e.ev("CREATE", 2, "89005000001")
	if got, rv := e.val(`SELECT user_id::text || status FROM external_call_outbox WHERE dedupe_key = 'merge-finalize:old:501'`),
		e.reviews(); got != "2pending" || rv != "" {
		t.Fatalf("task = %v, reviews = %v", got, rv)
	}
}

// Больше maxMatches записей по телефону или запись без ID — разбор, а не выбор наугад или тихий пропуск.
func TestOldDBOverflowAndNoID(t *testing.T) {
	rows := "(1, '89001000000', 10000, 1)"
	for i := 2; i <= 11; i++ {
		rows += fmt.Sprintf(", (%d, '89001000000', NULL, NULL)", i)
	}
	e := newEnv(t, oldHistory(t, rows+", (NULL, '89002000000', 10000, 1)"))
	e.ev("CREATE", 1, "89001000000")
	e.ev("CREATE", 2, "89002000000")
	if got, rv := e.mergeTasks(), e.reviews(); got != "" || rv != "merge_review:1:ambiguous=old_db_ambiguous,merge_review:2:ambiguous=old_db_ambiguous" {
		t.Fatalf("tasks = %v, reviews = %v", got, rv)
	}
}

// Закрепление при старте: доказанный источник (событие слияния) закрепляет только свою запись — телефон,
// полученный картой позже, запись не занимает; задача, закрытая без денег, и неприменённые события слиянием
// не считаются; события разбираются как при приёме (pass_data, user_id строкой); несколько записей с историей
// на телефоне — кандидаты; карта без телефона — в отметке. Повторный старт ничего не делает.
func TestBackfillProofAndCandidates(t *testing.T) {
	e := newEnv(t, oldHistory(t, `(801, '89008000001', 10000, 1), (802, '89008000002', 10000, 1),
		(803, '89008000003', 10000, 1), (804, '89008000005', 10000, 1), (805, '89008000005', 20000, 1),
		(806, '89008000006', 10000, 1), (807, '89008000007', 10000, 1), (808, '89008000008', NULL, NULL)`))
	e.exec(`INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at) VALUES
			('e20', 'CREATE', '{"type":"CREATE","pass":{"user_id":20,"phone":"89008000001"}}', 'done', 1, now(), now()),
			('e20b', 'UPDATE', '{"type":"UPDATE","pass":{"user_id":20,"phone":"89008000002"}}', 'done', 1, now(), now()),
			('e21', 'CREATE', '{"type":"CREATE","pass":{"user_id":21,"phone":"89008000003"}}', 'done', 1, now(), now()),
			('e22', 'CREATE', '{"type":"CREATE","pass_data":{"user_id":" 022 ","phone":"8 (900) 800-00-06"}}', 'done', 1, now(), now()),
			('e22b', 'UPDATE', '{"type":"UPDATE","pass":{"user_id":22,"phone":"89008000007"}}', 'dead', 1, now(), now()),
			('e22c', 'UPDATE', '{"type":"UPDATE","pass":{"user_id":22,"phone":"89008000008"}}', 'done', 1, now(), now()),
			('e23', 'CREATE', '{"type":"CREATE","pass":{"user_id":23,"phone":"89008000005"}}', 'done', 1, now(), now());
		INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (20, '89008000002', now(), now(), 1);
		INSERT INTO merge_log (user_id, source_event_id) VALUES (20, 'e20'), (22, NULL), (23, 'e23'), (24, NULL);
		INSERT INTO external_call_outbox (operation, dedupe_key, user_id, status, payload, attempts, source_event_id, created_at, updated_at)
			VALUES ('merge_finalize', 'merge-finalize:21', 21, 'done', '{"bonus_done":false,"merge_logged":false}', 1, 'e21', now(), now())`)
	e.backfill()
	if got := e.claims(); got != "801>20:source_event,804>23:candidate,805>23:candidate,806>22:candidate" {
		t.Fatalf("claims = %v", got)
	}
	if got := e.val(`SELECT (payload->>'merged_cards') || '/' || (payload->>'unmapped_cards') || '/' || (payload->'unmapped_users')::text
		FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim_backfill:v2'`); got != "4/1/[24]" {
		t.Fatalf("marker = %v", got)
	}
	e.ev("CREATE", 30, "89008000002") // телефон, полученный слитой картой позже, — запись не её
	e.ev("CREATE", 31, "89008000001")
	e.ev("CREATE", 32, "89008000003")
	if got, rv := e.mergeTasks(), e.reviews(); got != "merge-finalize:21>21,merge-finalize:old:802>30,merge-finalize:old:803>32" ||
		rv != "merge_review:31:801=old_db_claimed" {
		t.Fatalf("tasks = %v, reviews = %v", got, rv)
	}
	e.exec(`INSERT INTO merge_log (user_id, source_event_id) VALUES (25, 'e20')`)
	e.backfill()
	if got := e.val(`SELECT count(*) FROM bonus_accrual_log WHERE idempotency_key LIKE 'merge\_claim:%'`); got != int64(4) {
		t.Fatalf("second start claimed again: %v", got)
	}
}

// Без старой БД закреплять нечего и отметка не ставится: закрепление выполнится, когда её настроят.
func TestBackfillWaitsForOldDB(t *testing.T) {
	e := newEnv(t, "")
	e.exec(`INSERT INTO merge_log (user_id) VALUES (1)`)
	e.backfill()
	if got := e.val(`SELECT count(*) FROM bonus_accrual_log`); got != int64(0) {
		t.Fatalf("journal rows = %v", got)
	}
}

// Телефон события для задачи Python — с разбором как при приёме; событие другой карты не подходит.
func TestEventPhone(t *testing.T) {
	e := newEnv(t, "")
	e.exec(`INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at) VALUES
		('a', 'UPDATE', '{"type":"UPDATE","pass_data":{"user_id":"7.0","phone":89001112233}}', 'done', 1, now(), now())`)
	for _, c := range []struct {
		id   string
		uid  int64
		want string
	}{{"a", 7, "9001112233"}, {"a", 8, ""}, {"missing", 7, ""}} {
		if got, err := EventPhone(context.Background(), e.pool, c.id, c.uid); err != nil || got != c.want {
			t.Fatalf("%s/%d: %q, %v", c.id, c.uid, got, err)
		}
	}
}

// Открытая задача Python источник при старте не закрепляет (его резервирует dispatcher перед деньгами):
// запись уходит завершённому слиянию, даже если у открытой задачи меньший user_id. Две карты с доказанным
// переносом одной записи — разбор у второй. Dead-задача (исход неизвестен) — кандидат, слабее завершённого.
func TestBackfillCompleteBeatsOpen(t *testing.T) {
	e := newEnv(t, oldHistory(t, `(801, '89008000001', 10000, 1), (802, '89008000002', 10000, 1), (803, '89008000003', 10000, 1)`))
	e.exec(`INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at) VALUES
			('e20', 'CREATE', '{"type":"CREATE","pass":{"user_id":20,"phone":"89008000001"}}', 'done', 1, now(), now()),
			('e21', 'CREATE', '{"type":"CREATE","pass":{"user_id":21,"phone":"89008000001"}}', 'done', 1, now(), now()),
			('e22', 'CREATE', '{"type":"CREATE","pass":{"user_id":22,"phone":"89008000002"}}', 'done', 1, now(), now()),
			('e23', 'CREATE', '{"type":"CREATE","pass":{"user_id":23,"phone":"89008000002"}}', 'done', 1, now(), now()),
			('e24', 'CREATE', '{"type":"CREATE","pass":{"user_id":24,"phone":"89008000003"}}', 'done', 1, now(), now()),
			('e25', 'CREATE', '{"type":"CREATE","pass":{"user_id":25,"phone":"89008000003"}}', 'done', 1, now(), now());
		INSERT INTO merge_log (user_id, source_event_id) VALUES (21, 'e21'), (22, 'e22'), (23, 'e23'), (25, 'e25');
		INSERT INTO external_call_outbox (operation, dedupe_key, user_id, status, payload, attempts, source_event_id, created_at, updated_at)
			VALUES ('merge_finalize', 'merge-finalize:20', 20, 'pending', '{"bonus_done":false}', 0, 'e20', now(), now()),
				('merge_finalize', 'merge-finalize:24', 24, 'dead', '{"bonus_done":false}', 25, 'e24', now(), now())`)
	e.backfill()
	if got, rv := e.claims(), e.reviews(); got != "801>21:source_event,802>22:source_event,803>25:source_event" ||
		rv != "merge_review:23:802=legacy_conflict" {
		t.Fatalf("claims = %v, reviews = %v", got, rv)
	}
	if got := e.val(`SELECT (payload->>'open_cards') || '/' || (payload->>'conflicts') || '/' || (payload->>'id_column')
		FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim_backfill:v2'`); got != "1/1/user_id" {
		t.Fatalf("marker = %v", got)
	}
}

// Отметка закрепления — v2 с колонкой ID: черновой v1 не мешает закреплению, отметка без id_column — ошибка
// старта, а не свободный выбор колонки.
func TestBackfillMarkerV2(t *testing.T) {
	e := newEnv(t, oldHistory(t, `(801, '89008000001', 10000, 1)`))
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (0, 'merge_old_db', 'merge_claim_backfill:v1', 'done', '{"state":"done"}', now(), now());
		INSERT INTO merge_log (user_id) VALUES (20); INSERT INTO users (user_id, phone, created_at, updated_at, version)
		VALUES (20, '89008000001', now(), now(), 1)`)
	e.backfill()
	if got := e.claims(); got != "801>20:candidate" {
		t.Fatalf("claims = %v", got)
	}
	e.exec(`UPDATE bonus_accrual_log SET payload = payload - 'id_column' WHERE idempotency_key = 'merge_claim_backfill:v2'`)
	if err := BackfillLegacyClaims(context.Background(), e.pool, e.w.H.OldDB); err == nil {
		t.Fatal("marker without id_column accepted")
	}
}
