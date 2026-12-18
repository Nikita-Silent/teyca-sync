package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/Nikita-Silent/teyca-sync/go/internal/db"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
	"github.com/Nikita-Silent/teyca-sync/go/internal/teyca"
)

type call struct{ method, path, body string }

// stub — Teyca: записывает запросы, ответ решает handle (nil — 200 и card для GET).
type stub struct {
	mu     sync.Mutex
	calls  []call
	card   string
	handle func(w http.ResponseWriter, r *http.Request, c call) bool // true — ответ уже дан
}

func (s *stub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	c := call{r.Method, strings.SplitN(r.URL.Path, "/", 4)[3], string(b)} // без /v1/{token}
	s.mu.Lock()
	s.calls = append(s.calls, c)
	h, card := s.handle, s.card
	s.mu.Unlock()
	if h != nil && h(w, r, c) {
		return
	}
	if r.Method == http.MethodGet {
		_, _ = io.WriteString(w, card)
		return
	}
	_, _ = io.WriteString(w, `{}`)
}

func (s *stub) count(method, suffix string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		if c.method == method && strings.HasSuffix(c.path, suffix) {
			n++
		}
	}
	return n
}

// find — первый запрос метода, тело которого содержит sub.
func (s *stub) find(method, sub string) call {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.calls {
		if c.method == method && strings.Contains(c.body, sub) {
			return c
		}
	}
	return call{}
}

func (s *stub) last(method string) call {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.calls) - 1; i >= 0; i-- {
		if s.calls[i].method == method {
			return s.calls[i]
		}
	}
	return call{}
}

// drop принимает запрос и обрывает соединение без ответа: исход для клиента неизвестен.
func drop(w http.ResponseWriter) bool {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err == nil {
		_ = conn.Close()
	}
	return true
}

type env struct {
	t    *testing.T
	pool *pgxpool.Pool
	d    *Dispatcher
	s    *stub
}

func newEnv(t *testing.T) *env {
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
	name := fmt.Sprintf("o_%d", time.Now().UnixNano())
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
	if err := db.Migrate(ctx, stdlib.OpenDBFromPool(pool)); err != nil {
		t.Fatal(err)
	}
	s := &stub{card: `{"summ":0,"summ_all":0,"visits":0,"visits_all":0}`}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	e := &env{t: t, pool: pool, s: s, d: &Dispatcher{
		Pool:   pool,
		Teyca:  &teyca.Client{BaseURL: srv.URL, Token: "tok", APIKey: "key", HTTP: &http.Client{Timeout: 5 * time.Second}},
		Budget: &teyca.Budget{Pool: pool, Limits: teyca.Limits{100, 100, 100, 100}},
		OldDB:  oldb.New(""),
	}}
	e.exec(`INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (1, '89001234567', now(), now(), 1)`)
	return e
}

func (e *env) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), q, args...); err != nil {
		e.t.Fatal(err)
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

func (e *env) enqueue(op, key string, payload map[string]any) {
	e.t.Helper()
	err := pgx.BeginFunc(context.Background(), e.pool, func(tx pgx.Tx) error {
		_, err := EnqueueOnce(context.Background(), tx, Task{Operation: op, DedupeKey: key, UserID: 1, Payload: payload})
		return err
	})
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) merge(bonus any, sums map[string]any) {
	e.enqueue(OpMergeFinalize, KeyMergeFinalize(1), map[string]any{"bonus_done": false, "key2_done": false, "merge_logged": false,
		"old_bonus_value": bonus, "merge_key2_value": "merge 01.12.2026 10:00", "source_event_type": "CREATE", "old_sums": sums})
}

func (e *env) runOnce() {
	e.t.Helper()
	if worked, err := e.d.RunOnce(context.Background()); err != nil || !worked {
		e.t.Fatalf("RunOnce = %v, %v", worked, err)
	}
}

// replay возвращает задачу в очередь, как повтор после сбоя или переигрывание Python.
func (e *env) replay() {
	e.exec(`DELETE FROM merge_log; UPDATE external_call_outbox SET status = 'pending', next_retry_at = NULL, locked_by = NULL`)
}

func (e *env) state(key string) string {
	e.t.Helper()
	v := e.val(`SELECT coalesce(payload->>'state', '') FROM bonus_accrual_log WHERE idempotency_key = $1`, key)
	return v.(string)
}

func TestBonusDroppedAfterPostNeedsReviewOnce(t *testing.T) {
	e := newEnv(t)
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		return r.Method == http.MethodPost && drop(w)
	}
	e.merge(150.0, map[string]any{})
	e.runOnce()
	if n := e.s.count("POST", "/bonuses"); n != 1 {
		t.Fatalf("POST count = %d", n)
	}
	if got := e.state("merge:1"); got != stateNeedsReview {
		t.Fatalf("state = %s", got)
	}
	// Шаги после бонуса идут, как у Python с bonus_done=true; задача закрыта.
	if got := e.val(`SELECT status || '/' || (payload->>'bonus_done') || '/' || (SELECT count(*) FROM merge_log)
		FROM external_call_outbox`); got != "done/true/1" {
		t.Fatalf("task = %v", got)
	}
	if n, _ := NeedsReview(context.Background(), e.pool); n != 1 {
		t.Fatalf("NeedsReview = %d", n)
	}
	e.replay()
	e.runOnce()
	if n := e.s.count("POST", "/bonuses"); n != 1 {
		t.Fatalf("needs_review was retried: POST count = %d", n)
	}
}

func TestBonus4xxNeedsReview(t *testing.T) {
	e := newEnv(t)
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusBadRequest)
			return true
		}
		return false
	}
	e.merge(150.0, map[string]any{})
	e.runOnce()
	if got := e.state("merge:1"); got != stateNeedsReview || e.s.count("POST", "/bonuses") != 1 {
		t.Fatalf("state = %s, POST = %d", got, e.s.count("POST", "/bonuses"))
	}
	if got := e.val(`SELECT error_text FROM bonus_accrual_log`); got != "teyca accrue_bonuses: status 400" {
		t.Fatalf("error_text = %v", got)
	}
}

func TestBonusSuccessBodyAndNoRepeat(t *testing.T) {
	e := newEnv(t)
	e.merge(150.0, map[string]any{})
	e.runOnce()
	if got := e.s.last("POST").body; got != `{"bonus":[{"value":"150.0"}]}` {
		t.Fatalf("POST body = %s", got)
	}
	if got := e.state("merge:1"); got != stateDone {
		t.Fatalf("state = %s, task = %v", got, e.val(`SELECT status || '|' || coalesce(last_error, '') FROM external_call_outbox`))
	}
	e.replay()
	e.runOnce()
	if n := e.s.count("POST", "/bonuses"); n != 1 {
		t.Fatalf("POST count = %d", n)
	}
}

// failPUT не отправляет PUT: соединение не открывается, запрос не записан.
type failMethod struct {
	method string
	fail   bool
}

func (f *failMethod) RoundTrip(r *http.Request) (*http.Response, error) {
	if f.fail && r.Method == f.method {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	}
	return http.DefaultTransport.RoundTrip(r)
}

func TestBonusNotSentReturnsPendingInBothRecords(t *testing.T) {
	e := newEnv(t)
	tr := &failMethod{method: http.MethodPost, fail: true}
	e.d.Teyca.HTTP = &http.Client{Transport: tr}
	e.merge(150.0, map[string]any{})
	e.runOnce()
	if got := e.val(`SELECT (SELECT payload->>'state' || '/' || (payload->>'bonus_done') FROM bonus_accrual_log) || '|' ||
		(SELECT status || '/' || (payload->>'bonus_done') FROM external_call_outbox)`); got != "pending/false|failed/false" {
		t.Fatalf("records = %v", got)
	}
	tr.fail = false
	e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL`)
	e.runOnce()
	if got := e.state("merge:1"); got != stateDone || e.s.count("POST", "/bonuses") != 1 {
		t.Fatalf("state = %s, POST = %d", got, e.s.count("POST", "/bonuses"))
	}
}

// Падение после POST (в том числе после 2xx) до записи done: журнал остаётся в sending,
// при старте он уходит на разбор, повторного POST нет.
func TestCrashAfterPostLeavesSendingThenReview(t *testing.T) {
	e := newEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		if r.Method == http.MethodPost {
			cancel() // «процесс умер»: дальше ни одной записи в БД
			w.WriteHeader(http.StatusOK)
			return true
		}
		return false
	}
	e.merge(150.0, map[string]any{})
	e.exec(`UPDATE external_call_outbox SET status = 'processing', locked_by = 'mine', locked_at = now()`)
	var id int64
	var raw []byte
	_ = e.pool.QueryRow(context.Background(), `SELECT id, payload FROM external_call_outbox`).Scan(&id, &raw)
	c := claim{ID: id, Token: "mine", Op: OpMergeFinalize, UserID: 1}
	_ = decodePayload(raw, &c.Payload)
	if err := e.d.process(ctx, c); err == nil {
		t.Fatal("process must fail after the crash")
	}
	if got := e.state("merge:1"); got != stateSending {
		t.Fatalf("state = %s", got)
	}
	// Python, если поднимут его, бонус не повторит: флаг стоит до POST.
	if got := e.val(`SELECT payload->>'bonus_done' FROM external_call_outbox`); got != "true" {
		t.Fatalf("bonus_done = %v", got)
	}
	if err := e.d.reviewInterrupted(context.Background()); err != nil { // старт нового процесса
		t.Fatal(err)
	}
	if got := e.state("merge:1"); got != stateNeedsReview {
		t.Fatalf("state after restart = %s", got)
	}
	e.replay()
	e.runOnce()
	if n := e.s.count("POST", "/bonuses"); n != 1 {
		t.Fatalf("POST count = %d", n)
	}
}

func TestPythonJournalRows(t *testing.T) {
	for _, tc := range []struct {
		payload, want string
	}{
		{`{"bonus_done": false}`, stateNeedsReview}, // Python мог отправить POST
		{`{"bonus_done": true}`, ""},                // Python начислил: шаг считается done, строка не меняется
	} {
		e := newEnv(t)
		e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
			VALUES (1, 'merge_old_db', 'merge:1', 'pending', $1, now(), now())`, tc.payload)
		e.merge(150.0, map[string]any{})
		e.runOnce()
		if got := e.state("merge:1"); got != tc.want || e.s.count("POST", "/bonuses") != 0 {
			t.Fatalf("%s: state = %s, POST = %d", tc.payload, got, e.s.count("POST", "/bonuses"))
		}
	}
}

// Н2: захват → enqueue_latest → устаревший прогон не делает HTTP и не пишет результат.
func TestStaleRunAfterEnqueueLatest(t *testing.T) {
	e := newEnv(t)
	e.enqueue(OpTeycaBlockInvalidEmail, KeyInvalidEmailBlock(1), map[string]any{"status": "blocked"})
	e.exec(`UPDATE external_call_outbox SET status = 'processing', locked_by = 'mine', locked_at = now()`)
	var id int64
	_ = e.pool.QueryRow(context.Background(), `SELECT id FROM external_call_outbox`).Scan(&id)
	err := pgx.BeginFunc(context.Background(), e.pool, func(tx pgx.Tx) error {
		return EnqueueLatest(context.Background(), tx, Task{Operation: OpTeycaBlockInvalidEmail, DedupeKey: KeyInvalidEmailBlock(1),
			UserID: 1, Payload: map[string]any{"status": "blocked"}})
	})
	if err != nil {
		t.Fatal(err)
	}
	c := claim{ID: id, Token: "mine", Op: OpTeycaBlockInvalidEmail, UserID: 1, Payload: map[string]any{"status": "blocked"}}
	if err := e.d.process(context.Background(), c); !errors.Is(err, errClaimLost) {
		t.Fatalf("err = %v", err)
	}
	if len(e.s.calls) != 0 {
		t.Fatalf("stale run made HTTP calls: %v", e.s.calls)
	}
	if got := e.val(`SELECT status || '/' || coalesce(locked_by, '-') || '/' || (SELECT coalesce(teyca_key1_sent, '-') FROM users)
		FROM external_call_outbox`); got != "pending/-/-" {
		t.Fatalf("row = %v", got)
	}
}

func TestSumsWrittenOnceExactly(t *testing.T) {
	e := newEnv(t)
	e.s.card = `{"pass":{"summ":"100.10","summ_all":5,"visits":2,"visits_all":null}}`
	e.merge(0, map[string]any{"summ": json.Number("1000.50"), "visits": 3, "summ_all": nil})
	e.runOnce()
	put := e.s.find("PUT", "summ")
	if put.path != "passes/1" || put.body != `{"summ":1100.6,"visits":5}` {
		t.Fatalf("PUT = %+v", put)
	}
	if got := e.val(`SELECT payload->>'state' || '|' || (payload->'amount')::text FROM bonus_accrual_log WHERE idempotency_key = 'merge_sums:1'`); got != `done|{"summ": 1100.6, "visits": 5}` {
		t.Fatalf("journal = %v", got)
	}
	// Повтор после 2xx (откат на Python и обратно, переигрывание) не прибавляет второй раз.
	e.replay()
	e.runOnce()
	if n := e.s.count("PUT", "passes/1") - 1; n != 1 { // второй PUT — только key2 первого прогона
		t.Fatalf("PUT count (without key2) = %d", n)
	}
	if e.s.count("GET", "") != 1 {
		t.Fatalf("card read again: %d", e.s.count("GET", ""))
	}
}

func TestSumsDroppedNeedsReview(t *testing.T) {
	e := newEnv(t)
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		return r.Method == http.MethodPut && strings.Contains(c.body, "summ") && drop(w)
	}
	e.merge(0, map[string]any{"summ": 10})
	e.runOnce()
	if got := e.state("merge_sums:1"); got != stateNeedsReview {
		t.Fatalf("state = %s", got)
	}
	e.replay()
	e.runOnce()
	if n := e.s.count("GET", ""); n != 1 {
		t.Fatalf("GET count = %d: target must not be recomputed from needs_review", n)
	}
}

func TestSumsNotSentRecomputesTarget(t *testing.T) {
	e := newEnv(t)
	tr := &failMethod{method: http.MethodPut, fail: true}
	e.d.Teyca.HTTP = &http.Client{Transport: tr}
	e.s.card = `{"summ":100}`
	e.merge(0, map[string]any{"summ": 10})
	e.runOnce()
	if got := e.state("merge_sums:1"); got != statePending {
		t.Fatalf("state = %s", got)
	}
	tr.fail = false
	e.s.card = `{"summ":250}` // покупка до повтора: цель считается заново
	e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL`)
	e.runOnce()
	if got := e.s.find("PUT", "summ"); got.body != `{"summ":260}` {
		t.Fatalf("calls = %+v", e.s.calls)
	}
	if got := e.state("merge_sums:1"); got != stateDone {
		t.Fatalf("state = %s", got)
	}
}

func TestSumsMissingFieldIsError(t *testing.T) {
	e := newEnv(t)
	e.s.card = `{"summ_all":1}`
	e.merge(0, map[string]any{"summ": 10})
	e.runOnce()
	if got := e.val(`SELECT status || '|' || last_error FROM external_call_outbox`); got != "failed|teyca get_pass: field summ is missing" {
		t.Fatalf("task = %v", got)
	}
	if e.s.count("PUT", "") != 0 {
		t.Fatal("PUT without the current value would overwrite Teyca")
	}
}

// Бюджет занят посреди задачи: отложить с расходом попытки, бонус не повторяется.
func TestBudgetBusyDefers(t *testing.T) {
	e := newEnv(t)
	e.d.Budget.Limits = teyca.Limits{1, 100, 100, 100}
	e.merge(150.0, map[string]any{})
	e.runOnce() // резерв на POST есть, на PUT key2 — нет
	if got := e.val(`SELECT status || '/' || attempts || '/' || (next_retry_at > now()) FROM external_call_outbox`); got != "pending/1/true" {
		t.Fatalf("task = %v", got)
	}
	if got := e.state("merge:1"); got != stateDone {
		t.Fatalf("state = %s", got)
	}
	time.Sleep(1100 * time.Millisecond)
	e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL`)
	e.runOnce()
	if n := e.s.count("POST", "/bonuses"); n != 1 || e.val(`SELECT status FROM external_call_outbox`) != "done" {
		t.Fatalf("POST = %d", n)
	}
	// Пустой бюджет: задачи не захватываются.
	e.d.Budget.Limits = teyca.Limits{0, 0, 0, 0}
	e.merge(1.0, map[string]any{}) // ключ тот же — задача не появится; проверяем только захват
	if worked, err := e.d.RunOnce(context.Background()); worked || err != nil {
		t.Fatalf("RunOnce with empty budget = %v, %v", worked, err)
	}
}

// CAS pending→sending: если журнал сменили между чтением и переходом, POST не отправляется.
func TestCASBlocksConcurrentSend(t *testing.T) {
	e := newEnv(t)
	e.merge(150.0, map[string]any{})
	e.exec(`UPDATE external_call_outbox SET status = 'processing', locked_by = 'mine', locked_at = now()`)
	var id int64
	_ = e.pool.QueryRow(context.Background(), `SELECT id FROM external_call_outbox`).Scan(&id)
	c := claim{ID: id, Token: "mine", Op: OpMergeFinalize, UserID: 1, Payload: map[string]any{}}
	sent := false
	err := e.d.runMoneyStep(context.Background(), c, moneyStep{key: "merge:1", reason: "merge_old_db",
		prepare: func(ctx context.Context) (any, error) {
			// другой прогон успел перевести запись дальше
			_, err := e.pool.Exec(ctx, `UPDATE bonus_accrual_log SET payload = payload || '{"state":"sending"}'`)
			return 1, err
		},
		send: func(context.Context, any) error { sent = true; return nil },
	})
	if !errors.Is(err, errClaimLost) || sent {
		t.Fatalf("err = %v, sent = %v", err, sent)
	}
}
