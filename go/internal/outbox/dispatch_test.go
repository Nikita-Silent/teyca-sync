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
	"github.com/Nikita-Silent/teyca-sync/go/internal/listmonk"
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
	lm   *lmStub
	clk  *fakeClock
}

// fakeClock — часы бюджета Teyca в тестах: стоят, пока их не сдвинут. Окно в 1 с не истекает само
// под нагрузкой машины, а смена окна — явный шаг теста.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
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
	lm := &lmStub{subs: map[int64]string{}, next: 500}
	lsrv := httptest.NewServer(lm)
	t.Cleanup(lsrv.Close)
	clk := &fakeClock{t: time.Now()}
	e := &env{t: t, pool: pool, s: s, lm: lm, clk: clk, d: &Dispatcher{
		Pool:         pool,
		Teyca:        &teyca.Client{BaseURL: srv.URL, Token: "tok", APIKey: "key", HTTP: &http.Client{Timeout: 5 * time.Second}},
		Budget:       &teyca.Budget{Pool: pool, Limits: teyca.Limits{100, 100, 100, 100}, Clock: clk.Now},
		Listmonk:     &listmonk.Client{BaseURL: lsrv.URL, User: "u", Password: "p", HTTP: &http.Client{Timeout: 5 * time.Second}},
		ConsentBonus: "100.0",
	}}
	e.exec(`INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (1, '89001234567', now(), now(), 1)`)
	return e
}

// waitLockWait ждёт, пока какой-нибудь сеанс тестовой БД не встанет в ожидание блокировки строки.
func (e *env) waitLockWait() {
	e.t.Helper()
	for range 1000 {
		if e.val(`SELECT count(*)::text FROM pg_stat_activity WHERE datname = current_database()
			AND wait_event_type = 'Lock'`) != "0" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	e.t.Fatal("no session is waiting for a lock")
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
	// Шаги после бонуса идут дальше; задача закрыта.
	if got := e.val(`SELECT status || '/' || (SELECT count(*) FROM merge_log) FROM external_call_outbox`); got != "done/1" {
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

// Остановка (watchdog, SIGTERM) посреди POST бонуса: захваченная задача дорабатывается, журнал done,
// а не needs_review после рестарта.
func TestCancelMidPostFinishesTask(t *testing.T) {
	e := newEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	e.s.handle = func(_ http.ResponseWriter, r *http.Request, _ call) bool {
		if r.Method == http.MethodPost {
			cancel()
			time.Sleep(200 * time.Millisecond)
		}
		return false
	}
	e.merge(150.0, map[string]any{})
	if worked, err := e.d.RunOnce(ctx); err != nil || !worked {
		t.Fatalf("RunOnce = %v, %v", worked, err)
	}
	if got := e.state("merge:1"); got != stateDone {
		t.Fatalf("state = %s", got)
	}
	if got := e.val(`SELECT status FROM external_call_outbox`); got != "done" {
		t.Fatalf("task = %v", got)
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

func TestBonusNotSentReturnsPending(t *testing.T) {
	e := newEnv(t)
	tr := &failMethod{method: http.MethodPost, fail: true}
	e.d.Teyca.HTTP = &http.Client{Transport: tr}
	e.merge(150.0, map[string]any{})
	e.runOnce()
	if got := e.val(`SELECT (SELECT payload->>'state' FROM bonus_accrual_log) || '|' ||
		(SELECT status FROM external_call_outbox) || '|' ||
		(SELECT payload->>'amount' FROM bonus_accrual_log)`); got != "pending|failed|150" {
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
	// Под нагрузкой окно бюджета может кончиться до POST: запрос честно не уходит, журнал в pending.
	// Тогда — следующая попытка, как сделал бы цикл.
	for i := 0; i < 5 && e.s.count("POST", "/bonuses") == 0; i++ {
		var id int64
		var raw []byte
		_ = e.pool.QueryRow(context.Background(), `SELECT id, payload FROM external_call_outbox`).Scan(&id, &raw)
		c := claim{ID: id, Token: "mine", Op: OpMergeFinalize, UserID: 1}
		_ = decodePayload(raw, &c.Payload)
		if err := e.d.process(ctx, c); err == nil {
			t.Fatal("process must fail after the crash")
		}
	}
	if got := e.state("merge:1"); got != stateSending {
		t.Fatalf("state = %s", got)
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
	// Повтор после 2xx (переигрывание события) не прибавляет второй раз.
	e.replay()
	e.runOnce()
	if n := e.s.count("PUT", "passes/1") - 1; n != 1 { // второй PUT — только key2 первого прогона
		t.Fatalf("PUT count (without key2) = %d", n)
	}
	if e.s.count("GET", "") != 1 {
		t.Fatalf("card read again: %d", e.s.count("GET", ""))
	}
}

// DELETE клиента между принятым PUT сумм и merge_log (key2 упал), затем возврат того же события:
// журнал — денежный маркер, DELETE его не трогает, поэтому ни бонус, ни суммы второй раз не уходят.
func TestDeleteBetweenSumsAndMergeLogNoRepeat(t *testing.T) {
	e := newEnv(t)
	e.s.card = `{"visits":1}`
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		if r.Method == http.MethodPut && strings.Contains(c.body, "merge ") {
			w.WriteHeader(http.StatusBadRequest) // key2 не записан: merge_log нет
			return true
		}
		return false
	}
	e.merge(150.0, map[string]any{"visits": 3})
	e.runOnce()
	if e.state("merge:1") != stateDone || e.state("merge_sums:1") != stateDone {
		t.Fatalf("states = %s %s", e.state("merge:1"), e.state("merge_sums:1"))
	}
	// Что делает DELETE inbox (handleDelete): профиль, маппинг и merge_log, журнал остаётся.
	e.exec(`DELETE FROM listmonk_users WHERE user_id = 1; DELETE FROM merge_log WHERE user_id = 1; DELETE FROM users WHERE user_id = 1`)
	// Тот же клиент возвращается (запоздалый UPDATE или повторный CREATE) и merge снова открыт.
	e.exec(`INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (1, '89001234567', now(), now(), 1)`)
	e.s.handle = nil
	e.replay()
	e.runOnce()
	if e.s.count("POST", "/bonuses") != 1 || e.s.count("GET", "") != 1 || countBody(e.s, "visits") != 1 {
		t.Fatalf("calls = %+v", e.s.calls)
	}
}

func countBody(s *stub, sub string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		if strings.Contains(c.body, sub) {
			n++
		}
	}
	return n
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

// Бюджет 2 вызова в секунду: бонус, GET и PUT не помещаются в одно окно. Задача откладывается
// и в следующих окнах доходит до конца; бонус не повторяется.
func TestBudgetTwoPerWindowMakesProgress(t *testing.T) {
	e := newEnv(t)
	e.d.Budget.Limits = teyca.Limits{2, 100, 100, 100}
	e.s.card = `{"visits":1}`
	e.merge(150.0, map[string]any{"visits": 3})
	for i := 0; e.val(`SELECT status FROM external_call_outbox`) != "done"; i++ {
		if i > 3 {
			t.Fatal("no progress")
		}
		e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL`)
		e.runOnce()
		e.clk.Advance(1100 * time.Millisecond) // следующее окно
	}
	if e.s.count("POST", "/bonuses") != 1 || e.s.count("GET", "") != 1 || e.s.find("PUT", "visits").body != `{"visits":4}` {
		t.Fatalf("calls = %+v", e.s.calls)
	}
}

// В окне остался один слот: GET карты не делается — GET и PUT сумм резервируются вместе. В свежем окне
// оба уходят, GET ровно один (иначе GET каждый раз отбирал бы единственный слот у PUT).
func TestSumsGetAndPutReservedTogether(t *testing.T) {
	e := newEnv(t)
	e.d.Budget.Limits = teyca.Limits{2, 100, 100, 100}
	e.s.card = `{"visits":1}`
	e.merge(0.0, map[string]any{"visits": 3})
	e.exec(`INSERT INTO teyca_call_budget (window_kind, window_start, used_count, updated_at) VALUES ('second', $1, 1, $1)`, e.clk.Now())
	e.runOnce()
	if e.s.count("GET", "") != 0 || e.state("merge_sums:1") != statePending {
		t.Fatalf("state = %s, calls = %+v", e.state("merge_sums:1"), e.s.calls)
	}
	for range 2 { // GET и PUT сумм, затем key2 в следующем окне
		e.clk.Advance(1100 * time.Millisecond)
		e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL`)
		e.runOnce()
	}
	if e.state("merge_sums:1") != stateDone || e.s.count("GET", "") != 1 || e.s.find("PUT", "visits").body != `{"visits":4}` {
		t.Fatalf("state = %s, calls = %+v", e.state("merge_sums:1"), e.s.calls)
	}
}

func TestEmptyBudgetClaimsNothing(t *testing.T) {
	e := newEnv(t)
	e.merge(150.0, map[string]any{})
	// Пустой бюджет: задачи не захватываются.
	e.d.Budget.Limits = teyca.Limits{0, 0, 0, 0}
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
	// Захват наш, журнал сменили: перечитать и продолжить с его состояния — sending без своей попытки → разбор.
	if err != nil || sent || e.state("merge:1") != stateNeedsReview {
		t.Fatalf("err = %v, sent = %v, state = %s", err, sent, e.state("merge:1"))
	}
}

// P1: редирект на POST не исполняется: ровно один сетевой вызов, исход 3xx — на разбор.
func TestBonusRedirectNotFollowed(t *testing.T) {
	for _, code := range []int{http.StatusTemporaryRedirect, http.StatusFound} {
		e := newEnv(t)
		e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
			if r.Method == http.MethodPost {
				http.Redirect(w, r, r.URL.String(), code)
				return true
			}
			return false
		}
		e.merge(150.0, map[string]any{})
		e.runOnce()
		if e.s.count("POST", "/bonuses") != 1 || e.s.count("GET", "") != 0 || e.state("merge:1") != stateNeedsReview {
			t.Fatalf("%d: calls = %+v, state = %s", code, e.s.calls, e.state("merge:1"))
		}
	}
}

// P2: захват сменился во время POST. Исход денег записывается в журнал (это правда о деньгах),
// а служебные записи и закрытие задачи — нет.
func TestClaimLostDuringPost(t *testing.T) {
	e := newEnv(t)
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		if r.Method == http.MethodPost {
			_, _ = e.pool.Exec(context.Background(), `UPDATE external_call_outbox SET locked_by = 'other'`)
		}
		return false
	}
	e.merge(150.0, map[string]any{})
	e.runOnce()
	if got := e.state("merge:1"); got != stateDone {
		t.Fatalf("state = %s", got)
	}
	if got := e.val(`SELECT status || '/' || locked_by || '/' || (SELECT count(*) FROM merge_log) || '/' ||
		(SELECT coalesce(teyca_key2_sent, '-') FROM users) FROM external_call_outbox`); got != "processing/other/0/-" {
		t.Fatalf("row = %v", got)
	}
}

// P2: запрос не ушёл, а захват потерян: своя попытка всё равно возвращается в pending (журнал — единственная
// запись), POST сделает тот, кто владеет задачей.
func TestNotSentWithLostClaimReturnsPending(t *testing.T) {
	e := newEnv(t)
	e.d.Teyca.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		_, _ = e.pool.Exec(context.Background(), `UPDATE external_call_outbox SET locked_by = 'other'`)
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	})}
	e.merge(150.0, map[string]any{})
	e.runOnce()
	if got := e.state("merge:1"); got != statePending {
		t.Fatalf("journal = %s", got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// P2: legacy-строки в payload Python читаются как числа; мусор — ошибка, а не «выполнено».
func TestLegacyStringNumbers(t *testing.T) {
	e := newEnv(t)
	e.merge("150.00", map[string]any{})
	e.runOnce()
	if got := e.s.find("POST", "value").body; got != `{"bonus":[{"value":"150.0"}]}` {
		t.Fatalf("POST = %q", got)
	}
	e2 := newEnv(t)
	e2.merge("abc", map[string]any{})
	e2.runOnce()
	if got := e2.val(`SELECT status || '|' || last_error FROM external_call_outbox`); got != "failed|payload old_bonus_value is not a number" {
		t.Fatalf("task = %v", got)
	}
	e3 := newEnv(t)
	e3.exec(`INSERT INTO users (user_id, created_at, updated_at, version) VALUES (2, now(), now(), 1)`)
	e3.exec(`INSERT INTO email_repair_log (id, normalized_email, incoming_user_id, existing_user_id, source_event_type,
		status, attempts, created_at, updated_at) VALUES (12, 'x@ok.test', 1, 1, 'BACKFILL', 'db_applied', 0, now(), now())`)
	e3.enqueue(OpTeycaEmailRepairSync, KeyEmailRepairSync(12), map[string]any{"repair_id": "12", "winner_user_id": " 2 ",
		"winner_subscriber_id": nil, "mark_bad_email": true})
	e3.runOnce()
	if got := e3.val(`SELECT (SELECT status FROM external_call_outbox) || '/' || status FROM email_repair_log`); got != "done/teyca_synced" {
		t.Fatalf("repair = %v", got)
	}
}

// P2: email repair с бюджетом 2: шаг победителя сохраняется и не повторяется.
func TestEmailRepairWinnerStepSaved(t *testing.T) {
	e := newEnv(t)
	e.d.Budget.Limits = teyca.Limits{2, 100, 100, 100}
	e.exec(`INSERT INTO users (user_id, created_at, updated_at, version) VALUES (2, now(), now(), 1)`)
	e.exec(`INSERT INTO email_repair_log (id, normalized_email, incoming_user_id, existing_user_id, source_event_type,
		status, attempts, created_at, updated_at) VALUES (12, 'x@ok.test', 1, 1, 'BACKFILL', 'db_applied', 0, now(), now())`)
	e.enqueue(OpTeycaEmailRepairSync, KeyEmailRepairSync(12), map[string]any{"repair_id": 12, "winner_user_id": 2, "mark_bad_email": true})
	e.exec(`INSERT INTO teyca_call_budget (window_kind, window_start, used_count, updated_at) VALUES ('second', $1, 1, $1)`, e.clk.Now())
	e.runOnce() // один слот: только победитель
	if got := e.val(`SELECT (payload->>'winner_done') || '/' || status FROM external_call_outbox`); got != "true/pending" {
		t.Fatalf("task = %v", got)
	}
	e.clk.Advance(1100 * time.Millisecond)
	e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL`)
	e.runOnce()
	if e.s.count("PUT", "passes/2") != 1 || e.s.count("PUT", "passes/1") != 1 {
		t.Fatalf("calls = %+v", e.s.calls)
	}
}

// GET пересёк границу окна, в котором зарезервирован PUT: PUT не уходит («не ушёл», pending), повтор в
// новом окне резервирует GET и PUT заново и доходит до конца одним PUT.
func TestBudgetPutNotSentAfterWindowPassed(t *testing.T) {
	e := newEnv(t)
	e.d.Budget.Limits = teyca.Limits{2, 100, 100, 100}
	e.s.card = `{"visits":1}`
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		if r.Method == http.MethodGet && e.s.count("GET", "") == 1 {
			e.clk.Advance(1100 * time.Millisecond)
		}
		return false
	}
	e.merge(0, map[string]any{"visits": 3})
	e.runOnce()
	if n := e.s.count("PUT", ""); n != 0 || e.state("merge_sums:1") != statePending {
		t.Fatalf("PUT = %d, journal = %s", n, e.state("merge_sums:1"))
	}
	for range 2 { // GET и PUT сумм, затем key2 в следующем окне
		e.clk.Advance(1100 * time.Millisecond)
		e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL`)
		e.runOnce()
	}
	if e.s.find("PUT", "visits").body != `{"visits":4}` || e.s.count("PUT", "") != 2 || e.val(`SELECT status FROM external_call_outbox`) != "done" {
		t.Fatalf("calls = %+v", e.s.calls)
	}
}

// P2 второго круга: захват сменился после CAS, но до HTTP — денежный запрос не уходит, попытка в pending.
func TestClaimLostBetweenCASAndPost(t *testing.T) {
	e := newEnv(t)
	e.merge(150.0, map[string]any{})
	e.exec(`CREATE FUNCTION steal() RETURNS trigger AS $$ BEGIN
		IF NEW.payload->>'state' = 'sending' THEN
			UPDATE external_call_outbox SET locked_by = 'other';
		END IF; RETURN NEW; END $$ LANGUAGE plpgsql`)
	// Срабатывает в транзакции CAS: к моменту HTTP захват уже чужой.
	e.exec(`CREATE TRIGGER steal AFTER UPDATE ON bonus_accrual_log FOR EACH ROW EXECUTE FUNCTION steal()`)
	e.runOnce()
	if n := e.s.count("POST", ""); n != 0 {
		t.Fatalf("POST count = %d", n)
	}
	if got := e.state("merge:1"); got != statePending {
		t.Fatalf("journal = %s", got)
	}
}

// P3 второго круга: запись результата блокирует users раньше строки задачи — тот же порядок, что у inbox
// (users, затем EnqueueLatest). Параллельная замена задачи не ждёт детектора deadlock.
func TestResultWriteLockOrderMatchesInbox(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	inboxTx := make(chan pgx.Tx, 1)
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		if r.Method == http.MethodPut {
			tx, err := e.pool.Begin(ctx) // inbox: обновил users и держит строку
			if err == nil {
				_, err = tx.Exec(ctx, `UPDATE users SET updated_at = now() WHERE user_id = 1`)
			}
			if err != nil {
				t.Error(err)
			}
			inboxTx <- tx
		}
		return false
	}
	e.enqueue(OpTeycaBlockInvalidEmail, KeyInvalidEmailBlock(1), map[string]any{"status": "blocked"})
	done := make(chan error, 1)
	go func() { _, err := e.d.RunOnce(ctx); done <- err }()
	tx := <-inboxTx
	e.waitLockWait() // диспетчер дошёл до записи результата и ждёт users
	err := EnqueueLatest(ctx, tx, Task{Operation: OpTeycaBlockInvalidEmail, DedupeKey: KeyInvalidEmailBlock(1), UserID: 1,
		Payload: map[string]any{"status": "blocked"}})
	if err == nil {
		err = tx.Commit(ctx)
	}
	// При встречном порядке блокировок одна из сторон получила бы 40P01 от детектора deadlock.
	if err != nil {
		t.Fatalf("inbox enqueue: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// Устаревший прогон не записал результат: задача снова pending, отметка key1 не поставлена.
	if got := e.val(`SELECT status || '/' || coalesce((SELECT teyca_key1_sent FROM users), '-') FROM external_call_outbox`); got != "pending/-" {
		t.Fatalf("got %v", got)
	}
}

// Слот денежного PUT резервируется перед CAS; если пока ждали блокировку users окно сменилось,
// PUT не уходит (ветка «не ушёл»), журнал снова pending, повтор доходит до конца с одним PUT.
func TestBudgetWindowPassedWhileWaitingForLock(t *testing.T) {
	e := newEnv(t)
	e.d.Budget.Limits = teyca.Limits{2, 100, 100, 100}
	e.s.card = `{"visits":1}`
	ctx := context.Background()
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		if r.Method == http.MethodGet && e.s.count("GET", "") == 1 { // inbox держит users 1,1 с
			tx, err := e.pool.Begin(ctx)
			if err == nil {
				_, err = tx.Exec(ctx, `SELECT 1 FROM users WHERE user_id = 1 FOR UPDATE`)
			}
			if err != nil {
				t.Error(err)
				return false
			}
			go func() { // окно сменилось, пока диспетчер ждал users; затем блокировка снимается
				time.Sleep(200 * time.Millisecond)
				e.clk.Advance(1100 * time.Millisecond)
				_ = tx.Rollback(ctx)
			}()
		}
		return false
	}
	e.merge(0, map[string]any{"visits": 3})
	e.runOnce()
	if n := e.s.count("PUT", ""); n != 0 || e.state("merge_sums:1") != statePending {
		t.Fatalf("PUT = %d, journal = %s", n, e.state("merge_sums:1"))
	}
	for range 2 { // GET и PUT сумм, затем key2 в следующем окне
		e.clk.Advance(1100 * time.Millisecond)
		e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL`)
		e.runOnce()
	}
	if e.s.find("PUT", "visits").body != `{"visits":4}` || e.s.count("PUT", "") != 2 || e.val(`SELECT status FROM external_call_outbox`) != "done" {
		t.Fatalf("calls = %+v", e.s.calls)
	}
}

// Задача Python без old_sums: суммы берутся из старой БД со схемой владельца — check_sum прибавляется
// к summ и summ_all, check_count к visits и visits_all, average_check не переносится (решение владельца).
// Задача Python без old_sums: источник сумм не записан (телефон карты мог смениться) — сумм нет, разбора нет.
func TestPythonTaskSkipsSums(t *testing.T) {
	e := newEnv(t)
	e.enqueue(OpMergeFinalize, KeyMergeFinalize(1), map[string]any{"bonus_done": false, "key2_done": false,
		"merge_logged": false, "old_bonus_value": 0, "merge_key2_value": "merge 01.12.2026 10:00"})
	e.runOnce()
	if e.s.count("PUT", "summ") != 0 || e.val(`SELECT count(*) FROM bonus_accrual_log`) != int64(0) ||
		e.val(`SELECT count(*) FROM merge_log WHERE user_id = 1`) != int64(1) {
		t.Fatalf("PUT sums = %d, journal = %v", e.s.count("PUT", "summ"), e.val(`SELECT count(*) FROM bonus_accrual_log`))
	}
}

// Цикл отмечается для watchdog и /health и на пустой очереди.
func TestDispatcherBeats(t *testing.T) {
	e := newEnv(t)
	n := 0
	e.d.Beat = func() { n++ }
	ctx, cancel := context.WithTimeout(context.Background(), pollInterval+time.Second)
	defer cancel()
	if err := e.d.Run(ctx); err != nil || n < 2 {
		t.Fatalf("beats = %d, err = %v", n, err)
	}
}

// Задача Python, по которой он начислил бонус до переключения (флаг bonus_done в задаче, строки журнала нет):
// шаг считается сделанным — POST нет, строка не создаётся, остальные шаги идут.
func TestPythonFlaggedBonusNotRepeated(t *testing.T) {
	e := newEnv(t)
	e.merge(150.0, map[string]any{})
	e.exec(`UPDATE external_call_outbox SET payload = payload || '{"bonus_done":true}'`)
	e.runOnce()
	if n := e.s.count("POST", ""); n != 0 {
		t.Fatalf("POST count = %d", n)
	}
	if got := e.val(`SELECT count(*)::text FROM bonus_accrual_log`); got != "0" {
		t.Fatalf("journal rows = %s", got)
	}
	if got := e.val(`SELECT status FROM external_call_outbox`); got != "done" {
		t.Fatalf("task = %s", got)
	}
}

// Запрос не ушёл, но попытку за это время закрыли (решение владельца): возврат в pending её не трогает.
func TestNotSentKeepsResolvedAttempt(t *testing.T) {
	e := newEnv(t)
	e.d.Teyca.HTTP = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		_, _ = e.pool.Exec(context.Background(), `UPDATE bonus_accrual_log SET payload = payload ||
			'{"state":"done","resolution":"owner_decision"}'`)
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	})}
	e.merge(150.0, map[string]any{})
	e.runOnce()
	if got := e.state("merge:1"); got != stateDone {
		t.Fatalf("journal = %s", got)
	}
}

// Задача с old_id ведёт журнал по записи старой БД; запись, уже привязанная к другой карте, денег не получает.
func TestMergeJournalKeyedByOldRecord(t *testing.T) {
	e := newEnv(t)
	e.enqueue(OpMergeFinalize, KeyMergeFinalizeOld("501"), map[string]any{"old_id": "501", "old_bonus_value": 100,
		"merge_key2_value": "merge 01.12.2026 10:00", "source_event_type": "CREATE"})
	e.runOnce()
	if e.state("merge:old:501") != "done" || e.s.count("POST", "") != 1 {
		t.Fatalf("journal merge:old:501 = %q, posts = %d", e.state("merge:old:501"), e.s.count("POST", ""))
	}
	e.exec(`INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (2, '89001234567', now(), now(), 1)`)
	err := pgx.BeginFunc(context.Background(), e.pool, func(tx pgx.Tx) error {
		_, err := EnqueueOnce(context.Background(), tx, Task{Operation: OpMergeFinalize, DedupeKey: "merge-finalize:manual", UserID: 2,
			Payload: map[string]any{"old_id": "501", "old_bonus_value": 100}})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	e.runOnce()
	if e.s.count("POST", "") != 1 || e.state("merge_review:2:501") != "needs_review" {
		t.Fatalf("claimed record: posts = %d, review = %q", e.s.count("POST", ""), e.state("merge_review:2:501"))
	}
}

// Задача по записи старой БД, закрытая без денежных шагов (карты нет), освобождает запись; с начатым
// денежным шагом — нет.
func TestMergeReleasedWithoutMoney(t *testing.T) {
	e := newEnv(t)
	e.enqueue(OpMergeFinalize, KeyMergeFinalizeOld("501"), map[string]any{"old_id": "501", "old_bonus_value": 100})
	e.enqueue(OpMergeFinalize, KeyMergeFinalizeOld("502"), map[string]any{"old_id": "502", "old_bonus_value": 100})
	e.exec(`DELETE FROM users; INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'merge_old_db', 'merge:old:502', 'done', '{"state":"done"}', now(), now())`)
	e.runOnce()
	e.runOnce()
	if got := e.val(`SELECT string_agg(dedupe_key || '=' || status || ':' || coalesce(payload->>'released', '-'), ',' ORDER BY id)
		FROM external_call_outbox`); got != "merge-finalize:old:501=done:true,merge-finalize:old:502=done:false" || e.s.count("POST", "") != 0 {
		t.Fatalf("tasks = %v, posts = %d", got, e.s.count("POST", ""))
	}
}

// Второй процесс (перекрывающийся деплой) ждёт блокировку владельца и не трогает попытки первого.
func TestDispatcherSingleOwner(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'merge_old_db', 'merge:old:1', 'sending', '{"state":"sending"}', now(), now())`)
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, ownerLock); err != nil {
		t.Fatal(err)
	}
	rctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := e.d.Run(rctx); err != nil {
		t.Fatal(err)
	}
	if e.state("merge:old:1") != "sending" {
		t.Fatalf("live attempt of the other owner was touched: %s", e.state("merge:old:1"))
	}
	_ = conn.Conn().Close(ctx) // как при выходе процесса: блокировка уходит с сеансом
	conn.Release()
	rctx2, cancel2 := context.WithTimeout(ctx, time.Second)
	defer cancel2()
	if err := e.d.Run(rctx2); err != nil {
		t.Fatal(err)
	}
	if e.state("merge:old:1") != "needs_review" {
		t.Fatalf("after owner exit: %s", e.state("merge:old:1"))
	}
}
