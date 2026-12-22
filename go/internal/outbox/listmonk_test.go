package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Nikita-Silent/teyca-sync/go/internal/teyca"
	"github.com/jackc/pgx/v5"
)

// lmStub — Listmonk 6.2: подписчики id → email, журнал запросов «METHOD path».
type lmStub struct {
	mu        sync.Mutex
	subs      map[int64]string
	next      int64
	calls     []string
	onGet     func()           // вызывается на GET (вне блокировки заглушки)
	onPatch   func()           // вызывается на PATCH подписчика (вне блокировки заглушки)
	status    map[int64]string // статус подписчика, по умолчанию enabled
	lists     map[int64][]int64
	failPatch int // столько первых PATCH отвечают 500
}

func (l *lmStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && l.onGet != nil {
		l.onGet()
	}
	if r.Method == http.MethodPatch && l.onPatch != nil {
		l.onPatch()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, r.Method+" "+r.URL.Path)
	body, _ := io.ReadAll(r.Body)
	var in struct {
		Email string  `json:"email"`
		Lists []int64 `json:"lists"`
	}
	_ = json.Unmarshal(body, &in)
	if l.lists == nil {
		l.lists = map[int64][]int64{}
	}
	out := func(id int64) map[string]any {
		st := l.status[id]
		if st == "" {
			st = "enabled"
		}
		ids, ok := l.lists[id]
		if !ok {
			ids = []int64{1}
		}
		lists := []map[string]any{}
		for _, n := range ids {
			lists = append(lists, map[string]any{"id": n})
		}
		return map[string]any{"id": id, "email": l.subs[id], "status": st, "lists": lists}
	}
	write := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
	var id int64
	_, _ = fmt.Sscanf(r.URL.Path, "/api/subscribers/%d", &id)
	switch r.Method {
	case http.MethodGet:
		if id == 0 { // выборка по query (email) — в этих тестах пустая
			write(map[string]any{"results": []any{}})
		} else if _, ok := l.subs[id]; ok {
			write(out(id))
		} else {
			w.WriteHeader(http.StatusBadRequest) // так Listmonk 6.2 отвечает на несуществующий id
			_, _ = fmt.Fprintf(w, `{"message":"Subscriber (%d: ) not found"}`, id)
		}
	case http.MethodPost:
		l.next++
		l.subs[l.next] = in.Email
		l.lists[l.next] = in.Lists
		write(out(l.next))
	case http.MethodPatch:
		if l.failPatch > 0 {
			l.failPatch--
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if in.Email != "" {
			l.subs[id] = in.Email
		}
		l.lists[id] = in.Lists
		write(out(id))
	case http.MethodDelete:
		if _, ok := l.subs[id]; !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		delete(l.subs, id)
		write(true)
	}
}

func (l *lmStub) count(prefix string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, c := range l.calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

func (e *env) upsert(extra map[string]any) {
	p := map[string]any{"email": "A@ok.test", "list_ids": []any{1, "2", "x"}, "attributes": map[string]any{"fio": "Ann"},
		"subscriber_id": nil, "event_type": "CREATE"}
	for k, v := range extra {
		p[k] = v
	}
	e.t.Helper()
	e.exec(`INSERT INTO external_call_outbox (operation, dedupe_key, user_id, status, payload, attempts, created_at, updated_at)
		VALUES ($1, $2, 1, 'pending', $3, 0, now(), now())
		ON CONFLICT ON CONSTRAINT uq_external_call_outbox_dedupe_key DO UPDATE SET status = 'pending', payload = EXCLUDED.payload,
			next_retry_at = NULL, locked_by = NULL`, OpListmonkUpsert, KeyListmonkSync(1), mustJSON(p))
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// Новый подписчик: маппинг с consent_pending, бонус за согласие "100.0" один раз, key1=confirmed.
// Повтор upsert бонус не начисляет.
func TestListmonkUpsertMapsAndPaysConsentOnce(t *testing.T) {
	e := newEnv(t)
	e.upsert(nil)
	e.runOnce()
	if got := e.val(`SELECT subscriber_id || '/' || email || '/' || status || '/' || list_ids || '/' || consent_pending || '/' ||
		(attributes->>'fio') FROM listmonk_users`); got != "501/a@ok.test/enabled/1,2/true/Ann" {
		t.Fatalf("mapping = %v", got)
	}
	if got := e.s.find("POST", "value").body; got != `{"bonus":[{"value":"100.0"}]}` {
		t.Fatalf("POST = %q", got)
	}
	if got := e.s.find("PUT", "key1").body; got != `{"key1":"confirmed"}` {
		t.Fatalf("key1 = %q", got)
	}
	if got := e.val(`SELECT status || '/' || (payload->>'state') || '/' || (payload->>'key1_done') || '/' || (payload->>'amount')
		FROM bonus_accrual_log WHERE idempotency_key = 'email_consent:1'`); got != "done/done/true/100.0" {
		t.Fatalf("journal = %v", got)
	}
	e.upsert(map[string]any{"subscriber_id": 501})
	e.runOnce()
	if e.s.count("POST", "") != 1 || e.s.count("PUT", "") != 1 || e.lm.count("PATCH ") != 1 {
		t.Fatalf("teyca = %+v, listmonk = %v", e.s.calls, e.lm.calls)
	}
	if e.val(`SELECT status FROM external_call_outbox`) != "done" {
		t.Fatal("not done")
	}
}

// Строка Python: бонус сделан, key1 нет — POST не уходит, key1 отправляется.
func TestConsentPythonRowSendsOnlyKey1(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'email_consent', 'email_consent:1', 'pending', '{"bonus_done":true,"key1_done":false}', now(), now())`)
	e.upsert(nil)
	e.runOnce()
	if e.s.count("POST", "") != 0 || e.s.count("PUT", "") != 1 {
		t.Fatalf("calls = %+v", e.s.calls)
	}
	if got := e.val(`SELECT status || '/' || (payload->>'key1_done') FROM bonus_accrual_log`); got != "done/true" {
		t.Fatalf("journal = %v", got)
	}
}

// Обрыв после POST бонуса за согласие: needs_review, key1 всё равно отправляется (как Python с bonus_done=true).
func TestConsentDroppedNeedsReviewKey1Sent(t *testing.T) {
	e := newEnv(t)
	e.s.handle = func(w http.ResponseWriter, r *http.Request, c call) bool {
		if r.Method == http.MethodPost {
			return drop(w)
		}
		return false
	}
	e.upsert(nil)
	e.runOnce()
	if got := e.val(`SELECT status || '/' || (payload->>'key1_done') FROM bonus_accrual_log`); got != "needs_review/true" {
		t.Fatalf("journal = %v", got)
	}
	if e.s.count("POST", "") != 1 || e.s.find("PUT", "key1").body == "" || e.val(`SELECT status FROM external_call_outbox`) != "done" {
		t.Fatalf("calls = %+v", e.s.calls)
	}
}

// subscriber_id уже у другого пользователя: маппинг не пишется, бонуса нет, повтор (не done).
func TestUpsertDuplicateSubscriberRetries(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO users (user_id, created_at, updated_at, version) VALUES (2, now(), now(), 1)`)
	e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, email, consent_pending) VALUES (2, 501, 'b@ok.test', false)`)
	e.upsert(nil)
	e.runOnce()
	if got := e.val(`SELECT status || '|' || last_error FROM external_call_outbox`); got != "failed|listmonk_users: subscriber_id is mapped to another user" {
		t.Fatalf("task = %v", got)
	}
	if len(e.s.calls) != 0 || e.val(`SELECT count(*) FROM listmonk_users WHERE user_id = 1`) != int64(0) {
		t.Fatalf("calls = %+v", e.s.calls)
	}
}

// Email уже у другого пользователя: pending-запись ремонта, повтор, бонуса нет.
func TestUpsertDuplicateEmailSchedulesRepair(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO users (user_id, created_at, updated_at, version) VALUES (2, now(), now(), 1)`)
	e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, email, consent_pending) VALUES (2, 9, ' A@ok.test', false)`)
	e.upsert(nil)
	e.runOnce()
	if got := e.val(`SELECT normalized_email || '/' || incoming_user_id || '/' || existing_user_id || '/' || status || '/' ||
		source_event_type FROM email_repair_log`); got != "a@ok.test/1/2/pending/CREATE" {
		t.Fatalf("repair = %v", got)
	}
	if got := e.val(`SELECT status FROM external_call_outbox`); got != "failed" || len(e.s.calls) != 0 {
		t.Fatalf("task = %v, calls = %+v", got, e.s.calls)
	}
}

// Устаревший subscriber_id указывает на подписчика другого пользователя: PATCH в Listmonk не уходит,
// задача повторится с понятной ошибкой.
func TestUpsertStaleSubscriberOfAnotherUserNotChanged(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO users (user_id, created_at, updated_at, version) VALUES (2, now(), now(), 1)`)
	e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, email, consent_pending) VALUES (2, 9, 'b@ok.test', false)`)
	e.lm.subs[9] = "b@ok.test"
	e.upsert(map[string]any{"subscriber_id": 9})
	e.runOnce()
	if got := e.val(`SELECT status || '|' || last_error FROM external_call_outbox`); got != "failed|listmonk_users: subscriber_id is mapped to another user" {
		t.Fatalf("task = %v", got)
	}
	if e.lm.count("PATCH ") != 0 || e.lm.subs[9] != "b@ok.test" || len(e.s.calls) != 0 {
		t.Fatalf("listmonk = %v, teyca = %+v", e.lm.calls, e.s.calls)
	}
}

// Захват сменился во время начального GET (EnqueueLatest): старый прогон PATCH не делает.
func TestUpsertClaimLostDuringGetNoPut(t *testing.T) {
	e := newEnv(t)
	e.lm.subs[9] = "a@ok.test"
	e.upsert(map[string]any{"subscriber_id": 9})
	e.lm.onGet = func() { e.exec(`UPDATE external_call_outbox SET locked_by = 'newer'`) }
	_, _ = e.d.RunOnce(context.Background())
	if e.lm.count("PATCH ") != 0 || e.lm.count("POST ") != 0 {
		t.Fatalf("listmonk = %v", e.lm.calls)
	}
}

// Сверка привязала заблокированного подписчика и поставила blocked; следующий CRM UPDATE (upsert) решение
// не отменяет: ни бонуса, ни key1=confirmed, маппинг остаётся blocked и проверенным.
func TestUpsertBlockedSubscriberKeepsBlock(t *testing.T) {
	e := newEnv(t)
	e.lm.subs[9] = "a@ok.test"
	e.lm.status = map[int64]string{9: "blocklisted"}
	e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, email, status, consent_pending, consent_checked_at)
		VALUES (1, 9, 'a@ok.test', 'blocked', false, now())`)
	e.enqueue(OpTeycaBlockConsent, "consent-block:1", map[string]any{"status": "blocked"})
	e.runOnce() // key1=blocked
	e.upsert(map[string]any{"subscriber_id": 9})
	e.runOnce()
	if e.s.count("POST", "") != 0 || e.s.find("PUT", "key1").body != `{"key1":"blocked"}` || e.s.count("PUT", "") != 1 {
		t.Fatalf("teyca = %+v", e.s.calls)
	}
	if got := e.val(`SELECT status || ':' || consent_pending FROM listmonk_users WHERE user_id = 1`); got != "blocked:false" {
		t.Fatalf("mapping = %v", got)
	}
	if got := e.val(`SELECT string_agg(status, ',') FROM external_call_outbox`); got != "done,done" {
		t.Fatalf("tasks = %v", got)
	}
	// Первая привязка заблокированного подписчика через upsert: блокировка ставится, бонуса нет.
	e2 := newEnv(t)
	e2.lm.status = map[int64]string{501: "blocklisted"}
	e2.upsert(nil)
	e2.runOnce()
	if got := e2.val(`SELECT count(*) FROM external_call_outbox WHERE dedupe_key = 'consent-block:1'`); got != int64(1) || e2.s.count("POST", "") != 0 {
		t.Fatalf("block task = %v, teyca = %+v", got, e2.s.calls)
	}
}

// Пока идёт PATCH в Listmonk, ни замена задачи (EnqueueLatest из inbox), ни привязка этого подписчика
// другим пользователем (сверка) не проходят: они ждут конца запроса.
func TestUpsertPutHoldsClaimAndSubscriber(t *testing.T) {
	e := newEnv(t)
	e.lm.subs[9] = "a@ok.test"
	e.exec(`INSERT INTO users (user_id, created_at, updated_at, version) VALUES (2, now(), now(), 1)`)
	e.upsert(map[string]any{"subscriber_id": 9})
	var replace, bind error
	e.lm.onPatch = func() {
		ctx := context.Background()
		try := func(q string, args ...any) error {
			return pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '300ms'`); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, q, args...)
				return err
			})
		}
		replace = try(`UPDATE external_call_outbox SET locked_by = 'newer'`)
		bind = try(`SELECT pg_advisory_xact_lock($1, 9)`, subscriberLock)
	}
	e.runOnce()
	for name, err := range map[string]error{"replace task": replace, "bind subscriber": bind} {
		if err == nil || !strings.Contains(err.Error(), "55P03") {
			t.Fatalf("%s during PATCH: %v", name, err)
		}
	}
	if e.lm.count("PATCH ") != 1 || e.val(`SELECT status FROM external_call_outbox`) != "done" {
		t.Fatalf("listmonk = %v", e.lm.calls)
	}
}

// Сбой записи в Listmonk: задача повторяется, маппинга и бонуса до успеха нет; успешный повтор оставляет
// тот же subscriber_id.
func TestUpsertWriteFailureThenRetry(t *testing.T) {
	e := newEnv(t)
	e.lm.subs[9] = "a@ok.test"
	e.lm.failPatch = 1
	e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, email, consent_pending) VALUES (1, 9, 'a@ok.test', false)`)
	e.upsert(map[string]any{"subscriber_id": 9})
	e.runOnce()
	if got := e.val(`SELECT status FROM external_call_outbox`); got != "failed" || len(e.s.calls) != 0 {
		t.Fatalf("task = %v, teyca = %+v", got, e.s.calls)
	}
	e.exec(`UPDATE external_call_outbox SET status = 'pending', next_retry_at = now()`)
	e.runOnce()
	if got := e.val(`SELECT status FROM external_call_outbox`); got != "done" || e.lm.count("PATCH ") != 2 || e.lm.count("POST ") != 0 {
		t.Fatalf("task = %v, listmonk = %v", got, e.lm.calls)
	}
	if got := e.val(`SELECT subscriber_id || '/' || list_ids FROM listmonk_users WHERE user_id = 1`); got != "9/1,2" {
		t.Fatalf("mapping = %v", got)
	}
}

// Пользователя нет — задача закрывается без вызовов.
func TestUpsertUserMissing(t *testing.T) {
	e := newEnv(t)
	e.upsert(nil)
	e.exec(`DELETE FROM users`)
	e.runOnce()
	if e.val(`SELECT status FROM external_call_outbox`) != "done" || len(e.lm.calls) != 0 {
		t.Fatalf("listmonk = %v", e.lm.calls)
	}
}

func TestListmonkDelete(t *testing.T) {
	e := newEnv(t)
	e.lm.subs[77] = "a@ok.test"
	e.enqueue(OpListmonkDelete, KeyListmonkDelete(1), map[string]any{"subscriber_id": 77})
	e.runOnce()
	if e.val(`SELECT status FROM external_call_outbox`) != "done" || len(e.lm.subs) != 0 {
		t.Fatal("not deleted")
	}
	// 404 — ошибка и повтор, как в проде.
	e.exec(`UPDATE external_call_outbox SET status = 'pending'`)
	e.runOnce()
	if e.val(`SELECT status FROM external_call_outbox`) != "failed" {
		t.Fatal("404 accepted")
	}
	// Без subscriber_id — закрыть без вызова.
	e2 := newEnv(t)
	e2.enqueue(OpListmonkDelete, KeyListmonkDelete(1), map[string]any{"subscriber_id": nil})
	e2.runOnce()
	if e2.val(`SELECT status FROM external_call_outbox`) != "done" || len(e2.lm.calls) != 0 {
		t.Fatal("delete without id")
	}
}

// Пустой бюджет Teyca: берутся listmonk_delete и upsert с уже сделанным согласием; upsert без него ждёт.
func TestEmptyBudgetClaimsOnlyListmonkWork(t *testing.T) {
	e := newEnv(t)
	e.d.Budget.Limits = teyca.Limits{0, 0, 0, 0}
	e.upsert(nil)
	if worked, err := e.d.RunOnce(context.Background()); worked || err != nil {
		t.Fatalf("upsert without consent claimed: %v, %v", worked, err)
	}
	// Бонус есть, key1 ещё нет — нужен PUT в Teyca, задача тоже ждёт бюджета.
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'email_consent', 'email_consent:1', 'pending', '{"bonus_done":true,"key1_done":false}', now(), now())`)
	if worked, err := e.d.RunOnce(context.Background()); worked || err != nil {
		t.Fatalf("upsert with key1 pending claimed: %v, %v", worked, err)
	}
	e.exec(`UPDATE bonus_accrual_log SET status = 'done', payload = '{"bonus_done":true,"key1_done":true}'`)
	e.runOnce()
	if e.val(`SELECT status FROM external_call_outbox`) != "done" || len(e.s.calls) != 0 {
		t.Fatalf("calls = %+v", e.s.calls)
	}
	e.enqueue(OpListmonkDelete, KeyListmonkDelete(1), map[string]any{"subscriber_id": 501})
	e.runOnce()
	if e.val(`SELECT status FROM external_call_outbox WHERE operation = 'listmonk_delete'`) != "done" {
		t.Fatal("delete not claimed")
	}
}

// /health: красный, если самая старая открытая задача ждёт дольше порога; возраст по операциям в ответе.
func TestHealthOutboxAge(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if details, err := Health(ctx, e.pool, time.Hour); err != nil || fmt.Sprint(details["outbox_oldest_seconds"]) != "map[]" {
		t.Fatalf("empty: %v, %v", details, err)
	}
	e.upsert(nil)
	e.enqueue(OpTeycaBlockConsent, "consent-block:1", map[string]any{"status": "blocked"})
	// Отсрочки обновляют updated_at, но не возраст ожидания.
	e.exec(`UPDATE external_call_outbox SET created_at = now() - interval '2 hours' WHERE operation = $1`, OpTeycaBlockConsent)
	details, err := Health(ctx, e.pool, time.Hour)
	ages := details["outbox_oldest_seconds"].(map[string]int64)
	if err == nil || err.Error() != "outbox pending too old or failing: teyca_block_consent" || ages[OpTeycaBlockConsent] < 7200 || ages[OpListmonkUpsert] > 5 {
		t.Fatalf("details = %v, err = %v", details, err)
	}
	e.exec(`UPDATE external_call_outbox SET status = 'dead' WHERE operation = $1`, OpTeycaBlockConsent)
	if details, err := Health(ctx, e.pool, time.Hour); err != nil || details["outbox_dead_total"] != int64(1) {
		t.Fatalf("dead: %v, %v", details, err)
	}
	// Закрытая задача, поставленная заново, ждёт с новой постановки; открытая — со старой.
	latest := func() {
		if err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
			return EnqueueLatest(ctx, tx, Task{Operation: OpTeycaBlockConsent, DedupeKey: "consent-block:1", UserID: 1, Payload: map[string]any{}})
		}); err != nil {
			t.Fatal(err)
		}
	}
	latest()
	if _, err := Health(ctx, e.pool, time.Hour); err != nil {
		t.Fatal(err)
	}
	e.exec(`UPDATE external_call_outbox SET created_at = now() - interval '2 hours' WHERE operation = $1`, OpTeycaBlockConsent)
	latest()
	if _, err := Health(ctx, e.pool, time.Hour); err == nil {
		t.Fatal("open task re-enqueued: age reset")
	}
	e.exec(`UPDATE external_call_outbox SET status = 'done' WHERE operation = $1`, OpTeycaBlockConsent)
	// Падает снова и снова: возраст свежий после каждой попытки, но число попыток подряд видно.
	e.exec(`UPDATE external_call_outbox SET status = 'failed', attempts = 12, updated_at = now() WHERE operation = $1`, OpListmonkUpsert)
	if details, err := Health(ctx, e.pool, time.Hour); err == nil || err.Error() != "outbox pending too old or failing: listmonk_upsert" ||
		details["outbox_max_attempts"].(map[string]int64)[OpListmonkUpsert] != 12 {
		t.Fatalf("failing: %v, %v", details, err)
	}
	e.exec(`UPDATE external_call_outbox SET attempts = 11 WHERE operation = $1`, OpListmonkUpsert)
	if _, err := Health(ctx, e.pool, time.Hour); err != nil {
		t.Fatal(err)
	}
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'r', 'merge:1', 'needs_review', '{"state":"needs_review"}', now(), now())`)
	if details, err := Health(ctx, e.pool, time.Hour); err == nil || details["bonus_needs_review"] != int64(1) {
		t.Fatalf("needs_review: %v, %v", details, err)
	}
}

// P2: захват потерян между CAS и POST бонуса за согласие — запрос точно не ушёл, поэтому журнал
// возвращается в pending, а не на разбор.
func TestConsentClaimLostBeforePostBackToPending(t *testing.T) {
	e := newEnv(t)
	e.exec(`CREATE FUNCTION steal() RETURNS trigger AS $$ BEGIN
		IF NEW.payload->>'state' = 'sending' THEN UPDATE external_call_outbox SET locked_by = 'other'; END IF;
		RETURN NEW; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER steal AFTER UPDATE ON bonus_accrual_log FOR EACH ROW EXECUTE FUNCTION steal()`)
	e.upsert(nil)
	e.runOnce()
	if got := e.val(`SELECT status || '/' || (payload->>'state') FROM bonus_accrual_log`); got != "pending/pending" {
		t.Fatalf("journal = %v", got)
	}
	if e.s.count("POST", "") != 0 {
		t.Fatalf("calls = %+v", e.s.calls)
	}
}

// P2: до срока задачи осталось меньше таймаута Teyca (Listmonk был медленным) — POST не отправляется,
// журнал pending, задача повторится; на разбор ничего не уходит.
func TestConsentNoPostWithoutTimeLeft(t *testing.T) {
	e := newEnv(t)
	e.d.Teyca.HTTP.Timeout = opTimeout + time.Minute
	e.upsert(nil)
	e.runOnce()
	if got := e.val(`SELECT (SELECT payload->>'state' FROM bonus_accrual_log) || '/' || status FROM external_call_outbox`); got != "pending/failed" {
		t.Fatalf("journal/task = %v", got)
	}
	if e.s.count("POST", "") != 0 {
		t.Fatalf("calls = %+v", e.s.calls)
	}
}

// P3: пользователя удалили между чтением журнала и CAS — POST по удалённой карте не уходит.
func TestMoneyStepUserDeletedBeforeCAS(t *testing.T) {
	e := newEnv(t)
	e.upsert(nil)
	e.exec(`UPDATE external_call_outbox SET status = 'processing', locked_by = 'mine', locked_at = now()`)
	var id int64
	_ = e.pool.QueryRow(context.Background(), `SELECT id FROM external_call_outbox`).Scan(&id)
	c := claim{ID: id, Token: "mine", Op: OpListmonkUpsert, UserID: 1, Payload: map[string]any{}}
	sent := false
	err := e.d.runMoneyStep(context.Background(), c, moneyStep{key: "email_consent:1", reason: "email_consent", amount: json.Number("100.0"),
		prepare: func(ctx context.Context) (any, error) {
			_, err := e.pool.Exec(ctx, `DELETE FROM users WHERE user_id = 1`)
			return json.Number("100.0"), err
		},
		send: func(context.Context, any) error { sent = true; return nil },
	})
	if err == nil || err.Error() != "journal email_consent: user deleted" || sent {
		t.Fatalf("err = %v, sent = %v", err, sent)
	}
}

// P3: subscriber_id в payload не целое — как None в Python: подписчик создаётся по email.
func TestUpsertBadSubscriberIDCreatesByEmail(t *testing.T) {
	e := newEnv(t)
	e.upsert(map[string]any{"subscriber_id": "abc"})
	e.runOnce()
	if e.lm.count("POST ") != 1 || e.val(`SELECT subscriber_id FROM listmonk_users`) != int64(501) {
		t.Fatalf("listmonk = %v", e.lm.calls)
	}
}
