package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	gosync "sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/Nikita-Silent/teyca-sync/go/internal/db"
	"github.com/Nikita-Silent/teyca-sync/go/internal/listmonk"
)

type lmList struct {
	ID                 int64  `json:"id"`
	SubscriptionStatus string `json:"subscription_status"`
	Status             string `json:"status"` // статус самого списка
}

type lmSub struct {
	ID        int64          `json:"id"`
	Email     string         `json:"email"`
	Name      string         `json:"name"`
	Status    string         `json:"status"`
	Lists     []lmList       `json:"lists"`
	Attribs   map[string]any `json:"attribs"`
	CreatedAt time.Time      `json:"created_at"`
	UpdatedAt time.Time      `json:"updated_at"`
}

// fakeLM — Listmonk 6.2 в памяти: выдача по 500 с total, list_id, query по IN (...) и email; GET по id
// (нет — 400), POST, PATCH (attribs сливаются по ключам, lists — как SQL update-subscriber-with-lists).
type fakeLM struct {
	mu      gosync.Mutex
	subs    map[int64]*lmSub
	next    int64
	gets    int
	failGet bool
	posts   int
	postErr int            // != 0: ответ на POST; -1 — оборвать соединение
	perCap  int            // != 0: Listmonk урезает per_page
	onGet   func()         // после ответа на GET
	onPost  func()         // в начале POST
	noList  map[int64]bool // таких списков в Listmonk нет: POST и PATCH их молча отбрасывают
}

func (f *fakeLM) known(lists []int64) []int64 {
	var out []int64
	for _, l := range lists {
		if !f.noList[l] {
			out = append(out, l)
		}
	}
	return out
}

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func (f *fakeLM) add(id int64, email, status string, at time.Time, lists ...lmList) *lmSub {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := &lmSub{ID: id, Email: email, Status: status, Lists: lists, Attribs: map[string]any{}, CreatedAt: at, UpdatedAt: at}
	f.subs[id] = s
	f.next = max(f.next, id)
	return s
}

func (f *fakeLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	write := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
	body, _ := io.ReadAll(r.Body)
	var in struct {
		Email   string         `json:"email"`
		Name    string         `json:"name"`
		Status  string         `json:"status"`
		Lists   []int64        `json:"lists"`
		Attribs map[string]any `json:"attribs"`
	}
	_ = json.Unmarshal(body, &in)
	set := func(s *lmSub) {
		s.Email, s.Name, s.Status, s.Attribs, s.Lists, s.UpdatedAt = in.Email, in.Name, in.Status, in.Attribs, nil, time.Now().UTC()
		for _, l := range in.Lists {
			s.Lists = append(s.Lists, lmList{ID: l, SubscriptionStatus: "confirmed", Status: "active"})
		}
	}
	switch r.Method {
	case http.MethodGet:
		f.gets++
		if f.onGet != nil {
			defer f.onGet()
		}
		if f.failGet {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		var id int64
		if _, err := fmt.Sscanf(r.URL.Path, "/api/subscribers/%d", &id); err == nil {
			if s := f.subs[id]; s != nil {
				write(s)
			} else {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = fmt.Fprintf(w, `{"message":"Subscriber (%d: ) not found"}`, id)
			}
			return
		}
		q := r.URL.Query()
		var res []*lmSub
		for _, s := range f.subs {
			if lid := q.Get("list_id"); lid != "" {
				in := false
				for _, l := range s.Lists {
					in = in || strconv.FormatInt(l.ID, 10) == lid
				}
				if !in {
					continue
				}
			}
			if !matches(q.Get("query"), s) {
				continue
			}
			res = append(res, s)
		}
		sort.Slice(res, func(i, j int) bool { return res[i].UpdatedAt.After(res[j].UpdatedAt) })
		page, _ := strconv.Atoi(q.Get("page"))
		per, _ := strconv.Atoi(q.Get("per_page"))
		if f.perCap != 0 {
			per = min(per, f.perCap)
		}
		from, to := min((page-1)*per, len(res)), min(page*per, len(res))
		write(map[string]any{"total": len(res), "results": res[from:to]})
	case http.MethodPost:
		f.posts++
		if f.onPost != nil {
			f.onPost()
		}
		if f.postErr == -1 {
			c, _, _ := w.(http.Hijacker).Hijack()
			_ = c.Close()
			return
		}
		if f.postErr != 0 {
			w.WriteHeader(f.postErr)
			return
		}
		for _, s := range f.subs {
			if s.Email == in.Email {
				w.WriteHeader(http.StatusConflict)
				return
			}
		}
		f.next++
		s := &lmSub{ID: f.next, CreatedAt: time.Now().UTC()}
		in.Lists = f.known(in.Lists)
		set(s)
		if s.Status == "" {
			s.Status = "enabled"
		}
		if s.Status == "blocklisted" {
			for i := range s.Lists {
				s.Lists[i].SubscriptionStatus = "unsubscribed"
			}
		}
		f.subs[s.ID] = s
		write(s)
	case http.MethodPatch:
		var id int64
		_, _ = fmt.Sscanf(r.URL.Path, "/api/subscribers/%d", &id)
		s := f.subs[id]
		if in.Email != "" {
			s.Email = in.Email
		}
		if in.Name != "" {
			s.Name = in.Name
		}
		if in.Status != "" {
			s.Status = in.Status
		}
		if s.Attribs == nil {
			s.Attribs = map[string]any{}
		}
		maps.Copy(s.Attribs, in.Attribs)
		if in.Lists != nil { // update-subscriber-with-lists: preconfirm, unsubscribed и confirmed не меняются
			old := map[int64]string{}
			for _, l := range s.Lists {
				old[l.ID] = l.SubscriptionStatus
			}
			s.Lists = nil
			for _, l := range f.known(in.Lists) {
				st := old[l]
				switch {
				case s.Status == "blocklisted":
					st = "unsubscribed"
				case st != "confirmed" && st != "unsubscribed":
					st = "confirmed"
				}
				s.Lists = append(s.Lists, lmList{ID: l, SubscriptionStatus: st, Status: "active"})
			}
		}
		s.UpdatedAt = time.Now().UTC()
		write(s)
	}
}

func matches(q string, s *lmSub) bool {
	switch {
	case q == "":
		return true
	case strings.HasPrefix(q, "subscribers.id IN ("):
		for _, p := range strings.Split(strings.TrimSuffix(strings.TrimPrefix(q, "subscribers.id IN ("), ")"), ",") {
			if p == strconv.FormatInt(s.ID, 10) {
				return true
			}
		}
		return false
	}
	return q == "subscribers.email='"+s.Email+"'"
}

type env struct {
	t    *testing.T
	pool *pgxpool.Pool
	lm   *fakeLM
	r    *Runner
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
	name := fmt.Sprintf("s_%d", time.Now().UnixNano())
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
	lm := &fakeLM{subs: map[int64]*lmSub{}}
	srv := httptest.NewServer(lm)
	t.Cleanup(srv.Close)
	e := &env{t: t, pool: pool, lm: lm, r: &Runner{Pool: pool, ListIDs: []int64{1}, BatchSize: 500,
		Listmonk: &listmonk.Client{BaseURL: srv.URL, User: "u", Password: "p", HTTP: &http.Client{Timeout: 5 * time.Second}}}}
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

// user заводит пользователя и, если sub != 0, маппинг на подписчика.
func (e *env) user(id int64, email string, sub int64) {
	e.t.Helper()
	e.exec(`INSERT INTO users (user_id, email, created_at, updated_at, version) VALUES ($1, NULLIF($2, ''), now(), now(), 1)`, id, email)
	if sub != 0 {
		e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, email, status, list_ids, consent_pending)
			VALUES ($1, $2, NULLIF($3, ''), 'enabled', '1', true)`, id, sub, email)
	}
}

func (e *env) consent() int {
	e.t.Helper()
	n, err := e.r.Consent(context.Background())
	if err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) watermark(source string) string {
	return fmt.Sprint(e.val(`SELECT coalesce(to_char(watermark_updated_at AT TIME ZONE 'UTC', 'HH24:MI:SS'), '-') || '/' ||
		coalesce(watermark_subscriber_id, -1) FROM sync_state WHERE source = $1`, source))
}

var target = lmList{ID: 1, SubscriptionStatus: "confirmed", Status: "active"}

// Блокировка подписчика или подписки в целевом списке: listmonk_users blocked и задача
// teyca_block_consent «один раз»; unsubscribed блокировкой не считается; в Teyca ничего не уходит.
func TestConsentBlocksOnce(t *testing.T) {
	e := newEnv(t)
	e.user(1, "a@ok.test", 11)
	e.user(2, "b@ok.test", 12)
	e.user(3, "c@ok.test", 13)
	e.lm.add(11, "a@ok.test", "blocklisted", t0, target)
	e.lm.add(12, "b@ok.test", "enabled", t0.Add(time.Second), lmList{ID: 1, SubscriptionStatus: "blocklisted", Status: "active"})
	e.lm.add(13, "c@ok.test", "enabled", t0.Add(2*time.Second), lmList{ID: 1, SubscriptionStatus: "unsubscribed", Status: "active"})
	if n := e.consent(); n != 3 {
		t.Fatalf("processed = %d", n)
	}
	got := e.val(`SELECT string_agg(user_id || ':' || status || ':' || consent_pending || ':' || (consent_checked_at IS NOT NULL), ',' ORDER BY user_id)
		FROM listmonk_users`)
	if got != "1:blocked:false:true,2:blocked:false:true,3:enabled:false:true" {
		t.Fatalf("listmonk_users = %v", got)
	}
	tasks := e.val(`SELECT string_agg(dedupe_key || ':' || (payload->>'status') || ':' || trace_id || ':' || source_event_id, ',' ORDER BY user_id)
		FROM external_call_outbox WHERE operation = 'teyca_block_consent'`)
	if tasks != "consent-block:1:blocked:consent-sync:1:11:consent-sync:11,consent-block:2:blocked:consent-sync:2:12:consent-sync:12" {
		t.Fatalf("tasks = %v", tasks)
	}
	// Повторное обнаружение той же блокировки второй задачи не создаёт.
	e.lm.subs[11].UpdatedAt = t0.Add(time.Hour)
	if n := e.consent(); n != 1 || e.val(`SELECT count(*) FROM external_call_outbox`) != int64(2) {
		t.Fatalf("processed = %d, tasks = %v", n, e.val(`SELECT count(*) FROM external_call_outbox`))
	}
	if e.watermark(sourceConsent) != "11:00:00/11" {
		t.Fatalf("watermark = %s", e.watermark(sourceConsent))
	}
}

// Закладка — пара (updated_at, id): тот же подписчик с новым updated_at обрабатывается один раз,
// а не каждый прогон (Python сравнивал только id). Без маппинга и с дублем — пропуск со сдвигом закладки.
func TestConsentWatermarkPair(t *testing.T) {
	e := newEnv(t)
	e.user(1, "a@ok.test", 11)
	e.user(2, "", 0)
	e.exec(`INSERT INTO listmonk_users (user_id, subscriber_id, consent_pending) VALUES (2, 21, true)`)
	e.lm.add(11, "a@ok.test", "enabled", t0, target)
	e.lm.add(20, "x@ok.test", "enabled", t0.Add(time.Second), target) // без маппинга
	e.consent()
	if e.watermark(sourceConsent) != "10:00:01/20" {
		t.Fatalf("watermark = %s", e.watermark(sourceConsent))
	}
	e.lm.subs[11].UpdatedAt = t0.Add(time.Minute)
	if n := e.consent(); n != 1 || e.watermark(sourceConsent) != "10:01:00/11" {
		t.Fatalf("processed = %d, watermark = %s", n, e.watermark(sourceConsent))
	}
	e.lm.subs[11].UpdatedAt = t0.Add(2 * time.Minute) // подписчик из закладки изменился снова
	if n := e.consent(); n != 1 || e.watermark(sourceConsent) != "10:02:00/11" {
		t.Fatalf("processed = %d, watermark = %s", n, e.watermark(sourceConsent))
	}
	if n := e.consent(); n != 0 {
		t.Fatalf("same subscriber processed again: %d", n)
	}
}

// Сбой на записи: остановка, закладка — до последнего успешного подписчика.
func TestConsentStopsOnFailure(t *testing.T) {
	e := newEnv(t)
	e.user(1, "a@ok.test", 11)
	e.user(2, "b@ok.test", 12)
	e.lm.add(11, "a@ok.test", "enabled", t0, target)
	e.lm.add(12, "b@ok.test", "enabled", t0.Add(time.Second), target)
	e.exec(`CREATE FUNCTION boom() RETURNS trigger AS $$ BEGIN IF NEW.user_id = 2 THEN RAISE EXCEPTION 'boom'; END IF;
		RETURN NEW; END $$ LANGUAGE plpgsql; CREATE TRIGGER boom BEFORE UPDATE ON listmonk_users FOR EACH ROW EXECUTE FUNCTION boom()`)
	if _, err := e.r.Consent(context.Background()); err == nil {
		t.Fatal("no error")
	}
	if e.watermark(sourceConsent) != "10:00:00/11" {
		t.Fatalf("watermark = %s", e.watermark(sourceConsent))
	}
}

// Выдача Listmonk постраничная: 501 подписчик — два запроса, все учтены.
func TestUpdatedReadsAllPages(t *testing.T) {
	e := newEnv(t)
	for i := int64(1); i <= 501; i++ {
		e.lm.add(i, fmt.Sprintf("u%d@ok.test", i), "enabled", t0.Add(time.Duration(i)*time.Second), target)
	}
	ds, err := e.r.Listmonk.Updated(context.Background(), 1, nil, 0, 1000)
	if err != nil || len(ds) != 501 || e.lm.gets != 2 || ds[0].ID != 1 || ds[500].ID != 501 {
		t.Fatalf("deltas = %d, gets = %d, err = %v", len(ds), e.lm.gets, err)
	}
	wm := t0.Add(500 * time.Second)
	if ds, _ := e.r.Listmonk.Updated(context.Background(), 1, &wm, 500, 10); len(ds) != 1 || ds[0].ID != 501 {
		t.Fatalf("after watermark = %+v", ds)
	}
}

// Фаза 1 reconcile: связь по attribs.user_id, иначе по email (ровно один), consent_pending=true, без бонуса;
// уже связанный пользователь не перепривязывается; blocklisted — сразу задача блокировки;
// занятый другим маппингом email — без маппинга, закладка сдвигается. Неоднозначный email в users
// невозможен: там уникальный индекс lower(trim(email)).
func TestReconcileMapsUnmappedSubscribers(t *testing.T) {
	e := newEnv(t)
	e.user(1, "", 0)
	e.user(2, "B@ok.test", 0)
	e.user(3, "dup@ok.test", 0)
	e.user(5, "taken@ok.test", 0)
	e.user(6, "x@ok.test", 66)
	e.exec(`UPDATE listmonk_users SET email = 'taken@ok.test' WHERE user_id = 6`)
	s := e.lm.add(31, "A@ok.test", "enabled", t0, target)
	s.Attribs = map[string]any{"user_id": "1", "big": json.Number("12345678901234567890")}
	s = e.lm.add(32, "b@ok.test", "blocklisted", t0.Add(time.Second), target)
	s.Attribs = map[string]any{"user_id": 99} // такого пользователя нет — по email
	e.lm.add(33, "dup@ok.test", "enabled", t0.Add(2*time.Second), target)
	e.lm.add(34, "taken@ok.test", "enabled", t0.Add(3*time.Second), target)
	e.lm.add(66, "x@ok.test", "enabled", t0.Add(4*time.Second), target)
	e.user(7, "y@ok.test", 77) // уже связан с другим подписчиком — не перепривязывается
	e.lm.add(77, "y@ok.test", "enabled", t0.Add(-time.Hour), target)
	s = e.lm.add(78, "other@ok.test", "enabled", t0.Add(5*time.Second), target)
	s.Attribs = map[string]any{"user_id": 7}
	n, err := e.r.Reconcile(context.Background())
	if err != nil || n != 3 {
		t.Fatalf("restored = %d, err = %v", n, err)
	}
	got := e.val(`SELECT string_agg(user_id || ':' || subscriber_id || ':' || coalesce(email, '-') || ':' || status || ':' ||
		consent_pending || ':' || list_ids, ',' ORDER BY user_id) FROM listmonk_users`)
	if got != "1:31:a@ok.test:enabled:true:1,2:32:b@ok.test:blocklisted:true:1,3:33:dup@ok.test:enabled:true:1,6:66:taken@ok.test:enabled:true:1,"+
		"7:77:y@ok.test:enabled:true:1" {
		t.Fatalf("listmonk_users = %v", got)
	}
	if a := e.val(`SELECT attributes->>'big' FROM listmonk_users WHERE user_id = 1`); a != "12345678901234567890" {
		t.Fatalf("attribs = %v", a)
	}
	if e.watermark(sourceReconcile) != "10:00:05/78" {
		t.Fatalf("watermark = %s", e.watermark(sourceReconcile))
	}
	// Привязанный blocklisted-подписчик — блокировка в Teyca тем же ключом, что у consent-sync.
	tasks := e.val(`SELECT string_agg(operation || ':' || dedupe_key || ':' || (payload->>'status') || ':' || trace_id, ',')
		FROM external_call_outbox`)
	if tasks != "teyca_block_consent:consent-block:2:blocked:reconcile:2:32" {
		t.Fatalf("tasks = %v", tasks)
	}
}

// Фаза 2: подписчик маппинга пропал в Listmonk — создаётся заново со статусом из маппинга (как в проде
// до Н4), маппинг переписывается и consent_pending=true. Закладка — по user_id, пустой пакет — новый круг.
func TestReconcileRestoresMissingSubscriber(t *testing.T) {
	e := newEnv(t)
	e.user(1, "a@ok.test", 11)
	e.user(2, "b@ok.test", 500)
	e.exec(`UPDATE listmonk_users SET status = 'blocked', list_ids = '1,2', attributes = '{"fio":"Ann"}', consent_pending = false
		WHERE user_id = 2`)
	e.lm.add(11, "a@ok.test", "enabled", t0, target)
	e.lm.next = 600
	n, err := e.r.Reconcile(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("restored = %d, err = %v", n, err)
	}
	s := e.lm.subs[601]
	if s == nil || s.Email != "b@ok.test" || s.Status != "blocklisted" || s.Name != "Ann" || len(s.Lists) != 2 {
		t.Fatalf("restored subscriber = %+v", s)
	}
	if got := e.val(`SELECT subscriber_id || ':' || status || ':' || consent_pending FROM listmonk_users WHERE user_id = 2`); got != "601:blocklisted:true" {
		t.Fatalf("mapping = %v", got)
	}
	if e.watermark(sourceConsistency) != "-/2" {
		t.Fatalf("watermark = %s", e.watermark(sourceConsistency))
	}
	if _, err := e.r.Reconcile(context.Background()); err != nil || e.watermark(sourceConsistency) != "-/0" {
		t.Fatalf("new round: %v, %s", err, e.watermark(sourceConsistency))
	}
}

// Два пропавших подписчика в пакете, у первого сохранён удалённый сторонний список: он не мешает
// восстановлению, проход доходит до второго. Нет обязательного списка — сбой каждого подписчика по
// отдельности (ErrIncomplete), закладка идёт дальше, проход не обрывается.
func TestReconcileRestoreForeignListGoneAndIncomplete(t *testing.T) {
	e := newEnv(t)
	e.user(2, "b@ok.test", 500)
	e.user(3, "c@ok.test", 501)
	e.exec(`UPDATE listmonk_users SET list_ids = '1,77' WHERE user_id = 2`)
	e.lm.noList = map[int64]bool{77: true}
	e.lm.next = 600
	if n, err := e.r.Reconcile(context.Background()); err != nil || n != 2 {
		t.Fatalf("restored = %d, err = %v", n, err)
	}
	if got := e.val(`SELECT string_agg(user_id || ':' || subscriber_id || ':' || list_ids, ',' ORDER BY user_id) FROM listmonk_users`); got != "2:601:1,3:602:1" {
		t.Fatalf("mappings = %v", got)
	}
	e2 := newEnv(t)
	e2.user(2, "b@ok.test", 500)
	e2.user(3, "c@ok.test", 501)
	e2.lm.noList = map[int64]bool{1: true}
	if n, err := e2.r.Reconcile(context.Background()); err != nil || n != 0 || e2.lm.posts != 2 {
		t.Fatalf("restored = %d, posts = %d, err = %v", n, e2.lm.posts, err)
	}
	if e2.watermark(sourceConsistency) != "-/3" {
		t.Fatalf("watermark = %s", e2.watermark(sourceConsistency))
	}
}

// Пока идёт запрос восстановления, маппинг пользователя не меняется (inbox ждёт конца запроса).
func TestReconcileRestoreHoldsMapping(t *testing.T) {
	e := newEnv(t)
	e.user(2, "b@ok.test", 500)
	e.lm.next = 600
	var changed error
	e.lm.onPost = func() {
		ctx := context.Background()
		changed = pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '300ms'`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `UPDATE listmonk_users SET subscriber_id = 777 WHERE user_id = 2`)
			return err
		})
	}
	if n, err := e.r.Reconcile(context.Background()); err != nil || n != 1 {
		t.Fatalf("restored = %d, err = %v", n, err)
	}
	if changed == nil || !strings.Contains(changed.Error(), "55P03") {
		t.Fatalf("mapping changed during POST: %v", changed)
	}
	if got := e.val(`SELECT subscriber_id FROM listmonk_users WHERE user_id = 2`); got != int64(601) {
		t.Fatalf("mapping = %v", got)
	}
}

// Listmonk недоступен: фаза 1 пропускает список, фаза 2 — пакет; прогон без ошибки, закладки на месте.
func TestReconcileListmonkDown(t *testing.T) {
	e := newEnv(t)
	e.user(1, "a@ok.test", 11)
	e.lm.failGet = true
	if n, err := e.r.Reconcile(context.Background()); err != nil || n != 0 {
		t.Fatalf("n = %d, err = %v", n, err)
	}
	if e.watermark(sourceReconcile) != "-/-1" || e.watermark(sourceConsistency) != "-/-1" {
		t.Fatalf("watermarks = %s, %s", e.watermark(sourceReconcile), e.watermark(sourceConsistency))
	}
	if e.val(`SELECT subscriber_id FROM listmonk_users`) != int64(11) {
		t.Fatal("mapping changed")
	}
}

// Пользователя удалили, пока шла проверка в Listmonk: подписчик не пересоздаётся и не считается восстановленным.
func TestReconcileSkipsUserDeletedDuringCheck(t *testing.T) {
	e := newEnv(t)
	e.user(1, "a@ok.test", 11)
	e.lm.onGet = func() { // первый GET — фаза 1, второй — проверка пакета в фазе 2
		if e.lm.gets == 2 {
			e.exec(`DELETE FROM listmonk_users WHERE user_id = 1`)
		}
	}
	if n, err := e.r.Reconcile(context.Background()); err != nil || n != 0 || e.lm.posts != 0 {
		t.Fatalf("restored = %d, posts = %d, err = %v", n, e.lm.posts, err)
	}
	if e.watermark(sourceConsistency) != "-/1" {
		t.Fatalf("watermark = %s", e.watermark(sourceConsistency))
	}
}

// Обрыв соединения на восстановлении останавливает проход (закладка — до последнего успешного);
// ответ 4xx по одной строке — нет.
func TestReconcileRestoreTransportErrorStops(t *testing.T) {
	e := newEnv(t)
	e.user(1, "a@ok.test", 11)
	e.user(2, "b@ok.test", 12)
	e.user(3, "c@ok.test", 13)
	e.lm.add(11, "a@ok.test", "enabled", t0, target)
	e.lm.postErr = -1
	n, err := e.r.Reconcile(context.Background())
	e.lm.mu.Lock() // клиент видит обрыв раньше, чем обработчик отпускает мьютекс
	defer e.lm.mu.Unlock()
	if err != nil || n != 0 || e.lm.posts != 1 {
		t.Fatalf("restored = %d, posts = %d, err = %v", n, e.lm.posts, err)
	}
	if e.watermark(sourceConsistency) != "-/1" {
		t.Fatalf("watermark = %s", e.watermark(sourceConsistency))
	}
	e.lm.posts, e.lm.postErr = 0, http.StatusUnprocessableEntity
	e.lm.mu.Unlock()
	_, err = e.r.Reconcile(context.Background())
	e.lm.mu.Lock()
	if err != nil || e.lm.posts != 2 {
		t.Fatalf("posts = %d, err = %v", e.lm.posts, err)
	}
}

// Из большого пакета в Listmonk не нашлось ни одного — сбой выдачи, а не массовое удаление: без восстановления.
func TestReconcileAllMissingSuspicious(t *testing.T) {
	e := newEnv(t)
	for i := int64(1); i <= suspiciousBatch; i++ {
		e.user(i, fmt.Sprintf("u%d@ok.test", i), 100+i)
	}
	if n, err := e.r.Reconcile(context.Background()); err != nil || n != 0 || e.lm.posts != 0 {
		t.Fatalf("restored = %d, posts = %d, err = %v", n, e.lm.posts, err)
	}
	if e.watermark(sourceConsistency) != "-/-1" {
		t.Fatalf("watermark = %s", e.watermark(sourceConsistency))
	}
}

// Listmonk урезал per_page, а страницы сдвинулись между запросами: читаем до total по факту, без повторов.
func TestUpdatedShortPagesNoDuplicates(t *testing.T) {
	e := newEnv(t)
	for i := int64(1); i <= 3; i++ {
		e.lm.add(i, fmt.Sprintf("u%d@ok.test", i), "enabled", t0.Add(time.Duration(i)*time.Second), target)
	}
	e.lm.perCap = 2
	ds, err := e.r.Listmonk.Updated(context.Background(), 1, nil, 0, 1000)
	if err != nil || len(ds) != 3 || e.lm.gets != 2 {
		t.Fatalf("deltas = %d, gets = %d, err = %v", len(ds), e.lm.gets, err)
	}
	e.lm.gets = 0
	e.lm.onGet = func() { e.lm.subs[1].UpdatedAt = t0.Add(time.Hour) } // 1 уходит в начало: 2 попадёт на вторую страницу снова
	ds, err = e.r.Listmonk.Updated(context.Background(), 1, nil, 0, 1000)
	seen := map[int64]bool{}
	for _, d := range ds {
		if seen[d.ID] {
			t.Fatalf("duplicate %d in %+v", d.ID, ds)
		}
		seen[d.ID] = true
	}
	if err != nil || e.lm.gets != 2 {
		t.Fatalf("gets = %d, err = %v", e.lm.gets, err)
	}
}

// Email в users с пробелами по краям находится по выражению уникального индекса lower(trim(email)).
func TestReconcileMapsByTrimmedEmail(t *testing.T) {
	e := newEnv(t)
	e.user(1, " C@ok.test ", 0)
	e.lm.add(31, "c@ok.test", "enabled", t0, target)
	if _, err := e.r.Reconcile(context.Background()); err != nil || e.val(`SELECT count(*) FROM listmonk_users WHERE user_id = 1`) != int64(1) {
		t.Fatalf("err = %v", err)
	}
}

// Прогон с работой не идёт подряд без паузы.
func TestLoopPausesBetweenBusyRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	runs, beats, oks := 0, 0, 0
	Loop(ctx, "t", time.Hour, func() { beats++ }, func() { oks++ }, func(context.Context) (int, error) { runs++; return 1, nil })
	if runs != 2 || beats != 2 || oks != 2 {
		t.Fatalf("runs = %d, beats = %d, oks = %d", runs, beats, oks)
	}
}

// Прогон с ошибкой (Listmonk недоступен): цикл жив, но отметки успеха нет.
func TestLoopFailedRunNoSuccessBeat(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	beats, oks := 0, 0
	Loop(ctx, "t", 50*time.Millisecond, func() { beats++ }, func() { oks++ },
		func(context.Context) (int, error) { return 0, errors.New("listmonk down") })
	if beats < 2 || oks != 0 {
		t.Fatalf("beats = %d, oks = %d", beats, oks)
	}
}

// Время Listmonk с наносекундами: закладка хранится с точностью до микросекунд, поэтому сравнение идёт
// в той же точности и прогон не застревает на одном подписчике. Два id в одной микросекунде при batch=1.
func TestConsentWatermarkMicroseconds(t *testing.T) {
	e := newEnv(t)
	e.r.BatchSize = 1
	e.user(1, "a@ok.test", 11)
	e.user(2, "b@ok.test", 12)
	e.user(3, "c@ok.test", 22)
	e.lm.add(11, "a@ok.test", "enabled", t0.Add(time.Nanosecond), target)
	e.lm.add(12, "b@ok.test", "enabled", t0.Add(2*time.Nanosecond), target)
	e.lm.add(22, "c@ok.test", "blocklisted", t0.Add(time.Second), target)
	for range 3 {
		e.consent()
	}
	if got := e.val(`SELECT count(*) FROM external_call_outbox WHERE dedupe_key = 'consent-block:3'`); got != int64(1) {
		t.Fatalf("block of the third subscriber = %v, watermark %s", got, e.watermark(sourceConsent))
	}
	if got := e.val(`SELECT count(*) FROM listmonk_users WHERE consent_pending`); got != int64(0) {
		t.Fatalf("unchecked = %v", got)
	}
}

// Восстановление пропавшего подписчика: email теперь у живого заблокированного подписчика другого
// пользователя — его статус не меняется, маппинг прежний.
func TestRestoreDoesNotChangeLiveSubscriberOfAnotherUser(t *testing.T) {
	e := newEnv(t)
	e.user(1, "a@ok.test", 11)
	e.user(2, "b@ok.test", 22)
	e.exec(`UPDATE listmonk_users SET email = NULL WHERE user_id = 2`)
	e.exec(`UPDATE listmonk_users SET email = 'b@ok.test' WHERE user_id = 1`)
	e.lm.add(22, "b@ok.test", "blocklisted", t0, target)
	if _, err := e.r.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := e.lm.subs[22]; got.Status != "blocklisted" || !got.UpdatedAt.Equal(t0) {
		t.Fatalf("live subscriber changed: %+v", got)
	}
	if got := e.val(`SELECT string_agg(user_id || ':' || subscriber_id, ',' ORDER BY user_id) FROM listmonk_users`); got != "1:11,2:22" {
		t.Fatalf("mapping = %v", got)
	}
}

// Пропавший подписчик, email которого у живой непривязанной заблокированной записи: она привязывается
// с фактическим статусом (без PUT статуса), и блокировка в Teyca ставится той же транзакцией.
func TestRestoreAdoptsLiveBlockedSubscriber(t *testing.T) {
	e := newEnv(t)
	e.user(1, "a@ok.test", 11)
	s := e.lm.add(33, "a@ok.test", "blocklisted", t0, target)
	before := s.UpdatedAt
	if _, err := e.r.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := e.val(`SELECT subscriber_id || ':' || status FROM listmonk_users WHERE user_id = 1`); got != "33:blocklisted" {
		t.Fatalf("mapping = %v", got)
	}
	if e.lm.subs[33].Status != "blocklisted" {
		t.Fatalf("status changed: %+v (before %v)", e.lm.subs[33], before)
	}
	if got := e.val(`SELECT count(*) FROM external_call_outbox WHERE dedupe_key = 'consent-block:1'`); got != int64(1) {
		t.Fatalf("block task = %v", got)
	}
}
