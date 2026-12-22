package listmonk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type subList struct {
	ID                 int64  `json:"id"`
	SubscriptionStatus string `json:"subscription_status"`
}

type sub struct {
	ID      int64          `json:"id"`
	Email   string         `json:"email"`
	Name    string         `json:"name"`
	Status  string         `json:"status"`
	Lists   []subList      `json:"lists"`
	Attribs map[string]any `json:"attribs"`
}

// fake — Listmonk 6.2 в памяти (cmd/subscribers.go v6.2.0): GET по id (нет — 400) и по query email, POST,
// PATCH (только присланные поля, attribs сливаются по ключам, lists — SQL update-subscriber-with-lists),
// DELETE; журнал запросов «METHOD path тело».
type fake struct {
	mu         sync.Mutex
	subs       map[int64]*sub
	next       int64
	calls      []string
	patchErr   func(id int64) (int, string) // ответ на PATCH вместо записи
	onPatch    func(s *sub)                 // перед применением PATCH (под блокировкой фейка)
	afterPatch func(id int64)               // после применения PATCH
	noList     map[int64]bool               // таких списков в Listmonk нет
	noManage   map[int64]bool               // на эти списки у API-пользователя нет manage (роль на списки)
}

// usable — списки, которые Listmonk примет от API-пользователя: существующие и с правом manage.
func (f *fake) usable(lists []int64) []int64 {
	var out []int64
	for _, l := range lists {
		if !f.noList[l] && !f.noManage[l] {
			out = append(out, l)
		}
	}
	return out
}

func newFake(t *testing.T) (*fake, *Client) {
	f := &fake{subs: map[int64]*sub{}, next: 100}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, &Client{BaseURL: srv.URL, User: "api", Password: "pw", HTTP: &http.Client{Timeout: 5 * time.Second}}
}

// add — подписчик с подписками «id:статус» (без статуса — confirmed).
func (f *fake) add(email, status string, lists ...string) int64 {
	f.next++
	s := &sub{ID: f.next, Email: email, Status: status, Attribs: map[string]any{}}
	for _, l := range lists {
		var id int64
		st := "confirmed"
		if n, _ := fmt.Sscanf(l, "%d:%s", &id, &st); n == 0 {
			panic(l)
		}
		s.Lists = append(s.Lists, subList{id, st})
	}
	f.subs[s.ID] = s
	return s.ID
}

func (s *sub) setList(id int64, status string) {
	for i := range s.Lists {
		if s.Lists[i].ID == id {
			s.Lists[i].SubscriptionStatus = status
			return
		}
	}
	s.Lists = append(s.Lists, subList{id, status})
	sort.Slice(s.Lists, func(i, j int) bool { return s.Lists[i].ID < s.Lists[j].ID })
}

func (s *sub) lists() string {
	var out []string
	for _, l := range s.Lists {
		out = append(out, fmt.Sprintf("%d:%s", l.ID, l.SubscriptionStatus))
	}
	return strings.Join(out, " ")
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	f.calls = append(f.calls, r.Method+" "+r.URL.Path+" "+string(body))
	if u, p, ok := r.BasicAuth(); !ok || u != "api" || p != "pw" {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	write := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
	var in struct {
		Email   *string        `json:"email"`
		Name    *string        `json:"name"`
		Status  *string        `json:"status"`
		Lists   *[]int64       `json:"lists"`
		Attribs map[string]any `json:"attribs"`
		Pre     bool           `json:"preconfirm_subscriptions"`
		IDs     []int64        `json:"ids"`
		Action  string         `json:"action"`
		Targets []int64        `json:"target_list_ids"`
	}
	_ = json.Unmarshal(body, &in)
	var id int64
	_, idErr := fmt.Sscanf(r.URL.Path, "/api/subscribers/%d", &id)
	emailTaken := func(email string, self int64) bool {
		for _, s := range f.subs {
			if s.Email == email && s.ID != self {
				return true
			}
		}
		return false
	}
	switch {
	case r.Method == http.MethodGet && idErr == nil:
		if f.subs[id] == nil {
			w.WriteHeader(http.StatusBadRequest) // core.GetSubscriber: "{subscriber} (%d: %s%s)" + notFound
			_, _ = fmt.Fprintf(w, `{"message":"Подписчик (%d: ) не найдено"}`, id)
			return
		}
		write(f.subs[id])
	case r.Method == http.MethodGet:
		q := r.URL.Query().Get("query")
		res := []*sub{}
		for _, s := range f.subs {
			if q == "subscribers.email='"+strings.ReplaceAll(s.Email, "'", "''")+"'" {
				res = append(res, s)
			}
		}
		write(map[string]any{"results": res})
	case r.Method == http.MethodPost:
		if emailTaken(*in.Email, 0) {
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"message":"E-mail already exists."}`)
			return
		}
		f.next++
		s := &sub{ID: f.next, Email: *in.Email, Name: *in.Name, Status: *in.Status, Attribs: in.Attribs}
		st := "unconfirmed"
		switch {
		case s.Status == "blocklisted":
			st = "unsubscribed"
		case in.Pre:
			st = "confirmed"
		}
		for _, l := range f.usable(*in.Lists) {
			s.setList(l, st)
		}
		f.subs[s.ID] = s
		write(s)
	case r.Method == http.MethodPatch:
		s := f.subs[id]
		if f.patchErr != nil {
			if code, text := f.patchErr(id); code != 0 {
				w.WriteHeader(code)
				_, _ = io.WriteString(w, text)
				return
			}
		}
		if in.Email != nil && emailTaken(*in.Email, id) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"message":"Error updating Subscriber: pq: duplicate key value violates unique constraint \"subscribers_email_key\"."}`)
			return
		}
		if in.Email != nil {
			s.Email = *in.Email
		}
		if in.Name != nil {
			s.Name = *in.Name
		}
		if in.Status != nil {
			s.Status = *in.Status
		}
		if f.onPatch != nil {
			f.onPatch(s)
		}
		maps.Copy(s.Attribs, in.Attribs)
		if in.Lists != nil { // overwriteSubs, queries/subscribers.sql update-subscriber-with-lists
			ids := f.usable(*in.Lists)
			kept := s.Lists[:0]
			for _, l := range s.Lists { // удаление — только в пределах списков с manage
				if f.noManage[l.ID] || slices.Contains(ids, l.ID) {
					kept = append(kept, l)
				}
			}
			s.Lists = kept
			for _, l := range ids {
				cur := ""
				for _, x := range s.Lists {
					if x.ID == l {
						cur = x.SubscriptionStatus
					}
				}
				switch {
				case s.Status == "blocklisted":
					s.setList(l, "unsubscribed")
				case cur == "confirmed" || cur == "unsubscribed": // allowResubscribe=false
				case in.Pre:
					s.setList(l, "confirmed")
				default:
					s.setList(l, "unconfirmed")
				}
			}
		}
		write(s)
		if f.afterPatch != nil {
			f.afterPatch(id)
		}
	case r.Method == http.MethodDelete:
		if f.subs[id] == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		delete(f.subs, id)
		write(true)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestCreate(t *testing.T) {
	f, c := newFake(t)
	st, err := c.Upsert(context.Background(), " A@Ok.Test ", []int64{2, 1, 2, 0}, map[string]any{"first_name": "Ann", "last_name": "Lee"}, nil, noCheck)
	if err != nil {
		t.Fatal(err)
	}
	if st.ID != 101 || st.Status != "enabled" || fmt.Sprint(st.ListIDs) != "[1 2]" {
		t.Fatalf("state = %+v", st)
	}
	if !strings.Contains(f.calls[0], `"email":"a@ok.test"`) || !strings.Contains(f.calls[0], `"name":"Lee Ann"`) ||
		!strings.Contains(f.calls[0], `"preconfirm_subscriptions":false`) || !strings.Contains(f.calls[0], `"lists":[1,2]`) {
		t.Fatalf("create = %s", f.calls[0])
	}
}

// Обновление: один PATCH с lists = текущие ∪ целевые, без status; blocklist не снимается, подписки
// заблокированного — unsubscribed.
func TestUpdateKeepsStatusAndForeignLists(t *testing.T) {
	f, c := newFake(t)
	id := f.add("a@ok.test", "blocklisted", "5")
	st, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, map[string]any{"fio": "Ann Lee"}, &id, noCheck)
	if err != nil {
		t.Fatal(err)
	}
	patch := f.calls[1]
	if !strings.HasPrefix(patch, fmt.Sprintf("PATCH /api/subscribers/%d ", id)) || !strings.Contains(patch, `"lists":[1,5]`) ||
		strings.Contains(patch, `"status"`) || !strings.Contains(patch, `"preconfirm_subscriptions":true`) || !strings.Contains(patch, `"name":"Ann Lee"`) {
		t.Fatalf("patch = %s", patch)
	}
	if len(f.calls) != 3 { // GET, PATCH, GET
		t.Fatalf("calls = %v", f.calls)
	}
	if st.ID != id || st.Status != "blocklisted" || !st.Blocked || fmt.Sprint(st.ListIDs) != "[1 5]" || f.subs[id].lists() != "1:unsubscribed 5:unsubscribed" {
		t.Fatalf("state = %+v, lists = %s", st, f.subs[id].lists())
	}
}

// Статусы подписок — как у прежнего PUT с preconfirm: новые и unconfirmed — confirmed, unsubscribed остаётся.
func TestUpdateListStatuses(t *testing.T) {
	f, c := newFake(t)
	id := f.add("a@ok.test", "enabled", "1:unconfirmed", "2:unsubscribed", "4:confirmed")
	if _, err := c.Upsert(context.Background(), "a@ok.test", []int64{1, 2, 3, 4}, nil, &id, noCheck); err != nil {
		t.Fatal(err)
	}
	if got := f.subs[id].lists(); got != "1:confirmed 2:unsubscribed 3:confirmed 4:confirmed" {
		t.Fatalf("lists = %s, calls = %v", got, f.calls)
	}
}

// Человек отписался между нашим GET и PATCH: подписка не восстанавливается.
func TestUnsubscribeBetweenGetAndWriteKept(t *testing.T) {
	f, c := newFake(t)
	id := f.add("a@ok.test", "enabled", "1:unconfirmed")
	f.onPatch = func(s *sub) { s.setList(1, "unsubscribed") }
	if _, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &id, noCheck); err != nil {
		t.Fatal(err)
	}
	if got := f.subs[id].lists(); got != "1:unsubscribed" {
		t.Fatalf("lists = %s", got)
	}
}

// Чужой список без права manage остаётся как был; целевой список без manage или несуществующий не ломает
// запись (нет 500), но итог без него — ошибка до маппинга и бонуса.
func TestForeignAndMissingLists(t *testing.T) {
	f, c := newFake(t)
	f.noManage = map[int64]bool{5: true, 6: true}
	f.noList = map[int64]bool{3: true}
	id := f.add("a@ok.test", "enabled", "1", "5:unconfirmed")
	if _, err := c.Upsert(context.Background(), "a@ok.test", []int64{1, 2}, map[string]any{"fio": "Ann"}, &id, noCheck); err != nil {
		t.Fatal(err)
	}
	if got := f.subs[id].lists(); got != "1:confirmed 2:confirmed 5:unconfirmed" {
		t.Fatalf("lists = %s", got)
	}
	for _, missing := range []int64{3, 6} {
		_, err := c.Upsert(context.Background(), "a@ok.test", []int64{1, missing}, map[string]any{"fio": fmt.Sprint("Ann ", missing)}, &id, noCheck)
		if !errors.Is(err, ErrIncomplete) || !strings.Contains(err.Error(), fmt.Sprintf("lacks target lists [%d]", missing)) {
			t.Fatalf("list %d: err = %v", missing, err)
		}
		if f.subs[id].Name != fmt.Sprint("Ann ", missing) || !strings.Contains(f.subs[id].lists(), "5:unconfirmed") {
			t.Fatalf("list %d: sub = %+v", missing, f.subs[id])
		}
	}
}

// attribs: наши ключи перезаписываются, управляемые, пропавшие у Teyca, — null, ручные остаются;
// управляемый ключ, которого нет нигде, не шлётся.
func TestUpdateMergesAttribs(t *testing.T) {
	f, c := newFake(t)
	id := f.add("a@ok.test", "enabled", "1")
	f.subs[id].Attribs = map[string]any{"manual": "x", "a": 1.0, "city": "Msk", "phone": "1", "gender": nil}
	if _, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, map[string]any{"a": 2, "b": "y", "phone": "2"}, &id, noCheck); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.calls[1], `"attribs":{"a":2,"b":"y","city":null,"phone":"2"}`) ||
		fmt.Sprint(f.subs[id].Attribs) != "map[a:2 b:y city:<nil> gender:<nil> manual:x phone:2]" {
		t.Fatalf("patch = %s, attribs = %v", f.calls[1], f.subs[id].Attribs)
	}
}

// Подписчик пропал сразу после записи — ошибка для повтора, а не синтетический успех.
func TestDisappearedAfterWriteFails(t *testing.T) {
	f, c := newFake(t)
	id := f.add("a@ok.test", "enabled", "1")
	f.afterPatch = func(id int64) { delete(f.subs, id) }
	if _, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &id, noCheck); !errors.Is(err, ErrIncomplete) || !strings.Contains(err.Error(), "disappeared") {
		t.Fatalf("err = %v", err)
	}
}

// 409 на создание: подписчик с этим email уже есть — обновить его.
func TestCreateConflictUpdatesByEmail(t *testing.T) {
	f, c := newFake(t)
	id := f.add("o'neil@ok.test", "enabled", "3")
	st, err := c.Upsert(context.Background(), "o'neil@ok.test", []int64{1}, nil, nil, noCheck)
	if err != nil || st.ID != id || fmt.Sprint(st.ListIDs) != "[1 3]" {
		t.Fatalf("state = %+v, err = %v, calls = %v", st, err, f.calls)
	}
}

// Сохранённый subscriber_id указывает на чужую запись: email занят — PATCH отвечает 500 с текстом Postgres
// (так в 6.2); обновляется подписчик с этим email, его id и возвращается, старая запись не меняется.
func TestUpdateConflictFallsBackToEmail(t *testing.T) {
	f, c := newFake(t)
	stale := f.add("old@ok.test", "enabled", "1")
	owner := f.add("a@ok.test", "blocklisted", "1:unsubscribed")
	st, err := c.Upsert(context.Background(), "a@ok.test", []int64{1, 2}, nil, &stale, noCheck)
	if err != nil || st.ID != owner || !st.Existing || st.Status != "blocklisted" {
		t.Fatalf("state = %+v, err = %v", st, err)
	}
	if f.subs[stale].Email != "old@ok.test" || f.subs[owner].lists() != "1:unsubscribed 2:unsubscribed" {
		t.Fatalf("stale = %+v, owner lists = %s", f.subs[stale], f.subs[owner].lists())
	}
}

// Подписчика с сохранённым id удалили в Listmonk (GET по id — 400 в 6.2) — создаётся заново по email,
// как в проде (до Н4).
func TestMissingSubscriberRecreated(t *testing.T) {
	f, c := newFake(t)
	gone := int64(7)
	st, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &gone, noCheck)
	if err != nil || st.ID == gone || st.ID == 0 || !strings.HasPrefix(f.calls[0], "GET /api/subscribers/7 ") || !strings.HasPrefix(f.calls[1], "POST ") {
		t.Fatalf("state = %+v, err = %v, calls = %v", st, err, f.calls)
	}
	// Неположительный id не запрашивается — сразу создание (адрес уже занят — привязка найденного).
	f.calls = nil
	zero := int64(0)
	if st, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &zero, noCheck); err != nil || !st.Existing || !strings.HasPrefix(f.calls[0], "POST ") {
		t.Fatalf("state = %+v, err = %v, calls = %v", st, err, f.calls)
	}
}

// 400 не от Listmonk (прокси) и 404 — ошибка, а не «подписчика удалили».
func TestUnrecognizedNotFoundIsError(t *testing.T) {
	for _, resp := range []struct {
		code int
		body string
	}{{400, "<html>Bad Request</html>"}, {400, `{"message":"Bad Request"}`}, {400, `{"message":"Subscriber (8: ) not found"}`},
		{404, `{"message":"Not Found"}`}} {
		var posts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				posts.Add(1)
			}
			w.WriteHeader(resp.code)
			_, _ = io.WriteString(w, resp.body)
		}))
		c := &Client{BaseURL: srv.URL, User: "api", Password: "pw", HTTP: &http.Client{Timeout: 5 * time.Second}}
		id := int64(7)
		_, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &id, noCheck)
		srv.Close()
		if err == nil || posts.Load() != 0 {
			t.Fatalf("%d: err = %v, posts = %d", resp.code, err, posts.Load())
		}
	}
}

// Restore создаёт подписчика сразу с желаемым статусом. Частичный POST (нет обязательного списка) — ошибка;
// повтор после исправления находит созданную запись по email и оставляет её blocklisted. Дополнительный
// несуществующий список не мешает.
func TestRestoreCreatesWithDesiredStatus(t *testing.T) {
	f, c := newFake(t)
	f.noList = map[int64]bool{3: true, 9: true}
	_, err := c.Restore(context.Background(), "a@ok.test", []int64{1, 3}, nil, nil, "blocked", noCheck)
	if !errors.Is(err, ErrIncomplete) || !strings.Contains(f.calls[0], `"status":"blocklisted"`) {
		t.Fatalf("err = %v, calls = %v", err, f.calls)
	}
	delete(f.noList, 3)
	st, err := c.Restore(context.Background(), "a@ok.test", []int64{1, 3}, []int64{9}, nil, "blocked", noCheck)
	if err != nil || !st.Existing || st.Status != "blocklisted" || f.subs[st.ID].lists() != "1:unsubscribed 3:unsubscribed" {
		t.Fatalf("state = %+v, err = %v, lists = %s", st, err, f.subs[st.ID].lists())
	}
	st, err = c.Restore(context.Background(), "b@ok.test", []int64{1}, []int64{9}, nil, "enabled", noCheck)
	if err != nil || st.Existing || st.Status != "enabled" || f.subs[st.ID].lists() != "1:unconfirmed" {
		t.Fatalf("state = %+v, err = %v", st, err)
	}
}

// 500 с нарушением другого уникального ограничения — не конфликт email.
func TestNonEmailUniqueViolationNotConflict(t *testing.T) {
	f, c := newFake(t)
	id := f.add("a@ok.test", "enabled", "1")
	f.patchErr = func(int64) (int, string) {
		return 500, `{"message":"pq: duplicate key value violates unique constraint \"subscribers_uuid_key\""}`
	}
	_, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &id, noCheck)
	var le *Error
	if !errors.As(err, &le) || le.Conflict || len(f.calls) != 2 {
		t.Fatalf("err = %v, calls = %v", err, f.calls)
	}
}

// 409 на PATCH (не от Listmonk: прокси) — не конфликт email, поиска по email нет.
func TestPatch409NotEmailConflict(t *testing.T) {
	f, c := newFake(t)
	id := f.add("a@ok.test", "enabled", "1")
	f.patchErr = func(int64) (int, string) { return 409, `{"message":"conflict"}` }
	_, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &id, noCheck)
	var le *Error
	if !errors.As(err, &le) || le.Conflict || len(f.calls) != 2 {
		t.Fatalf("err = %v, calls = %v", err, f.calls)
	}
}

// Ошибки: только действие и статус — без email и тела ответа.
func TestErrorsCarryNoPII(t *testing.T) {
	f, c := newFake(t)
	f.patchErr = func(int64) (int, string) { return 500, "a@ok.test failed" }
	id := f.add("a@ok.test", "enabled", "1")
	_, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &id, noCheck)
	var le *Error
	if !errors.As(err, &le) || le.Conflict || err.Error() != "listmonk update_subscriber: status 500" {
		t.Fatalf("err = %v", err)
	}
	c.Password = "wrong"
	if _, err := c.Upsert(context.Background(), "b@ok.test", []int64{1}, nil, nil, noCheck); err == nil || strings.Contains(err.Error(), "ok.test") {
		t.Fatalf("err = %v", err)
	}
	if _, err := c.Upsert(context.Background(), "b@ok.test", nil, nil, nil, noCheck); err == nil {
		t.Fatal("empty list ids accepted")
	}
}

// Редирект не выполняется (basic auth не уходит по Location), а в тексте ошибки нет ни Location, ни
// URL запроса с email; то же для транспортной ошибки с сырым Location.
func TestRedirectNotFollowedAndNotLogged(t *testing.T) {
	var followed atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/next") {
			followed.Store(true)
		}
		w.Header().Set("Location", "/next/email=a@example.test/key=synthetic-secret")
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL, User: "api", Password: "pw", HTTP: &http.Client{Timeout: 5 * time.Second}}
	_, err := c.Upsert(context.Background(), "a@example.test", []int64{1}, nil, nil, noCheck)
	if err == nil || followed.Load() || err.Error() != "listmonk create_subscriber: status 302" {
		t.Fatalf("err = %v, followed = %v", err, followed.Load())
	}
	// Транспортная ошибка с сырыми данными в тексте: в ошибку идёт только класс.
	c.HTTP = &http.Client{Transport: rtFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("bad Location /email=a@example.test/key=synthetic-secret")
	})}
	_, err = c.Upsert(context.Background(), "a@example.test", []int64{1}, nil, nil, noCheck)
	if err == nil || err.Error() != "listmonk create_subscriber: transport" {
		t.Fatalf("err = %v", err)
	}
}

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func noCheck(context.Context, int64) (func(), error) { return func() {}, nil }

// Конфликт email: перед обновлением найденного по email подписчика вызывается проверка, и её отказ
// оставляет запись в Listmonk нетронутой.
func TestConflictFallbackChecksBeforePut(t *testing.T) {
	f, c := newFake(t)
	other := f.add("a@ok.test", "blocklisted", "1")
	var checked []int64
	deny := errors.New("taken")
	_, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, nil, func(_ context.Context, id int64) (func(), error) {
		checked = append(checked, id)
		if id == other {
			return nil, deny
		}
		return func() {}, nil
	})
	if !errors.Is(err, deny) || fmt.Sprint(checked) != fmt.Sprintf("[0 %d]", other) {
		t.Fatalf("err = %v, checked = %v", err, checked)
	}
	for _, call := range f.calls {
		if strings.HasPrefix(call, "PATCH ") || strings.HasPrefix(call, "PUT ") {
			t.Fatalf("write after denied check: %v", f.calls)
		}
	}
}

// Проверка держится до конца записи: release — после POST и после PATCH, не до них.
func TestCheckHeldUntilRequestDone(t *testing.T) {
	f, c := newFake(t)
	stale := f.add("a@ok.test", "enabled", "1")
	var log []string
	check := func(_ context.Context, id int64) (func(), error) {
		before := len(f.calls)
		log = append(log, fmt.Sprintf("check %d", id))
		return func() {
			log = append(log, fmt.Sprintf("release %d after %d requests", id, len(f.calls)-before))
		}, nil
	}
	if _, err := c.Upsert(context.Background(), "a@ok.test", []int64{1, 2}, nil, &stale, check); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Upsert(context.Background(), "b@ok.test", []int64{1}, nil, nil, check); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("[check %d release %d after 1 requests check 0 release 0 after 1 requests]", stale, stale)
	if got := fmt.Sprint(log); got != want {
		t.Fatalf("log = %s, want %s", got, want)
	}
}

func TestDelete(t *testing.T) {
	f, c := newFake(t)
	id := f.add("a@ok.test", "enabled", "1")
	if err := c.Delete(context.Background(), id); err != nil || len(f.subs) != 0 {
		t.Fatalf("err = %v", err)
	}
	if err := c.Delete(context.Background(), id); err == nil { // не 2xx — ошибка и повтор, как в проде
		t.Fatal("404 accepted")
	}
}

// Тело больше предела — явная ошибка, а не «invalid JSON» на обрезке.
func TestResponseTooLarge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"total":1,"results":[],"x":"`))
		_, _ = w.Write([]byte(strings.Repeat("a", maxBody)))
		_, _ = w.Write([]byte(`"}}`))
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL, User: "api", Password: "pw", HTTP: &http.Client{Timeout: 5 * time.Second}}
	if _, err := c.Existing(context.Background(), []int64{1}); err == nil || !strings.Contains(err.Error(), "response too large") {
		t.Fatalf("err = %v", err)
	}
}
