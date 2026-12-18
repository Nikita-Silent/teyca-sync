package listmonk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type sub struct {
	ID     int64  `json:"id"`
	Email  string `json:"email"`
	Name   string `json:"name"`
	Status string `json:"status"`
	Lists  []struct {
		ID int64 `json:"id"`
	} `json:"lists"`
}

// fake — Listmonk в памяти: GET по query, POST, PUT, DELETE; журнал запросов «METHOD path тело».
type fake struct {
	mu     sync.Mutex
	subs   map[int64]*sub
	next   int64
	calls  []string
	putErr func(id int64) (int, string) // ответ на PUT вместо записи
}

func newFake(t *testing.T) (*fake, *Client) {
	f := &fake{subs: map[int64]*sub{}, next: 100}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, &Client{BaseURL: srv.URL, User: "api", Password: "pw", HTTP: &http.Client{Timeout: 5 * time.Second}}
}

func (f *fake) add(email, status string, lists ...int64) int64 {
	f.next++
	s := &sub{ID: f.next, Email: email, Status: status}
	for _, l := range lists {
		s.Lists = append(s.Lists, struct {
			ID int64 `json:"id"`
		}{l})
	}
	f.subs[s.ID] = s
	return s.ID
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
		Email  string  `json:"email"`
		Name   string  `json:"name"`
		Status string  `json:"status"`
		Lists  []int64 `json:"lists"`
	}
	_ = json.Unmarshal(body, &in)
	set := func(s *sub) {
		s.Email, s.Name, s.Status, s.Lists = in.Email, in.Name, in.Status, nil
		for _, l := range in.Lists {
			s.Lists = append(s.Lists, struct {
				ID int64 `json:"id"`
			}{l})
		}
	}
	switch r.Method {
	case http.MethodGet:
		q := r.URL.Query().Get("query")
		res := []*sub{}
		for _, s := range f.subs {
			if q == fmt.Sprintf("subscribers.id=%d", s.ID) || q == "subscribers.email='"+strings.ReplaceAll(s.Email, "'", "''")+"'" {
				res = append(res, s)
			}
		}
		write(map[string]any{"results": res})
	case http.MethodPost:
		for _, s := range f.subs {
			if s.Email == in.Email {
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"message":"E-mail already exists."}`)
				return
			}
		}
		f.next++
		s := &sub{ID: f.next}
		set(s)
		f.subs[s.ID] = s
		write(s)
	case http.MethodPut:
		var id int64
		_, _ = fmt.Sscanf(r.URL.Path, "/api/subscribers/%d", &id)
		if f.putErr != nil {
			if code, text := f.putErr(id); code != 0 {
				w.WriteHeader(code)
				_, _ = io.WriteString(w, text)
				return
			}
		}
		set(f.subs[id])
		write(f.subs[id])
	case http.MethodDelete:
		var id int64
		_, _ = fmt.Sscanf(r.URL.Path, "/api/subscribers/%d", &id)
		if f.subs[id] == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		delete(f.subs, id)
		write(true)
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

// Обновление: списки — объединение, статус подписчика сохраняется (blocklist не снимаем), preconfirm=true.
func TestUpdateKeepsStatusAndUnionsLists(t *testing.T) {
	f, c := newFake(t)
	id := f.add("a@ok.test", "blocklisted", 5)
	st, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, map[string]any{"fio": "Ann Lee"}, &id, noCheck)
	if err != nil {
		t.Fatal(err)
	}
	put := f.calls[1]
	if !strings.HasPrefix(put, "PUT ") || !strings.Contains(put, `"lists":[1,5]`) || !strings.Contains(put, `"status":"blocklisted"`) ||
		!strings.Contains(put, `"preconfirm_subscriptions":true`) || !strings.Contains(put, `"name":"Ann Lee"`) {
		t.Fatalf("put = %s", put)
	}
	if st.ID != id || st.Status != "blocklisted" || fmt.Sprint(st.ListIDs) != "[1 5]" {
		t.Fatalf("state = %+v", st)
	}
}

// 409 на создание: подписчик с этим email уже есть — обновить его.
func TestCreateConflictUpdatesByEmail(t *testing.T) {
	f, c := newFake(t)
	id := f.add("o'neil@ok.test", "enabled", 3)
	st, err := c.Upsert(context.Background(), "o'neil@ok.test", []int64{1}, nil, nil, noCheck)
	if err != nil || st.ID != id || fmt.Sprint(st.ListIDs) != "[1 3]" {
		t.Fatalf("state = %+v, err = %v, calls = %v", st, err, f.calls)
	}
}

// Сохранённый subscriber_id указывает на чужую запись: email занят — 500 с текстом Postgres; обновляется
// подписчик с этим email, его id и возвращается.
func TestUpdateConflictFallsBackToEmail(t *testing.T) {
	f, c := newFake(t)
	stale := f.add("old@ok.test", "enabled", 1)
	owner := f.add("a@ok.test", "enabled", 1)
	f.putErr = func(id int64) (int, string) {
		if id == stale {
			return 500, `pq: duplicate key value violates unique constraint "idx_subs_email"`
		}
		return 0, ""
	}
	st, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &stale, noCheck)
	if err != nil || st.ID != owner {
		t.Fatalf("state = %+v, err = %v", st, err)
	}
}

// Подписчика с сохранённым id удалили в Listmonk — создаётся заново, как в проде (до Н4).
func TestMissingSubscriberRecreated(t *testing.T) {
	_, c := newFake(t)
	gone := int64(7)
	st, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &gone, noCheck)
	if err != nil || st.ID == gone {
		t.Fatalf("state = %+v, err = %v", st, err)
	}
}

// Ошибки: только действие и статус — без email и тела ответа.
func TestErrorsCarryNoPII(t *testing.T) {
	f, c := newFake(t)
	f.putErr = func(int64) (int, string) { return 500, "a@ok.test failed" }
	id := f.add("a@ok.test", "enabled", 1)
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

// Конфликт email: перед PUT найденного по email подписчика вызывается проверка, и её отказ
// оставляет запись в Listmonk нетронутой.
func TestConflictFallbackChecksBeforePut(t *testing.T) {
	f, c := newFake(t)
	other := f.add("a@ok.test", "blocklisted", 1)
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
		if strings.HasPrefix(call, "PUT ") {
			t.Fatalf("PUT after denied check: %v", f.calls)
		}
	}
}

// Проверка держится до конца запроса: release — после POST и после PUT, не до них.
func TestCheckHeldUntilRequestDone(t *testing.T) {
	f, c := newFake(t)
	stale := f.add("a@ok.test", "enabled", 1)
	var log []string
	check := func(_ context.Context, id int64) (func(), error) {
		before := len(f.calls)
		log = append(log, fmt.Sprintf("check %d", id))
		return func() {
			log = append(log, fmt.Sprintf("release %d after %d requests", id, len(f.calls)-before))
		}, nil
	}
	if _, err := c.Upsert(context.Background(), "a@ok.test", []int64{1}, nil, &stale, check); err != nil {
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
	id := f.add("a@ok.test", "enabled", 1)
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
