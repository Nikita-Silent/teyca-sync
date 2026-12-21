package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"
)

type captured struct {
	sourceEventID, eventType, traceID string
	payload                           map[string]any
}

func newServer(token string, insertErr error) (http.Handler, *[]captured) {
	var got []captured
	return Handler(Options{
		Webhook: "/webhook", AuthToken: token, MaxBodyBytes: 100,
		Ping: func(context.Context) error { return nil },
		Insert: func(_ context.Context, sid, typ string, payload []byte, trace string) (bool, error) {
			c := captured{sourceEventID: sid, eventType: typ, traceID: trace}
			_ = json.Unmarshal(payload, &c.payload)
			got = append(got, c)
			return true, insertErr
		},
	}), &got
}

func post(h http.Handler, body string, headers map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(body))
	r.Header.Set("Authorization", "s3")
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

const valid = `{"type":"UPDATE","pass":{"user_id":"5","x":1}}`

func TestWebhookStatusCodes(t *testing.T) {
	for _, tc := range []struct {
		name, token, body string
		headers           map[string]string
		insertErr         error
		want              int
	}{
		{"ok bearer", "s3", valid, map[string]string{"Authorization": "Bearer s3"}, nil, 200},
		{"ok bare token", "s3", valid, map[string]string{"Authorization": " s3 "}, nil, 200},
		{"lowercase bearer is not stripped", "s3", valid, map[string]string{"Authorization": "bearer s3"}, nil, 403},
		{"missing header", "s3", valid, map[string]string{"Authorization": ""}, nil, 401},
		{"wrong token", "s3", valid, map[string]string{"Authorization": "x"}, nil, 403},
		{"token not configured", "", valid, map[string]string{"Authorization": "x"}, nil, 503},
		{"too large by content-length", "s3", valid + strings.Repeat(" ", 100), nil, nil, 413},
		{"bad json", "s3", `{"type":`, nil, nil, 400},
		{"not an object", "s3", `[1]`, nil, nil, 422},
		{"bad type", "s3", `{"type":"PATCH","pass":{"user_id":1}}`, nil, nil, 422},
		{"no user_id", "s3", `{"type":"CREATE","pass":{}}`, nil, nil, 422},
		{"db down", "s3", valid, nil, errors.New("db down"), 500},
		{"event id 128", "s3", valid, map[string]string{"X-Event-Id": strings.Repeat("e", 128)}, nil, 200},
		{"event id too long", "s3", valid, map[string]string{"X-Event-Id": strings.Repeat("e", 129)}, nil, 400},
		{"trace id too long", "s3", valid, map[string]string{"X-Trace-Id": strings.Repeat("e", 129)}, nil, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newServer(tc.token, tc.insertErr)
			if w := post(h, tc.body, tc.headers); w.Code != tc.want {
				t.Fatalf("status = %d, want %d (%s)", w.Code, tc.want, w.Body)
			}
		})
	}
}

func TestWebhookTooLargeWithoutContentLength(t *testing.T) {
	h, got := newServer("s3", nil)
	r := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(valid+strings.Repeat(" ", 100)))
	r.Header.Set("Authorization", "s3")
	r.ContentLength = -1
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 413 || len(*got) != 0 {
		t.Fatalf("status = %d, inserted = %d", w.Code, len(*got))
	}
}

func TestWebhookStoresBodyWithIDs(t *testing.T) {
	h, got := newServer("s3", nil)
	w := post(h, valid, map[string]string{"X-Trace-Id": "tr-1", "X-Event-Id": "ev-1"})
	if w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"ok":true}` || len(*got) != 1 {
		t.Fatalf("status = %d body = %s", w.Code, w.Body)
	}
	c := (*got)[0]
	if c.sourceEventID != "ev-1" || c.traceID != "tr-1" || c.eventType != "UPDATE" ||
		c.payload["trace_id"] != "tr-1" || c.payload["source_event_id"] != "ev-1" || c.payload["received_at"] == nil ||
		c.payload["pass"].(map[string]any)["user_id"] != "5" {
		t.Fatalf("captured = %+v", c)
	}
	post(h, valid, nil)
	c = (*got)[1]
	if c.sourceEventID == c.traceID {
		t.Fatalf("missing headers must get independent random ids: %+v", c)
	}
	for _, id := range []string{c.sourceEventID, c.traceID} {
		if _, err := uuid.Parse(id); err != nil || id[14] != '4' { // как str(uuid4())
			t.Fatalf("id %q is not uuid4", id)
		}
	}
}

// Публичный порт: webhook и /live; /ready и /health — только на служебном.
func TestPublicAndServiceRoutes(t *testing.T) {
	h, _ := newServer("s3", nil)
	svc := Service(Options{Ping: func(context.Context) error { return nil }})
	for _, c := range []struct {
		h    http.Handler
		path string
		want int
	}{{h, "/live", 200}, {h, "/webhook/live", 200}, {h, "/ready", 404}, {h, "/health", 404}, {h, "/webhook/health", 404},
		{svc, "/live", 200}, {svc, "/ready", 200}, {svc, "/health", 200}} {
		w := httptest.NewRecorder()
		c.h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, c.path, nil))
		if w.Code != c.want {
			t.Errorf("%s = %d, want %d", c.path, w.Code, c.want)
		}
	}
}

// Частый опрос служебных проверок не множит запросы к БД: результат держится healthTTL.
func TestServiceChecksCached(t *testing.T) {
	var calls atomic.Int32
	svc := Service(Options{Ping: func(context.Context) error { calls.Add(1); return nil }})
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			w := httptest.NewRecorder()
			svc.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ready", nil))
			if w.Code != 200 {
				t.Errorf("ready = %d", w.Code)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("ping calls = %d, want 1", calls.Load())
	}
}

// Сверх maxInflight webhook ждут места, затем 503; тело при этом не читается.
func TestWebhookInflightLimit(t *testing.T) {
	release := make(chan struct{})
	var started atomic.Int32
	h := Handler(Options{Webhook: "/webhook", AuthToken: "s3", MaxBodyBytes: 100,
		Insert: func(context.Context, string, string, []byte, string) (bool, error) {
			started.Add(1)
			<-release
			return true, nil
		}})
	var wg sync.WaitGroup
	for range maxInflight {
		wg.Go(func() { post(h, valid, nil) })
	}
	for started.Load() < maxInflight {
		time.Sleep(time.Millisecond)
	}
	if w := post(h, valid, nil); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("over limit = %d", w.Code)
	}
	close(release)
	wg.Wait()
}

// Обрыв клиента после чтения тела не отменяет запись: контекст вставки не наследует отмену запроса.
func TestInsertSurvivesClientDisconnect(t *testing.T) {
	insertCtxErr := errors.New("not called")
	h := Handler(Options{Webhook: "/webhook", AuthToken: "s3", MaxBodyBytes: 100,
		Insert: func(ctx context.Context, _, _ string, _ []byte, _ string) (bool, error) {
			insertCtxErr = ctx.Err()
			_, hasDeadline := ctx.Deadline()
			if !hasDeadline {
				t.Error("insert must have its own deadline")
			}
			return true, nil
		}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(valid)).WithContext(ctx)
	r.Header.Set("Authorization", "s3")
	h.ServeHTTP(httptest.NewRecorder(), r)
	if insertCtxErr != nil {
		t.Fatalf("insert ctx err = %v", insertCtxErr)
	}
}

func TestLogIDHidesArbitraryHeaders(t *testing.T) {
	u := "1b4e28ba-2fa1-41d2-883f-0016d3cca427"
	if logID(u) != u {
		t.Fatalf("uuid must stay: %s", logID(u))
	}
	for _, in := range []string{"79001234567", "a@b.c", "tok-abc-123", strings.Repeat("a", 4096)} {
		got := logID(in)
		if !strings.HasPrefix(got, "h:") || len(got) != 18 || strings.Contains(got, in) || logID(in) != got {
			t.Errorf("%q → %q", in, got)
		}
	}
}

// Н1: /health красный, пока в журнале бонусов есть записи на разборе; /ready от этого не зависит.
func TestHealthSeparateFromReady(t *testing.T) {
	h := Service(Options{Webhook: "/webhook", Ping: func(context.Context) error { return nil },
		Health: func(context.Context) (map[string]any, error) {
			return map[string]any{"bonus_needs_review": 1}, errors.New("needs_review: 1")
		}})
	for p, want := range map[string]int{"/ready": 200, "/health": 503, "/live": 200} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, p, nil))
		if w.Code != want {
			t.Errorf("%s = %d, want %d", p, w.Code, want)
		}
		if p == "/health" && w.Body.String() != `{"bonus_needs_review":1,"status":"error"}`+"\n" {
			t.Errorf("%s body = %s", p, w.Body.String())
		}
	}
}
