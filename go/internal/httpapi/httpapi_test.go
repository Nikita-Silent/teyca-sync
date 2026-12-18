package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"uuid"
)

type captured struct {
	sourceEventID, eventType, traceID string
	payload                           map[string]any
}

func newServer(auth bool, token string, insertErr error) (http.Handler, *[]captured) {
	var got []captured
	return Handler(Options{
		Webhook: "/webhook", AuthEnabled: auth, AuthToken: token, MaxBodyBytes: 100,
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
		name        string
		auth        bool
		token, body string
		headers     map[string]string
		insertErr   error
		want        int
	}{
		{"ok bearer", true, "s3", valid, map[string]string{"Authorization": "Bearer s3"}, nil, 200},
		{"ok bare token", true, "s3", valid, map[string]string{"Authorization": " s3 "}, nil, 200},
		{"lowercase bearer is not stripped", true, "s3", valid, map[string]string{"Authorization": "bearer s3"}, nil, 403},
		{"missing header", true, "s3", valid, nil, nil, 401},
		{"wrong token", true, "s3", valid, map[string]string{"Authorization": "x"}, nil, 403},
		{"token not configured", true, "", valid, map[string]string{"Authorization": "x"}, nil, 503},
		{"auth disabled", false, "", valid, nil, nil, 200},
		{"too large by content-length", false, "", valid + strings.Repeat(" ", 100), nil, nil, 413},
		{"bad json", false, "", `{"type":`, nil, nil, 400},
		{"not an object", false, "", `[1]`, nil, nil, 422},
		{"bad type", false, "", `{"type":"PATCH","pass":{"user_id":1}}`, nil, nil, 422},
		{"no user_id", false, "", `{"type":"CREATE","pass":{}}`, nil, nil, 422},
		{"db down", false, "", valid, nil, errors.New("db down"), 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newServer(tc.auth, tc.token, tc.insertErr)
			if w := post(h, tc.body, tc.headers); w.Code != tc.want {
				t.Fatalf("status = %d, want %d (%s)", w.Code, tc.want, w.Body)
			}
		})
	}
}

func TestWebhookTooLargeWithoutContentLength(t *testing.T) {
	h, got := newServer(false, "", nil)
	r := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(valid+strings.Repeat(" ", 100)))
	r.ContentLength = -1
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 413 || len(*got) != 0 {
		t.Fatalf("status = %d, inserted = %d", w.Code, len(*got))
	}
}

func TestWebhookStoresBodyWithIDs(t *testing.T) {
	h, got := newServer(false, "", nil)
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

func TestHealthUnderPrefix(t *testing.T) {
	h, _ := newServer(false, "", nil)
	for _, p := range []string{"/live", "/ready", "/health", "/webhook/live", "/webhook/health"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, p, nil))
		if w.Code != 200 {
			t.Fatalf("%s = %d", p, w.Code)
		}
	}
}

// Обрыв клиента после чтения тела не отменяет запись: контекст вставки не наследует отмену запроса.
func TestInsertSurvivesClientDisconnect(t *testing.T) {
	insertCtxErr := errors.New("not called")
	h := Handler(Options{Webhook: "/webhook", MaxBodyBytes: 100, Ping: func(context.Context) error { return nil },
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
	h := Handler(Options{Webhook: "/webhook", Ping: func(context.Context) error { return nil },
		Health: func(context.Context) (map[string]any, error) {
			return map[string]any{"bonus_needs_review": 1}, errors.New("needs_review: 1")
		}})
	for p, want := range map[string]int{"/ready": 200, "/health": 503, "/webhook/health": 503, "/live": 200} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, p, nil))
		if w.Code != want {
			t.Errorf("%s = %d, want %d", p, w.Code, want)
		}
		if strings.HasSuffix(p, "/health") && w.Body.String() != `{"bonus_needs_review":1,"status":"error"}`+"\n" {
			t.Errorf("%s body = %s", p, w.Body.String())
		}
	}
}
