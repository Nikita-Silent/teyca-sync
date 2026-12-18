package teyca

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// NotSent решает, можно ли повторить POST: только если запрос точно не записан в соединение.
func TestNotSentOnlyWhenRequestNotWritten(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	closed := "http://" + ln.Addr().String()
	_ = ln.Close()
	dropped := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		conn, _, _ := w.(http.Hijacker).Hijack()
		_ = conn.Close()
	}))
	defer dropped.Close()
	for _, tc := range []struct {
		url     string
		notSent bool
	}{{closed, true}, {dropped.URL, false}} {
		c := &Client{BaseURL: tc.url, Token: "secret-token", HTTP: &http.Client{Timeout: 5 * time.Second}}
		err := c.AccrueBonus(context.Background(), 1, "1.0")
		var te *Error
		if !errors.As(err, &te) || te.NotSent != tc.notSent {
			t.Fatalf("%s: err = %v", tc.url, err)
		}
		if strings.Contains(err.Error(), "secret-token") {
			t.Fatalf("token leaked: %v", err)
		}
	}
}

// Повторяемы только ошибки до записи запроса: DNS, dial, TLS. Остальное — исход неизвестен.
func TestPreSendClassification(t *testing.T) {
	for _, tc := range []struct {
		err     error
		class   string
		notSent bool
	}{
		{&net.DNSError{Err: "no such host"}, "dns", true},
		{&net.OpError{Op: "dial", Err: errors.New("refused")}, "dial", true},
		{&net.OpError{Op: "read", Err: errors.New("reset")}, "other", false},
		{context.DeadlineExceeded, "timeout", false},
		{context.Canceled, "canceled", false},
		{io.ErrUnexpectedEOF, "other", false},
	} {
		if class, notSent := preSend(tc.err); class != tc.class || notSent != tc.notSent {
			t.Errorf("%v: got %s/%v", tc.err, class, notSent)
		}
	}
}

// Редирект не исполняется и в текст ошибки не попадают ни Location, ни тело ответа.
func TestRedirectNotFollowedNoLeak(t *testing.T) {
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		w.Header().Set("Location", "/v1/secret-location/x")
		w.WriteHeader(http.StatusTemporaryRedirect)
		_, _ = io.WriteString(w, "body-secret")
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL, Token: "tok", HTTP: &http.Client{Timeout: 5 * time.Second}}
	err := c.AccrueBonus(context.Background(), 1, "1.0")
	var te *Error
	if !errors.As(err, &te) || te.NotSent || n != 1 {
		t.Fatalf("err = %v, requests = %d", err, n)
	}
	if s := err.Error(); strings.Contains(s, "secret") || s != "teyca accrue_bonuses: status 307" {
		t.Fatalf("error text = %q", s)
	}
}
