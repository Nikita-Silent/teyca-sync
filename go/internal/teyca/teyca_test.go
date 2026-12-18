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
