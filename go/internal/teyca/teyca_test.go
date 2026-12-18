package teyca

import (
	"context"
	"crypto/tls"
	"crypto/x509"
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

// TLS: сбой handshake — соединения для HTTP не было, NotSent; обрыв TLS-соединения после handshake
// (запрос уже мог уйти) — исход неизвестен.
func TestTLSNotSentOnlyBeforeConn(t *testing.T) {
	bad, _ := net.Listen("tcp", "127.0.0.1:0") // не TLS: handshake падает с RecordHeaderError
	defer func() { _ = bad.Close() }()
	go func() {
		for {
			conn, err := bad.Accept()
			if err != nil {
				return
			}
			_, _ = io.WriteString(conn, "HTTP/1.1 400 Bad Request\r\n\r\n")
			_ = conn.Close()
		}
	}()
	dropped := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		conn, _, _ := w.(http.Hijacker).Hijack()
		_ = conn.Close()
	}))
	defer dropped.Close()
	// После handshake и приёма запроса — мусор мимо TLS: у клиента RecordHeaderError, но запрос ушёл.
	garbage := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		conn, _, _ := w.(http.Hijacker).Hijack()
		_, _ = io.WriteString(conn.(*tls.Conn).NetConn(), "garbage-not-tls")
		_ = conn.Close()
	}))
	defer garbage.Close()
	pool := x509.NewCertPool()
	pool.AddCert(dropped.Certificate())
	pool.AddCert(garbage.Certificate())
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}, Timeout: 5 * time.Second}
	for _, tc := range []struct {
		url     string
		notSent bool
	}{{"https://" + bad.Addr().String(), true}, {dropped.URL, false}, {garbage.URL, false}} {
		c := &Client{BaseURL: tc.url, Token: "tok", HTTP: hc}
		err := c.AccrueBonus(context.Background(), 1, "1.0")
		var te *Error
		if !errors.As(err, &te) || te.NotSent != tc.notSent {
			t.Fatalf("%s: err = %v", tc.url, err)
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
