package inbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"
)

// Примеры из tests/unit/test_email_validation.py.
func TestValidEmailSyntax(t *testing.T) {
	ok := []string{"user@example.com", "user.name+tag@example.co.uk", "  user@example.com  ",
		strings.Repeat("a", 64) + "@example.com", "user@" + strings.Repeat("a", 245) + ".com", "123@mail.ru"}
	bad := []string{"", "   ", "no-at-sign.example.com", "two@at@signs.com", " user @example.com", "user example@example.com",
		"@example.com", "user@", ".user@example.com", "user.@example.com", "us..er@example.com", "user@ex..ample.com",
		strings.Repeat("a", 65) + "@example.com", "user@" + strings.Repeat("a", 246) + ".com", "user@example"}
	for _, e := range ok {
		if !validEmailSyntax(&e) {
			t.Errorf("%q must be valid", e)
		}
	}
	for _, e := range bad {
		if validEmailSyntax(&e) {
			t.Errorf("%q must be invalid", e)
		}
	}
	if validEmailSyntax(nil) {
		t.Error("nil must be invalid")
	}
}

func TestMXChecker(t *testing.T) {
	calls := 0
	answers := map[string]func() ([]*net.MX, error){
		"ok.test":     func() ([]*net.MX, error) { return []*net.MX{{Host: "mx.ok.test."}}, nil },
		"nx.test":     func() ([]*net.MX, error) { return nil, &net.DNSError{Err: "no such host", IsNotFound: true} },
		"broken.test": func() ([]*net.MX, error) { return nil, errors.New("timeout") },
		"null.test":   func() ([]*net.MX, error) { return []*net.MX{{Host: "."}}, nil },
	}
	c := &MXChecker{cache: map[string]mxEntry{}, lookup: func(_ context.Context, d string) ([]*net.MX, error) {
		calls++
		return answers[d]()
	}}
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(prev)
	ctx := context.Background()
	for d, want := range map[string]bool{"ok.test": true, "nx.test": false, "broken.test": true, "null.test": false} {
		e := "u@" + strings.ToUpper(d)
		if got := c.deliverable(ctx, &e); got != want {
			t.Errorf("%s: got %v, want %v", d, got, want)
		}
	}
	e := "again@ok.test"
	c.deliverable(ctx, &e)
	if calls != 4 {
		t.Fatalf("lookups = %d, want 4 (cache per domain)", calls)
	}
	if !strings.Contains(logs.String(), "email_domain_mx_check_failed_open") || strings.Contains(strings.ToLower(logs.String()), "broken.test") {
		t.Fatalf("fail-open log must exist without the domain: %s", logs.String())
	}
}

// Кэш MX ограничен: истёкшие записи вытесняются, при переполнении живыми — сброс.
func TestMXCacheBounded(t *testing.T) {
	defer func(n int) { mxCacheMax = n }(mxCacheMax)
	mxCacheMax = 3
	c := &MXChecker{cache: map[string]mxEntry{"old.test": {ok: true, expires: time.Now().Add(-time.Second)}},
		lookup: func(context.Context, string) ([]*net.MX, error) { return []*net.MX{{Host: "mx."}}, nil }}
	for i := range 10 {
		c.hasMX(context.Background(), fmt.Sprintf("d%d.test", i))
		if len(c.cache) > mxCacheMax {
			t.Fatalf("cache size %d > %d", len(c.cache), mxCacheMax)
		}
		if _, ok := c.cache["old.test"]; ok && i >= 2 {
			t.Fatalf("expired entry not evicted")
		}
	}
}
