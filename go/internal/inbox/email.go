package inbox

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
)

var emailRE = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+/=?^_`{|}~.-]+@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+$")

// validEmailSyntax — уровень 1 из common.py:111-129.
func validEmailSyntax(email *string) bool {
	if email == nil {
		return false
	}
	e := strings.TrimSpace(*email)
	if e == "" || len(e) > 254 || strings.Contains(e, " ") || strings.Count(e, "@") != 1 {
		return false
	}
	local, domain, _ := strings.Cut(e, "@")
	if local == "" || domain == "" || strings.HasPrefix(local, ".") || strings.HasSuffix(local, ".") ||
		strings.Contains(local, "..") || strings.Contains(domain, "..") || len(local) > 64 {
		return false
	}
	return emailRE.MatchString(e)
}

// MXChecker — уровень 3: есть ли у домена MX. Кэш на час, ошибки DNS кроме «не найдено» — «валиден».
type MXChecker struct {
	lookup func(ctx context.Context, domain string) ([]*net.MX, error)
	mu     sync.Mutex
	cache  map[string]mxEntry
}

type mxEntry struct {
	ok      bool
	expires time.Time
}

// NewMXChecker использует системный резолвер.
func NewMXChecker() *MXChecker {
	return &MXChecker{lookup: net.DefaultResolver.LookupMX, cache: map[string]mxEntry{}}
}

func (c *MXChecker) hasMX(ctx context.Context, domain string) bool {
	domain = strings.ToLower(strings.TrimSpace(domain))
	c.mu.Lock()
	e, ok := c.cache[domain]
	c.mu.Unlock()
	if ok && time.Now().Before(e.expires) {
		return e.ok
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res := true
	records, err := c.lookup(ctx, domain)
	var dnsErr *net.DNSError
	switch {
	case errors.As(err, &dnsErr) && dnsErr.IsNotFound: // NXDOMAIN и NoAnswer
		res = false
	case err != nil:
		slog.Warn("email_domain_mx_check_failed_open", "error", diag.String(err)) // домен — часть email, не пишется
	default:
		res = false
		for _, r := range records {
			if r.Host != "." { // null MX (RFC 7505) — почту не принимает
				res = true
			}
		}
	}
	now := time.Now()
	c.mu.Lock()
	if len(c.cache) >= mxCacheMax { // сначала истёкшие; не хватило — кэш с нуля
		for d, e := range c.cache {
			if !now.Before(e.expires) {
				delete(c.cache, d)
			}
		}
		if len(c.cache) >= mxCacheMax {
			clear(c.cache) // shortcut: сброс вместо LRU, если поток новых доменов станет постоянным — LRU
		}
	}
	c.cache[domain] = mxEntry{ok: res, expires: now.Add(time.Hour)}
	c.mu.Unlock()
	return res
}

// mxCacheMax — потолок кэша MX: поток уникальных доменов не растит память без конца. var — для теста.
var mxCacheMax = 10000

// deliverable — синтаксис, затем MX домена (is_email_deliverable).
func (c *MXChecker) deliverable(ctx context.Context, email *string) bool {
	if !validEmailSyntax(email) {
		return false
	}
	e := strings.TrimSpace(*email)
	return c.hasMX(ctx, e[strings.LastIndex(e, "@")+1:])
}
