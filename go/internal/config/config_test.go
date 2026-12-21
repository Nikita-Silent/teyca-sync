package config

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/httpapi"
)

func TestWebhookPathLikePython(t *testing.T) {
	for in, want := range map[string]string{"": "/webhook", "  ": "/webhook", "hook": "/hook", " /a/b ": "/a/b",
		"/a.b": "/a.b", "/~x/y-z_1": "/~x/y-z_1", "/вебхук": "/вебхук"} {
		got, err := webhookPath(in)
		if err != nil || got != want {
			t.Errorf("%q → %q, %v; want %q", in, got, err, want)
			continue
		}
		httpapi.Handler(httpapi.Options{Webhook: got}) // принятый путь регистрируется без паники
	}
	for _, bad := range []string{"/", "/x/", "/{id}", "/a b", "/a//b", "//a", "/a/./b", "/a/../b", "/.", "/..", "/a/.."} {
		_, err := webhookPath(bad)
		if err == nil || strings.Contains(err.Error(), bad) {
			t.Errorf("%q: want error without the value, got %v", bad, err)
		}
	}
}

func TestDSNErrorHidesValue(t *testing.T) {
	t.Setenv("EXPORT_DB_URL", "postgresql+asyncpg://u:secret@host:notaport/db")
	_, err := dsn("EXPORT_DB_URL")
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("err = %v", err)
	}
}

// Штатная Python-форма DSN (.env.example) подключается для обеих БД.
func TestPythonDSNConnects(t *testing.T) {
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	py := "postgresql+asyncpg://" + strings.SplitN(base, "://", 2)[1]
	t.Setenv("DATABASE_URL", py)
	t.Setenv("EXPORT_DB_URL", " "+py+" ")
	required(t)
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{c.DatabaseURL, c.ExportDBURL} {
		p, err := pgxpool.New(context.Background(), u)
		if err != nil {
			t.Fatal(err)
		}
		err = p.Ping(context.Background())
		p.Close()
		if err != nil {
			t.Fatalf("ping: %v", err)
		}
	}
}

func TestConfigErrorsHideValues(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("WEBHOOK_MAX_BODY_BYTES", "s3cr3t")
	if _, err := Load(); err == nil || strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("err = %v", err)
	}
}

func TestTeycaLimitAtLeastTwo(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("TEYCA_RATE_LIMIT_PER_SECOND", "1")
	if _, err := Load(); err == nil || err.Error() != "TEYCA_RATE_LIMIT_PER_SECOND: must be at least 2" {
		t.Fatalf("err = %v", err)
	}
}

func TestListmonkAndHealthSettings(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	required(t)
	c, err := Load()
	if err != nil || c.ConsentBonus != "100.0" || c.ListmonkTimeout != 15*time.Second || c.PendingMaxAge != time.Hour {
		t.Fatalf("defaults = %+v, %v", c, err)
	}
	for _, bad := range []string{"0", "1e2", "0100", "-5", "abc"} {
		t.Setenv("CONSENT_BONUS_AMOUNT", bad)
		if _, err := Load(); err == nil || err.Error() != "CONSENT_BONUS_AMOUNT: must be a positive decimal like 100.0" {
			t.Errorf("CONSENT_BONUS_AMOUNT=%q: %v", bad, err)
		}
	}
	t.Setenv("CONSENT_BONUS_AMOUNT", " 50.5 ")
	t.Setenv("OUTBOX_PENDING_MAX_AGE_SECONDS", "0")
	if _, err := Load(); err == nil || err.Error() != "OUTBOX_PENDING_MAX_AGE_SECONDS: must be a positive number of seconds" {
		t.Fatalf("err = %v", err)
	}
	t.Setenv("OUTBOX_PENDING_MAX_AGE_SECONDS", "90")
	if c, err := Load(); err != nil || c.ConsentBonus != "50.5" || c.PendingMaxAge != 90*time.Second {
		t.Fatalf("c = %+v, %v", c, err)
	}
}

// required задаёт обязательные переменные serve.
func required(t *testing.T) {
	t.Setenv("TEYCA_TOKEN", "tok")
	t.Setenv("TEYCA_API_KEY", "key")
	t.Setenv("WEBHOOK_AUTH_TOKEN", token)
	t.Setenv("TEYCA_SYNC_HTTP_BIND", "192.168.1.10:8000")
}

// Публичный порт публикуется на конкретный IP хоста: пусто и 0.0.0.0 — ошибка старта.
func TestHTTPBindRequired(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	required(t)
	for in, ok := range map[string]bool{"192.168.1.10:8000": true, "127.0.0.1:8000": true, "[fd00::5]:8000": true,
		"": false, "0.0.0.0:8000": false, "[::]:8000": false, ":8000": false, "host.lan:8000": false, "192.168.1.10": false} {
		t.Setenv("TEYCA_SYNC_HTTP_BIND", in)
		if _, err := Load(); (err == nil) != ok {
			t.Errorf("%q: err = %v, want ok=%v", in, err, ok)
		}
	}
	t.Setenv("TEYCA_SYNC_HTTP_BIND", "192.168.1.10:8000")
	t.Setenv("TEYCA_SYNC_SERVICE_BIND", "0.0.0.0:8001")
	if _, err := Load(); err == nil || !strings.HasPrefix(err.Error(), "TEYCA_SYNC_SERVICE_BIND") {
		t.Fatalf("service bind 0.0.0.0: %v", err)
	}
}

const token = "0123456789abcdef0123456789abcdef"

// Обязательные — одним списком без значений; пустая строка (compose ${VAR:-}) — как не задано: умолчание.
func TestRequiredAndEmptyMeansDefault(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("TEYCA_TOKEN", "")
	t.Setenv("WEBHOOK_AUTH_ENABLED", "")
	if _, err := Load(); err == nil || err.Error() != "required: TEYCA_TOKEN, TEYCA_API_KEY, WEBHOOK_AUTH_TOKEN" {
		t.Fatalf("err = %v", err)
	}
	required(t)
	t.Setenv("CONSENT_BONUS_AMOUNT", "")
	t.Setenv("TEYCA_RATE_LIMIT_PER_SECOND", "")
	if c, err := Load(); err != nil || c.ConsentBonus != "100.0" || c.TeycaLimits[0] != 5 || c.ServiceAddr != "127.0.0.1:8001" {
		t.Fatalf("c = %+v, %v", c, err)
	}
}

// Проверку webhook не выключить, короткий токен не принимается.
func TestWebhookAuthAlwaysOn(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	required(t)
	for _, v := range []string{"false", "0", "nope"} {
		t.Setenv("WEBHOOK_AUTH_ENABLED", v)
		if _, err := Load(); err == nil || !strings.HasPrefix(err.Error(), "WEBHOOK_AUTH_ENABLED") {
			t.Errorf("WEBHOOK_AUTH_ENABLED=%s: %v", v, err)
		}
	}
	t.Setenv("WEBHOOK_AUTH_ENABLED", "true")
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WEBHOOK_AUTH_TOKEN", token[:31])
	if _, err := Load(); err == nil || strings.Contains(err.Error(), token[:31]) || !strings.HasPrefix(err.Error(), "WEBHOOK_AUTH_TOKEN") {
		t.Fatalf("short token: %v", err)
	}
}

// Внешние API — только https; http — loopback и имя сервиса Docker-сети.
func TestExternalURLs(t *testing.T) {
	for in, ok := range map[string]bool{"": true, "https://api.teyca.ru": true, "https://lm.example.com/": true,
		"http://listmonk:9000": true, "http://127.0.0.1:9000": true, "http://localhost": true, "http://host.docker.internal:18091": true, "http://[::1]:9000": true,
		"http://lm.example.com": false, "http://10.0.0.5:9000": false, "ftp://x": false, "https://u:p@lm.example.com": false,
		"lm.example.com": false, "https://": false} {
		if err := checkURL(in); (err == nil) != ok {
			t.Errorf("%q: err = %v, want ok=%v", in, err, ok)
		}
	}
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	required(t)
	t.Setenv("LISTMONK_URL", "http://lm.example.com")
	if _, err := Load(); err == nil || !strings.HasPrefix(err.Error(), "LISTMONK_URL:") {
		t.Fatalf("err = %v", err)
	}
}
