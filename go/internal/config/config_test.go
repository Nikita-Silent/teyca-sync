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
	t.Setenv("WEBHOOK_AUTH_TOKEN", "auth")
}

// Обязательные — одним списком без значений; пустая строка (compose ${VAR:-}) — как не задано: умолчание.
func TestRequiredAndEmptyMeansDefault(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/db")
	t.Setenv("TEYCA_TOKEN", "")
	t.Setenv("WEBHOOK_AUTH_ENABLED", "")
	if _, err := Load(); err == nil || err.Error() != "required: TEYCA_TOKEN, TEYCA_API_KEY, WEBHOOK_AUTH_TOKEN (or WEBHOOK_AUTH_ENABLED=false)" {
		t.Fatalf("err = %v", err)
	}
	t.Setenv("WEBHOOK_AUTH_ENABLED", "false")
	t.Setenv("TEYCA_TOKEN", "tok")
	t.Setenv("TEYCA_API_KEY", "key")
	t.Setenv("CONSENT_BONUS_AMOUNT", "")
	t.Setenv("TEYCA_RATE_LIMIT_PER_SECOND", "")
	if c, err := Load(); err != nil || c.AuthEnabled || c.ConsentBonus != "100.0" || c.TeycaLimits[0] != 5 {
		t.Fatalf("c = %+v, %v", c, err)
	}
}
