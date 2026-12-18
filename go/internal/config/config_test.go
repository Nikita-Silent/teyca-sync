package config

import (
	"context"
	"os"
	"strings"
	"testing"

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
