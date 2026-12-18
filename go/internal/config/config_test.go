package config

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestWebhookPathLikePython(t *testing.T) {
	for in, want := range map[string]string{"": "/webhook", "  ": "/webhook", "hook": "/hook", " /a/b ": "/a/b"} {
		if got, err := webhookPath(in); err != nil || got != want {
			t.Errorf("%q → %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"/", "/x/", "/{id}", "/a b"} {
		if _, err := webhookPath(bad); err == nil {
			t.Errorf("%q must be rejected", bad)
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
