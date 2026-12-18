package db

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// freshDB создаёт пустую базу на сервере из TEST_DATABASE_URL и удаляет её после теста.
func freshDB(t *testing.T) *sql.DB {
	t.Helper()
	admin := os.Getenv("TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	adminDB, err := sql.Open("pgx", admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = adminDB.Close() })
	name := fmt.Sprintf("t_%s_%d", strings.ToLower(t.Name()), time.Now().UnixNano())
	if _, err := adminDB.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(admin)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	conn, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_, _ = adminDB.Exec("DROP DATABASE " + name + " WITH (FORCE)")
	})
	return conn
}

func mustExec(t *testing.T, conn *sql.DB, q string) {
	t.Helper()
	if _, err := conn.Exec(q); err != nil {
		t.Fatal(err)
	}
}

func TestMigrateEmptyCreatesSchema(t *testing.T) {
	ctx := context.Background()
	conn := freshDB(t)
	p, err := NewProvider(conn)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckVersion(ctx, p); err == nil {
		t.Fatal("CheckVersion must fail before migrate")
	}
	if _, err := p.Up(ctx); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := conn.QueryRow(`SELECT count(*) FROM information_schema.tables WHERE table_schema='public'
		AND table_name IN ('users','webhook_inbox','external_call_outbox','bonus_accrual_log')`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 4 {
		t.Fatalf("tables = %d, want 4", n)
	}
	if err := CheckVersion(ctx, p); err != nil {
		t.Fatal(err)
	}
	// Повторный migrate ничего не делает.
	if res, err := p.Up(ctx); err != nil || len(res) != 0 {
		t.Fatalf("second Up: %v, %d applied", err, len(res))
	}
}

func TestMigrateAlembicHeadIsNoop(t *testing.T) {
	conn := freshDB(t)
	mustExec(t, conn, schemaSQL)
	mustExec(t, conn, `CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY);
		INSERT INTO alembic_version VALUES ('`+AlembicHead+`');
		INSERT INTO users (user_id) VALUES (1)`)
	p, err := NewProvider(conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Up(context.Background()); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := conn.QueryRow(`SELECT count(*) FROM users`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("users = %d, %v; want the existing row untouched", n, err)
	}
}

func TestMigrateOlderAlembicFails(t *testing.T) {
	conn := freshDB(t)
	mustExec(t, conn, `CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY);
		INSERT INTO alembic_version VALUES ('fb09beff5a97')`)
	p, err := NewProvider(conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Up(context.Background()); err == nil || !strings.Contains(err.Error(), "fb09beff5a97") {
		t.Fatalf("Up err = %v, want alembic revision error", err)
	}
	if err := CheckVersion(context.Background(), p); err == nil {
		t.Fatal("CheckVersion must fail after a failed migrate")
	}
}
