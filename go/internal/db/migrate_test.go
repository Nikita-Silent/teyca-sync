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

func tableExists(t *testing.T, conn *sql.DB, name string) bool {
	t.Helper()
	var ok bool
	if err := conn.QueryRow(`SELECT to_regclass($1) IS NOT NULL`, "public."+name).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

func TestMigrateEmptyCreatesSchema(t *testing.T) {
	ctx := context.Background()
	conn := freshDB(t)
	if err := CheckSchema(ctx, conn); err == nil {
		t.Fatal("CheckSchema must fail before migrate")
	}
	if tableExists(t, conn, "goose_db_version") {
		t.Fatal("CheckSchema must not create goose_db_version")
	}
	if err := Migrate(ctx, conn); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"users", "webhook_inbox", "external_call_outbox", "bonus_accrual_log"} {
		if !tableExists(t, conn, name) {
			t.Fatalf("table %s missing", name)
		}
	}
	if err := CheckSchema(ctx, conn); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, conn); err != nil { // повторный migrate ничего не делает
		t.Fatal(err)
	}
}

func pythonHead(t *testing.T) *sql.DB {
	t.Helper()
	conn := freshDB(t)
	mustExec(t, conn, schemaSQL)
	mustExec(t, conn, `CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY);
		INSERT INTO alembic_version VALUES ('`+AlembicHead+`');
		INSERT INTO users (user_id) VALUES (1)`)
	return conn
}

func TestMigrateAlembicHeadIsNoop(t *testing.T) {
	ctx := context.Background()
	conn := pythonHead(t)
	if err := Migrate(ctx, conn); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := conn.QueryRow(`SELECT count(*) FROM users`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("users = %d, %v; want the existing row untouched", n, err)
	}
	if err := CheckSchema(ctx, conn); err != nil {
		t.Fatal(err)
	}
	// Alembic сдвинули после 0001 — и migrate, и serve отказываются.
	mustExec(t, conn, `UPDATE alembic_version SET version_num = 'fb09beff5a97'`)
	if err := Migrate(ctx, conn); err == nil {
		t.Fatal("Migrate must fail on a changed alembic revision")
	}
	if err := CheckSchema(ctx, conn); err == nil {
		t.Fatal("CheckSchema must fail on a changed alembic revision")
	}
	mustExec(t, conn, `UPDATE alembic_version SET version_num = '`+AlembicHead+`';
		INSERT INTO alembic_version VALUES ('other')`)
	if err := CheckSchema(ctx, conn); err == nil {
		t.Fatal("CheckSchema must fail on several alembic rows")
	}
}

func TestMigrateOlderAlembicFailsWithoutWrites(t *testing.T) {
	conn := freshDB(t)
	mustExec(t, conn, `CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY);
		INSERT INTO alembic_version VALUES ('fb09beff5a97')`)
	if err := Migrate(context.Background(), conn); err == nil || !strings.Contains(err.Error(), "fb09beff5a97") {
		t.Fatalf("Migrate err = %v, want alembic revision error", err)
	}
	if tableExists(t, conn, "goose_db_version") {
		t.Fatal("rejected migrate must not create goose_db_version")
	}
}
