// Package db держит миграции схемы.
package db

import (
	"context"
	"database/sql"
	_ "embed"
	"log/slog"

	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/handover"
)

// AlembicHead — ревизия Alembic, снимок которой лежит в schema.sql (Alembic заморожен).
const AlembicHead = "c1a2f7e9b4d6"

//go:embed schema.sql
var schemaSQL string

var migrations = []*goose.Migration{
	goose.NewGoMigration(1, &goose.GoFunc{RunTx: upInitial}, nil),
	// Разовый приём фоновых задач у Python (спека, раздел 5): goose гарантирует ровно один раз.
	goose.NewGoMigration(2, &goose.GoFunc{RunTx: handover.Apply}, nil),
}

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// checkAlembic: если Python-схема есть, она ровно на AlembicHead и в ней есть обе очереди.
// Возвращает, есть ли Python-схема. Вызывается и в migrate, и в serve, и внутри 0001.
func checkAlembic(ctx context.Context, q querier) (bool, error) {
	var present bool
	if err := q.QueryRowContext(ctx, `SELECT to_regclass('public.alembic_version') IS NOT NULL`).Scan(&present); err != nil {
		return false, err
	}
	if !present {
		return false, nil
	}
	var n int
	var rev sql.NullString
	if err := q.QueryRowContext(ctx, `SELECT count(*), min(version_num) FROM public.alembic_version`).Scan(&n, &rev); err != nil {
		return true, diag.Stage("read alembic_version", err)
	}
	if n != 1 || rev.String != AlembicHead {
		return true, diag.Safef("alembic revision %q (%d rows), want exactly %q: Python schema is not at the frozen head", rev.String, n, AlembicHead)
	}
	var queues bool
	if err := q.QueryRowContext(ctx, `SELECT to_regclass('public.webhook_inbox') IS NOT NULL
		AND to_regclass('public.external_call_outbox') IS NOT NULL`).Scan(&queues); err != nil {
		return true, err
	}
	if !queues {
		return true, diag.Safef("alembic at head but webhook_inbox or external_call_outbox is missing")
	}
	return true, nil
}

// upInitial: на пустой БД создаёт схему прода; на БД Python-прода только сверяет ревизию.
func upInitial(ctx context.Context, tx *sql.Tx) error {
	present, err := checkAlembic(ctx, tx)
	if err != nil || present {
		return err
	}
	_, err = tx.ExecContext(ctx, schemaSQL)
	return err
}

// Migrate сверяет Python-схему до любых записей, затем применяет миграции goose.
// Создаёт служебную goose_db_version; параллельные запуски сериализует advisory-блокировка goose.
func Migrate(ctx context.Context, db *sql.DB) error {
	if _, err := checkAlembic(ctx, db); err != nil {
		return err
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, nil,
		goose.WithGoMigrations(migrations...), goose.WithSessionLocker(locker))
	if err != nil {
		return err
	}
	results, err := p.Up(ctx)
	for _, r := range results {
		slog.Info("migration_applied", "version", r.Source.Version, "duration", r.Duration)
	}
	return err
}

// CheckSchema — проверка перед serve, только чтение: Python-схема на head и goose на последней версии.
func CheckSchema(ctx context.Context, db *sql.DB) error {
	if _, err := checkAlembic(ctx, db); err != nil {
		return err
	}
	var ok bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('public.goose_db_version') IS NOT NULL`).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return diag.Safef("goose_db_version is missing: run migrate")
	}
	var cur int64
	if err := db.QueryRowContext(ctx, `SELECT coalesce(max(version_id), 0) FROM public.goose_db_version WHERE is_applied`).Scan(&cur); err != nil {
		return err
	}
	if want := migrations[len(migrations)-1].Version; cur != want {
		return diag.Safef("schema version %d, binary expects %d: run migrate", cur, want)
	}
	return nil
}
