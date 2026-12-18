// Package db держит миграции схемы.
package db

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"

	"github.com/pressly/goose/v3"
)

// AlembicHead — ревизия Alembic, снимок которой лежит в schema.sql (Alembic заморожен).
const AlembicHead = "c1a2f7e9b4d6"

//go:embed schema.sql
var schemaSQL string

// NewProvider собирает goose-провайдер со всеми миграциями.
func NewProvider(db *sql.DB) (*goose.Provider, error) {
	return goose.NewProvider(goose.DialectPostgres, db, nil,
		goose.WithGoMigrations(goose.NewGoMigration(1, &goose.GoFunc{RunTx: upInitial}, nil)),
	)
}

// upInitial: на пустой БД создаёт схему прода; на БД Python-прода только сверяет ревизию.
func upInitial(ctx context.Context, tx *sql.Tx) error {
	var hasAlembic bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('public.alembic_version') IS NOT NULL`).Scan(&hasAlembic); err != nil {
		return err
	}
	if !hasAlembic {
		_, err := tx.ExecContext(ctx, schemaSQL)
		return err
	}
	var rev string
	if err := tx.QueryRowContext(ctx, `SELECT version_num FROM alembic_version`).Scan(&rev); err != nil {
		return fmt.Errorf("read alembic_version: %w", err)
	}
	if rev != AlembicHead {
		return fmt.Errorf("alembic revision %q, want %q: upgrade Python schema first", rev, AlembicHead)
	}
	var tablesOK bool
	err := tx.QueryRowContext(ctx, `SELECT to_regclass('public.webhook_inbox') IS NOT NULL
		AND to_regclass('public.external_call_outbox') IS NOT NULL`).Scan(&tablesOK)
	if err != nil {
		return err
	}
	if !tablesOK {
		return errors.New("alembic at head but webhook_inbox or external_call_outbox is missing")
	}
	return nil
}

// CheckVersion возвращает ошибку, если версия схемы в БД не равна последней миграции бинаря.
func CheckVersion(ctx context.Context, p *goose.Provider) error {
	cur, err := p.GetDBVersion(ctx)
	if err != nil {
		return err
	}
	sources := p.ListSources()
	want := sources[len(sources)-1].Version
	if cur != want {
		return fmt.Errorf("schema version %d, binary expects %d: run migrate", cur, want)
	}
	return nil
}
