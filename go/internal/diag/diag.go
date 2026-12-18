// Package diag — диагностика ошибок для логов и last_error без персональных данных:
// этап, SQLSTATE, имена ограничений и полей. Текст чужих ошибок (pgx, сеть) не выводится:
// в нём бывают значения аргументов и строки подключения.
package diag

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

type stageError struct {
	stage string
	err   error
}

func (e *stageError) Error() string { return e.stage + ": " + e.err.Error() }
func (e *stageError) Unwrap() error { return e.err }

// Stage помечает ошибку этапом обработки; nil остаётся nil.
func Stage(stage string, err error) error {
	if err == nil {
		return nil
	}
	return &stageError{stage, err}
}

type safeError struct{ err error }

func (e *safeError) Error() string { return e.err.Error() }
func (e *safeError) Unwrap() error { return e.err }

// Safe помечает ошибку, чей текст собран только из безопасных частей (имена полей, ID).
func Safe(err error) error { return &safeError{err} }

// Safef — fmt.Errorf с пометкой Safe. Аргументы не должны содержать персональных данных.
func Safef(format string, args ...any) error { return Safe(fmt.Errorf(format, args...)) }

// String — безопасное описание ошибки.
func String(err error) string {
	if err == nil {
		return ""
	}
	var parts []string
	last := err
	for e := err; e != nil; e = errors.Unwrap(e) {
		last = e
		var pg *pgconn.PgError
		switch x := e.(type) {
		case *stageError:
			parts = append(parts, x.stage)
			continue
		case *safeError:
			return strings.Join(append(parts, x.Error()), ": ")
		case interface{ Unwrap() []error }: // errors.Join: описываем каждую часть
			var sub []string
			for _, c := range x.Unwrap() {
				if c != nil {
					sub = append(sub, String(c))
				}
			}
			return strings.Join(append(parts, strings.Join(sub, "; ")), ": ")
		}
		if errors.As(e, &pg) {
			s := "sqlstate=" + pg.Code
			if pg.ConstraintName != "" {
				s += " constraint=" + pg.ConstraintName
			}
			if pg.ColumnName != "" {
				s += " column=" + pg.ColumnName
			}
			return strings.Join(append(parts, s), ": ")
		}
		switch {
		case errors.Is(e, context.DeadlineExceeded):
			return strings.Join(append(parts, "timeout"), ": ")
		case errors.Is(e, context.Canceled):
			return strings.Join(append(parts, "canceled"), ": ")
		}
	}
	return strings.Join(append(parts, fmt.Sprintf("error %T", last)), ": ")
}
