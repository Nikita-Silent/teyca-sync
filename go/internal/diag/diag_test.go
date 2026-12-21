package diag

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestString(t *testing.T) {
	pg := &pgconn.PgError{Code: "23505", ConstraintName: "uq_x", Message: "secret@example.com"}
	for _, c := range []struct {
		err  error
		want string
	}{
		{Stage("upsert", fmt.Errorf("x: %w", pg)), "upsert: sqlstate=23505 constraint=uq_x"},
		{Stage("outbox", errors.New("cannot encode a@b.c")), "outbox: error *errors.errorString"},
		{Stage("old_db", Safef("old db %s: unsupported", "summ")), "old_db: old db summ: unsupported"},
		{Stage("lock", fmt.Errorf("q: %w", context.DeadlineExceeded)), "lock: timeout"},
		{Stage("not_sent", errors.Join(Safef("teyca 503"), nil)), "not_sent: teyca 503"},
		{errors.Join(Stage("a", pg), Stage("b", context.Canceled)), "a: sqlstate=23505 constraint=uq_x; b: canceled"},
		{nil, ""},
	} {
		if got := String(c.err); got != c.want {
			t.Errorf("got %q want %q", got, c.want)
		}
	}
}
