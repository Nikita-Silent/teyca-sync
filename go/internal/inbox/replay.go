package inbox

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DeadRow — строка dead для плана replay-dead (без payload и last_error: там могут быть данные клиента).
type DeadRow struct {
	ID        int64
	EventType string
	Attempts  int
	CreatedAt time.Time
}

// ReplayDead — service_workers/replay_dead_webhook_inbox.py: находит dead-строки (новые первыми, фильтр
// по created_at и типу) и при apply возвращает их в pending с чистым счётчиком попыток. Возвращаются
// только строки, всё ещё dead. eventType "" — любой.
func ReplayDead(ctx context.Context, pool *pgxpool.Pool, since *time.Time, eventType string, limit int, apply bool) ([]DeadRow, int64, error) {
	rows, err := pool.Query(ctx, `SELECT id, event_type, attempts, created_at FROM webhook_inbox
		WHERE status = 'dead' AND ($1::timestamptz IS NULL OR created_at >= $1) AND ($2 = '' OR event_type = $2)
		ORDER BY created_at DESC LIMIT $3`, since, eventType, limit)
	if err != nil {
		return nil, 0, err
	}
	dead, err := pgx.CollectRows(rows, pgx.RowToStructByPos[DeadRow])
	if err != nil || !apply || len(dead) == 0 {
		return dead, 0, err
	}
	ids := make([]int64, len(dead))
	for i, d := range dead {
		ids[i] = d.ID
	}
	tag, err := pool.Exec(ctx, `UPDATE webhook_inbox SET status = 'pending', attempts = 0, next_retry_at = NULL,
		last_error = NULL, locked_at = NULL, locked_by = NULL, updated_at = now()
		WHERE id = ANY($1) AND status = 'dead'`, ids)
	return dead, tag.RowsAffected(), err
}
