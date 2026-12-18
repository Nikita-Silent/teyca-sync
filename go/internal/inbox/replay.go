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
	// DeletedLater — после события обработан DELETE этого пользователя: переигрывание вернуло бы
	// удалённого клиента в users и Listmonk без журнала бонусов (Н3), поэтому строка остаётся dead.
	DeletedLater bool
}

// deletedLater — после строки w обработан DELETE того же пользователя.
const deletedLater = `EXISTS (SELECT 1 FROM webhook_inbox d WHERE d.event_type = 'DELETE' AND d.status = 'done'
	AND (d.created_at, d.id) > (w.created_at, w.id)
	AND coalesce(d.payload->'pass', d.payload->'pass_data')->>'user_id' = coalesce(w.payload->'pass', w.payload->'pass_data')->>'user_id')`

// ReplayDead — service_workers/replay_dead_webhook_inbox.py: находит dead-строки (новые первыми, фильтр
// по created_at и типу) и при apply возвращает их в pending с чистым счётчиком попыток. Возвращаются
// только строки, всё ещё dead. eventType "" — любой. Строки с DeletedLater в план входят, но не переигрываются.
func ReplayDead(ctx context.Context, pool *pgxpool.Pool, since *time.Time, eventType string, limit int, apply bool) ([]DeadRow, int64, error) {
	rows, err := pool.Query(ctx, `SELECT id, event_type, attempts, created_at, `+deletedLater+` FROM webhook_inbox w
		WHERE status = 'dead' AND ($1::timestamptz IS NULL OR created_at >= $1) AND ($2 = '' OR event_type = $2)
		ORDER BY created_at DESC LIMIT $3`, since, eventType, limit)
	if err != nil {
		return nil, 0, err
	}
	dead, err := pgx.CollectRows(rows, pgx.RowToStructByPos[DeadRow])
	if err != nil || !apply || len(dead) == 0 {
		return dead, 0, err
	}
	var ids []int64
	for _, d := range dead {
		if !d.DeletedLater {
			ids = append(ids, d.ID)
		}
	}
	// Условие DELETE повторяется: он мог обработаться между выборкой и записью.
	tag, err := pool.Exec(ctx, `UPDATE webhook_inbox w SET status = 'pending', attempts = 0, next_retry_at = NULL,
		last_error = NULL, locked_at = NULL, locked_by = NULL, updated_at = now()
		WHERE id = ANY($1) AND status = 'dead' AND NOT `+deletedLater, ids)
	return dead, tag.RowsAffected(), err
}
