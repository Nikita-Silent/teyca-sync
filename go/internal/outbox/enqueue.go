// Package outbox — очередь внешних вызовов (external_call_outbox).
package outbox

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Имена операций — общие с Python (app/repositories/external_call_outbox.py).
const (
	OpListmonkUpsert         = "listmonk_upsert"
	OpListmonkDelete         = "listmonk_delete"
	OpTeycaBlockInvalidEmail = "teyca_block_invalid_email"
	OpMergeFinalize          = "merge_finalize"
	OpTeycaEmailRepairSync   = "teyca_email_repair_sync"
)

// Ключи уникальности задач.
func KeyListmonkSync(userID int64) string      { return fmt.Sprintf("listmonk-sync:%d", userID) }
func KeyListmonkDelete(userID int64) string    { return fmt.Sprintf("listmonk-delete:%d", userID) }
func KeyInvalidEmailBlock(userID int64) string { return fmt.Sprintf("invalid-email-block:%d", userID) }
func KeyMergeFinalize(userID int64) string     { return fmt.Sprintf("merge-finalize:%d", userID) }
func KeyEmailRepairSync(repairID int64) string { return fmt.Sprintf("email-repair-sync:%d", repairID) }

// Task — задача для постановки.
type Task struct {
	Operation, DedupeKey string
	UserID               int64
	Payload              any
	TraceID, SourceEvent *string
	QueueName            *string
}

const insertSQL = `INSERT INTO external_call_outbox
	(operation, dedupe_key, user_id, status, payload, attempts, next_retry_at, locked_at, locked_by,
	 last_error, trace_id, source_event_id, queue_name, processed_at, created_at, updated_at)
	VALUES ($1, $2, $3, 'pending', $4, 0, NULL, NULL, NULL, NULL, $5, $6, $7, NULL, now(), now())`

// EnqueueLatest — «последнее желаемое состояние»: перезаписывает payload и сбрасывает попытки
// и токен захвата, так что устаревший прогон не запишет результат (Н2).
func EnqueueLatest(ctx context.Context, tx pgx.Tx, t Task) error {
	_, err := tx.Exec(ctx, insertSQL+` ON CONFLICT ON CONSTRAINT uq_external_call_outbox_dedupe_key DO UPDATE SET
		operation = EXCLUDED.operation, user_id = EXCLUDED.user_id, status = 'pending', payload = EXCLUDED.payload,
		attempts = 0, next_retry_at = NULL, locked_at = NULL, locked_by = NULL, last_error = NULL,
		trace_id = EXCLUDED.trace_id, source_event_id = EXCLUDED.source_event_id,
		queue_name = EXCLUDED.queue_name, processed_at = NULL, updated_at = now()`,
		t.Operation, t.DedupeKey, t.UserID, t.Payload, t.TraceID, t.SourceEvent, t.QueueName)
	return err
}

// EnqueueOnce — «один раз»: ничего не делает, если ключ уже есть. Возвращает, создана ли задача.
func EnqueueOnce(ctx context.Context, tx pgx.Tx, t Task) (bool, error) {
	tag, err := tx.Exec(ctx, insertSQL+` ON CONFLICT ON CONSTRAINT uq_external_call_outbox_dedupe_key DO NOTHING`,
		t.Operation, t.DedupeKey, t.UserID, t.Payload, t.TraceID, t.SourceEvent, t.QueueName)
	return tag.RowsAffected() > 0, err
}
