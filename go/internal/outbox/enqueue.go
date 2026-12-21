// Package outbox — очередь внешних вызовов (external_call_outbox).
package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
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
func KeyMergeFinalizeOld(oldID string) string  { return "merge-finalize:old:" + oldID }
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
// и токен захвата, так что устаревший прогон не запишет результат (Н2). created_at — с какого момента
// задача непрерывно ждёт выполнения: у открытой задачи не меняется, у закрытой (done/dead) начинается заново.
func EnqueueLatest(ctx context.Context, tx pgx.Tx, t Task) error {
	payload, err := encode(t)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, insertSQL+` ON CONFLICT ON CONSTRAINT uq_external_call_outbox_dedupe_key DO UPDATE SET
		operation = EXCLUDED.operation, user_id = EXCLUDED.user_id, status = 'pending', payload = EXCLUDED.payload,
		attempts = 0, next_retry_at = NULL, locked_at = NULL, locked_by = NULL, last_error = NULL,
		trace_id = EXCLUDED.trace_id, source_event_id = EXCLUDED.source_event_id,
		queue_name = EXCLUDED.queue_name, processed_at = NULL, updated_at = now(),
		created_at = CASE WHEN external_call_outbox.status IN ('done', 'dead') THEN now() ELSE external_call_outbox.created_at END`,
		t.Operation, t.DedupeKey, t.UserID, payload, t.TraceID, t.SourceEvent, t.QueueName)
	return err
}

// EnqueueOnce — «один раз»: ничего не делает, если ключ уже есть. Возвращает, создана ли задача.
func EnqueueOnce(ctx context.Context, tx pgx.Tx, t Task) (bool, error) {
	payload, err := encode(t)
	if err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, insertSQL+` ON CONFLICT ON CONSTRAINT uq_external_call_outbox_dedupe_key DO NOTHING`,
		t.Operation, t.DedupeKey, t.UserID, payload, t.TraceID, t.SourceEvent, t.QueueName)
	return tag.RowsAffected() > 0, err
}

// Rearm занимает заново задачу, закрытую без денежных шагов (payload.released): новый получатель и payload,
// pending. false — задача не освобождена. Условие на released в UPDATE: из двух претендентов занимает один.
func Rearm(ctx context.Context, tx pgx.Tx, t Task) (bool, error) {
	payload, err := encode(t)
	if err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `UPDATE external_call_outbox SET user_id = $2, status = 'pending', payload = $3, attempts = 0,
		next_retry_at = NULL, locked_at = NULL, locked_by = NULL, last_error = NULL, trace_id = $4, source_event_id = $5,
		queue_name = $6, processed_at = NULL, created_at = now(), updated_at = now()
		WHERE dedupe_key = $1 AND status = 'done' AND payload->>'released' = 'true'`,
		t.DedupeKey, t.UserID, payload, t.TraceID, t.SourceEvent, t.QueueName)
	return tag.RowsAffected() > 0, err
}

// encode сериализует payload сам: ошибка pgx при кодировании включила бы значения (email) в текст.
func encode(t Task) (string, error) {
	b, err := json.Marshal(t.Payload)
	if err != nil {
		return "", diag.Safef("outbox %s: payload encode failed", t.Operation)
	}
	return string(b), nil
}

// EnqueueConsentBlock — задача teyca_block_consent «один раз» на пользователя: ключ общий для consent-sync,
// сверки и upsert.
func EnqueueConsentBlock(ctx context.Context, tx pgx.Tx, origin string, userID, subID int64) error {
	trace := fmt.Sprintf("%s:%d:%d", origin, userID, subID)
	source := fmt.Sprintf("%s:%d", origin, subID)
	_, err := EnqueueOnce(ctx, tx, Task{Operation: OpTeycaBlockConsent,
		DedupeKey: fmt.Sprintf("consent-block:%d", userID), UserID: userID, Payload: map[string]any{"status": "blocked"},
		TraceID: &trace, SourceEvent: &source})
	return err
}
