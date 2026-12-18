package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/listmonk"
)

// errSubscriberTaken — подписчик, которого изменил бы upsert, связан с другим пользователем.
var errSubscriberTaken = diag.Safef("listmonk_users: subscriber_id is mapped to another user")

// subscriberLock — пространство pg_advisory_xact_lock для subscriber_id (LISTMONK_SUBSCRIBER_LOCK_NAMESPACE).
const subscriberLock = 2002

// listmonkUpsert — external_dispatcher_worker.py:363-480: upsert подписчика, маппинг в listmonk_users,
// при записанном маппинге — бонус за согласие. Занятый subscriber_id или email — повтор, не done.
func (d *Dispatcher) listmonkUpsert(ctx context.Context, c claim) error {
	if ok, err := d.userExists(ctx, c.UserID); err != nil || !ok {
		if err != nil {
			return err
		}
		return d.finish(ctx, c, nil)
	}
	email := strings.ToLower(strings.TrimSpace(payloadString(c.Payload, "email")))
	attribs, _ := c.Payload["attributes"].(map[string]any)
	listIDs := payloadIntList(c.Payload, "list_ids")
	sub, hasSub, _ := payloadInt(c.Payload, "subscriber_id") // как _payload_optional_int: не целое — id нет, создаём по email
	var subID *int64
	if hasSub {
		subID = &sub
	}
	eventType := strings.TrimSpace(payloadString(c.Payload, "event_type"))
	if eventType == "" {
		eventType = "UPDATE"
	}
	if err := d.guard(ctx, c); err != nil {
		return err
	}
	// Перед каждым изменением в Listmonk и до его конца: захват наш (EnqueueLatest не сменит его, пока идёт
	// запрос) и подписчик не связан с другим пользователем (сверка не привяжет его, пока идёт запрос).
	// Порядок блокировок — как у записи результата (fenced): users, строка задачи, подписчик.
	var takenID int64
	check := func(ctx context.Context, id int64) (func(), error) {
		tx, err := d.Pool.Begin(ctx)
		if err != nil {
			return nil, err
		}
		release := func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }
		err = d.holdClaim(ctx, tx, c, id)
		if errors.Is(err, errSubscriberTaken) {
			takenID = id
		}
		if err != nil {
			release()
			return nil, err
		}
		return release, nil
	}
	st, err := d.Listmonk.Upsert(ctx, email, listIDs, attribs, subID, check)
	switch {
	case errors.Is(err, errSubscriberTaken):
		st = listmonk.State{ID: takenID} // Listmonk не менялся; ниже — тот же разбор конфликта, что после записи
	case err != nil:
		return err
	}
	attrJSON, err := json.Marshal(orEmpty(attribs))
	if err != nil {
		return diag.Safef("attributes encode failed")
	}
	lists := make([]string, len(st.ListIDs))
	for i, id := range st.ListIDs {
		lists[i] = fmt.Sprint(id)
	}
	var dup error
	mapped := false
	err = d.fenced(ctx, c, func(tx pgx.Tx, _ map[string]any) error {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE user_id = $1)`, c.UserID).Scan(&exists); err != nil || !exists {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, subscriberLock, st.ID); err != nil {
			return err
		}
		if email != "" {
			rows, err := tx.Query(ctx, `SELECT user_id FROM listmonk_users WHERE lower(trim(email)) = $1 AND user_id <> $2
				ORDER BY user_id LIMIT 2`, email, c.UserID)
			if err != nil {
				return err
			}
			others, err := pgx.CollectRows(rows, pgx.RowTo[int64])
			if err != nil {
				return err
			}
			for _, other := range others { // ремонт дубля email (email_repair_log.create_pending)
				if _, err := tx.Exec(ctx, `INSERT INTO email_repair_log (normalized_email, incoming_user_id, existing_user_id,
					source_event_type, source_event_id, trace_id, status, attempts, created_at, updated_at)
					VALUES ($1, $2, $3, $4, $5, $6, 'pending', 0, now(), now())
					ON CONFLICT ON CONSTRAINT uq_email_repair_log_email_user_pair DO UPDATE SET
						source_event_type = EXCLUDED.source_event_type, source_event_id = EXCLUDED.source_event_id,
						trace_id = EXCLUDED.trace_id, status = 'pending', attempts = 0, next_retry_at = NULL, error_text = NULL,
						processed_at = NULL, winner_user_id = NULL, winner_subscriber_id = NULL, updated_at = now()`,
					email, c.UserID, other, eventType, c.SourceEvent, c.TraceID); err != nil {
					return err
				}
			}
			if len(others) > 0 {
				dup = diag.Safef("listmonk_users: email is mapped to another user")
				return nil
			}
		}
		var taken bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM listmonk_users WHERE subscriber_id = $1 AND user_id <> $2)`,
			st.ID, c.UserID).Scan(&taken); err != nil {
			return err
		}
		if taken {
			dup = diag.Safef("listmonk_users: subscriber_id is mapped to another user")
			return nil
		}
		// Заблокированный подписчик (статус или подписка в целевом списке): решение «blocked» не сбрасывается,
		// бонуса и key1=confirmed нет, блокировка в Teyca — той же транзакцией (как consent-sync и сверка).
		status := st.Status
		if st.Blocked {
			status = "blocked"
		}
		if _, err := tx.Exec(ctx, `INSERT INTO listmonk_users (user_id, subscriber_id, email, status, list_ids, attributes,
				consent_pending, consent_checked_at, created_at, updated_at)
			VALUES ($1, $2, NULLIF($3, ''), $4, $5, $6, NOT $7, CASE WHEN $7 THEN now() END, now(), now())
			ON CONFLICT (user_id) DO UPDATE SET subscriber_id = EXCLUDED.subscriber_id, email = EXCLUDED.email,
				status = EXCLUDED.status, list_ids = EXCLUDED.list_ids, attributes = EXCLUDED.attributes,
				consent_pending = EXCLUDED.consent_pending,
				consent_checked_at = coalesce(EXCLUDED.consent_checked_at, listmonk_users.consent_checked_at), updated_at = now()`,
			c.UserID, st.ID, email, status, strings.Join(lists, ","), string(attrJSON), st.Blocked); err != nil {
			return err
		}
		if st.Blocked {
			return EnqueueConsentBlock(ctx, tx, "listmonk-upsert", c.UserID, st.ID)
		}
		mapped = true
		return nil
	})
	if err != nil {
		return err
	}
	if dup != nil {
		slog.Error("listmonk_mapping_conflict", "user_id", c.UserID, "error", diag.String(dup))
		return dup // email_repair_log уже записан; задача повторится
	}
	if mapped {
		if err := d.consentBonus(ctx, c); err != nil {
			return err
		}
	}
	return d.finish(ctx, c, nil)
}

// holdClaim в транзакции tx блокирует users, строку задачи по токену захвата и (id != 0) подписчика и
// проверяет, что подписчик не связан с другим пользователем.
func (d *Dispatcher) holdClaim(ctx context.Context, tx pgx.Tx, c claim, id int64) error {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE`, c.UserID); err != nil {
		return err
	}
	var held int64
	err := tx.QueryRow(ctx, `SELECT id FROM external_call_outbox WHERE id = $1 AND status = 'processing'
		AND locked_by = $2 FOR UPDATE`, c.ID, c.Token).Scan(&held)
	if errors.Is(err, pgx.ErrNoRows) {
		return errClaimLost
	}
	if err != nil {
		return err
	}
	if id == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, subscriberLock, id); err != nil {
		return err
	}
	var other bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM listmonk_users WHERE subscriber_id = $1 AND user_id <> $2)`,
		id, c.UserID).Scan(&other); err != nil {
		return err
	}
	if other {
		return errSubscriberTaken
	}
	return nil
}

// consentBonus — бонус за согласие (:790-848): один раз, журнал email_consent:{user_id} по протоколу Н1,
// затем key1=confirmed. Комбинированная ветка с merge не переносится (спека §1.4).
func (d *Dispatcher) consentBonus(ctx context.Context, c claim) error {
	key := fmt.Sprintf("email_consent:%d", c.UserID)
	amount := json.Number(d.ConsentBonus)
	if err := d.runMoneyStep(ctx, c, moneyStep{
		key: key, reason: "email_consent", amount: amount,
		prepare: func(context.Context) (any, error) { return amount, nil },
		send:    func(ctx context.Context, _ any) error { return d.Teyca.AccrueBonus(ctx, c.UserID, d.ConsentBonus) },
	}); err != nil {
		return err
	}
	var key1Done bool
	err := d.Pool.QueryRow(ctx, `SELECT coalesce(payload->>'key1_done', '') = 'true' FROM bonus_accrual_log
		WHERE idempotency_key = $1`, key).Scan(&key1Done)
	if errors.Is(err, pgx.ErrNoRows) || key1Done {
		return nil // запись удалил DELETE пользователя или key1 уже отправлен
	}
	if err != nil {
		return err
	}
	if err := d.sendKeyIfChanged(ctx, c, "key1", "confirmed"); err != nil {
		return err
	}
	// needs_review остаётся на разборе; done и строка Python без state — done с key1_done.
	_, err = d.Pool.Exec(ctx, `UPDATE bonus_accrual_log SET payload = payload || '{"key1_done":true}', updated_at = now(),
		status = CASE WHEN payload->>'state' = 'needs_review' THEN status ELSE 'done' END,
		processed_at = CASE WHEN payload->>'state' = 'needs_review' THEN processed_at ELSE now() END
		WHERE idempotency_key = $1 AND coalesce(payload->>'state', 'done') IN ('done', 'needs_review')`, key)
	return err
}

// listmonkDelete — :482-501: DELETE подписчика; без subscriber_id задача закрывается.
func (d *Dispatcher) listmonkDelete(ctx context.Context, c claim) error {
	sub, ok, _ := payloadInt(c.Payload, "subscriber_id") // не целое — как None в Python: удалять нечего
	if ok {
		if err := d.guard(ctx, c); err != nil {
			return err
		}
		if err := d.Listmonk.Delete(ctx, sub); err != nil {
			return err
		}
	}
	return d.finish(ctx, c, nil)
}

// payloadIntList — _payload_int_list: целые JSON-числа и строки из цифр, прочее пропускается.
func payloadIntList(p map[string]any, key string) []int64 {
	raw, _ := p[key].([]any)
	out := []int64{}
	for _, item := range raw {
		s := ""
		switch v := item.(type) {
		case json.Number:
			s = v.String()
		case string:
			s = strings.TrimSpace(v)
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil && !strings.ContainsAny(s, "+-") {
			out = append(out, n)
		}
	}
	return out
}

func orEmpty(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}
