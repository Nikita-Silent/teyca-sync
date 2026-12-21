package inbox

import (
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5"

	"github.com/Nikita-Silent/teyca-sync/go/internal/outbox"
)

// claimsMarker — строка журнала «закрепление прежних слияний выполнено» (user_id 0, не деньги).
const claimsMarker = "merge_claim_backfill:v1"

// ensureLegacyClaims один раз на базу закрепляет записи старой БД за картами, слитыми до привязки к ID
// (Python и прежний Go: merge_log, задачи merge-finalize:<карта>, журнал merge:<карта>). Иначе после DELETE
// такой карты (Python удалял и merge_log, и журнал) или смены её телефона ту же запись получила бы новая карта.
// Телефоны карты — все, какие она присылала (webhook_inbox) и нынешний: какой из них слил Python, не записано,
// поэтому закрепляются записи по каждому. Набор слитых по старым ключам после этой версии не растёт.
// Ошибка — событие повторится: переносы не идут, пока закрепление не сделано.
func (h *Handler) ensureLegacyClaims(ctx context.Context) error {
	h.claimsMu.Lock()
	defer h.claimsMu.Unlock()
	if h.claimsDone {
		return nil
	}
	var done bool
	if err := h.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key = $1)`,
		claimsMarker).Scan(&done); err != nil {
		return err
	}
	if !done {
		if err := h.backfillClaims(ctx); err != nil {
			return err
		}
	}
	h.claimsDone = true
	return nil
}

func (h *Handler) backfillClaims(ctx context.Context) error {
	rows, err := h.Pool.Query(ctx, `WITH merged AS (
			SELECT user_id FROM merge_log
			UNION SELECT user_id FROM external_call_outbox WHERE operation = 'merge_finalize' AND dedupe_key ~ '^merge-finalize:[0-9]+$'
			UNION SELECT user_id FROM bonus_accrual_log WHERE idempotency_key ~ '^merge(_sums)?:[0-9]+$'),
		phones AS (
			SELECT u.user_id, u.phone FROM users u JOIN merged USING (user_id)
			UNION SELECT m.user_id, i.payload->'pass'->>'phone' FROM webhook_inbox i
				JOIN merged m ON i.payload->'pass'->>'user_id' = m.user_id::text)
		SELECT DISTINCT user_id, right(regexp_replace(coalesce(phone, ''), '[^0-9]', '', 'g'), 10) AS last10 FROM phones
		WHERE length(regexp_replace(coalesce(phone, ''), '[^0-9]', '', 'g')) >= 10 ORDER BY user_id`)
	if err != nil {
		return err
	}
	byPhone := map[string][]int64{}
	var uid int64
	var last10 string
	if _, err := pgx.ForEachRow(rows, []any{&uid, &last10}, func() error {
		byPhone[last10] = append(byPhone[last10], uid)
		return nil
	}); err != nil {
		return err
	}
	phones := make([]string, 0, len(byPhone))
	for p := range byPhone {
		phones = append(phones, p)
	}
	ids, err := h.OldDB.IDs(ctx, phones)
	if err != nil {
		return err
	}
	claimed := 0
	err = pgx.BeginFunc(ctx, h.Pool, func(tx pgx.Tx) error {
		for p, list := range ids {
			for _, id := range list {
				// Несколько слитых карт на одном телефоне — запись за первой; новые карты в любом случае — разбор.
				tag, err := tx.Exec(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
					VALUES ($1, 'merge_old_db', $2, 'done', '{"state":"done","source":"legacy_backfill"}', now(), now())
					ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO NOTHING`, byPhone[p][0], outbox.KeyMergeClaim(id))
				if err != nil {
					return err
				}
				claimed += int(tag.RowsAffected())
			}
		}
		_, err := tx.Exec(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
			VALUES (0, 'merge_old_db', $1, 'done', '{"state":"done"}', now(), now())
			ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO NOTHING`, claimsMarker)
		return err
	})
	if err == nil {
		slog.Info("merge_legacy_claims_backfilled", "cards_phones", len(phones), "claimed", claimed)
	}
	return err
}
