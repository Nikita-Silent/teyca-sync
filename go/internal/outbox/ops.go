package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/pynum"
)

// block — teyca_block_invalid_email / teyca_block_consent: key1=<status> и статус в listmonk_users.
func (d *Dispatcher) block(ctx context.Context, c claim) error {
	if ok, err := d.userExists(ctx, c.UserID); err != nil || !ok {
		if err != nil {
			return err
		}
		return d.finish(ctx, c, nil)
	}
	status := payloadString(c.Payload, "status")
	if status == "" {
		status = "blocked"
	}
	if err := d.sendKeyIfChanged(ctx, c, "key1", status); err != nil {
		return err
	}
	return d.complete(ctx, c, nil, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE listmonk_users SET consent_pending = false, consent_checked_at = now(),
			status = $2, updated_at = now() WHERE user_id = $1`, c.UserID, status)
		return err
	})
}

// emailRepair — teyca_email_repair_sync: победителю key6=bugs, проигравшему (c.UserID) email=null,
// key6=bugs и, если нужно, key1="bad email".
func (d *Dispatcher) emailRepair(ctx context.Context, c claim) error {
	repairID, ok1, err1 := payloadInt(c.Payload, "repair_id")
	winner, ok2, err2 := payloadInt(c.Payload, "winner_user_id")
	if err := errors.Join(err1, err2); err != nil {
		return err
	}
	if !ok1 || !ok2 {
		return diag.Safef("email_repair_sync payload missing repair_id/winner_user_id")
	}
	sub, hasSub, err := payloadInt(c.Payload, "winner_subscriber_id")
	if err != nil {
		return err
	}
	var loserEmail, repairEmail *string
	err = d.Pool.QueryRow(ctx, `SELECT u.email, r.normalized_email FROM users u
		LEFT JOIN email_repair_log r ON r.id = $2 WHERE u.user_id = $1`, c.UserID, repairID).Scan(&loserEmail, &repairEmail)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if err == nil {
		// Шаг победителя сохраняется в задаче: при бюджете в один вызов на окно повтор не начнёт заново.
		if !payloadBool(c.Payload, "winner_done") {
			if err := d.callTeyca(ctx, c, func() error {
				return d.Teyca.UpdatePass(ctx, winner, map[string]any{"key6": "bugs"})
			}); err != nil {
				return err
			}
			c.Payload["winner_done"] = true
			if err := d.saveProgress(ctx, c); err != nil {
				return err
			}
		}
		fields := map[string]any{"key6": "bugs"}
		// Исправление (§1.4): у проигравшего уже другой email — не стираем его и не ставим bad email.
		newEmail := loserEmail != nil && *loserEmail != "" && (repairEmail == nil || strings.ToLower(strings.TrimSpace(*loserEmail)) != *repairEmail)
		if !newEmail {
			fields["email"] = nil
			if v, ok := c.Payload["mark_bad_email"].(bool); !ok || v {
				fields["key1"] = "bad email"
			}
		}
		if err := d.callTeyca(ctx, c, func() error { return d.Teyca.UpdatePass(ctx, c.UserID, fields) }); err != nil {
			return err
		}
	}
	var subArg *int64
	if hasSub {
		subArg = &sub
	}
	return d.complete(ctx, c, nil, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE email_repair_log SET status = 'teyca_synced', winner_user_id = $2,
			winner_subscriber_id = $3, processed_at = now(), next_retry_at = NULL, error_text = NULL, updated_at = now()
			WHERE id = $1`, repairID, winner, subArg)
		return err
	})
}

// mergeFinalize — бонус → суммы (Н5) → key2 → merge_log. Флаги шагов в payload — как у Python.
func (d *Dispatcher) mergeFinalize(ctx context.Context, c claim) error {
	oldID := payloadString(c.Payload, "old_id")
	var merged, exists bool
	if err := d.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM merge_log WHERE user_id = $1),
		EXISTS(SELECT 1 FROM users WHERE user_id = $1)`, c.UserID).Scan(&merged, &exists); err != nil {
		return err
	}
	if merged || !exists {
		c.Payload["merge_logged"] = merged
		return d.finishMerge(ctx, c, oldID)
	}
	// Журнал привязан к записи старой БД (old_id), а не к получателю: одна запись — один перенос.
	// Задачи без old_id (Python, Go до привязки) — по старым ключам карты.
	bonusKey, sumsKey := fmt.Sprintf("merge:%d", c.UserID), fmt.Sprintf("merge_sums:%d", c.UserID)
	if oldID != "" {
		bonusKey, sumsKey = "merge:old:"+oldID, "merge_sums:old:"+oldID
		// Привязку делает inbox (уникальный ключ задачи); здесь — разбор, появившийся после постановки,
		// и ручные правки очереди.
		other, err := MergeClaimedByOther(ctx, d.Pool, c.UserID, oldID)
		if err != nil {
			return err
		}
		held, err := mergeReviewed(ctx, d.Pool, c.UserID, oldID)
		if err != nil {
			return err
		}
		if other || held {
			if other {
				if err := MergeReview(ctx, d.Pool, c.UserID, oldID, ReviewClaimed, nil); err != nil {
					return err
				}
			}
			return d.finish(ctx, c, c.Payload)
		}
	}

	bonus, hasBonus, err := payloadNumber(c.Payload, "old_bonus_value")
	if err != nil {
		return err // повреждённая задача не закрывается как выполненная
	}
	if hasBonus && bonus.Sign() > 0 {
		amount := json.Number(pynum.Canonical(bonus))
		if err := d.runMoneyStep(ctx, c, moneyStep{
			key: bonusKey, reason: "merge_old_db", pythonFlag: true, amount: amount,
			prepare: func(context.Context) (any, error) { return amount, nil },
			send: func(ctx context.Context, _ any) error {
				return d.Teyca.AccrueBonus(ctx, c.UserID, pyFloat(bonus))
			},
		}); err != nil {
			return err
		}
	}

	old, err := d.oldSums(c)
	if err != nil {
		return err
	}
	if len(old) > 0 {
		if err := d.runMoneyStep(ctx, c, moneyStep{
			key: sumsKey, reason: "merge_sums", slots: 2,
			prepare: func(ctx context.Context) (any, error) { return d.sumsTarget(ctx, c, old) },
			send: func(ctx context.Context, target any) error {
				return d.Teyca.UpdatePass(ctx, c.UserID, target.(map[string]any))
			},
		}); err != nil {
			return err
		}
	}

	if !payloadBool(c.Payload, "key2_done") {
		if err := d.sendKeyIfChanged(ctx, c, "key2", payloadString(c.Payload, "merge_key2_value")); err != nil {
			return err
		}
		c.Payload["key2_done"] = true
		if err := d.saveProgress(ctx, c); err != nil {
			return err
		}
	}
	srcType := payloadString(c.Payload, "source_event_type")
	if srcType == "" {
		srcType = "UPDATE"
	}
	c.Payload["merge_logged"] = true
	return d.complete(ctx, c, c.Payload, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO merge_log (user_id, merged_at, source_event_type, source_event_id, trace_id, merge_version)
			SELECT $1, now(), $2, $3, $4, 1 WHERE NOT EXISTS (SELECT 1 FROM merge_log WHERE user_id = $1)`,
			c.UserID, srcType, c.SourceEvent, c.TraceID)
		return err
	})
}

// sumFields — накопительные поля, которые складываются при слиянии (Н5). visits* — целые.
var sumFields = []string{"summ", "summ_all", "visits", "visits_all"}

// oldSums — старые суммы из old_sums задачи; у задач Python их нет — суммы не переносятся.
// Значения точные (big.Rat), нулевые пропускаются.
func (d *Dispatcher) oldSums(c claim) (map[string]*big.Rat, error) {
	out := map[string]*big.Rat{}
	if raw, ok := c.Payload["old_sums"].(map[string]any); ok {
		for _, f := range sumFields {
			v, ok, err := payloadNumber(raw, f)
			if err != nil {
				return nil, err
			}
			if ok && v.Sign() != 0 {
				out[f] = v
			}
		}
		return out, nil
	}
	// Задача Python: источник не записан, а телефон карты с тех пор мог смениться — сумм не переносим,
	// как не переносил и сам Python (Н5: перенос сумм — с переключения, для задач Go).
	slog.Info("merge_legacy_sums_skipped", "user_id", c.UserID)
	return out, nil
}

// finishMerge закрывает задачу слияния без переноса (карты нет или она уже слита). Если по записи старой
// БД денежных шагов не было (строк журнала нет), запись освобождается: её сможет занять другая карта или
// та же после повторного CREATE.
func (d *Dispatcher) finishMerge(ctx context.Context, c claim, oldID string) error {
	if oldID != "" {
		var paid bool
		if err := d.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key IN ($1, $2))`,
			"merge:old:"+oldID, "merge_sums:old:"+oldID).Scan(&paid); err != nil {
			return err
		}
		c.Payload["released"] = !paid
	}
	return d.finish(ctx, c, c.Payload)
}

// sumsTarget читает карту и считает абсолютные значения «Teyca + старая база» точно, без float.
// Поля нет в ответе — ошибка: без текущего значения PUT затёр бы данные Teyca.
func (d *Dispatcher) sumsTarget(ctx context.Context, c claim, old map[string]*big.Rat) (any, error) {
	// Слот GET зарезервирован в runMoneyStep вместе со слотом PUT.
	if err := d.guard(ctx, c); err != nil {
		return nil, err
	}
	body, err := d.Teyca.GetPass(ctx, c.UserID)
	if err != nil {
		return nil, err
	}
	var card map[string]json.RawMessage
	if err := json.Unmarshal(body, &card); err != nil {
		return nil, diag.Safef("teyca get_pass: response is not an object")
	}
	if inner, ok := card["pass"]; ok {
		if err := json.Unmarshal(inner, &card); err != nil {
			return nil, diag.Safef("teyca get_pass: pass is not an object")
		}
	}
	target := map[string]any{}
	for f, add := range old {
		raw, ok := card[f]
		if !ok {
			return nil, diag.Safef("teyca get_pass: field %s is missing", f)
		}
		cur, ok := cardNumber(raw)
		if !ok {
			return nil, diag.Safef("teyca get_pass: field %s is not a number", f)
		}
		sum := new(big.Rat).Add(cur, add)
		if strings.HasPrefix(f, "visits") && !sum.IsInt() {
			return nil, diag.Safef("teyca get_pass: field %s is not an integer", f)
		}
		target[f] = json.Number(pynum.Canonical(sum))
	}
	return target, nil
}

// cardNumber — число карты: JSON-число, строка с числом, null или пустая строка (= 0).
func cardNumber(raw json.RawMessage) (*big.Rat, bool) {
	var v any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&v); err != nil {
		return nil, false
	}
	var s string
	switch x := v.(type) {
	case nil:
		return new(big.Rat), true
	case json.Number:
		s = x.String()
	case string:
		if s = strings.TrimSpace(x); s == "" {
			return new(big.Rat), true
		}
	default:
		return nil, false
	}
	if strings.Contains(s, "/") {
		return nil, false
	}
	return new(big.Rat).SetString(s)
}

// pyFloat форматирует как str(float) в Python: 123 → "123.0" (значение бонуса в POST, как у Python).
func pyFloat(v *big.Rat) string {
	s := pynum.Canonical(v)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}
