package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
	"github.com/Nikita-Silent/teyca-sync/go/internal/outbox"
)

// claimsMarker — строка журнала «закрепление прежних слияний выполнено» (user_id 0, не деньги).
const claimsMarker = "merge_claim_backfill:v2" // v1 — черновик до первого запуска Go, без id_column

// claimsLock — ключ pg_advisory_xact_lock закрепления: два процесса при перекрывающемся деплое не строят его вдвоём.
const claimsLock = 0x7465796361_02 // "teyca" + 02

// Основание закрепления (payload.proof). Поведение одно — запись другой карте только через разбор, —
// но оператору видно, доказан ли перенос: ошибочное «candidate» снимается удалением строки закрепления (README).
const (
	proofSourceEvent = "source_event" // завершённое слияние; телефон его события и одна запись с историей
	proofCandidate   = "candidate"    // источник не записан, записей несколько или исход слияния неизвестен
)

// Состояние слияния карты по старым ключам. Открытые (задача Python ещё не выполнялась, денег не было)
// при старте не закрепляются: источник резервирует dispatcher перед первым денежным шагом задачи.
const (
	mergeOpen     = 0
	mergeUnknown  = 1 // задача dead, строка журнала в sending/needs_review: деньги могли уйти
	mergeComplete = 2 // merge_log, выполненная задача или отправленный шаг
)

// BackfillLegacyClaims один раз на базу закрепляет записи старой БД за картами, слитыми до привязки к ID
// (Python и прежний Go: merge_log, задачи merge-finalize:<карта>, журнал merge:<карта>). Иначе после DELETE
// такой карты (Python удалял и merge_log, и журнал) или смены её телефона ту же запись получила бы новая карта.
// Запускается serve при старте, до открытия порта: переносы не ставятся, пока закрепление не сделано.
// Без старой БД или её уникальной колонки ID ничего не делает (переносов нет или они идут на разбор) и
// выполнится при первом старте, когда они появятся.
// Старая БД нужна только до отметки: потом её недоступность старт не останавливает. Колонка ID, выбранная
// при закреплении, записана в отметке и закрепляется за процессом (Pin): ключи *:old:<ID> не меняют смысл.
func BackfillLegacyClaims(ctx context.Context, pool *pgxpool.Pool, old *oldb.Repo) error {
	var col *string
	err := pool.QueryRow(ctx, `SELECT payload->>'id_column' FROM bonus_accrual_log WHERE idempotency_key = $1`,
		claimsMarker).Scan(&col)
	if err == nil {
		if col == nil || *col == "" { // отметку пишет только этот код, всегда с колонкой: иначе её правили руками
			return diag.Safef("%s: id_column is missing", claimsMarker)
		}
		old.Pin(*col)
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if ready, err := old.Ready(ctx); err != nil || !ready {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, claimsLock); err != nil {
			return err
		}
		var done bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key = $1)`,
			claimsMarker).Scan(&done); err != nil || done {
			return err
		}
		return backfillClaims(ctx, tx, old)
	})
}

type cardPhones struct {
	proof, other map[string]bool // последние 10 цифр: телефон события слияния; остальные известные
	state        int             // mergeOpen/mergeUnknown/mergeComplete — по самому сильному следу
}

func backfillClaims(ctx context.Context, tx pgx.Tx, old *oldb.Repo) error {
	cards, err := mergedCards(ctx, tx)
	if err != nil {
		return err
	}
	var phones []string
	seen := map[string]bool{}
	var unmapped []int64
	uids := make([]int64, 0, len(cards))
	for uid, c := range cards {
		if c.state == mergeOpen {
			continue
		}
		uids = append(uids, uid)
		set := c.proof
		if len(set) == 0 {
			set = c.other
		}
		if len(set) == 0 {
			unmapped = append(unmapped, uid)
		}
		for p := range set {
			if !seen[p] {
				seen[p] = true
				phones = append(phones, p)
			}
		}
	}
	slices.Sort(uids)
	slices.Sort(unmapped)
	ids, err := old.IDs(ctx, phones)
	if err != nil {
		return err
	}
	// Одна запись — одно закрепление. Сильнее: завершённое слияние с доказанным источником, затем завершённое
	// кандидатом, затем с неизвестным исходом; при равенстве — меньший user_id. Две карты с доказанным
	// переносом одной записи (запись уже перенесена дважды) — разбор у второй, а не тихий выбор.
	type pick struct {
		uid          int64
		rank         int
		proof, phone string
	}
	picks := map[string]pick{}
	type conflict struct {
		uid       int64
		id, phone string
	}
	var conflicts []conflict
	noRecord := 0
	for _, uid := range uids {
		c := cards[uid]
		set, proof := c.proof, proofSourceEvent
		if len(set) == 0 {
			set, proof = c.other, proofCandidate
		}
		found := false
		for p := range set {
			kind, rank := proof, 1
			if len(ids[p]) != 1 || c.state != mergeComplete { // какую из записей слил Python, не записано
				kind = proofCandidate
			}
			switch {
			case c.state == mergeComplete && kind == proofSourceEvent:
				rank = 3
			case c.state == mergeComplete:
				rank = 2
			}
			for _, id := range ids[p] {
				found = true
				cur, ok := picks[id]
				switch {
				case !ok || rank > cur.rank:
					picks[id] = pick{uid, rank, kind, p}
				case rank == 3 && cur.rank == 3 && cur.uid != uid:
					conflicts = append(conflicts, conflict{uid, id, p})
				}
			}
		}
		if !found && len(set) > 0 {
			noRecord++
		}
	}
	for _, c := range conflicts {
		if err := outbox.MergeReview(ctx, tx, c.uid, c.id, outbox.ReviewLegacyConflict,
			map[string]any{"phone": c.phone}); err != nil {
			return err
		}
	}
	var (
		users                 []int64
		keys, proofs, phonesA []string
	)
	for id, p := range picks {
		users = append(users, p.uid)
		keys = append(keys, outbox.KeyMergeClaim(id))
		proofs = append(proofs, p.proof)
		phonesA = append(phonesA, p.phone)
	}
	tag, err := tx.Exec(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		SELECT u, 'merge_old_db', k, 'done', jsonb_build_object('state', 'done', 'source', 'legacy_backfill', 'proof', p, 'phone', ph), now(), now()
		FROM unnest($1::bigint[], $2::text[], $3::text[], $4::text[]) AS t(u, k, p, ph)
		ON CONFLICT ON CONSTRAINT uq_bonus_accrual_idempotency_key DO NOTHING`, users, keys, proofs, phonesA)
	if err != nil {
		return err
	}
	// Слитые карты, телефона которых не осталось нигде (удалены до webhook_inbox): их записи не закрепить —
	// список в отметке для сверки владельцем (README, «Перенос истории старой БД»).
	nUnmapped := len(unmapped)
	if nUnmapped > 1000 {
		unmapped = unmapped[:1000]
	}
	// no_record_cards — телефон есть, но записи с историей и ID по нему в экспорте нет (сверка экспорта).
	marker, err := json.Marshal(map[string]any{"state": "done", "merged_cards": len(uids), "open_cards": len(cards) - len(uids),
		"claimed": tag.RowsAffected(), "unmapped_cards": nUnmapped, "unmapped_users": unmapped, "no_record_cards": noRecord,
		"conflicts": len(conflicts), "id_column": old.IDColumn()})
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (0, 'merge_old_db', $1, 'done', $2, now(), now())`, claimsMarker, string(marker)); err != nil {
		return err
	}
	slog.Info("merge_legacy_claims_backfilled", "merged_cards", len(uids), "open_cards", len(cards)-len(uids), "phones", len(phones),
		"claimed", tag.RowsAffected(), "no_record_cards", noRecord, "conflicts", len(conflicts))
	if nUnmapped > 0 {
		slog.Warn("merge_legacy_claims_unmapped", "cards", nUnmapped)
	}
	return nil
}

// mergedCards — карты, слитые по старым ключам, и их телефоны. Задача Python, закрытая без денег и без
// merge_log (карты не было), слиянием не считается. Телефон события слияния (source_event_id merge_log или
// задачи → webhook_inbox) — тот, по которому Python читал старую БД; остальные — users и применённые события
// карты. События разбираются так же, как при приёме (pass/pass_data, user_id строкой).
func mergedCards(ctx context.Context, tx pgx.Tx) (map[int64]*cardPhones, error) {
	cards := map[int64]*cardPhones{}
	card := func(uid int64) *cardPhones {
		c := cards[uid]
		if c == nil {
			c = &cardPhones{proof: map[string]bool{}, other: map[string]bool{}}
			cards[uid] = c
		}
		return c
	}
	// Задача Python: выполнена с бонусом или merge_log, или бонус отправлен (bonus_done) — завершённое;
	// dead — исход неизвестен; ожидающая — открытая; выполнена без денег и merge_log — не слияние.
	rows, err := tx.Query(ctx, `WITH merged AS (
			SELECT user_id, source_event_id, 2 AS state FROM merge_log
			UNION SELECT user_id, source_event_id,
				CASE WHEN coalesce(payload->>'bonus_done', '') = 'true' OR coalesce(payload->>'merge_logged', '') = 'true' THEN 2
					WHEN status = 'dead' THEN 1 ELSE 0 END
				FROM external_call_outbox
				WHERE operation = 'merge_finalize' AND dedupe_key ~ '^merge-finalize:[0-9]+$'
				AND NOT (status = 'done' AND coalesce(payload->>'bonus_done', '') <> 'true'
					AND coalesce(payload->>'merge_logged', '') <> 'true')
			UNION SELECT user_id, NULL, CASE coalesce(payload->>'state', '') WHEN 'done' THEN 2 WHEN 'pending' THEN 0 ELSE 1 END
				FROM bonus_accrual_log WHERE idempotency_key ~ '^merge(_sums)?:[0-9]+$')
		SELECT m.user_id, m.state, i.payload FROM merged m LEFT JOIN webhook_inbox i ON i.source_event_id = m.source_event_id`)
	if err != nil {
		return nil, err
	}
	var uid int64
	var state int32
	var payload []byte
	if _, err := pgx.ForEachRow(rows, []any{&uid, &state, &payload}, func() error {
		c := card(uid)
		c.state = max(c.state, int(state))
		if p := eventPhone(payload, uid); p != "" {
			c.proof[p] = true
		}
		return nil
	}); err != nil {
		return nil, err
	}
	ids := make([]int64, 0, len(cards))
	for id := range cards {
		ids = append(ids, id)
	}
	var phone *string
	rows, err = tx.Query(ctx, `SELECT user_id, phone FROM users WHERE user_id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	if _, err := pgx.ForEachRow(rows, []any{&uid, &phone}, func() error {
		if p := oldb.PhoneLast10(phone); p != "" {
			cards[uid].other[p] = true
		}
		return nil
	}); err != nil {
		return nil, err
	}
	var rawUID, rawPhone []byte
	rows, err = tx.Query(ctx, `SELECT coalesce(payload->'pass', payload->'pass_data')->'user_id',
			coalesce(payload->'pass', payload->'pass_data')->'phone'
		FROM webhook_inbox WHERE status = 'done' AND coalesce(last_error, '') <> 'stale' AND jsonb_typeof(coalesce(payload->'pass', payload->'pass_data')->'phone') IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	if _, err := pgx.ForEachRow(rows, []any{&rawUID, &rawPhone}, func() error {
		id, ok := parseUserID(rawUID)
		if c := cards[id]; ok && c != nil {
			if p := oldb.PhoneLast10(passPhone(rawPhone)); p != "" {
				c.other[p] = true
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return cards, nil
}

// EventPhone — последние 10 цифр телефона из события webhook_inbox (как при приёме); "" — события нет,
// оно другой карты или телефона в нём нет. Для задач слияния Python: по их source_event_id.
func EventPhone(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, sourceEventID string, userID int64) (string, error) {
	var payload []byte
	err := q.QueryRow(ctx, `SELECT payload FROM webhook_inbox WHERE source_event_id = $1`, sourceEventID).Scan(&payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return eventPhone(payload, userID), err
}

func eventPhone(payload []byte, userID int64) string {
	var body map[string]json.RawMessage
	if json.Unmarshal(payload, &body) != nil {
		return ""
	}
	env, err := ParseEnvelope(body)
	if err != nil || env.UserID != userID {
		return ""
	}
	return oldb.PhoneLast10(passPhone(env.Pass["phone"]))
}
