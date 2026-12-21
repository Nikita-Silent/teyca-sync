package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
	"github.com/Nikita-Silent/teyca-sync/go/internal/outbox"
)

var (
	errLockBusy  = errors.New("user_lock_busy")
	errClaimLost = errors.New("inbox claim lost: row was re-claimed or reset")
	mergeTZ      = time.FixedZone("UTC+7", 7*3600)
)

// Handler применяет одно событие inbox (спека §1.2, §1.3, Н3).
type Handler struct {
	Pool    *pgxpool.Pool
	OldDB   *oldb.Repo
	MX      *MXChecker
	ListIDs []int64
}

// Claim — захваченная строка webhook_inbox.
type Claim struct {
	ID        int64
	Token     string
	Payload   []byte
	Attempts  int
	CreatedAt time.Time
}

type event struct {
	Claim
	Pass        Pass
	Type        string
	TraceID     *string
	SourceEvent *string
	ReceivedAt  time.Time
	queueName   string
	userID      int64
}

// Process выполняет событие и отметку «обработано» одной транзакцией.
// Ошибка ErrInvalid — схема не прошла, строку надо сразу сделать dead.
func (h *Handler) Process(ctx context.Context, c Claim) error {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(c.Payload, &body); err != nil {
		return diag.Safef("%w: payload is not an object", ErrInvalid)
	}
	env, err := ParseEnvelope(body)
	if err != nil {
		return err
	}
	p, err := ParsePass(env)
	if err != nil {
		return err
	}
	ev := event{Claim: c, Pass: p, Type: env.Type, userID: env.UserID,
		TraceID: optStr(body["trace_id"]), SourceEvent: optStr(body["source_event_id"]), ReceivedAt: c.CreatedAt}
	if s := optStr(body["received_at"]); s != nil {
		if t, err := time.Parse(time.RFC3339Nano, *s); err == nil {
			ev.ReceivedAt = t
		}
	}
	ev.queueName = map[string]string{"CREATE": "queue-create", "UPDATE": "queue-update", "DELETE": "queue-delete"}[env.Type]

	// Н3 до обращения в старую БД: устаревшему событию история не нужна, и недоступная
	// старая БД не должна довести его до dead. Окончательная проверка — под блокировкой.
	preStale, err := isStale(ctx, h.Pool, ev)
	if err != nil {
		return diag.Stage("stale_precheck", err)
	}
	var old *oldb.Data
	if env.Type != "DELETE" && !preStale {
		// История читается до транзакции и блокировки, как в проде (update_user.py:92-101).
		var merged bool
		if err := h.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM merge_log WHERE user_id = $1)`, ev.userID).Scan(&merged); err != nil {
			return diag.Stage("merge_log", err)
		}
		if !merged {
			if old, err = h.OldDB.Get(ctx, p.Str("phone")); err != nil {
				return diag.Stage("old_db", err)
			}
		}
	}

	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		return diag.Stage("begin", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Первая попытка не ждёт блокировку, повторные — ждут (users.py:52-65).
	lockSQL := `SELECT pg_try_advisory_xact_lock($1::bigint)`
	if c.Attempts > 0 {
		lockSQL = `SELECT true FROM (SELECT pg_advisory_xact_lock($1::bigint)) l`
	}
	var locked bool
	if err := tx.QueryRow(ctx, lockSQL, ev.userID).Scan(&locked); err != nil {
		return diag.Stage("lock", err)
	}
	if !locked {
		return diag.Safef("%w: user_id=%d", errLockBusy, ev.userID)
	}

	stale, err := isStale(ctx, tx, ev)
	if err != nil {
		return diag.Stage("stale_check", err)
	}
	if preStale && !stale && ev.Type != "DELETE" { // пользователь удалён между проверками: нужна история — повтор
		return diag.Safef("stale precheck changed under lock")
	}
	lastError := ""
	var sub *int64
	switch {
	case stale: // Н3: устаревшее событие пропускается целиком
		lastError = "stale"
		slog.Info("inbox_event_stale", "user_id", ev.userID, "inbox_id", ev.ID, "event_type", ev.Type)
	case ev.Type == "DELETE":
		sub, err = h.handleDelete(ctx, tx, ev)
		err = diag.Stage("delete", err)
	default:
		err = diag.Stage("upsert", h.handleUpsert(ctx, tx, ev, old))
	}
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE webhook_inbox SET status = 'done', locked_at = NULL, locked_by = NULL,
		last_error = NULLIF($3, ''), next_retry_at = NULL, processed_at = now(), updated_at = now()
		WHERE id = $1 AND status = 'processing' AND locked_by = $2`, ev.ID, ev.Token, lastError)
	if err != nil {
		return diag.Stage("mark_done", err)
	}
	if tag.RowsAffected() != 1 {
		return errClaimLost
	}
	if err := tx.Commit(ctx); err != nil {
		return diag.Stage("commit", err)
	}
	if ev.Type == "DELETE" && !stale {
		var subID any
		if sub != nil {
			subID = *sub
		}
		slog.Info("delete_processed", "user_id", ev.userID, "subscriber_id", subID)
	}
	return nil
}

func isStale(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, ev event) (bool, error) {
	var stale bool
	err := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE user_id = $1 AND last_event_ts IS NOT NULL
		AND (last_event_ts, last_event_id::bigint) > ($2::timestamptz, $3::bigint))`,
		ev.userID, ev.ReceivedAt, ev.ID).Scan(&stale)
	return stale, err
}

func (h *Handler) handleDelete(ctx context.Context, tx pgx.Tx, ev event) (*int64, error) {
	// Сначала строка users, как у записи результата outbox (users → прочие строки): иначе встречный deadlock.
	if _, err := tx.Exec(ctx, `SELECT 1 FROM users WHERE user_id = $1 FOR UPDATE`, ev.userID); err != nil {
		return nil, err
	}
	var sub *int64
	err := tx.QueryRow(ctx, `SELECT subscriber_id FROM listmonk_users WHERE user_id = $1`, ev.userID).Scan(&sub)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if sub != nil {
		if _, err := outbox.EnqueueOnce(ctx, tx, h.task(ev, outbox.OpListmonkDelete, outbox.KeyListmonkDelete(ev.userID),
			map[string]any{"subscriber_id": *sub})); err != nil {
			return nil, err
		}
	}
	// Журнал бонусов не удаляется (в отличие от Python, delete_user.py:61-64): его строка — денежный маркер
	// «вид операции + user_id». Профиль может вернуться (запоздалый UPDATE, повторный CREATE), право на
	// бонус и перенос сумм — нет (Н1).
	for _, q := range []string{
		`DELETE FROM listmonk_users WHERE user_id = $1`,
		`DELETE FROM merge_log WHERE user_id = $1`,
		`DELETE FROM users WHERE user_id = $1`,
	} {
		if _, err := tx.Exec(ctx, q, ev.userID); err != nil {
			return nil, err
		}
	}
	return sub, nil
}

func (h *Handler) handleUpsert(ctx context.Context, tx pgx.Tx, ev event, old *oldb.Data) error {
	prof := profileFrom(ev.Pass)
	if ev.Type == "UPDATE" && !ev.Pass.HasTags {
		// Без ключа tags теги остаются прежними (update_user.py:127-129).
		var tags []byte
		err := tx.QueryRow(ctx, `SELECT tags FROM users WHERE user_id = $1`, ev.userID).Scan(&tags)
		if err == nil {
			prof.tags = tags
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
	}
	var merged bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM merge_log WHERE user_id = $1)`, ev.userID).Scan(&merged); err != nil {
		return err
	}
	// В Go история не складывается в users (В2, Н5); она уходит в merge_finalize.
	mergeNeeded := !merged && old != nil && (old.Ambiguous || old.HasMergeData() &&
		(old.Summ != nil || old.SummAll != nil || old.SummLast != nil || old.CheckSumm != nil || old.Visits != nil || old.VisitsAll != nil))
	var prevPhone *string // телефон карты до события; hadRow — карта уже была
	hadRow := mergeNeeded
	if mergeNeeded {
		if err := tx.QueryRow(ctx, `SELECT phone FROM users WHERE user_id = $1`, ev.userID).Scan(&prevPhone); errors.Is(err, pgx.ErrNoRows) {
			hadRow = false
		} else if err != nil {
			return err
		}
	}

	won, err := h.upsertResolvingEmail(ctx, tx, ev, prof)
	if err != nil || !won {
		return err
	}

	email := ev.Pass.Str("email")
	if !h.MX.deliverable(ctx, email) {
		if err := outbox.EnqueueLatest(ctx, tx, h.task(ev, outbox.OpTeycaBlockInvalidEmail,
			outbox.KeyInvalidEmailBlock(ev.userID), map[string]any{"status": "blocked"})); err != nil {
			return err
		}
		// Исправление (§1.2 шаг 8): старый валидный email не должен поставить confirmed после blocked.
		_, err := tx.Exec(ctx, `UPDATE external_call_outbox SET status = 'done', last_error = 'superseded: email invalid',
			processed_at = now(), updated_at = now() WHERE dedupe_key = $1 AND status IN ('pending', 'failed')`,
			outbox.KeyListmonkSync(ev.userID))
		slog.Info("email_invalid_block_enqueued", "user_id", ev.userID)
		return err
	}

	var sub *int64
	if err := tx.QueryRow(ctx, `SELECT subscriber_id FROM listmonk_users WHERE user_id = $1`, ev.userID).Scan(&sub); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	listIDs := h.ListIDs
	if listIDs == nil {
		listIDs = []int64{}
	}
	if err := outbox.EnqueueLatest(ctx, tx, h.task(ev, outbox.OpListmonkUpsert, outbox.KeyListmonkSync(ev.userID), map[string]any{
		"email": email, "list_ids": listIDs, "attributes": ev.Pass.Attributes(), "subscriber_id": sub, "event_type": ev.Type,
	})); err != nil {
		return err
	}
	if !mergeNeeded {
		return nil
	}
	return h.enqueueMerge(ctx, tx, ev, old, hadRow, prevPhone)
}

// enqueueMerge ставит перенос истории старой БД. Перенос уникален по записи старой БД (old.ID): ключ задачи
// привязывает её к одной карте. Всё, где получатель не однозначен, идёт на ручной разбор без начисления.
func (h *Handler) enqueueMerge(ctx context.Context, tx pgx.Tx, ev event, old *oldb.Data, hadRow bool, prevPhone *string) error {
	// Перенос по старым ключам карты (Python, Go до привязки к ID) уже был или идёт — второй не ставим.
	var legacy bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key IN ($1, $2))
		OR EXISTS(SELECT 1 FROM external_call_outbox WHERE dedupe_key = $3)`, fmt.Sprintf("merge:%d", ev.userID),
		fmt.Sprintf("merge_sums:%d", ev.userID), outbox.KeyMergeFinalize(ev.userID)).Scan(&legacy); err != nil || legacy {
		return err
	}
	if old.Ambiguous {
		return outbox.MergeReview(ctx, tx, ev.userID, "", outbox.ReviewAmbiguous, nil)
	}
	details := map[string]any{"old_bonus_value": old.Bonus,
		"old_sums": map[string]any{"summ": old.Summ, "summ_all": old.SummAll, "visits": old.Visits, "visits_all": old.VisitsAll}}
	if err := outbox.LockOldRecord(ctx, tx, old.ID); err != nil { // резерв записи задачей Python — по очереди
		return err
	}
	// Строка задачи — с блокировкой: dispatcher освобождает запись в той же строке, и CREATE видит либо
	// открытую задачу, либо уже освобождённую (Rearm), но не промежуточное состояние.
	if _, err := tx.Exec(ctx, `SELECT 1 FROM external_call_outbox WHERE dedupe_key = $1 FOR UPDATE`,
		outbox.KeyMergeFinalizeOld(old.ID)); err != nil {
		return err
	}
	// Запись уже за этой картой: своя задача (повтор, DELETE и повторный CREATE) или закрепление прежнего
	// слияния — ставить нечего.
	var own bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM bonus_accrual_log WHERE idempotency_key = $1 AND user_id = $3)
		OR EXISTS(SELECT 1 FROM external_call_outbox WHERE dedupe_key = $2 AND user_id = $3
			AND coalesce(payload->>'released', '') <> 'true')`,
		outbox.KeyMergeClaim(old.ID), outbox.KeyMergeFinalizeOld(old.ID), ev.userID).Scan(&own); err != nil || own {
		return err
	}
	prev := oldb.PhoneLast10(prevPhone)
	why := ""
	if held, err := outbox.MergeHeld(ctx, tx, ev.userID); err != nil {
		return err
	} else if held {
		why = outbox.ReviewCardHeld // разбор липкий: решение за оператором, а не за следующим UPDATE
	} else if hadRow && prev != "" && prev != oldb.PhoneLast10(ev.Pass.Str("phone")) {
		// Сменился телефон (первое заполнение — не смена): без подтверждения Teyca история могла стать чужой.
		why = outbox.ReviewPhoneChanged
	} else if other, err := outbox.MergeClaimedByOther(ctx, tx, ev.userID, old.ID); err != nil {
		return err
	} else if other {
		why = outbox.ReviewClaimed
	}
	if why != "" {
		return outbox.MergeReview(ctx, tx, ev.userID, old.ID, why, details)
	}
	payload := map[string]any{
		"bonus_done": false, "key2_done": false, "merge_logged": false,
		"old_id":            old.ID,
		"phone":             oldb.PhoneLast10(ev.Pass.Str("phone")), // по нему прочитана запись: dispatcher сверяет с картой
		"merge_key2_value":  "merge " + time.Now().In(mergeTZ).Format("02.01.2006 15:04"),
		"source_event_type": ev.Type,
	}
	for k, v := range details {
		payload[k] = v
	}
	t := h.task(ev, outbox.OpMergeFinalize, outbox.KeyMergeFinalizeOld(old.ID), payload)
	created, err := outbox.EnqueueOnce(ctx, tx, t)
	if err == nil && !created { // ключ занят задачей, закрытой без денег (карту удалили раньше) — занимаем заново
		created, err = outbox.Rearm(ctx, tx, t)
	}
	if err != nil {
		return err
	}
	if !created { // ключ занят: своя задача (повтор) — ничего; чужая (гонка двух карт) — разбор
		if other, err := outbox.MergeClaimedByOther(ctx, tx, ev.userID, old.ID); err != nil || !other {
			return err
		}
		return outbox.MergeReview(ctx, tx, ev.userID, old.ID, outbox.ReviewClaimed, details)
	}
	slog.Info("merge_enqueued", "user_id", ev.userID, "old_id", old.ID)
	return nil
}

func (h *Handler) task(ev event, op, key string, payload any) outbox.Task {
	t := outbox.Task{Operation: op, DedupeKey: key, UserID: ev.userID, Payload: payload,
		TraceID: ev.TraceID, SourceEvent: ev.SourceEvent}
	if op != outbox.OpTeycaEmailRepairSync {
		t.QueueName = &ev.queueName
	}
	return t
}

// profile — строка users из pass (build_profile_from_pass + нормализация users.upsert).
type profile struct {
	email, phone, firstName, lastName, patName, birthday, gender, barcode, discount, loyalty, dateLast, city, referal *string
	bonus, summ, summAll, summLast, checkSumm                                                                         *float64
	visits, visitsAll                                                                                                 *int64
	tags                                                                                                              []byte // jsonb или nil
}

func profileFrom(p Pass) profile {
	pr := profile{
		email: normEmail(p.Str("email")), phone: p.Str("phone"), firstName: p.Str("first_name"), lastName: p.Str("last_name"),
		patName: p.Str("pat_name"), birthday: p.Str("birthday"), gender: p.Str("gender"), barcode: p.Str("barcode"),
		discount: p.Str("discount"), loyalty: p.Str("loyalty_level"), dateLast: p.Str("date_last"), city: p.Str("city"),
		referal: trimmed(p.Str("referal")),
		bonus:   p.Float("bonus"), summ: p.Float("summ"), summAll: p.Float("summ_all"), summLast: p.Float("summ_last"),
		checkSumm: p.Float("check_summ"), visits: p.Int("visits"), visitsAll: p.Int("visits_all"),
	}
	if p.Tags != nil {
		pr.tags, _ = json.Marshal(p.Tags)
	}
	return pr
}

func (h *Handler) upsertUser(ctx context.Context, tx pgx.Tx, ev event, pr profile) error {
	_, err := tx.Exec(ctx, `INSERT INTO users (user_id, email, phone, first_name, last_name, pat_name, birthday, gender,
		barcode, discount, bonus, loyalty_level, summ, summ_all, summ_last, check_summ, visits, visits_all, date_last,
		city, referal, tags, last_event_ts, last_event_id, created_at, updated_at, version)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24::bigint::text, now(), now(), 1)
		ON CONFLICT (user_id) DO UPDATE SET email = EXCLUDED.email, phone = EXCLUDED.phone,
		first_name = EXCLUDED.first_name, last_name = EXCLUDED.last_name, pat_name = EXCLUDED.pat_name,
		birthday = EXCLUDED.birthday, gender = EXCLUDED.gender, barcode = EXCLUDED.barcode, discount = EXCLUDED.discount,
		bonus = EXCLUDED.bonus, loyalty_level = EXCLUDED.loyalty_level, summ = EXCLUDED.summ, summ_all = EXCLUDED.summ_all,
		summ_last = EXCLUDED.summ_last, check_summ = EXCLUDED.check_summ, visits = EXCLUDED.visits,
		visits_all = EXCLUDED.visits_all, date_last = EXCLUDED.date_last, city = EXCLUDED.city, referal = EXCLUDED.referal,
		tags = EXCLUDED.tags, last_event_ts = EXCLUDED.last_event_ts, last_event_id = EXCLUDED.last_event_id, updated_at = now()`,
		ev.userID, pr.email, pr.phone, pr.firstName, pr.lastName, pr.patName, pr.birthday, pr.gender, pr.barcode, pr.discount,
		pr.bonus, pr.loyalty, pr.summ, pr.summAll, pr.summLast, pr.checkSumm, pr.visits, pr.visitsAll, pr.dateLast, pr.city,
		pr.referal, pr.tags, ev.ReceivedAt, ev.ID)
	return err
}

// upsertResolvingEmail пишет users в savepoint; конфликт уникального email решается по Р5/Р6
// (email_conflict.py:48-197). Возвращает false, если текущий user_id проиграл email.
func (h *Handler) upsertResolvingEmail(ctx context.Context, tx pgx.Tx, ev event, pr profile) (bool, error) {
	sp, err := tx.Begin(ctx)
	if err != nil {
		return false, err
	}
	err = h.upsertUser(ctx, sp, ev, pr)
	if err == nil {
		return true, sp.Commit(ctx)
	}
	_ = sp.Rollback(ctx)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "uq_users_email_lower_trim" {
		return false, err
	}

	norm := ""
	if pr.email != nil {
		norm = *pr.email
	}
	// Выражение — как у уникального индекса; FOR UPDATE: email кандидата не сменится до очистки.
	rows, err := tx.Query(ctx, `SELECT user_id, phone, date_last, updated_at FROM users
		WHERE lower(trim(email)) = $1 AND user_id <> $2 ORDER BY user_id LIMIT 10 FOR UPDATE`, norm, ev.userID)
	if err != nil {
		return false, err
	}
	others, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (candidate, error) {
		var c candidate
		return c, r.Scan(&c.userID, &c.phone, &c.dateLast, &c.updatedAt)
	})
	if err != nil {
		return false, err
	}
	if len(others) == 0 { // конфликт исчез — обычная запись
		return true, h.upsertUser(ctx, tx, ev, pr)
	}
	self := candidate{userID: ev.userID, phone: ev.Pass.Str("phone"), dateLast: ev.Pass.Str("date_last")}
	winner, losers, markBad := resolveDuplicate(append([]candidate{self}, others...))
	won := winner == ev.userID
	srcID, traceID := ev.SourceEvent, ev.TraceID
	runID := "eh8-runtime:" + time.Now().UTC().Format(time.RFC3339Nano)
	if srcID == nil {
		srcID = &runID
	}
	if traceID == nil {
		traceID = &runID
	}
	for _, l := range losers {
		if l == ev.userID {
			continue
		}
		tag, err := tx.Exec(ctx, `UPDATE users SET email = NULL, updated_at = now() WHERE user_id = $1 AND lower(trim(email)) = $2`, l, norm)
		if err != nil {
			return false, err
		}
		if tag.RowsAffected() == 0 { // адрес уже другой — чинить нечего
			continue
		}
		if err := h.clearListmonkEmail(ctx, tx, l); err != nil {
			return false, err
		}
		if err := h.enqueueRepair(ctx, tx, ev, norm, l, winner, markBad, srcID, traceID); err != nil {
			return false, err
		}
	}
	if !won {
		pr.email = nil
	}
	if err := h.upsertUser(ctx, tx, ev, pr); err != nil {
		return false, err
	}
	if !won {
		// §1.2: email проигравшего убирается из обеих таблиц, иначе старый маппинг
		// listmonk_users продолжит держать адрес победителя.
		if err := h.clearListmonkEmail(ctx, tx, ev.userID); err != nil {
			return false, err
		}
		if err := h.enqueueRepair(ctx, tx, ev, norm, ev.userID, winner, markBad, srcID, traceID); err != nil {
			return false, err
		}
	}
	slog.Info("email_conflict_resolved", "user_id", ev.userID, "winner_user_id", winner, "won", won, "mark_bad_email", markBad)
	return won, nil
}

func (h *Handler) clearListmonkEmail(ctx context.Context, tx pgx.Tx, userID int64) error {
	_, err := tx.Exec(ctx, `UPDATE listmonk_users SET email = NULL, updated_at = now() WHERE user_id = $1`, userID)
	return err
}

func (h *Handler) enqueueRepair(ctx context.Context, tx pgx.Tx, ev event, norm string, loser, winner int64, markBad bool, srcID, traceID *string) error {
	var id int64
	err := tx.QueryRow(ctx, `INSERT INTO email_repair_log (normalized_email, incoming_user_id, existing_user_id,
		winner_user_id, winner_subscriber_id, source_event_type, source_event_id, trace_id, status, attempts,
		next_retry_at, error_text, processed_at, mark_bad_email, created_at, updated_at)
		VALUES ($1, $2, $3, $3, NULL, 'BACKFILL', $4, $5, 'db_applied', 0, NULL, NULL, now(), $6, now(), now())
		ON CONFLICT ON CONSTRAINT uq_email_repair_log_email_user_pair DO UPDATE SET winner_user_id = EXCLUDED.winner_user_id,
		winner_subscriber_id = NULL, source_event_type = 'BACKFILL', source_event_id = EXCLUDED.source_event_id,
		trace_id = EXCLUDED.trace_id, status = 'db_applied', attempts = 0, next_retry_at = NULL, error_text = NULL,
		processed_at = now(), mark_bad_email = EXCLUDED.mark_bad_email, updated_at = now()
		RETURNING id`, norm, loser, winner, srcID, traceID, markBad).Scan(&id)
	if err != nil {
		return err
	}
	t := h.task(ev, outbox.OpTeycaEmailRepairSync, outbox.KeyEmailRepairSync(id), map[string]any{
		"repair_id": id, "winner_user_id": winner, "winner_subscriber_id": nil, "mark_bad_email": markBad})
	t.UserID, t.SourceEvent, t.TraceID = loser, srcID, traceID
	_, err = outbox.EnqueueOnce(ctx, tx, t)
	return err
}

type candidate struct {
	userID          int64
	phone, dateLast *string
	updatedAt       *time.Time
}

// resolveDuplicate — политика Р5/Р6 (email_duplicate_policy.py): свежий date_last, затем updated_at,
// затем меньший user_id; bad email не ставится, только если у всех один непустой телефон.
func resolveDuplicate(cs []candidate) (winner int64, losers []int64, markBad bool) {
	rank := func(c candidate) (int, time.Time) {
		if t, ok := parseDateLast(c.dateLast); ok {
			return 2, t
		}
		if c.updatedAt != nil {
			return 1, *c.updatedAt
		}
		return 0, time.Time{}
	}
	best := cs[0]
	for _, c := range cs[1:] {
		br, bt := rank(best)
		cr, ct := rank(c)
		if cr > br || (cr == br && (ct.After(bt) || (ct.Equal(bt) && c.userID < best.userID))) {
			best = c
		}
	}
	markBad = best.phone == nil || *best.phone == ""
	for _, c := range cs {
		if c.userID == best.userID {
			continue
		}
		losers = append(losers, c.userID)
		if c.phone == nil || best.phone == nil || *c.phone != *best.phone {
			markBad = true
		}
	}
	return best.userID, losers, markBad
}

// parseDateLast — как datetime.fromisoformat для типичных форм; наивное время считается UTC.
func parseDateLast(s *string) (time.Time, bool) {
	if s == nil {
		return time.Time{}, false
	}
	v := strings.TrimSpace(*s)
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999", "2006-01-02T15:04", "2006-01-02 15:04", "2006-01-02"} {
		if t, err := time.Parse(layout, v); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func optStr(raw json.RawMessage) *string {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return nil
	}
	return trimmed(&s)
}

func trimmed(s *string) *string {
	if s == nil {
		return nil
	}
	v := strings.TrimSpace(*s)
	if v == "" {
		return nil
	}
	return &v
}

func normEmail(s *string) *string {
	if s == nil {
		return nil
	}
	v := strings.ToLower(strings.TrimSpace(*s))
	if v == "" {
		return nil
	}
	return &v
}

// retryDelay — base·2^(n-1) с потолком (retry_backoff.py).
func retryDelay(attempt int, base, max time.Duration) time.Duration {
	d := base
	for i := 1; i < attempt && d < max; i++ {
		d *= 2
	}
	if d > max {
		d = max
	}
	return d
}
