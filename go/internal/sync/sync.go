// Package sync — периодические сверки с Listmonk: consent-sync (спека §1.5) и reconcile (§1.6).
// Teyca не вызывают и бонусы не начисляют; блокировка уходит в outbox задачей teyca_block_consent.
package sync

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/listmonk"
	"github.com/Nikita-Silent/teyca-sync/go/internal/outbox"
)

// Закладки в sync_state (source, list_id) — те же, что у Python.
const (
	sourceConsent     = "listmonk_consent"
	sourceReconcile   = "listmonk_reconcile"
	sourceConsistency = "listmonk_consistency"
	subscriberLock    = 2002 // pg_advisory_xact_lock по subscriber_id, как в outbox и Python
	suspiciousBatch   = 10   // пакет, в котором «все пропали» считается сбоем выдачи
)

// errMappingConflict — subscriber_id или email заняты другим пользователем: маппинг не пишется.
var errMappingConflict = errors.New("listmonk mapping conflict")

// errMappingGone — пользователя удалили или его маппинг сменился за время прогона: ничего не пишется
// и восстановленным не считается.
var errMappingGone = errors.New("listmonk mapping gone")

// errAlreadyMapped — у пользователя уже есть маппинг на другого подписчика: фаза 1 его не перепривязывает
// (решение владельца по ревью PR #33).
var errAlreadyMapped = errors.New("listmonk user already mapped")

// minPause — пауза между прогонами с работой: бэклог не превращается в полные обходы Listmonk подряд.
const minPause = time.Second

// Runner — общие настройки обеих сверок.
type Runner struct {
	Pool      *pgxpool.Pool
	Listmonk  *listmonk.Client
	ListIDs   []int64 // LISTMONK_LIST_IDS
	BatchSize int     // CONSENT_SYNC_BATCH_SIZE
}

// Loop — как scheduled_task.py, но с паузой minPause, пока прогон что-то обработал, иначе пауза interval.
// beat — отметка цикла для watchdog и /health, перед каждым прогоном.
// beat — цикл жив (перед прогоном), ok — прогон завершился без ошибки.
func Loop(ctx context.Context, name string, interval time.Duration, beat, ok func(), run func(context.Context) (int, error)) {
	for ctx.Err() == nil {
		beat()
		n, err := run(ctx)
		if err == nil {
			ok()
		}
		if err != nil && ctx.Err() == nil {
			slog.Error(name+"_failed", "error", diag.String(err))
			n = 0
		}
		pause := interval
		if n > 0 {
			pause = minPause
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
	}
}

// Consent — один прогон consent-sync (consent_sync_worker.py:303-406). Возвращает число
// обработанных подписчиков с маппингом. При сбое закладка сдвигается до последнего успешного.
func (r *Runner) Consent(ctx context.Context) (int, error) {
	processed := 0
	for _, listID := range r.ListIDs {
		wmTime, wmID, err := r.loadWatermark(ctx, sourceConsent, listID)
		if err != nil {
			return processed, err
		}
		deltas, err := r.Listmonk.Updated(ctx, listID, wmTime, wmID, r.BatchSize)
		if err != nil {
			return processed, err
		}
		lastTime, lastID := wmTime, wmID
		var runErr error
		for _, d := range deltas {
			users, err := r.usersBySubscriber(ctx, d.ID)
			if err != nil {
				runErr = err
				break
			}
			switch len(users) {
			case 0:
				slog.Info("consent_sync_subscriber_not_mapped", "subscriber_id", d.ID, "list_id", listID)
			case 1:
				processed++
				if err := r.markConsent(ctx, users[0], d, blocked(d, r.ListIDs)); err != nil {
					runErr = err
				}
			default:
				slog.Error("consent_sync_duplicate_subscriber_mapping", "subscriber_id", d.ID, "list_id", listID, "user_ids", users)
			}
			if runErr != nil {
				break
			}
			at := d.UpdatedAt
			lastTime, lastID = &at, d.ID
		}
		// Сравнивается пара: при том же id и новом updated_at закладка тоже сдвигается
		// (Python сравнивал только id и в этом случае заново брал того же подписчика каждый прогон).
		if lastID != wmID || !sameTime(lastTime, wmTime) {
			if err := r.saveWatermark(ctx, sourceConsent, listID, lastTime, lastID); err != nil {
				return processed, errors.Join(runErr, err)
			}
		}
		if runErr != nil {
			return processed, runErr
		}
	}
	return processed, nil
}

// blocked — статус подписчика или подписки в целевом списке из blocked/blocklisted/blacklisted.
// unsubscribed блокировкой не считается — так в проде (listmonk.py:160-169, 1227-1228).
func blocked(d listmonk.Delta, targets []int64) bool {
	if isBlocked(d.Status) {
		return true
	}
	for _, id := range targets {
		if isBlocked(d.ListStatuses[id]) {
			return true
		}
	}
	return false
}

func isBlocked(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "blocked", "blocklisted", "blacklisted":
		return true
	}
	return false
}

// markConsent — mark_checked и, при блокировке, задача teyca_block_consent «один раз» в той же
// транзакции. Если маппинг сменился, пока шёл прогон, ничего не пишется.
func (r *Runner) markConsent(ctx context.Context, userID int64, d listmonk.Delta, isBlocked bool) error {
	return pgx.BeginFunc(ctx, r.Pool, func(tx pgx.Tx) error {
		// Порядок блокировок как у inbox и outbox: users, затем зависимые строки.
		if _, err := tx.Exec(ctx, `SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE`, userID); err != nil {
			return err
		}
		var current int64
		err := tx.QueryRow(ctx, `SELECT subscriber_id FROM listmonk_users WHERE user_id = $1 FOR UPDATE`, userID).Scan(&current)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && current != d.ID {
			slog.Warn("consent_sync_mapping_changed_skip_mark_checked", "user_id", userID, "subscriber_id", d.ID)
			return nil
		}
		if err != nil {
			return err
		}
		status := d.Status
		if isBlocked {
			status = "blocked"
		}
		if _, err := tx.Exec(ctx, `UPDATE listmonk_users SET consent_pending = false, consent_checked_at = now(),
			status = $2, updated_at = now() WHERE user_id = $1`, userID, status); err != nil {
			return err
		}
		if !isBlocked {
			return nil
		}
		if err := outbox.EnqueueConsentBlock(ctx, tx, "consent-sync", userID, d.ID); err != nil {
			return err
		}
		slog.Info("consent_sync_blocked", "user_id", userID, "subscriber_id", d.ID)
		return nil
	})
}

// Reconcile — один прогон reconcile (listmonk_reconcile_worker.py:160-245): фаза 1 по изменениям
// подписчиков, затем фаза 2 — круговая проверка маппингов. Возвращает число восстановленных маппингов.
func (r *Runner) Reconcile(ctx context.Context) (int, error) {
	if len(r.ListIDs) == 0 {
		return 0, nil
	}
	restored := 0
	for _, listID := range r.ListIDs {
		wmTime, wmID, err := r.loadWatermark(ctx, sourceReconcile, listID)
		if err != nil {
			return restored, err
		}
		deltas, err := r.Listmonk.Updated(ctx, listID, wmTime, wmID, r.BatchSize)
		if err != nil { // как в Python: список пропускается, остальные идут
			slog.Error("listmonk_reconcile_list_fetch_failed", "list_id", listID, "error", diag.String(err))
			continue
		}
		var lastTime *time.Time
		var lastID int64
		var runErr error
		for _, d := range deltas {
			ok, err := r.reconcileDelta(ctx, d, listID)
			if err != nil {
				runErr = err
				break
			}
			if ok {
				restored++
			}
			at := d.UpdatedAt
			lastTime, lastID = &at, d.ID
		}
		if lastTime != nil {
			if err := r.saveWatermark(ctx, sourceReconcile, listID, lastTime, lastID); err != nil {
				return restored, errors.Join(runErr, err)
			}
		}
		if runErr != nil {
			return restored, runErr
		}
	}
	n, err := r.consistency(ctx)
	return restored + n, err
}

// reconcileDelta связывает подписчика без маппинга с пользователем: по attribs.user_id, если такой
// пользователь есть, иначе по email, если он совпал ровно с одним. Бонус не начисляется (:370-430).
func (r *Runner) reconcileDelta(ctx context.Context, d listmonk.Delta, listID int64) (bool, error) {
	users, err := r.usersBySubscriber(ctx, d.ID)
	if err != nil {
		return false, err
	}
	switch {
	case len(users) > 1:
		slog.Error("listmonk_reconcile_duplicate_subscriber_mapping", "subscriber_id", d.ID, "list_id", listID, "user_ids", users)
		return false, nil
	case len(users) == 1:
		return false, nil // уже связан
	}
	log := slog.With("subscriber_id", d.ID, "list_id", listID)
	var userID int64
	source := "attribute"
	if id, present, valid := attrUserID(d.Attribs); valid {
		var exists bool
		if err := r.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE user_id = $1)`, id).Scan(&exists); err != nil {
			return false, err
		}
		if exists {
			userID = id
		} else {
			log.Info("listmonk_reconcile_attribute_user_not_found", "attribute_user_id", id)
		}
	} else if present {
		log.Info("listmonk_reconcile_invalid_attribute_user_id")
	}
	if email := strings.ToLower(strings.TrimSpace(d.Email)); userID == 0 && email != "" {
		source = "email"
		// Выражение уникального индекса users: поиск по нему, а не перебором таблицы.
		rows, err := r.Pool.Query(ctx, `SELECT user_id FROM users WHERE lower(trim(email)) = $1 AND trim(email) <> ''
			ORDER BY user_id LIMIT 2`, email)
		if err != nil {
			return false, err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return false, err
		}
		switch len(ids) {
		case 1:
			userID = ids[0]
		case 0:
			log.Info("listmonk_reconcile_email_not_found")
		default:
			log.Info("listmonk_reconcile_email_ambiguous", "user_ids", ids)
		}
	}
	if userID == 0 {
		log.Info("listmonk_reconcile_unmapped")
		return false, nil
	}
	// Заблокированный подписчик: блокировка уходит в Teyca той же транзакцией, что и маппинг, —
	// consent-sync уже прошёл его по закладке и сам не поставит (решение владельца по ревью PR #33).
	err = r.writeMapping(ctx, userID, d.ID, d.Email, d.Status, d.ListIDs, d.Attribs, nil, blocked(d, r.ListIDs))
	if errors.Is(err, errAlreadyMapped) {
		log.Info("listmonk_reconcile_user_already_mapped", "user_id", userID)
		return false, nil
	}
	if errors.Is(err, errMappingGone) {
		log.Info("listmonk_reconcile_user_deleted", "user_id", userID)
		return false, nil
	}
	if errors.Is(err, errMappingConflict) {
		// В Python исключение обрывало прогон, и сверка вставала на этом подписчике навсегда.
		log.Error("listmonk_reconcile_mapping_conflict", "user_id", userID, "error", diag.String(err))
		return false, nil
	}
	if err != nil {
		return false, err
	}
	log.Info("listmonk_reconcile_mapping_restored", "user_id", userID, "source", source)
	return true, nil
}

// attrUserID — _extract_attr_user_id: целое JSON-число или строка из цифр. present — ключ есть.
func attrUserID(attribs map[string]any) (id int64, present, valid bool) {
	raw, present := attribs["user_id"]
	s := ""
	switch v := raw.(type) {
	case json.Number:
		s = v.String()
	case string:
		s = strings.TrimSpace(v)
		if strings.ContainsAny(s, "+-") {
			return 0, present, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, present, err == nil
}

// consistency — фаза 2 (:247-330): пакет маппингов после закладки по user_id, одна пакетная проверка
// в Listmonk; пропавшего подписчика восстанавливаем, как в проде (до Н4).
func (r *Runner) consistency(ctx context.Context) (int, error) {
	_, last, err := r.loadWatermark(ctx, sourceConsistency, 0)
	if err != nil {
		return 0, err
	}
	type row struct {
		userID, subID int64
		email, status *string
		lists         *string
		attribs       []byte
	}
	rows, err := r.Pool.Query(ctx, `SELECT user_id, subscriber_id, email, status, list_ids, attributes FROM listmonk_users
		WHERE user_id > $1 ORDER BY user_id LIMIT $2`, last, max(1, r.BatchSize))
	if err != nil {
		return 0, err
	}
	batch, err := pgx.CollectRows(rows, func(rw pgx.CollectableRow) (row, error) {
		var x row
		err := rw.Scan(&x.userID, &x.subID, &x.email, &x.status, &x.lists, &x.attribs)
		return x, err
	})
	if err != nil {
		return 0, err
	}
	if len(batch) == 0 { // круг пройден — начать сначала
		return 0, r.saveWatermark(ctx, sourceConsistency, 0, nil, 0)
	}
	ids := make([]int64, len(batch))
	for i, x := range batch {
		ids[i] = x.subID
	}
	live, err := r.Listmonk.Existing(ctx, ids)
	if err != nil {
		slog.Error("listmonk_reconcile_state_check_batch_failed", "count", len(batch), "error", diag.String(err))
		return 0, nil
	}
	// Ни одного из большого пакета — скорее сбой выдачи, чем массовое удаление: восстановление
	// перезаписало бы статусы живых подписчиков. Закладка стоит, проверка повторится.
	if len(live) == 0 && len(batch) >= suspiciousBatch {
		slog.Error("listmonk_reconcile_all_missing_suspicious", "count", len(batch))
		return 0, nil
	}
	restored := 0
	for _, x := range batch {
		if live[x.subID] {
			last = x.userID
			continue
		}
		// Обязательные — LISTMONK_LIST_IDS; прочие сохранённые (сторонние, исторические) — по возможности:
		// удалённый или недоступный сторонний список не мешает восстановлению.
		var extra []int64
		for _, l := range parseLists(deref(x.lists)) {
			if !slices.Contains(r.ListIDs, l) {
				extra = append(extra, l)
			}
		}
		attribs := map[string]any{}
		if len(x.attribs) > 0 {
			if err := decodeJSON(x.attribs, &attribs); err != nil || attribs == nil {
				attribs = map[string]any{}
			}
		}
		log := slog.With("user_id", x.userID, "old_subscriber_id", x.subID)
		// Пакет прочитан до HTTP: пользователя могли удалить (DELETE) — тогда подписчика не пересоздаём.
		var current int64
		err := r.Pool.QueryRow(ctx, `SELECT subscriber_id FROM listmonk_users WHERE user_id = $1`, x.userID).Scan(&current)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && current != x.subID {
			log.Info("listmonk_reconcile_consistency_mapping_changed")
			last = x.userID
			continue
		}
		if err != nil {
			return restored, err
		}
		// Перед изменением в Listmonk и до конца запроса: пользователь и его маппинг не меняются, подписчик,
		// найденный по email, не связан с другим пользователем (порядок блокировок — как в writeMapping).
		check := func(ctx context.Context, id int64) (func(), error) {
			tx, err := r.Pool.Begin(ctx)
			if err != nil {
				return nil, err
			}
			release := func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }
			if err := r.holdMapping(ctx, tx, x.userID, x.subID, id); err != nil {
				release()
				return nil, err
			}
			return release, nil
		}
		st, err := r.Listmonk.Restore(ctx, deref(x.email), r.ListIDs, extra, attribs, deref(x.status), check)
		if errors.Is(err, errMappingConflict) {
			log.Error("listmonk_reconcile_mapping_conflict", "error", diag.String(err))
			continue
		}
		if errors.Is(err, errMappingGone) {
			log.Info("listmonk_reconcile_consistency_mapping_changed")
			last = x.userID
			continue
		}
		if errors.Is(err, listmonk.ErrIncomplete) { // сбой одного подписчика: закладка идёт дальше
			log.Error("listmonk_reconcile_restore_incomplete", "error", diag.String(err))
			last = x.userID
			continue
		}
		if err != nil {
			var le *listmonk.Error
			if !errors.As(err, &le) || le.Status == 0 { // нет ответа: не ждать таймаут на каждой строке
				log.Error("listmonk_reconcile_restore_aborted", "error", diag.String(err))
				break
			}
			log.Error("listmonk_reconcile_restore_failed", "error", diag.String(err)) // ответ по одной строке проход не обрывает
			continue
		}
		// Живая запись, принятая по email, привязывается с фактическим статусом; если она заблокирована —
		// блокировка в Teyca ставится той же транзакцией, как при первичной привязке в фазе 1.
		err = r.writeMapping(ctx, x.userID, st.ID, deref(x.email), st.Status, st.ListIDs, attribs, &x.subID, st.Existing && st.Blocked)
		switch {
		case errors.Is(err, errMappingGone):
			log.Warn("listmonk_reconcile_consistency_mapping_changed_after_restore", "new_subscriber_id", st.ID)
			last = x.userID
			continue
		case errors.Is(err, errMappingConflict):
			log.Error("listmonk_reconcile_mapping_conflict", "error", diag.String(err))
			continue
		case err != nil:
			return restored, err
		}
		restored++
		log.Info("listmonk_reconcile_subscriber_restored", "new_subscriber_id", st.ID)
		last = x.userID
	}
	return restored, r.saveWatermark(ctx, sourceConsistency, 0, nil, last)
}

// writeMapping — upsert listmonk_users (ListmonkUsersRepository.upsert) и consent_pending=true.
// expectSub — маппинг пользователя должен всё ещё указывать на этот subscriber_id (восстановление);
// сменился или пропал — ничего не пишется.
func (r *Runner) writeMapping(ctx context.Context, userID, subID int64, email, status string, lists []int64,
	attribs map[string]any, expectSub *int64, block bool) error {
	email = strings.ToLower(strings.TrimSpace(email))
	attrJSON, err := json.Marshal(attribs)
	if err != nil {
		return diag.Safef("attributes encode failed")
	}
	parts := make([]string, len(lists))
	for i, l := range lists {
		parts[i] = strconv.FormatInt(l, 10)
	}
	return pgx.BeginFunc(ctx, r.Pool, func(tx pgx.Tx) error {
		var one int
		err := tx.QueryRow(ctx, `SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE`, userID).Scan(&one)
		if errors.Is(err, pgx.ErrNoRows) {
			return errMappingGone // пользователя удалили
		}
		if err != nil {
			return err
		}
		if expectSub == nil {
			var mapped bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM listmonk_users WHERE user_id = $1 AND subscriber_id IS NOT NULL)`, userID).Scan(&mapped); err != nil {
				return err
			}
			if mapped {
				return errAlreadyMapped
			}
		} else {
			var current int64
			err := tx.QueryRow(ctx, `SELECT subscriber_id FROM listmonk_users WHERE user_id = $1 FOR UPDATE`, userID).Scan(&current)
			if errors.Is(err, pgx.ErrNoRows) || err == nil && current != *expectSub {
				return errMappingGone
			}
			if err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, subscriberLock, subID); err != nil {
			return err
		}
		var taken bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM listmonk_users WHERE subscriber_id = $1 AND user_id <> $2)
			OR ($3 <> '' AND EXISTS(SELECT 1 FROM listmonk_users WHERE lower(trim(email)) = $3 AND user_id <> $2))`,
			subID, userID, email).Scan(&taken); err != nil {
			return err
		}
		if taken {
			return diag.Safef("%w: subscriber_id or email is mapped to another user", errMappingConflict)
		}
		_, err = tx.Exec(ctx, `INSERT INTO listmonk_users (user_id, subscriber_id, email, status, list_ids, attributes,
				consent_pending, created_at, updated_at)
			VALUES ($1, $2, NULLIF($3, ''), $4, $5, $6, true, now(), now())
			ON CONFLICT (user_id) DO UPDATE SET subscriber_id = EXCLUDED.subscriber_id, email = EXCLUDED.email,
				status = EXCLUDED.status, list_ids = EXCLUDED.list_ids, attributes = EXCLUDED.attributes,
				consent_pending = true, updated_at = now()`,
			userID, subID, email, status, strings.Join(parts, ","), string(attrJSON))
		if err != nil || !block {
			return err
		}
		return outbox.EnqueueConsentBlock(ctx, tx, "reconcile", userID, subID)
	})
}

// holdMapping — блокировки на время запроса восстановления: пользователь, его маппинг (всё ещё oldSub),
// subscriber_id; подписчик не должен быть связан с другим пользователем.
func (r *Runner) holdMapping(ctx context.Context, tx pgx.Tx, userID, oldSub, id int64) error {
	var one int
	err := tx.QueryRow(ctx, `SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE`, userID).Scan(&one)
	if err == nil {
		err = tx.QueryRow(ctx, `SELECT 1 FROM listmonk_users WHERE user_id = $1 AND subscriber_id = $2 FOR UPDATE`,
			userID, oldSub).Scan(&one)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return errMappingGone
	}
	if err != nil || id == 0 {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, subscriberLock, id); err != nil {
		return err
	}
	var other bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM listmonk_users WHERE subscriber_id = $1 AND user_id <> $2)`,
		id, userID).Scan(&other); err != nil {
		return err
	}
	if other {
		return diag.Safef("%w: subscriber_id is mapped to another user", errMappingConflict)
	}
	return nil
}

// usersBySubscriber — пользователи с этим subscriber_id (get_by_subscriber_id: больше одного — дубль).
func (r *Runner) usersBySubscriber(ctx context.Context, subID int64) ([]int64, error) {
	rows, err := r.Pool.Query(ctx, `SELECT user_id FROM listmonk_users WHERE subscriber_id = $1
		ORDER BY updated_at DESC NULLS LAST, user_id DESC LIMIT 100`, subID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

func (r *Runner) loadWatermark(ctx context.Context, source string, listID int64) (*time.Time, int64, error) {
	if _, err := r.Pool.Exec(ctx, `INSERT INTO sync_state (source, list_id, updated_at) VALUES ($1, $2, now())
		ON CONFLICT ON CONSTRAINT uq_sync_state_source_list DO NOTHING`, source, listID); err != nil {
		return nil, 0, err
	}
	var at *time.Time
	var id *int64
	if err := r.Pool.QueryRow(ctx, `SELECT watermark_updated_at, watermark_subscriber_id FROM sync_state
		WHERE source = $1 AND list_id = $2`, source, listID).Scan(&at, &id); err != nil {
		return nil, 0, err
	}
	if at != nil {
		u := at.UTC()
		at = &u
	}
	if id == nil {
		return at, 0, nil
	}
	return at, *id, nil
}

func (r *Runner) saveWatermark(ctx context.Context, source string, listID int64, at *time.Time, id int64) error {
	_, err := r.Pool.Exec(ctx, `UPDATE sync_state SET watermark_updated_at = $3, watermark_subscriber_id = $4, updated_at = now()
		WHERE source = $1 AND list_id = $2`, source, listID, at, id)
	return err
}

func sameTime(a, b *time.Time) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Equal(*b)
}

// parseLists — _parse_list_ids_text: «1,2» из listmonk_users.list_ids, мусор пропускается.
func parseLists(s string) []int64 {
	var out []int64
	for _, p := range strings.Split(s, ",") {
		if n, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64); err == nil {
			out = append(out, n)
		}
	}
	return out
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func decodeJSON(raw []byte, dst any) error {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	return dec.Decode(dst)
}
