package outbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/listmonk"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
	"github.com/Nikita-Silent/teyca-sync/go/internal/pynum"
	"github.com/Nikita-Silent/teyca-sync/go/internal/teyca"
)

// OpTeycaBlockConsent — key1=blocked по отписке из consent-sync.
const OpTeycaBlockConsent = "teyca_block_consent"

// ops — операции outbox, которые разбирает цикл.
var ops = []string{OpListmonkUpsert, OpListmonkDelete, OpTeycaBlockInvalidEmail, OpMergeFinalize, OpTeycaBlockConsent,
	OpTeycaEmailRepairSync}

const (
	maxAttempts  = 25
	retryBase    = time.Second
	retryMax     = 15 * time.Minute
	pollInterval = 5 * time.Second
	staleClaim   = 300 * time.Second
	reapInterval = 30 * time.Second
	markTimeout  = 10 * time.Second
)

// opTimeout — общий срок на задачу. Истёк во время POST — исход неизвестен, журнал уйдёт в needs_review. var — для теста.
var opTimeout = 2 * time.Minute

// errClaimLost — токен захвата сменился (enqueue_latest, reaper): результат не пишем, вызовов не делаем (Н2).
var errClaimLost = errors.New("outbox claim lost")

// ownerLock — ключ pg_advisory_lock владельца цикла outbox.
const ownerLock = 0x7465796361_01 // "teyca" + 01

// Dispatcher — один последовательный цикл outbox (Н2).
type Dispatcher struct {
	Pool     *pgxpool.Pool
	Teyca    *teyca.Client
	Budget   *teyca.Budget
	Listmonk *listmonk.Client
	// ConsentBonus — CONSENT_BONUS_AMOUNT, строкой как str(Decimal) в Python.
	ConsentBonus string
	Beat         func() // отметка для watchdog и /health; nil — без отметок
	// OldDB и EventPhone — для задач слияния Python без снимка сумм: телефон их события постановки
	// (webhook_inbox) и запись старой БД по нему. nil — источник не ищется, суммы уходят на разбор.
	OldDB      *oldb.Repo
	EventPhone func(ctx context.Context, sourceEventID string, userID int64) (string, error)
	lastReap   time.Time
	ownerPID   uint32 // сеанс блокировки владельца (Run); 0 — RunOnce без Run (тесты)
}

type claim struct {
	ID          int64
	Token       string
	Op          string
	UserID      int64
	Payload     map[string]any
	Attempts    int
	TraceID     *string
	SourceEvent *string
}

// Run работает до отмены ctx. Записи журнала в sending остались от прерванного процесса —
// исход их POST неизвестен, поэтому они уходят на разбор (Н1).
func (d *Dispatcher) Run(ctx context.Context) error {
	// Один цикл outbox на базу (Н2): при перекрывающемся деплое новый процесс ждёт, пока прежний не выйдет,
	// иначе reviewInterrupted отправил бы на разбор живые попытки прежнего. Блокировка сессионная, на отдельном
	// соединении вне пула (пул не теряет соединение): закрыли соединение — блокировка снята. Нужно прямое
	// соединение с Postgres: через PgBouncer в режиме transaction сессионная блокировка не работает (README).
	conn, err := pgx.ConnectConfig(ctx, lockConnConfig(d.Pool.Config().ConnConfig))
	if err != nil {
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), markTimeout)
		defer cancel()
		_ = conn.Close(cctx)
	}()
	// Ждём без блокирующего pg_advisory_lock: цикл отмечается (watchdog не перезапускает сервис, пока
	// прежний владелец жив) и видит отмену.
	for waited := time.Duration(0); ; waited += lockPoll {
		var got bool
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, ownerLock).Scan(&got); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if got {
			d.ownerPID = conn.PgConn().PID()
			defer func() { d.ownerPID = 0 }()
			break
		}
		if waited%time.Minute == 0 {
			slog.Info("outbox_owner_lock_waiting", "waited_seconds", int64(waited.Seconds()))
		}
		if d.Beat != nil {
			d.Beat()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(lockPoll):
		}
	}
	if err := d.reviewInterrupted(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	for ctx.Err() == nil {
		if d.Beat != nil {
			d.Beat()
		}
		pctx, cancel := context.WithTimeout(ctx, lockPing)
		err := conn.Ping(pctx)
		cancel()
		if err != nil && ctx.Err() == nil {
			return diag.Stage("owner_lock_lost", err) // сеанс с блокировкой оборвался — выходим, Docker перезапустит
		}
		worked, err := d.RunOnce(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Error("outbox_loop_error", "error", diag.String(err))
		}
		if worked && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(pollInterval):
		}
	}
	return nil
}

// Ожидание и проверка блокировки владельца. lockPoll — var для теста.
var lockPoll = 5 * time.Second

const lockPing = 20 * time.Second // короче — лишние перезапуски сервиса при медленном ответе базы

// lockConnConfig — соединение блокировки с keepalive в обе стороны. Обрыв сети без FIN: клиент узнаёт по
// Ping с таймаутом, а сервер закрывает осиротевший сеанс (и снимает блокировку) примерно за минуту, а не за
// системные ~2 ч TCP keepalive, на которые иначе встал бы outbox нового процесса.
func lockConnConfig(base *pgx.ConnConfig) *pgx.ConnConfig {
	cfg := base.Copy()
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	for k, v := range map[string]string{"tcp_keepalives_idle": "30", "tcp_keepalives_interval": "10",
		"tcp_keepalives_count": "3", "tcp_user_timeout": "60000"} {
		cfg.RuntimeParams[k] = v
	}
	dialer := &net.Dialer{Timeout: 30 * time.Second,
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 30 * time.Second, Interval: 10 * time.Second, Count: 3}}
	cfg.DialFunc = dialer.DialContext
	return cfg
}

// reviewInterrupted отправляет на разбор записи журнала в sending: их POST прервал прошлый процесс.
// Попытка моложе opTimeout может ещё идти у прежнего владельца, потерявшего сеанс блокировки (обрыв только
// этого соединения): её ждём, пока она не закончится или не выйдет её срок, — иначе успешный ответ прежнего
// нельзя было бы записать.
func (d *Dispatcher) reviewInterrupted(ctx context.Context) error {
	for {
		var young bool
		if err := d.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM bonus_accrual_log WHERE payload->>'state' = 'sending'
			AND (payload->>'attempt_started_at')::timestamptz > now() - make_interval(secs => $1))`,
			opTimeout.Seconds()).Scan(&young); err != nil {
			return err
		}
		if !young {
			break
		}
		if d.Beat != nil {
			d.Beat()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(lockPoll):
		}
	}
	tag, err := d.Pool.Exec(ctx, `UPDATE bonus_accrual_log SET status = 'needs_review', updated_at = now(),
		payload = payload || '{"state":"needs_review"}' WHERE payload->>'state' = 'sending'
		AND coalesce((payload->>'attempt_started_at')::timestamptz, '-infinity') <= now() - make_interval(secs => $1)`,
		opTimeout.Seconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		slog.Error("bonus_sending_found_at_start", "count", tag.RowsAffected())
	}
	return nil
}

// RunOnce берёт одну задачу и выполняет её. false — подходящих задач нет.
// При пустом бюджете Teyca берутся только задачи без вызовов Teyca (Н2): listmonk_delete и listmonk_upsert,
// у пользователя которого бонус за согласие и key1 уже сделаны.
// Захваченная задача выполняется и после отмены ctx (остановка), но не дольше opTimeout.
func (d *Dispatcher) RunOnce(ctx context.Context) (bool, error) {
	if time.Since(d.lastReap) >= reapInterval { // по времени, а не по пустой очереди
		if err := d.releaseStale(ctx); err != nil {
			return false, diag.Stage("reaper", err)
		}
		d.lastReap = time.Now()
	}
	left, err := d.Budget.Remaining(ctx)
	if err != nil {
		return false, err
	}
	c := claim{Token: rand.Text()}
	var payload []byte
	err = d.Pool.QueryRow(ctx, `UPDATE external_call_outbox SET status = 'processing', locked_at = now(), locked_by = $1, updated_at = now()
		WHERE id = (SELECT id FROM external_call_outbox o WHERE operation = ANY($2) AND status IN ('pending', 'failed')
			AND (next_retry_at IS NULL OR next_retry_at <= now())
			AND ($3 OR operation = 'listmonk_delete' OR (operation = 'listmonk_upsert' AND EXISTS(SELECT 1 FROM bonus_accrual_log b
				WHERE b.idempotency_key = 'email_consent:' || o.user_id AND b.payload->>'key1_done' = 'true')))
			ORDER BY CASE operation WHEN 'teyca_block_invalid_email' THEN 0 WHEN 'teyca_block_consent' THEN 2
				WHEN 'teyca_email_repair_sync' THEN 2 ELSE 1 END, created_at, id
			LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING id, operation, user_id, coalesce(payload, '{}'), attempts, trace_id, source_event_id`,
		c.Token, ops, left > 0).Scan(&c.ID, &c.Op, &c.UserID, &payload, &c.Attempts, &c.TraceID, &c.SourceEvent)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, diag.Stage("claim", err)
	}
	octx, cancel := context.WithTimeout(context.WithoutCancel(ctx), opTimeout)
	defer cancel()
	if err := decodePayload(payload, &c.Payload); err != nil {
		return true, d.retry(ctx, c, diag.Safef("payload is not a JSON object"))
	}
	log := slog.With("outbox_id", c.ID, "operation", c.Op, "user_id", c.UserID)
	switch err = d.process(octx, c); {
	case err == nil:
		log.Info("outbox_done")
		return true, nil
	case errors.Is(err, errClaimLost):
		log.Warn("outbox_claim_lost")
		return true, nil
	default:
		log.Error("outbox_failed", "attempts", c.Attempts+1, "error", diag.String(err))
		return true, d.retry(ctx, c, err)
	}
}

func (d *Dispatcher) process(ctx context.Context, c claim) error {
	switch c.Op {
	case OpTeycaBlockInvalidEmail, OpTeycaBlockConsent:
		return d.block(ctx, c)
	case OpTeycaEmailRepairSync:
		return d.emailRepair(ctx, c)
	case OpMergeFinalize:
		return d.mergeFinalize(ctx, c)
	case OpListmonkUpsert:
		return d.listmonkUpsert(ctx, c)
	case OpListmonkDelete:
		return d.listmonkDelete(ctx, c)
	}
	return diag.Safef("unsupported operation %q", c.Op)
}

// retry: бюджет занят — отложить на время окна с расходом попытки (как defer в проде),
// прочее — backoff base·2^(n-1); после maxAttempts — dead.
func (d *Dispatcher) retry(ctx context.Context, c claim, cause error) error {
	attempts := c.Attempts + 1
	var next *time.Time
	status := "failed"
	var busy *teyca.BusyError
	switch {
	case attempts >= maxAttempts:
		status = "dead"
	case errors.As(cause, &busy):
		t := time.Now().Add(busy.RetryAfter)
		status, next = "pending", &t
	default:
		delay := retryBase
		for i := 1; i < attempts && delay < retryMax; i++ {
			delay *= 2
		}
		t := time.Now().Add(min(delay, retryMax))
		next = &t
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), markTimeout) // срок задачи мог истечь
	defer cancel()
	_, err := d.Pool.Exec(ctx, `UPDATE external_call_outbox SET status = $3, attempts = $4, next_retry_at = $5, last_error = $6,
		locked_at = NULL, locked_by = NULL, updated_at = now() WHERE id = $1 AND status = 'processing' AND locked_by = $2`,
		c.ID, c.Token, status, attempts, next, diag.String(cause))
	return diag.Stage("mark_retry", err)
}

func (d *Dispatcher) releaseStale(ctx context.Context) error {
	tag, err := d.Pool.Exec(ctx, `UPDATE external_call_outbox SET status = 'pending', locked_at = NULL, locked_by = NULL, updated_at = now()
		WHERE status = 'processing' AND locked_at < now() - make_interval(secs => $1)`, staleClaim.Seconds())
	if err == nil && tag.RowsAffected() > 0 {
		slog.Warn("outbox_stale_claims_released", "count", tag.RowsAffected())
	}
	return err
}

// guard перепроверяет токен перед внешним вызовом (Н2).
func (d *Dispatcher) guard(ctx context.Context, c claim) error {
	var ok bool
	if err := d.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM external_call_outbox
		WHERE id = $1 AND status = 'processing' AND locked_by = $2)`, c.ID, c.Token).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return errClaimLost
	}
	return nil
}

// fenced — запись результатов в транзакции, которая держит строку задачи (FOR UPDATE) по токену
// захвата: если захват потерян, ничего не пишется (Н2). fn получает актуальный payload задачи.
// Порядок блокировок как у inbox (users, затем outbox): иначе встречная замена задачи даёт deadlock.
func (d *Dispatcher) fenced(ctx context.Context, c claim, fn func(tx pgx.Tx, payload map[string]any) error) error {
	return pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE`, c.UserID); err != nil {
			return err
		}
		var raw []byte
		err := tx.QueryRow(ctx, `SELECT coalesce(payload, '{}') FROM external_call_outbox
			WHERE id = $1 AND status = 'processing' AND locked_by = $2 FOR UPDATE`, c.ID, c.Token).Scan(&raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return errClaimLost
		}
		if err != nil {
			return err
		}
		var p map[string]any
		if err := decodePayload(raw, &p); err != nil {
			return diag.Safef("payload is not a JSON object")
		}
		return fn(tx, p)
	})
}

// complete — побочные записи и закрытие задачи одной транзакцией под захватом; payload nil — не менять.
// side может менять payload: он кодируется после неё.
func (d *Dispatcher) complete(ctx context.Context, c claim, payload map[string]any, side func(tx pgx.Tx) error) error {
	return d.fenced(ctx, c, func(tx pgx.Tx, _ map[string]any) error {
		if side != nil {
			if err := side(tx); err != nil {
				return err
			}
		}
		var enc any
		if payload != nil {
			b, err := json.Marshal(payload)
			if err != nil {
				return diag.Safef("payload encode failed")
			}
			enc = string(b)
		}
		_, err := tx.Exec(ctx, `UPDATE external_call_outbox SET status = 'done', locked_at = NULL, locked_by = NULL,
			last_error = NULL, next_retry_at = NULL, processed_at = now(), updated_at = now(), payload = coalesce($2::jsonb, payload)
			WHERE id = $1`, c.ID, enc)
		return err
	})
}

func (d *Dispatcher) finish(ctx context.Context, c claim) error {
	return d.complete(ctx, c, nil, nil)
}

// saveProgress сохраняет флаги шагов в payload задачи: повтор продолжает с несделанного шага.
func (d *Dispatcher) saveProgress(ctx context.Context, c claim) error {
	b, err := json.Marshal(c.Payload)
	if err != nil {
		return diag.Safef("payload encode failed")
	}
	tag, err := d.Pool.Exec(ctx, `UPDATE external_call_outbox SET payload = $3, updated_at = now()
		WHERE id = $1 AND status = 'processing' AND locked_by = $2`, c.ID, c.Token, string(b))
	if err == nil && tag.RowsAffected() != 1 {
		return errClaimLost
	}
	return err
}

// callTeyca: резерв бюджета → проверка токена → вызов. Для идемпотентных PUT ошибка — обычный повтор.
func (d *Dispatcher) callTeyca(ctx context.Context, c claim, call func() error) error {
	if _, err := d.Budget.Reserve(ctx, 1); err != nil {
		return err
	}
	if err := d.guard(ctx, c); err != nil {
		return err
	}
	return call()
}

// sendKeyIfChanged: PUT key1/key2 только если такое значение ещё не отправлялось (users.teyca_keyN_sent).
// Отметка «отправлено» пишется под захватом; при потере захвата повтор PUT того же значения безвреден.
func (d *Dispatcher) sendKeyIfChanged(ctx context.Context, c claim, key, value string) error {
	col := map[string]string{"key1": "teyca_key1_sent", "key2": "teyca_key2_sent"}[key]
	var last *string
	err := d.Pool.QueryRow(ctx, `SELECT `+col+` FROM users WHERE user_id = $1`, c.UserID).Scan(&last)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if last != nil && *last == value {
		return nil
	}
	if err := d.callTeyca(ctx, c, func() error { return d.Teyca.UpdatePass(ctx, c.UserID, map[string]any{key: value}) }); err != nil {
		return err
	}
	return d.fenced(ctx, c, func(tx pgx.Tx, _ map[string]any) error {
		_, err := tx.Exec(ctx, `UPDATE users SET `+col+` = $2, updated_at = now() WHERE user_id = $1`, c.UserID, value)
		return err
	})
}

func (d *Dispatcher) userExists(ctx context.Context, userID int64) (bool, error) {
	var ok bool
	err := d.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE user_id = $1)`, userID).Scan(&ok)
	return ok, err
}

func payloadString(p map[string]any, key string) string {
	s, _ := p[key].(string)
	return s
}

// decodePayload читает payload с json.Number: суммы и ID не проходят через float64.
func decodePayload(raw []byte, dst *map[string]any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if *dst == nil {
		return errors.New("null payload")
	}
	return nil
}

// payloadNumber — число из payload: JSON-число или строка с числом (Python читает оба, _payload_optional_float).
// ok=false — значения нет (ключа нет или null); ошибка — значение есть, но не число.
func payloadNumber(p map[string]any, key string) (*big.Rat, bool, error) {
	var s string
	switch v := p[key].(type) {
	case nil:
		return nil, false, nil
	case json.Number:
		s = v.String()
	case string:
		if strings.TrimSpace(v) == "" {
			return nil, false, nil
		}
		r, ok, err := pynum.Decimal(v)
		if err != nil || !ok {
			return nil, false, diag.Safef("payload %s is not a number", key)
		}
		return r, true, nil
	default:
		return nil, false, diag.Safef("payload %s is not a number", key)
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, false, diag.Safef("payload %s is not a number", key)
	}
	return r, true, nil
}

// payloadInt — целый ID: JSON-число или строка из цифр (_payload_optional_int), в диапазоне int64.
func payloadInt(p map[string]any, key string) (int64, bool, error) {
	var n int64
	var ok bool
	switch v := p[key].(type) {
	case nil:
		return 0, false, nil
	case json.Number:
		n, ok = pynum.JSONInt(v.String())
	case string:
		n, ok = pynum.Int(v)
		ok = ok && n >= 0 && !strings.ContainsAny(v, "+-_") // isdigit(): только цифры
	}
	if !ok {
		return 0, false, diag.Safef("payload %s is not an integer id", key)
	}
	return n, true, nil
}

func payloadBool(p map[string]any, key string) bool {
	b, _ := p[key].(bool)
	return b
}
