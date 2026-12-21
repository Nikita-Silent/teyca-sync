package outbox

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
)

// withOldDB подключает старую БД (users: user_id, phone, balance, check_sum, check_count) и поиск телефона
// события в webhook_inbox (разбор как при приёме проверяется в inbox: TestEventPhone).
func (e *env) withOldDB(rows string) {
	e.t.Helper()
	pool, url := tempDB(e.t)
	if _, err := pool.Exec(context.Background(), `CREATE TABLE users (user_id bigint, phone text, balance bigint,
		check_sum int, check_count int); INSERT INTO users VALUES `+rows); err != nil {
		e.t.Fatal(err)
	}
	e.d.OldDB = oldb.New(url)
	e.t.Cleanup(e.d.OldDB.Close)
	e.d.EventPhone = func(ctx context.Context, id string, uid int64) (string, error) {
		var phone *string
		err := e.pool.QueryRow(ctx, `SELECT payload->'pass'->>'phone' FROM webhook_inbox WHERE source_event_id = $1
			AND payload->'pass'->>'user_id' = $2::bigint::text`, id, uid).Scan(&phone)
		if err == pgx.ErrNoRows {
			return "", nil
		}
		return oldb.PhoneLast10(phone), err
	}
}

// pythonMerge ставит задачу Python (без old_id и снимка сумм) с событием постановки source.
func (e *env) pythonMerge(uid int64, bonus any, source string) {
	e.t.Helper()
	err := pgx.BeginFunc(context.Background(), e.pool, func(tx pgx.Tx) error {
		_, err := EnqueueOnce(context.Background(), tx, Task{Operation: OpMergeFinalize, DedupeKey: KeyMergeFinalize(uid), UserID: uid,
			SourceEvent: &source, Payload: map[string]any{"bonus_done": false, "key2_done": false, "merge_logged": false,
				"old_bonus_value": bonus, "merge_key2_value": "merge 01.12.2026 10:00"}})
		return err
	})
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) goMerge(oldID string, sums map[string]any) {
	e.enqueue(OpMergeFinalize, KeyMergeFinalizeOld(oldID), map[string]any{"old_id": oldID, "phone": "9001234567", "old_bonus_value": 100,
		"old_sums": sums, "merge_key2_value": "merge 01.12.2026 10:00", "source_event_type": "CREATE"})
}

// Незавершённая задача Python: запись старой БД находится по телефону её события постановки (не по нынешнему)
// и резервируется до первого денежного шага; суммы — из неё. События нет, записи в экспорте нет, записей
// несколько или запись занята другой картой — ни одного денежного запроса, разбор задачи целиком.
func TestPythonTaskSourceBeforeMoney(t *testing.T) {
	e := newEnv(t)
	e.withOldDB(`(701, '89001234567', 15000, 3000, 4), (702, '89005550000', 100, 1, 1), (703, '89005550000', 100, 1, 1),
		(704, '89004444444', 100, 1, 1)`)
	e.exec(`INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (2, '89002222222', now(), now(), 1),
			(3, '89005550000', now(), now(), 1), (4, '89004444444', now(), now(), 1), (5, '89009999999', now(), now(), 1);
		INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
			VALUES (9, 'merge_old_db', 'merge_claim:old:704', 'done', '{"state":"done","source":"legacy_backfill"}', now(), now());
		INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at) VALUES
			('ev1', 'UPDATE', '{"type":"UPDATE","pass":{"user_id":1,"phone":"89001234567"}}', 'done', 1, now(), now()),
			('ev3', 'UPDATE', '{"type":"UPDATE","pass":{"user_id":3,"phone":"89005550000"}}', 'done', 1, now(), now()),
			('ev4', 'UPDATE', '{"type":"UPDATE","pass":{"user_id":4,"phone":"89004444444"}}', 'done', 1, now(), now()),
			('ev5', 'UPDATE', '{"type":"UPDATE","pass":{"user_id":5,"phone":"89009999999"}}', 'done', 1, now(), now())`)
	e.pythonMerge(1, 150, "ev1")
	e.runOnce()
	if put := e.s.find("PUT", "summ"); put.body != `{"summ":3000,"summ_all":3000,"visits":4,"visits_all":4}` ||
		e.state("merge_sums:1") != stateDone || e.val(`SELECT payload->>'legacy_old_id' FROM external_call_outbox`) != "701" ||
		e.val(`SELECT user_id::text || ':' || (payload->>'source') FROM bonus_accrual_log WHERE idempotency_key = 'merge_claim:old:701'`) != "1:legacy_task" {
		t.Fatalf("PUT = %q, journal = %q", put.body, e.state("merge_sums:1"))
	}
	e.pythonMerge(2, 150, "lost") // события нет в inbox (до webhook_inbox)
	e.runOnce()
	e.pythonMerge(3, 150, "ev3") // две записи с историей на номере
	e.runOnce()
	e.pythonMerge(4, 150, "ev4") // запись закреплена за другой картой
	e.runOnce()
	e.pythonMerge(5, 150, "ev5") // записи в экспорте нет (заменили выгрузку)
	e.runOnce()
	if got := e.val(`SELECT string_agg(idempotency_key || '=' || (payload->>'why'), ',' ORDER BY idempotency_key) FROM bonus_accrual_log
		WHERE idempotency_key LIKE 'merge\_review:%'`); got != "merge_review:2:legacy=legacy_no_source,merge_review:3:legacy=legacy_no_source,"+
		"merge_review:4:704=old_db_claimed,merge_review:5:legacy=legacy_no_source" || e.s.count("POST", "") != 1 ||
		countBody(e.s, "summ_all") != 1 || e.val(`SELECT count(*) FROM merge_log`) != int64(1) {
		t.Fatalf("reviews = %v, POST = %d", got, e.s.count("POST", ""))
	}
}

// Карту задачи Python удалили после резерва записи, денег не было: резерв снимается, запись свободна.
func TestLegacyReservationReleased(t *testing.T) {
	e := newEnv(t)
	e.withOldDB(`(701, '89001234567', 15000, 3000, 4)`)
	e.exec(`INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at) VALUES
		('ev1', 'UPDATE', '{"type":"UPDATE","pass":{"user_id":1,"phone":"89001234567"}}', 'done', 1, now(), now())`)
	// Бонус доказанно не ушёл (отказ соединения), карту тем временем удалили.
	e.d.Teyca.HTTP = &http.Client{Timeout: 5 * time.Second, Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost {
			_, _ = e.pool.Exec(context.Background(), `DELETE FROM users`)
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
		}
		return http.DefaultTransport.RoundTrip(r)
	})}
	e.pythonMerge(1, 150, "ev1")
	if _, err := e.d.RunOnce(context.Background()); err != nil {
		t.Log(err)
	}
	e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL`)
	e.runOnce()
	if got := e.val(`SELECT count(*) FROM bonus_accrual_log`); got != int64(0) {
		t.Fatalf("journal rows = %v", got)
	}
	if got := e.val(`SELECT status FROM external_call_outbox`); got != "done" {
		t.Fatalf("task = %v", got)
	}
}

// Телефон карты сменился сразу после коммита CAS (до запроса) — запрос не уходит, шаг возвращается
// в pending, перенос остановлен разбором. Сеанс блокировки владельца потерян — запрос тоже не уходит.
func TestLastCheckBeforeSend(t *testing.T) {
	e := newEnv(t)
	e.exec(`CREATE FUNCTION move_phone() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
			IF NEW.payload->>'state' = 'sending' THEN UPDATE users SET phone = '89007777777' WHERE user_id = 1; END IF;
			RETURN NEW; END $$;
		CREATE TRIGGER move_phone AFTER UPDATE ON bonus_accrual_log FOR EACH ROW EXECUTE FUNCTION move_phone()`)
	e.goMerge("501", map[string]any{})
	e.runOnce()
	if e.s.count("POST", "") != 0 || e.state("merge_review:1:501") != stateNeedsReview ||
		e.val(`SELECT count(*) FROM bonus_accrual_log WHERE idempotency_key = 'merge:old:501'`) != int64(0) {
		t.Fatalf("posts = %d, review = %q", e.s.count("POST", ""), e.state("merge_review:1:501"))
	}

	e2 := newEnv(t)
	e2.d.ownerPID = 1 // сеанса с таким pid нет: блокировка владельца не у этого процесса
	e2.goMerge("502", map[string]any{})
	if _, err := e2.d.RunOnce(context.Background()); err != nil || e2.s.count("POST", "") != 0 || e2.state("merge:old:502") != statePending {
		t.Fatalf("lost owner: err = %v, posts = %d, journal = %q", err, e2.s.count("POST", ""), e2.state("merge:old:502"))
	}
}

// Задача, простоявшая в очереди: у карты сменился телефон или появился разбор — денег нет, разбор,
// запись освобождается (денежных строк нет). Python-задача сверяется с телефоном своего события.
func TestQueuedMergeStops(t *testing.T) {
	e := newEnv(t)
	e.withOldDB(`(701, '89001234567', 15000, 3000, 4)`)
	e.exec(`INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (2, '89002222222', now(), now(), 1),
			(3, '89003333333', now(), now(), 1);
		UPDATE users SET phone = '89007777777' WHERE user_id = 1;
		INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
			VALUES (2, 'merge_old_db', 'merge_review:2:999', 'done', '{"state":"done","why":"phone_changed","old_id":"999"}', now(), now());
		INSERT INTO webhook_inbox (source_event_id, event_type, payload, status, attempts, created_at, updated_at) VALUES
			('ev3', 'UPDATE', '{"type":"UPDATE","pass":{"user_id":3,"phone":"89001234567"}}', 'done', 1, now(), now())`)
	e.goMerge("501", map[string]any{"summ": 10})
	e.runOnce()
	err := pgx.BeginFunc(context.Background(), e.pool, func(tx pgx.Tx) error {
		_, err := EnqueueOnce(context.Background(), tx, Task{Operation: OpMergeFinalize, DedupeKey: KeyMergeFinalizeOld("502"), UserID: 2,
			Payload: map[string]any{"old_id": "502", "phone": "9002222222", "old_bonus_value": 100}})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	e.runOnce()
	e.pythonMerge(3, 100, "ev3")
	e.runOnce()
	if got := e.val(`SELECT string_agg(idempotency_key || '=' || (payload->>'why'), ',' ORDER BY idempotency_key) FROM bonus_accrual_log
		WHERE payload->>'state' = 'needs_review'`); got != "merge_review:1:501=phone_changed,merge_review:2:502=card_on_review,merge_review:3:701=phone_changed" {
		t.Fatalf("reviews = %v", got)
	}
	if got := e.val(`SELECT string_agg(dedupe_key || '=' || status || ':' || coalesce(payload->>'released', '-'), ',' ORDER BY id)
		FROM external_call_outbox`); got != "merge-finalize:old:501=done:true,merge-finalize:old:502=done:true,merge-finalize:3=done:-" ||
		e.s.count("POST", "") != 0 || e.val(`SELECT count(*) FROM merge_log`) != int64(0) {
		t.Fatalf("tasks = %v, posts = %d", got, e.s.count("POST", ""))
	}
}

// Телефон сменился после отправленного бонуса: суммы не пишутся, бонус остаётся в журнале, запись не освобождается.
func TestMergeStopsBetweenSteps(t *testing.T) {
	e := newEnv(t)
	e.s.handle = func(_ http.ResponseWriter, r *http.Request, _ call) bool {
		if r.Method == http.MethodPost {
			_, _ = e.pool.Exec(context.Background(), `UPDATE users SET phone = '89007777777' WHERE user_id = 1`)
		}
		return false
	}
	e.goMerge("501", map[string]any{"summ": 10})
	e.runOnce()
	if e.s.count("POST", "") != 1 || e.s.count("PUT", "") != 0 || e.state("merge:old:501") != stateDone ||
		e.val(`SELECT count(*) FROM bonus_accrual_log WHERE idempotency_key = 'merge_sums:old:501'`) != int64(0) ||
		e.state("merge_review:1:501") != stateNeedsReview || e.val(`SELECT payload->>'released' FROM external_call_outbox`) != "false" {
		t.Fatalf("posts = %d, puts = %d, review = %q", e.s.count("POST", ""), e.s.count("PUT", ""), e.state("merge_review:1:501"))
	}
}

// Карту удалили после неудачной подготовки (строка журнала в pending, запрос не уходил): запись освобождается.
// Карту вернули, пока задача закрывалась, — задача не закрывается, перенос пойдёт на повторе.
func TestMergeReleaseUnsentAndRecreated(t *testing.T) {
	e := newEnv(t)
	e.goMerge("501", nil)
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'merge_old_db', 'merge:old:501', 'pending', '{"state":"pending"}', now(), now()); DELETE FROM users`)
	e.runOnce()
	if got := e.val(`SELECT status || ':' || (payload->>'released') FROM external_call_outbox`); got != "done:true" ||
		e.val(`SELECT count(*) FROM bonus_accrual_log`) != int64(0) {
		t.Fatalf("task = %v", got)
	}
	e.exec(`UPDATE external_call_outbox SET status = 'processing', locked_by = 'tok', payload = '{"old_id":"501"}';
		INSERT INTO users (user_id, phone, created_at, updated_at, version) VALUES (1, '89001234567', now(), now(), 1)`)
	id := e.val(`SELECT id::bigint FROM external_call_outbox`).(int64)
	c := claim{ID: id, Token: "tok", Op: OpMergeFinalize, UserID: 1, Payload: map[string]any{"old_id": "501"}}
	if err := e.d.finishMerge(context.Background(), c, "501", true, "merge:old:501"); err == nil {
		t.Fatal("re-created card: task closed")
	}
	if got := e.val(`SELECT status FROM external_call_outbox`); got != "processing" {
		t.Fatalf("task = %v", got)
	}
}

// Соединение блокировки владельца — с keepalive на сервере: осиротевший сеанс закрывается за минуту.
func TestOwnerLockKeepalive(t *testing.T) {
	e := newEnv(t)
	conn, err := pgx.ConnectConfig(context.Background(), lockConnConfig(e.pool.Config().ConnConfig))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var idle, count, user string
	if err := conn.QueryRow(context.Background(), `SELECT current_setting('tcp_keepalives_idle'), current_setting('tcp_keepalives_count'),
		current_setting('tcp_user_timeout')`).Scan(&idle, &count, &user); err != nil || idle != "30" || count != "3" || user != "60000" {
		t.Fatalf("idle=%s count=%s user_timeout=%s err=%v", idle, count, user, err)
	}
}

// Новый владелец не трогает попытку моложе opTimeout (её может доделывать прежний, потерявший сеанс),
// а когда срок вышел — отправляет на разбор.
func TestOwnerWaitsYoungAttempt(t *testing.T) {
	e := newEnv(t)
	defer func(o, p time.Duration) { opTimeout, lockPoll = o, p }(opTimeout, lockPoll)
	opTimeout, lockPoll = 2*time.Second, 50*time.Millisecond
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (1, 'merge_old_db', 'merge:old:1', 'sending', jsonb_build_object('state', 'sending', 'attempt_started_at', now()), now(), now())`)
	beats := 0
	e.d.Beat = func() { beats++ }
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.d.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if e.state("merge:old:1") != stateSending || beats < 2 {
		t.Fatalf("young attempt: %s, beats = %d", e.state("merge:old:1"), beats)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	if err := e.d.Run(ctx2); err != nil {
		t.Fatal(err)
	}
	if e.state("merge:old:1") != stateNeedsReview {
		t.Fatalf("after opTimeout: %s", e.state("merge:old:1"))
	}
}

// Окно бюджета и запас до срока проверяются после финальной сверки, непосредственно перед запросом:
// сверка пересекла границу окна или съела запас — запрос не уходит, шаг возвращается в pending.
func TestBudgetAndDeadlineAfterLastCheck(t *testing.T) {
	for _, tc := range []struct {
		name  string
		check func(e *env)
		ttl   time.Duration
	}{
		{"window", func(e *env) { e.clk.Advance(1100 * time.Millisecond) }, time.Minute},
		{"deadline", func(*env) { time.Sleep(1500 * time.Millisecond) }, 6 * time.Second},
	} {
		e := newEnv(t)
		e.goMerge("501", map[string]any{})
		e.exec(`UPDATE external_call_outbox SET status = 'processing', locked_by = 'tok'`)
		c := claim{ID: e.val(`SELECT id::bigint FROM external_call_outbox`).(int64), Token: "tok", Op: OpMergeFinalize, UserID: 1,
			Payload: map[string]any{}}
		ctx, cancel := context.WithTimeout(context.Background(), tc.ttl) // запас: таймаут клиента Teyca 5 с
		sent, checks := 0, 0
		err := e.d.runMoneyStep(ctx, c, moneyStep{key: "merge:old:501", reason: "merge_old_db",
			prepare: func(context.Context) (any, error) { return 1, nil },
			send:    func(context.Context, any) error { sent++; return nil },
			check: func(context.Context, queryer) error {
				if checks++; checks == 2 { // первая — в CAS, вторая — lastCheck
					tc.check(e)
				}
				return nil
			}})
		cancel()
		if !errors.Is(err, errNotSent) || sent != 0 || e.state("merge:old:501") != statePending {
			t.Fatalf("%s: err = %v, sent = %d, journal = %q", tc.name, err, sent, e.state("merge:old:501"))
		}
	}
}
