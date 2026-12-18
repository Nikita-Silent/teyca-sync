package handover

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/Nikita-Silent/teyca-sync/go/internal/db"
	"github.com/Nikita-Silent/teyca-sync/go/internal/oldb"
	"github.com/Nikita-Silent/teyca-sync/go/internal/outbox"
	"github.com/Nikita-Silent/teyca-sync/go/internal/teyca"
)

type env struct {
	t    *testing.T
	pool *pgxpool.Pool
}

func newEnv(t *testing.T) *env {
	t.Helper()
	admin := os.Getenv("TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	ap, err := pgxpool.New(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ap.Close)
	name := fmt.Sprintf("h_%d", time.Now().UnixNano())
	if _, err := ap.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(admin)
	u.Path = "/" + name
	pool, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = ap.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
	})
	if err := db.Migrate(ctx, stdlib.OpenDBFromPool(pool)); err != nil {
		t.Fatal(err)
	}
	return &env{t: t, pool: pool}
}

func (e *env) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), q, args...); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) val(q string) string {
	e.t.Helper()
	var v *string
	if err := e.pool.QueryRow(context.Background(), q).Scan(&v); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
	if v == nil {
		return "<nil>"
	}
	return *v
}

func (e *env) user(id int64) {
	e.exec(`INSERT INTO users (user_id, created_at, updated_at, version) VALUES ($1, now(), now(), 1)`, id)
}

// pyConsent — строка журнала Python (без state).
func (e *env) pyConsent(id int64, payload string) {
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES ($1, 'email_consent', 'email_consent:' || $1::bigint, 'processing', $2, now(), now())`, id, payload)
}

// mergeTask — задача merge_finalize Python.
func (e *env) mergeTask(id int64, status string, bonus any, bonusDone bool) {
	e.exec(`INSERT INTO external_call_outbox (operation, dedupe_key, user_id, payload, status, attempts, created_at, updated_at)
		VALUES ('merge_finalize', 'merge-finalize:' || $1::bigint, $1, jsonb_build_object('bonus_done', $4::bool, 'key2_done', false,
			'merge_logged', false, 'old_bonus_value', $3::numeric, 'merge_key2_value', 'merge 01.12.2026 10:00',
			'source_event_type', 'UPDATE'), $2, 0, now(), now())`, id, status, bonus, bonusDone)
}

func (e *env) journal() string {
	return e.val(`SELECT string_agg(idempotency_key || ':' || status || ':' || coalesce(payload->>'state', '-') || ':' ||
		coalesce(payload->>'bonus_done', '-'), ',' ORDER BY idempotency_key) FROM bonus_accrual_log`)
}

func (e *env) taskFlags() string {
	return e.val(`SELECT string_agg(user_id || ':' || (payload->>'bonus_done'), ',' ORDER BY user_id) FROM external_call_outbox`)
}

// Кандидаты — ровно SELECT спеки; план без --apply ничего не пишет; с --apply consent и merge на
// разбор с bonus_done=true (у merge — в задаче), а «не ушло» — pending без флага.
func TestTakeoverMarksCandidates(t *testing.T) {
	e := newEnv(t)
	for i := int64(1); i <= 8; i++ {
		e.user(i)
	}
	e.pyConsent(1, `{"bonus_done": false}`)                     // кандидат
	e.pyConsent(2, `{"bonus_done": true, "key1_done": true}`)   // Python начислил
	e.pyConsent(3, `{"state": "pending", "bonus_done": false}`) // кандидат: pending от Go, Python в откате мог отправить POST
	e.pyConsent(4, `{"bonus_done": false}`)                     // кандидат, доказано «не ушло»
	e.mergeTask(5, "failed", 150, false)                        // кандидат
	e.mergeTask(6, "done", 150, false)
	e.mergeTask(7, "pending", 0, false)
	e.mergeTask(8, "pending", 30.5, false) // кандидат, доказано «не ушло»
	before := e.journal() + "|" + e.taskFlags()
	notSent := map[string]bool{"consent:4": true, "merge:8": true}
	r, err := Takeover(context.Background(), e.pool, notSent, nil, false)
	if err != nil || len(r.Candidates) != 5 || r.NeedsReview != 3 || r.Pending != 2 {
		t.Fatalf("plan = %+v, %v", r, err)
	}
	if got := e.journal() + "|" + e.taskFlags(); got != before {
		t.Fatalf("plan wrote: %s", got)
	}
	if _, err := Takeover(context.Background(), e.pool, map[string]bool{"merge:6": true}, nil, true); err == nil ||
		!strings.Contains(err.Error(), "not a candidate") {
		t.Fatalf("unknown not-sent: %v", err)
	}
	if _, err := Takeover(context.Background(), e.pool, notSent, nil, true); err != nil {
		t.Fatal(err)
	}
	if got := e.journal(); got != "email_consent:1:needs_review:needs_review:true,email_consent:2:processing:-:true,"+
		"email_consent:3:needs_review:needs_review:true,email_consent:4:pending:pending:false,"+
		"merge:5:needs_review:needs_review:true,merge:8:pending:pending:false" {
		t.Fatalf("journal = %s", got)
	}
	if got := e.taskFlags(); got != "5:true,6:false,7:false,8:false" {
		t.Fatalf("tasks = %s", got)
	}
	if got := e.val(`SELECT payload->>'amount' FROM bonus_accrual_log WHERE idempotency_key = 'merge:5'`); got != "150" {
		t.Fatalf("amount = %s", got)
	}
	// Повтор без --not-sent: отпущенные в pending снова кандидаты и уходят на разбор (без доказательства — не POST).
	if r, err := Takeover(context.Background(), e.pool, nil, nil, true); err != nil || len(r.Candidates) != 2 || r.NeedsReview != 2 {
		t.Fatalf("again = %+v, %v", r, err)
	}
	if got := e.val(`SELECT string_agg(payload->>'state', ',' ORDER BY idempotency_key) FROM bonus_accrual_log
		WHERE idempotency_key IN ('email_consent:4', 'merge:8')`); got != "needs_review,needs_review" {
		t.Fatalf("after a takeover without proof = %s", got)
	}
}

// Строка merge:{user_id} от прошлого периода Go: pending переписывается на разбор (Python мог отправить
// POST после неё), а sending и needs_review в pending не понижаются; done и решение владельца не трогаются.
func TestTakeoverExistingMergeRows(t *testing.T) {
	e := newEnv(t)
	for i, state := range []string{"pending", "sending", "done", "needs_review"} {
		id := int64(i + 1)
		e.user(id)
		e.mergeTask(id, "failed", 100, false)
		extra := ""
		if state == "needs_review" {
			extra = `, "resolution": "owner_decision"`
		}
		e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
			VALUES ($1, 'merge_old_db', 'merge:' || $1::bigint, $2::text, ('{"state": "' || $2::text || '", "bonus_done": ' ||
				($2::text <> 'pending')::text || $3::text || '}')::jsonb, now(), now())`, id, state, extra)
	}
	// План показывает записанное: merge:2 в sending не стал pending, merge:3 и merge:4 не тронуты.
	if r, err := Takeover(context.Background(), e.pool, map[string]bool{"merge:2": true}, nil, true); err != nil ||
		r.Pending != 0 || r.NeedsReview != 1 {
		t.Fatalf("report = %+v, %v", r, err)
	}
	if got := e.journal(); got != "merge:1:needs_review:needs_review:true,merge:2:sending:sending:true,"+
		"merge:3:done:done:true,merge:4:needs_review:needs_review:true" {
		t.Fatalf("journal = %s", got)
	}
}

// Откат и возврат: выгрузка — все sending и needs_review и денежные маркеры done; при возврате неразобранные
// снова на разборе, даже если Python переписал payload; удалённые Python маркеры done восстановлены; повторное
// начисление Python после своего DELETE — на разбор; решение владельца не трогается; флаг задачи merge ставится.
func TestExportAndReimport(t *testing.T) {
	e := newEnv(t)
	for i := int64(1); i <= 7; i++ {
		e.user(i)
	}
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at) VALUES
		(1, 'email_consent', 'email_consent:1', 'needs_review', '{"state":"needs_review","bonus_done":true}', now(), now()),
		(2, 'merge_old_db', 'merge:2', 'sending', '{"state":"sending","bonus_done":true,"amount":150}', now(), now()),
		(3, 'merge_old_db', 'merge:3', 'needs_review', '{"state":"needs_review","bonus_done":true}', now(), now()),
		(4, 'email_consent', 'email_consent:4', 'done', '{"state":"done","bonus_done":true}', now(), now()),
		(5, 'email_consent', 'email_consent:5', 'done', '{"state":"done","bonus_done":true,"amount":"100.0"}', now(), now()),
		(6, 'merge_sums', 'merge_sums:6', 'done', '{"state":"done","bonus_done":true,"amount":{"visits":4}}', now(), now()),
		(7, 'email_consent', 'email_consent:7', 'done', '{"state":"done","bonus_done":true}', now(), now())`)
	e.mergeTask(2, "failed", 150, true)
	var buf bytes.Buffer
	n, err := Export(context.Background(), e.pool, &buf)
	if err != nil || n != 3 || strings.Count(buf.String(), "\n") != 9 || !strings.Contains(buf.String(), `"amount":150`) {
		t.Fatalf("export = %d, %v: %s", n, err, buf.String())
	}
	full := buf.String()
	recs, err := ReadExport(strings.NewReader(full))
	if err != nil || len(recs) != 7 {
		t.Fatalf("read = %v, %v", recs, err)
	}
	// Неполная выгрузка (нет итоговой строки, лишняя строка, чужой формат) не принимается.
	lines := strings.SplitAfter(full, "\n")
	for _, bad := range []string{strings.Join(lines[:len(lines)-2], ""), full + lines[1], strings.Join(lines[1:], ""), lines[0] + strings.Join(lines[2:], ""),
		"{\"key\":\"\"}\n"} {
		if _, err := ReadExport(strings.NewReader(bad)); err == nil {
			t.Fatalf("bad export accepted: %q", bad)
		}
	}
	// Период Python: DELETE удалил строки журнала пользователей 1, 4, 6; пользователя 5 тоже удалили, потом
	// он вернулся, и Python начислил снова (строка без state); merge:2 переписан (state пропал), задача merge —
	// с флагом false; владелец закрыл merge:3.
	// Пользователь 7 тоже удалён и вернулся: строка pending без флага, по ней есть доказательство «не ушло».
	e.exec(`DELETE FROM bonus_accrual_log WHERE user_id IN (1, 4, 5, 6, 7)`)
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at) VALUES
		(5, 'email_consent', 'email_consent:5', 'done', '{"bonus_done":true}', now(), now()),
		(7, 'email_consent', 'email_consent:7', 'pending', '{"bonus_done":false}', now(), now())`)
	e.exec(`UPDATE bonus_accrual_log SET payload = '{"bonus_done": true}' WHERE idempotency_key = 'merge:2'`)
	e.exec(`UPDATE external_call_outbox SET payload = payload || '{"bonus_done": false}'`)
	e.exec(`UPDATE bonus_accrual_log SET payload = payload || '{"state":"done","resolution":"confirmed_present"}'
		WHERE idempotency_key = 'merge:3'`)
	r, err := Takeover(context.Background(), e.pool, map[string]bool{"consent:7": true}, recs, true)
	if err != nil || r.Reimported != 2 || r.Restored != 1 || r.MarkersRestored != 2 || r.PythonRepaid != 1 {
		t.Fatalf("takeover = %+v, %v", r, err)
	}
	if got := e.journal(); got != "email_consent:1:needs_review:needs_review:true,email_consent:4:done:done:true,"+
		"email_consent:5:needs_review:needs_review:true,email_consent:7:done:done:true,merge:2:needs_review:needs_review:true,"+
		"merge:3:needs_review:done:true,merge_sums:6:done:done:true" {
		t.Fatalf("journal = %s", got)
	}
	if got := e.val(`SELECT (payload->'amount')::text FROM bonus_accrual_log WHERE idempotency_key = 'merge_sums:6'`); got != `{"visits": 4}` {
		t.Fatalf("restored amount = %s", got)
	}
	if got := e.taskFlags(); got != "2:true" {
		t.Fatalf("tasks = %s", got)
	}
}

// Главное свойство этапа 1: после takeover Go не отправляет POST по кандидату на разборе,
// а по доказанному «не ушло» отправляет ровно один.
func TestDispatcherAfterTakeover(t *testing.T) {
	e := newEnv(t)
	e.user(1)
	e.user(2)
	e.mergeTask(1, "failed", 150, false)
	e.mergeTask(2, "failed", 70, false)
	if _, err := Takeover(context.Background(), e.pool, map[string]bool{"merge:2": true}, nil, true); err != nil {
		t.Fatal(err)
	}
	e.exec(`UPDATE external_call_outbox SET next_retry_at = NULL, status = 'pending'`)
	var posts [3]atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Method == http.MethodPost {
			for id := 1; id <= 2; id++ {
				if strings.Contains(r.URL.Path, fmt.Sprintf("/passes/%d/", id)) {
					posts[id].Add(1)
				}
			}
		}
		_, _ = io.WriteString(w, `{}`)
	}))
	defer srv.Close()
	d := &outbox.Dispatcher{Pool: e.pool, OldDB: oldb.New(""),
		Teyca:  &teyca.Client{BaseURL: srv.URL, Token: "t", HTTP: &http.Client{Timeout: 5 * time.Second}},
		Budget: &teyca.Budget{Pool: e.pool, Limits: teyca.Limits{100, 100, 100, 100}}}
	for i := 0; i < 20; i++ { // до пустой очереди
		worked, err := d.RunOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !worked {
			break
		}
	}
	if got := e.val(`SELECT string_agg(status, ',' ORDER BY user_id) FROM external_call_outbox`); got != "done,done" {
		t.Fatalf("tasks = %s", got)
	}
	if posts[1].Load() != 0 || posts[2].Load() != 1 {
		t.Fatalf("POST: user 1 = %d, user 2 = %d", posts[1].Load(), posts[2].Load())
	}
	if got := e.journal(); got != "merge:1:needs_review:needs_review:true,merge:2:done:done:true" {
		t.Fatalf("journal = %s", got)
	}
}

// План не берёт блокировку (на этапе 0 Python работает); запись ждёт её не дольше lock_timeout.
func TestTakeoverLockTimeout(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tx, err := e.pool.Begin(ctx) // открытая транзакция Python с записью в журнал
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `LOCK TABLE bonus_accrual_log IN ROW EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := Takeover(pctx, e.pool, nil, nil, false); err != nil {
		t.Fatalf("plan waited for the lock: %v", err)
	}
	start := time.Now()
	if _, err := Takeover(ctx, e.pool, nil, nil, true); err == nil || !strings.Contains(err.Error(), "55P03") ||
		time.Since(start) > 8*time.Second {
		t.Fatalf("apply = %v after %s", err, time.Since(start))
	}
}
