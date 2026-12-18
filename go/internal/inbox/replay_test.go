package inbox

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// Событие, умершее до DELETE пользователя, не переигрывается: иначе удалённый клиент вернулся бы
// в users без журнала бонусов. Событие другого пользователя (DELETE ещё не обработан) переигрывается.
func TestReplayDeadSkipsDeletedUser(t *testing.T) {
	e := newEnv(t, "")
	ctx := context.Background()
	e.push("CREATE", map[string]any{"user_id": 7, "email": "a@ok.test"}, t0, t0)
	e.run()
	e.exec(`INSERT INTO bonus_accrual_log (user_id, reason, idempotency_key, status, payload, created_at, updated_at)
		VALUES (7, 'r', 'email_consent:7', 'done', '{"bonus_done":true}', now(), now())`)
	upd := e.push("UPDATE", map[string]any{"user_id": 7, "email": "b@ok.test"}, t0.Add(time.Minute), t0.Add(time.Minute))
	other := e.push("UPDATE", map[string]any{"user_id": 8, "email": "c@ok.test"}, t0.Add(time.Minute), t0.Add(time.Minute))
	e.exec(`UPDATE webhook_inbox SET status = 'dead', attempts = 25 WHERE id IN ($1, $2)`, upd, other)
	e.push("DELETE", map[string]any{"user_id": 7}, t0.Add(2*time.Minute), t0.Add(2*time.Minute))
	e.run()
	// DELETE того же пользователя, но раньше умершего события, его не блокирует.
	e.push("DELETE", map[string]any{"user_id": 8}, t0, t0.Add(-time.Minute))
	e.run()

	rows, replayed, err := ReplayDead(ctx, e.pool, nil, "", 10, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || replayed != 1 {
		t.Fatalf("rows = %+v, replayed = %d", rows, replayed)
	}
	for _, r := range rows {
		if r.DeletedLater != (r.ID == upd) {
			t.Fatalf("row %+v: DeletedLater wrong", r)
		}
	}
	if got := e.val(`SELECT string_agg(id || ':' || status, ',' ORDER BY id) FROM webhook_inbox WHERE id IN ($1, $2)`, upd, other); got != fmt.Sprintf("%d:dead,%d:pending", upd, other) {
		t.Fatalf("inbox = %v", got)
	}
	e.run()
	if got := e.val(`SELECT string_agg(user_id::text, ',') FROM users`); got != "8" {
		t.Fatalf("users = %v, deleted user 7 must stay deleted", got)
	}
}
