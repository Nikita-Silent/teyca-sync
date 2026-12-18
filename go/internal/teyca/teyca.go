// Package teyca — HTTP-клиент Teyca и бюджет исходящих вызовов (teyca_call_budget).
package teyca

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
)

// Client никогда не повторяет запрос сам (Н1): повтор — только решением outbox.
type Client struct {
	BaseURL, Token, APIKey string
	HTTP                   *http.Client
}

// Error — неуспех вызова. NotSent — доказано, что запрос не ушёл (сбой до HTTP-обмена), повтор безопасен.
// Текст — только действие, статус и класс транспортной ошибки: исходные тексты (тело ответа,
// Location редиректа с токеном) в логи и журнал не попадают; Err — только для классификации.
type Error struct {
	Action  string
	Status  int // 0 — ответа нет
	NotSent bool
	Class   string
	Err     error
}

func (e *Error) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("teyca %s: status %d", e.Action, e.Status)
	}
	return fmt.Sprintf("teyca %s: transport %s, not_sent=%v", e.Action, e.Class, e.NotSent)
}

func (e *Error) Unwrap() error { return e.Err }

func fail(e *Error) error { return diag.Safe(e) }

// errClass — класс транспортной ошибки для логов. Повторяемость решает не он, а GotConn (см. do).
func errClass(err error) string {
	var dns *net.DNSError
	var op *net.OpError
	var cert *tls.CertificateVerificationError
	var rh tls.RecordHeaderError
	var alert tls.AlertError
	switch {
	case errors.As(err, &dns):
		return "dns"
	case errors.As(err, &op) && op.Op == "dial":
		return "dial"
	case errors.As(err, &cert), errors.As(err, &rh), errors.As(err, &alert):
		return "tls"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	return "other"
}

// AccrueBonus — POST /v1/{token}/passes/{id}/bonuses с одной операцией.
func (c *Client) AccrueBonus(ctx context.Context, userID int64, value string) error {
	_, err := c.do(ctx, "accrue_bonuses", http.MethodPost, fmt.Sprintf("/passes/%d/bonuses", userID),
		map[string]any{"bonus": []map[string]string{{"value": value}}})
	return err
}

// UpdatePass — PUT /v1/{token}/passes/{id}: частичное обновление полей карты.
func (c *Client) UpdatePass(ctx context.Context, userID int64, fields map[string]any) error {
	_, err := c.do(ctx, "update_pass", http.MethodPut, fmt.Sprintf("/passes/%d", userID), fields)
	return err
}

// GetPass — GET /v1/{token}/passes/userid/{id}: тело ответа как есть.
func (c *Client) GetPass(ctx context.Context, userID int64) ([]byte, error) {
	return c.do(ctx, "get_pass", http.MethodGet, fmt.Sprintf("/passes/userid/%d", userID), nil)
}

func (c *Client) do(ctx context.Context, action, method, path string, body any) ([]byte, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fail(&Error{Action: action, NotSent: true, Class: "encode"})
		}
		rd = bytes.NewReader(b)
	}
	// GotConn транспорт вызывает до записи запроса, когда соединение (TCP и TLS handshake) уже готово.
	// Не вызван — соединения для HTTP не было, запрос точно не ушёл. Вызван — исход неизвестен.
	var gotConn atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { gotConn.Store(true) }})
	// Токен в пути URL: в ошибки и логи URL не попадает (О3/Б1).
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+"/v1/"+url.PathEscape(c.Token)+path, rd)
	if err != nil {
		return nil, fail(&Error{Action: action, NotSent: true, Class: "build"})
	}
	req.Header.Set("Authorization", c.APIKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	// Редиректы запрещены: повторная отправка POST внутри одного Do обошла бы журнал и бюджет,
	// а 301/302/303 превратили бы POST в GET с «успешным» 2xx. 3xx — обычный не-2xx исход.
	hc := *c.HTTP
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := hc.Do(req)
	if err != nil {
		return nil, fail(&Error{Action: action, NotSent: !gotConn.Load(), Class: errClass(err), Err: err})
	}
	defer func() { _ = resp.Body.Close() }()
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fail(&Error{Action: action, Status: resp.StatusCode})
	}
	if readErr != nil {
		return nil, fail(&Error{Action: action, Class: "read", Err: readErr})
	}
	return data, nil
}

// Limits — окна бюджета (window_kind, длина, максимум), по умолчанию 5/с, 50/мин, 500/ч, 5000/сут.
type Limits [4]int

var windows = [4]struct {
	kind string
	dur  time.Duration
}{{"second", time.Second}, {"minute", time.Minute}, {"hour", time.Hour}, {"day", 24 * time.Hour}}

// BusyError — бюджет исчерпан; вызов не делался.
type BusyError struct{ RetryAfter time.Duration }

func (e *BusyError) Error() string {
	return fmt.Sprintf("teyca budget busy, retry after %s", e.RetryAfter)
}

// Budget — общий для процессов бюджет вызовов в teyca_call_budget (teyca_call_budget.py).
type Budget struct {
	Pool   *pgxpool.Pool
	Limits Limits
	Clock  func() time.Time // nil — time.Now; в тестах — управляемые часы
}

// Now — время, по которому считаются окна бюджета.
func (b *Budget) Now() time.Time {
	if b.Clock != nil {
		return b.Clock().UTC()
	}
	return time.Now().UTC()
}

// Reserve атомарно резервирует n вызовов во всех окнах или возвращает *BusyError. Возвращает,
// до какого момента резерв относится к текущим окнам: вызов после него учтён не в своём окне.
func (b *Budget) Reserve(ctx context.Context, n int) (time.Time, error) {
	var until time.Time
	err := pgx.BeginFunc(ctx, b.Pool, func(tx pgx.Tx) error {
		var start [4]time.Time
		var used [4]int
		for i, w := range windows {
			if _, err := tx.Exec(ctx, `INSERT INTO teyca_call_budget (window_kind, window_start, used_count, updated_at)
				VALUES ($1, $2, 0, $2) ON CONFLICT (window_kind) DO NOTHING`, w.kind, b.Now()); err != nil {
				return err
			}
			if err := tx.QueryRow(ctx, `SELECT window_start, used_count FROM teyca_call_budget WHERE window_kind = $1 FOR UPDATE`,
				w.kind).Scan(&start[i], &used[i]); err != nil {
				return err
			}
		}
		now := b.Now() // после блокировок: ожидание не сдвигает окна в прошлое
		var retry time.Duration
		var rolled [4]bool
		for i, w := range windows {
			end := start[i].Add(w.dur)
			if !now.Before(end) {
				rolled[i], used[i], end = true, 0, now.Add(w.dur)
			}
			if used[i]+n > b.Limits[i] {
				retry = max(retry, end.Sub(now))
			}
			if i == 0 || end.Before(until) {
				until = end
			}
		}
		if retry > 0 {
			return &BusyError{RetryAfter: retry}
		}
		for i, w := range windows {
			if _, err := tx.Exec(ctx, `UPDATE teyca_call_budget SET used_count = $2, updated_at = $3,
				window_start = CASE WHEN $4 THEN $3 ELSE window_start END WHERE window_kind = $1`,
				w.kind, used[i]+n, now, rolled[i]); err != nil {
				return err
			}
		}
		return nil
	})
	return until, err
}

// Remaining — грубый остаток по самому узкому окну без блокировок (для решения, брать ли задачи).
func (b *Budget) Remaining(ctx context.Context) (int, error) {
	now := b.Now()
	left := b.Limits[0]
	for i, w := range windows {
		var start time.Time
		var used int
		err := b.Pool.QueryRow(ctx, `SELECT window_start, used_count FROM teyca_call_budget WHERE window_kind = $1`, w.kind).Scan(&start, &used)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && !now.Before(start.Add(w.dur))) {
			used = 0
		} else if err != nil {
			return 0, err
		}
		left = min(left, max(0, b.Limits[i]-used))
	}
	return left, nil
}
