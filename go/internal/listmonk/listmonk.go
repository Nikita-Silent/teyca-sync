// Package listmonk — REST-клиент Listmonk с теми же запросами, что делает Python SDK
// (listmonk-пакет из .venv: /api/subscribers, basic auth LISTMONK_USER/LISTMONK_PASSWORD).
// Сам запросы не повторяет: повтор — решением outbox.
package listmonk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
)

// Client — Listmonk API.
type Client struct {
	BaseURL, User, Password string
	HTTP                    *http.Client
}

// Error — неуспех вызова. Текст безопасен: действие и статус, без тела ответа (там бывает email).
type Error struct {
	Action   string
	Status   int
	Conflict bool   // email уже занят другим подписчиком
	Class    string // задан кодом: без статуса — что именно не удалось
	Err      error  // исходная причина — только для классификации, в текст не идёт (URL, Location, email)
}

func (e *Error) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("listmonk %s: status %d", e.Action, e.Status)
	}
	return fmt.Sprintf("listmonk %s: %s", e.Action, e.Class)
}

func (e *Error) Unwrap() error { return e.Err }

func fail(e *Error) error { return diag.Safe(e) }

// State — состояние подписчика после записи (SubscriberState в Python).
type State struct {
	ID      int64
	Status  string // enabled | blocklisted
	ListIDs []int64
}

type listRef struct {
	ID json.Number `json:"id"`
}

type subscriber struct {
	ID      json.Number     `json:"id"`
	Email   string          `json:"email"`
	Name    string          `json:"name"`
	Status  string          `json:"status"`
	Lists   []listRef       `json:"lists"`
	Attribs json.RawMessage `json:"attribs"`
}

func (s *subscriber) id() (int64, bool) {
	n, err := strconv.ParseInt(s.ID.String(), 10, 64)
	return n, err == nil
}

// Check вызывается перед каждым изменением в Listmonk: id — подписчик, которого изменит PUT, 0 — перед
// созданием. Ошибка — изменения нет (захват задачи потерян, подписчик связан с другим пользователем).
// release вызывается сразу после запроса: до него проверенное не может измениться (блокировки в БД).
type Check func(ctx context.Context, id int64) (release func(), err error)

// guarded — изменение в Listmonk под проверкой check, которая держится до конца запроса.
func guarded(ctx context.Context, check Check, id int64, change func() error) error {
	release, err := check(ctx, id)
	if err != nil {
		return err
	}
	defer release()
	return change()
}

// Upsert — upsert_subscriber из app/clients/listmonk.py:592-796. check — перед каждым POST и PUT.
func (c *Client) Upsert(ctx context.Context, email string, listIDs []int64, attribs map[string]any, subscriberID *int64, check Check) (State, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	lists := normalizeLists(listIDs)
	if len(lists) == 0 {
		return State{}, diag.Safef("listmonk: LISTMONK_LIST_IDS is empty or invalid")
	}
	if subscriberID == nil && email == "" {
		return State{}, diag.Safef("listmonk: subscriber email is required to create subscriber")
	}
	name := subscriberName(attribs, email)
	if subscriberID != nil {
		sub, err := c.byQuery(ctx, "subscriber_by_id", fmt.Sprintf("subscribers.id=%d", *subscriberID))
		if err != nil {
			return State{}, err
		}
		if sub == nil { // подписчика удалили в Listmonk — создать заново по email, как в проде
			if email == "" {
				return State{}, diag.Safef("listmonk: subscriber_id=%d not found and email is empty", *subscriberID)
			}
			return c.Upsert(ctx, email, lists, attribs, nil, check)
		}
		effective := *subscriberID
		current := statusOr(sub.Status)
		err = guarded(ctx, check, effective, func() error { return c.update(ctx, sub, email, name, attribs, lists, current) })
		var le *Error
		if err != nil {
			if !errors.As(err, &le) || !le.Conflict || email == "" {
				return State{}, err
			}
			// subscriber_id указывает на чужую запись — обновить подписчика с этим email.
			ex, err := c.byQuery(ctx, "subscriber_by_email", emailQuery(email))
			if err != nil {
				return State{}, err
			}
			if ex == nil {
				return State{}, diag.Safef("listmonk: email conflict for subscriber_id=%d, but no subscriber by email", *subscriberID)
			}
			id, ok := ex.id()
			if !ok {
				return State{}, diag.Safef("listmonk: subscriber without id")
			}
			effective = id
			if err := guarded(ctx, check, id, func() error {
				return c.update(ctx, ex, email, name, attribs, lists, statusOr(ex.Status))
			}); err != nil {
				return State{}, err
			}
		}
		return c.state(ctx, effective, current, lists)
	}

	body := map[string]any{"email": email, "name": name, "status": "enabled", "lists": lists,
		"preconfirm_subscriptions": false, "attribs": orEmpty(attribs)}
	var created struct {
		Data subscriber `json:"data"`
	}
	err := guarded(ctx, check, 0, func() error {
		return c.do(ctx, "create_subscriber", http.MethodPost, "/api/subscribers", body, &created)
	})
	var le *Error
	if err != nil {
		if !errors.As(err, &le) || !le.Conflict {
			return State{}, err
		}
		ex, err := c.byQuery(ctx, "subscriber_by_email", emailQuery(email))
		if err != nil {
			return State{}, err
		}
		if ex == nil {
			return State{}, diag.Safef("listmonk: 409 on create, but no subscriber by email")
		}
		id, ok := ex.id()
		if !ok {
			return State{}, diag.Safef("listmonk: subscriber without id")
		}
		if err := guarded(ctx, check, id, func() error {
			return c.update(ctx, ex, email, name, attribs, lists, statusOr(ex.Status))
		}); err != nil {
			return State{}, err
		}
		created.Data = *ex
	}
	id, ok := created.Data.id()
	if !ok {
		return State{}, diag.Safef("listmonk: no subscriber id in create response")
	}
	fallback := normalizeStatus(created.Data.Status)
	if fallback == "" {
		fallback = "enabled"
	}
	return c.state(ctx, id, fallback, lists)
}

// Delete — DELETE /api/subscribers/{id}. Не 2xx — ошибка и повтор, как в проде.
func (c *Client) Delete(ctx context.Context, subscriberID int64) error {
	return c.do(ctx, "delete_subscriber", http.MethodDelete, fmt.Sprintf("/api/subscribers/%d", subscriberID), nil, nil)
}

// update — update_subscriber SDK: списки = текущие ∪ целевые (голый PUT их заменяет),
// статус — переданный (текущий у подписчика), preconfirm_subscriptions=true.
func (c *Client) update(ctx context.Context, sub *subscriber, email, name string, attribs map[string]any, lists []int64, status string) error {
	id, ok := sub.id()
	if !ok {
		return diag.Safef("listmonk: subscriber without id")
	}
	if email == "" {
		email = sub.Email // Python отправил бы null и упал на валидации; Go оставляет текущий адрес
	}
	all := map[int64]bool{}
	for _, l := range sub.Lists {
		if n, err := strconv.ParseInt(l.ID.String(), 10, 64); err == nil {
			all[n] = true
		}
	}
	for _, l := range lists {
		all[l] = true
	}
	merged := make([]int64, 0, len(all))
	for l := range all {
		merged = append(merged, l)
	}
	sort.Slice(merged, func(i, j int) bool { return merged[i] < merged[j] })
	body := map[string]any{"email": email, "name": name, "status": status, "lists": merged,
		"preconfirm_subscriptions": true, "attribs": orEmpty(attribs)}
	return c.do(ctx, "update_subscriber", http.MethodPut, fmt.Sprintf("/api/subscribers/%d", id), body, nil)
}

// state перечитывает подписчика; пустой статус — «не найден», тогда статус fallback, списки — целевые.
func (c *Client) state(ctx context.Context, id int64, fallback string, lists []int64) (State, error) {
	sub, err := c.byQuery(ctx, "subscriber_by_id", fmt.Sprintf("subscribers.id=%d", id))
	if err != nil {
		return State{}, err
	}
	if sub != nil {
		if st := normalizeStatus(sub.Status); st != "" {
			ids := []int64{}
			for _, l := range sub.Lists {
				if n, err := strconv.ParseInt(l.ID.String(), 10, 64); err == nil {
					ids = append(ids, n)
				}
			}
			return State{ID: id, Status: st, ListIDs: ids}, nil
		}
	}
	return State{ID: id, Status: fallback, ListIDs: lists}, nil
}

func (c *Client) byQuery(ctx context.Context, action, query string) (*subscriber, error) {
	q := url.Values{"page": {"1"}, "per_page": {"100"}, "query": {query}}
	var out struct {
		Data struct {
			Results []subscriber `json:"results"`
		} `json:"data"`
	}
	if err := c.do(ctx, action, http.MethodGet, "/api/subscribers?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	if len(out.Data.Results) == 0 {
		return nil, nil
	}
	return &out.Data.Results[0], nil
}

// emailQuery — запрос Listmonk по email. Кавычка удваивается: query — SQL-выражение Listmonk.
func emailQuery(email string) string {
	return "subscribers.email='" + strings.ReplaceAll(email, "'", "''") + "'"
}

var conflictMarkers = []string{"duplicate key value violates unique constraint", "subscribers_email_key",
	"e-mail already exists", "email already exists"}

func (c *Client) do(ctx context.Context, action, method, path string, body, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return fail(&Error{Action: action, Class: "encode body"})
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, rd)
	if err != nil {
		return fail(&Error{Action: action, Class: "build request"})
	}
	req.SetBasicAuth(c.User, c.Password)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	// Редиректы запрещены: basic auth не должен уходить по Location, 3xx — обычный не-2xx исход.
	hc := *c.HTTP
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := hc.Do(req)
	if err != nil {
		class := "transport"
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			class = "timeout"
		case errors.Is(err, context.Canceled):
			class = "canceled"
		}
		return fail(&Error{Action: action, Class: class, Err: err})
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fail(&Error{Action: action, Class: "read body", Err: err})
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// Listmonk сообщает о занятом email то 409, то 500 с текстом ошибки Postgres (listmonk.py:1171).
		text := strings.ToLower(string(data))
		conflict := resp.StatusCode == http.StatusConflict
		for _, m := range conflictMarkers {
			conflict = conflict || strings.Contains(text, m)
		}
		return fail(&Error{Action: action, Status: resp.StatusCode, Conflict: conflict})
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return fail(&Error{Action: action, Class: "invalid JSON response"})
		}
	}
	return nil
}

func normalizeLists(ids []int64) []int64 {
	seen := map[int64]bool{}
	out := []int64{}
	for _, id := range ids {
		if id > 0 && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// normalizeStatus — _normalize_user_status: blocked/blocklisted/blacklisted → blocklisted, иначе enabled.
func normalizeStatus(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	switch s {
	case "":
		return ""
	case "blocked", "blocklisted", "blacklisted":
		return "blocklisted"
	}
	return "enabled"
}

func statusOr(s string) string {
	if s == "" {
		return "enabled" // подписчика из blocklist не разблокируем: берём его текущий статус
	}
	return s
}

// subscriberName — _build_subscriber_name: fio, иначе «last first pat», иначе email.
func subscriberName(attribs map[string]any, email string) string {
	if fio, ok := attribs["fio"].(string); ok && strings.TrimSpace(fio) != "" {
		return strings.TrimSpace(fio)
	}
	var parts []string
	for _, k := range []string{"last_name", "first_name", "pat_name"} {
		if v, ok := attribs[k].(string); ok && strings.TrimSpace(v) != "" {
			parts = append(parts, strings.TrimSpace(v))
		}
	}
	if len(parts) > 0 {
		return strings.Join(parts, " ")
	}
	return email
}

func orEmpty(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}
