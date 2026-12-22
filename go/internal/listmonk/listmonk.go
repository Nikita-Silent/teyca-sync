// Package listmonk — REST-клиент Listmonk 6.2 (/api/subscribers, basic auth LISTMONK_USER и токен
// API-пользователя LISTMONK_PASSWORD). Контракт — knadh/listmonk v6.2.0, cmd/subscribers.go.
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
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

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
	// Blocked — подписчик или его подписка в одном из целевых списков заблокированы (как blocked в sync).
	Blocked bool
	// Existing — запись найдена по email после конфликта (чужая живая запись, а не созданная или своя).
	Existing bool
}

type listRef struct {
	ID                 json.Number `json:"id"`
	SubscriptionStatus string      `json:"subscription_status"`
	Status             string      `json:"status"`
}

type subscriber struct {
	ID        json.Number     `json:"id"`
	Email     string          `json:"email"`
	Name      string          `json:"name"`
	Status    string          `json:"status"`
	Lists     []listRef       `json:"lists"`
	Attribs   json.RawMessage `json:"attribs"`
	CreatedAt *time.Time      `json:"created_at"`
	UpdatedAt *time.Time      `json:"updated_at"`
}

func (s *subscriber) id() (int64, bool) {
	n, err := strconv.ParseInt(s.ID.String(), 10, 64)
	return n, err == nil
}

// Check вызывается перед каждым изменением в Listmonk: id — подписчик, которого изменят PATCH и PUT списков, 0 — перед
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

// Upsert — upsert_subscriber из app/clients/listmonk.py:592-796. check — перед каждым POST и обновлением.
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
		sub, err := c.byID(ctx, *subscriberID)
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
		err = guarded(ctx, check, effective, func() error { return c.update(ctx, sub, email, name, attribs, lists, "") })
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
				return c.update(ctx, ex, email, name, attribs, lists, "")
			}); err != nil {
				return State{}, err
			}
			st, err := c.state(ctx, effective, statusOr(ex.Status), lists)
			st.Existing = true
			return st, err
		}
		return c.state(ctx, effective, current, lists)
	}

	body := map[string]any{"email": email, "name": name, "status": "enabled", "lists": lists,
		"preconfirm_subscriptions": false, "attribs": orEmpty(attribs)}
	var created struct {
		Data subscriber `json:"data"`
	}
	existing := false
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
			return c.update(ctx, ex, email, name, attribs, lists, "")
		}); err != nil {
			return State{}, err
		}
		created.Data = *ex
		existing = true
	}
	id, ok := created.Data.id()
	if !ok {
		return State{}, diag.Safef("listmonk: no subscriber id in create response")
	}
	fallback := normalizeStatus(created.Data.Status)
	if fallback == "" {
		fallback = "enabled"
	}
	st, err := c.state(ctx, id, fallback, lists)
	st.Existing = existing
	return st, err
}

// Delete — DELETE /api/subscribers/{id}. Не 2xx — ошибка и повтор, как в проде.
func (c *Client) Delete(ctx context.Context, subscriberID int64) error {
	return c.do(ctx, "delete_subscriber", http.MethodDelete, fmt.Sprintf("/api/subscribers/%d", subscriberID), nil, nil)
}

// update — PATCH /api/subscribers/:id только наших полей (email, name, attribs; status — только если задан,
// иначе Listmonk оставляет текущий: blocklist не снимаем) и добавление целевых списков отдельным
// PUT /api/subscribers/lists. Списки в PATCH не шлём: с ними Listmonk 6.2 удаляет подписки, которых нет в
// запросе (overwriteSubs), а чужие списки подписчика должны остаться.
// attribs в PATCH сливаются с текущими по ключам верхнего уровня (Bind в уже заполненную карту):
// ручные ключи в Listmonk сохраняются, наши перезаписываются.
// shortcut: ключ, который Teyca обнулила (Pass.Attributes отбрасывает null), остаётся в Listmonk со
// старым значением; чистить — когда понадобится список «наших» ключей.
func (c *Client) update(ctx context.Context, sub *subscriber, email, name string, attribs map[string]any, lists []int64, status string) error {
	id, ok := sub.id()
	if !ok {
		return diag.Safef("listmonk: subscriber without id")
	}
	// preconfirm=true: без него PATCH шлёт письма double opt-in по неподтверждённым спискам подписчика.
	body := map[string]any{"name": name, "attribs": orEmpty(attribs), "preconfirm_subscriptions": true}
	if email != "" { // пустой email — оставить текущий адрес
		body["email"] = email
	}
	if status != "" {
		body["status"] = status
	}
	if err := c.do(ctx, "update_subscriber", http.MethodPatch, fmt.Sprintf("/api/subscribers/%d", id), body, nil); err != nil {
		return err
	}
	if status == "" {
		status = normalizeStatus(sub.Status)
	}
	// Подписки как у прежнего PUT с preconfirm: новые и неподтверждённые — confirmed, unsubscribed не
	// трогаем; у заблокированного подписчика — unsubscribed. add с непустым status перезаписывает статус,
	// поэтому шлём только списки, где он должен измениться.
	want := "confirmed"
	if status == "blocklisted" {
		want = "unsubscribed"
	}
	cur := map[int64]string{}
	for _, l := range sub.Lists {
		if n, err := strconv.ParseInt(l.ID.String(), 10, 64); err == nil {
			cur[n] = strings.TrimSpace(l.SubscriptionStatus)
		}
	}
	add := []int64{}
	for _, l := range lists {
		if st := cur[l]; st != want && (want == "unsubscribed" || st != "unsubscribed") {
			add = append(add, l)
		}
	}
	if len(add) == 0 {
		return nil
	}
	return c.do(ctx, "add_subscriber_lists", http.MethodPut, "/api/subscribers/lists",
		map[string]any{"ids": []int64{id}, "action": "add", "target_list_ids": add, "status": want}, nil)
}

// state перечитывает подписчика; пустой статус — «не найден», тогда статус fallback, списки — целевые.
func (c *Client) state(ctx context.Context, id int64, fallback string, lists []int64) (State, error) {
	sub, err := c.byID(ctx, id)
	if err != nil {
		return State{}, err
	}
	if sub != nil {
		if st := normalizeStatus(sub.Status); st != "" {
			ids := []int64{}
			blocked := st == "blocklisted"
			for _, l := range sub.Lists {
				if n, err := strconv.ParseInt(l.ID.String(), 10, 64); err == nil {
					ids = append(ids, n)
					ls := l.SubscriptionStatus
					if strings.TrimSpace(ls) == "" {
						ls = l.Status
					}
					blocked = blocked || slices.Contains(lists, n) && normalizeStatus(ls) == "blocklisted"
				}
			}
			return State{ID: id, Status: st, ListIDs: ids, Blocked: blocked}, nil
		}
	}
	return State{ID: id, Status: fallback, ListIDs: lists, Blocked: fallback == "blocklisted"}, nil
}

// byID — GET /api/subscribers/:id. Нет подписчика — Listmonk 6.2 отвечает 400 (core.GetSubscriber: notFound;
// 400 и на id < 1), 404 — на случай другой версии: оба — «не найден», как пустая выборка по query раньше.
func (c *Client) byID(ctx context.Context, id int64) (*subscriber, error) {
	var out struct {
		Data subscriber `json:"data"`
	}
	err := c.do(ctx, "subscriber_by_id", http.MethodGet, fmt.Sprintf("/api/subscribers/%d", id), nil, &out)
	var le *Error
	if errors.As(err, &le) && (le.Status == http.StatusBadRequest || le.Status == http.StatusNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &out.Data, nil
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

// maxBody — предел тела ответа: страница из 500 подписчиков с полными attribs весит до нескольких МиБ.
const maxBody = 32 << 20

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
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return fail(&Error{Action: action, Class: "read body", Err: err})
	}
	if len(data) > maxBody { // обрезанное тело дало бы «invalid JSON» без причины
		return fail(&Error{Action: action, Class: "response too large"})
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

// Delta — подписчик для consent-sync и reconcile (SubscriberDelta в Python).
type Delta struct {
	ID        int64
	Status    string // enabled | blocklisted
	ListIDs   []int64
	UpdatedAt time.Time
	Email     string
	Attribs   map[string]any // числа — json.Number
	// ListStatuses — статус подписки в списке: subscription_status важнее статуса самого списка.
	ListStatuses map[int64]string
}

// Updated — get_updated_subscribers (listmonk.py:899-962): все подписчики списка (П1: полный обход,
// как в проде), после закладки (updated_at, id), по возрастанию пары, не больше limit.
func (c *Client) Updated(ctx context.Context, listID int64, wmTime *time.Time, wmID int64, limit int) ([]Delta, error) {
	subs, err := c.all(ctx, "subscribers", listID, "")
	if err != nil {
		return nil, err
	}
	out := []Delta{}
	seen := map[int64]bool{} // страницы сдвигаются при одновременных изменениях — без повторов
	for _, s := range subs {
		id, ok := s.id()
		status := normalizeStatus(s.Status)
		if !ok || status == "" || seen[id] {
			continue
		}
		seen[id] = true
		at := time.Time{} // datetime.min: без дат подписчик идёт первым
		switch {
		case s.UpdatedAt != nil:
			at = s.UpdatedAt.UTC()
		case s.CreatedAt != nil:
			at = s.CreatedAt.UTC()
		}
		// Точность закладки — микросекунды (timestamptz в sync_state, datetime в Python): сравнение, порядок
		// и сохранение в одной точности, иначе запись с наносекундами проходила фильтр снова и снова.
		at = at.Truncate(time.Microsecond)
		if wmTime != nil && (at.Before(*wmTime) || at.Equal(*wmTime) && id <= wmID) {
			continue
		}
		d := Delta{ID: id, Status: status, UpdatedAt: at, Email: s.Email, ListIDs: []int64{}, ListStatuses: map[int64]string{}}
		for _, l := range s.Lists {
			n, err := strconv.ParseInt(l.ID.String(), 10, 64)
			if err != nil {
				continue
			}
			d.ListIDs = append(d.ListIDs, n)
			if st := strings.TrimSpace(l.SubscriptionStatus); st != "" {
				d.ListStatuses[n] = st
			} else if st := strings.TrimSpace(l.Status); st != "" {
				d.ListStatuses[n] = st
			}
		}
		d.Attribs = decodeAttribs(s.Attribs)
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].UpdatedAt.Before(out[j].UpdatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out[:min(len(out), max(1, limit))], nil
}

// Existing — get_subscriber_states_by_ids: какие из id есть в Listmonk, одним запросом с постраничной выборкой.
// Подписчик без статуса считается отсутствующим, как в Python.
func (c *Client) Existing(ctx context.Context, ids []int64) (map[int64]bool, error) {
	out := map[int64]bool{}
	if len(ids) == 0 {
		return out, nil
	}
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(id, 10)
	}
	subs, err := c.all(ctx, "subscribers_by_ids", 0, "subscribers.id IN ("+strings.Join(parts, ",")+")")
	if err != nil {
		return nil, err
	}
	for _, s := range subs {
		if id, ok := s.id(); ok && normalizeStatus(s.Status) != "" {
			out[id] = true
		}
	}
	return out, nil
}

// Restore — restore_subscriber (listmonk.py:797-874): создать подписчика и выставить желаемый статус.
// Пока нет Н4, пропавших подписчиков восстанавливаем, как в проде. 409 — живая запись с этим email:
// её статус не меняется (в отличие от Python), State.Existing и фактический статус. check — как у Upsert.
func (c *Client) Restore(ctx context.Context, email string, listIDs []int64, attribs map[string]any, desired string, check Check) (State, error) {
	if strings.TrimSpace(email) == "" {
		return State{}, diag.Safef("listmonk: cannot restore subscriber without email")
	}
	st, err := c.Upsert(ctx, email, listIDs, attribs, nil, check)
	if err != nil {
		return State{}, err
	}
	target := normalizeStatus(desired)
	if target == "" || st.Existing {
		return st, nil
	}
	sub, err := c.byID(ctx, st.ID)
	if err != nil || sub == nil {
		return st, err
	}
	if err := guarded(ctx, check, st.ID, func() error {
		return c.update(ctx, sub, sub.Email, sub.Name, decodeAttribs(sub.Attribs), normalizeLists(listIDs), target)
	}); err != nil {
		return State{}, err
	}
	return c.state(ctx, st.ID, target, listIDs)
}

// all — GET /api/subscribers постранично по 500, как SDK subscribers(): order_by=updated_at DESC.
func (c *Client) all(ctx context.Context, action string, listID int64, query string) ([]subscriber, error) {
	var out []subscriber
	for page := 1; ; page++ {
		q := url.Values{"page": {strconv.Itoa(page)}, "per_page": {"500"}, "order_by": {"updated_at"}, "order": {"DESC"}}
		if listID != 0 {
			q.Set("list_id", strconv.FormatInt(listID, 10))
		}
		if query != "" {
			q.Set("query", query)
		}
		var resp struct {
			Data struct {
				Total   int          `json:"total"`
				Results []subscriber `json:"results"`
			} `json:"data"`
		}
		if err := c.do(ctx, action, http.MethodGet, "/api/subscribers?"+q.Encode(), nil, &resp); err != nil {
			return nil, err
		}
		out = append(out, resp.Data.Results...)
		// По числу полученных, а не 500·page: Listmonk может урезать per_page.
		if len(out) >= resp.Data.Total || len(resp.Data.Results) == 0 {
			return out, nil
		}
	}
}

// decodeAttribs — атрибуты с json.Number; не объект — как _extract_attributes: атрибутов нет.
func decodeAttribs(raw json.RawMessage) map[string]any {
	m := map[string]any{}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil || m == nil {
		return map[string]any{}
	}
	return m
}
