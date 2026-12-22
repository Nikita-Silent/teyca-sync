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
	"maps"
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
	Conflict bool   // email занят другим подписчиком: 409 на POST или текст ошибки Postgres по email
	message  string // поле message ответа Listmonk; только для разбора внутри пакета, в текст не идёт (бывает email)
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

// Check вызывается перед каждым изменением в Listmonk: id — подписчик, которого изменит PATCH, 0 — перед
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

// ErrIncomplete — запись в Listmonk прошла, но итог не тот: подписчик пропал или без обязательного списка
// (нет такого списка или права manage). Сбой одного подписчика, а не недоступность Listmonk.
var ErrIncomplete = errors.New("listmonk: write result incomplete")

// Upsert — upsert_subscriber из app/clients/listmonk.py:592-796. check — перед каждым POST и обновлением.
// listIDs — обязательные списки сервиса (LISTMONK_LIST_IDS): после записи все должны быть у подписчика.
func (c *Client) Upsert(ctx context.Context, email string, listIDs []int64, attribs map[string]any, subscriberID *int64, check Check) (State, error) {
	return c.upsert(ctx, email, listIDs, nil, attribs, subscriberID, "", check)
}

// upsert: required — обязательные списки (проверяются после записи), extra — дополнительные (пишутся по
// возможности: Listmonk молча отбрасывает несуществующие и недоступные). status — статус нового подписчика
// при создании (пусто — enabled); у найденного по email статус не меняется.
func (c *Client) upsert(ctx context.Context, email string, required, extra []int64, attribs map[string]any, subscriberID *int64, status string, check Check) (State, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	lists := normalizeLists(required)
	write := normalizeLists(append(slices.Clone(lists), extra...))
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
			return c.upsert(ctx, email, lists, extra, attribs, nil, status, check)
		}
		effective := *subscriberID
		err = guarded(ctx, check, effective, func() error { return c.update(ctx, sub, email, name, attribs, write) })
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
				return c.update(ctx, ex, email, name, attribs, write)
			}); err != nil {
				return State{}, err
			}
			st, err := c.state(ctx, effective, lists)
			st.Existing = true
			return st, err
		}
		return c.state(ctx, effective, lists)
	}

	if status == "" {
		status = "enabled"
	}
	body := map[string]any{"email": email, "name": name, "status": status, "lists": write,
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
			return c.update(ctx, ex, email, name, attribs, write)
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
	st, err := c.state(ctx, id, lists)
	st.Existing = existing
	return st, err
}

// Delete — DELETE /api/subscribers/{id}. Не 2xx — ошибка и повтор, как в проде.
func (c *Client) Delete(ctx context.Context, subscriberID int64) error {
	return c.do(ctx, "delete_subscriber", http.MethodDelete, fmt.Sprintf("/api/subscribers/%d", subscriberID), nil, nil)
}

// ManagedAttribs — ключи attribs, которыми владеет teyca-sync: поля pass, которые разбирает inbox
// (inbox.Pass.Attributes), tags и user_id. Ключ из этого набора, который у Teyca пропал или обнулён, а в
// Listmonk ещё есть, PATCH обнуляет явным null; остальные ключи Listmonk (ручные) не трогаем.
var ManagedAttribs = []string{"email", "phone", "first_name", "last_name", "pat_name", "fio", "birthday", "gender",
	"barcode", "discount", "loyalty_level", "date_last", "city", "referal", "template", "key1", "key2",
	"bonus", "check_summ", "summ", "summ_all", "summ_last", "visits", "visits_all", "tags", "user_id"}

// update — один PATCH /api/subscribers/:id (Listmonk 6.2, cmd/subscribers.go PatchSubscriber):
//   - lists = текущие ∪ целевые: с lists PATCH идёт тем же SQL update-subscriber-with-lists, что прежний
//     PUT — unsubscribed не восстанавливается (allowResubscribe=false, в том числе если человек отписался
//     после нашего GET), несуществующие списки отбрасываются, у blocklisted подписки — unsubscribed,
//     новые и unconfirmed — confirmed (preconfirm). Подписки не из запроса удаляются только в пределах
//     списков с правом manage: текущие передаём все, чужие без прав Listmonk не трогает. Окно, как у
//     прежнего PUT: список, добавленный подписчику между нашим GET и PATCH, удалится.
//   - status не шлём: Listmonk берёт текущий, blocklist не снимаем.
//   - attribs сливаются с текущими по ключам: шлём наши, плюс null для пропавших ManagedAttribs.
//   - preconfirm=true ещё и не даёт PATCH слать письма double opt-in.
func (c *Client) update(ctx context.Context, sub *subscriber, email, name string, attribs map[string]any, lists []int64) error {
	id, ok := sub.id()
	if !ok {
		return diag.Safef("listmonk: subscriber without id")
	}
	all := slices.Clone(lists)
	for _, l := range sub.Lists {
		if n, err := strconv.ParseInt(l.ID.String(), 10, 64); err == nil {
			all = append(all, n)
		}
	}
	patch := maps.Clone(orEmpty(attribs))
	current := decodeAttribs(sub.Attribs)
	for _, k := range ManagedAttribs {
		if v, ok := patch[k]; (!ok || v == nil) && current[k] != nil {
			patch[k] = nil
		}
	}
	body := map[string]any{"name": name, "attribs": patch, "lists": normalizeLists(all), "preconfirm_subscriptions": true}
	if email != "" { // пустой email — оставить текущий адрес
		body["email"] = email
	}
	return c.do(ctx, "update_subscriber", http.MethodPatch, fmt.Sprintf("/api/subscribers/%d", id), body, nil)
}

// state перечитывает подписчика после записи. Подписчик пропал, статус не распознан или нет какого-то из
// целевых списков (Listmonk молча отбрасывает несуществующие и списки без права manage) — ошибка до
// маппинга и бонуса, задача повторится.
func (c *Client) state(ctx context.Context, id int64, lists []int64) (State, error) {
	sub, err := c.byID(ctx, id)
	if err != nil {
		return State{}, err
	}
	if sub == nil {
		return State{}, diag.Safef("%w: subscriber %d disappeared after write", ErrIncomplete, id)
	}
	st := normalizeStatus(sub.Status)
	if st == "" {
		return State{}, diag.Safef("%w: subscriber %d has no status", ErrIncomplete, id)
	}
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
	var missing []int64
	for _, l := range lists {
		if !slices.Contains(ids, l) {
			missing = append(missing, l)
		}
	}
	if len(missing) > 0 {
		return State{}, diag.Safef("%w: subscriber %d lacks target lists %v after write (no such list or no manage permission)", ErrIncomplete, id, missing)
	}
	return State{ID: id, Status: st, ListIDs: ids, Blocked: blocked}, nil
}

// byID — GET /api/subscribers/:id; id < 1 — «не найден» без запроса (Listmonk на него отвечает 400).
// Нет подписчика — Listmonk 6.2 отвечает 400 {"message": "<Подписчик> (<id>: ) <не найден>"}
// (core.GetSubscriber: notFound с "{subscriber} (%d: %s%s)"; «(<id>: )» не зависит от языка). Иной 400 и
// любой 404 (прокси, неверный URL) — ошибка, не «удалён».
func (c *Client) byID(ctx context.Context, id int64) (*subscriber, error) {
	if id < 1 {
		return nil, nil
	}
	var out struct {
		Data subscriber `json:"data"`
	}
	err := c.do(ctx, "subscriber_by_id", http.MethodGet, fmt.Sprintf("/api/subscribers/%d", id), nil, &out)
	var le *Error
	if errors.As(err, &le) && le.Status == http.StatusBadRequest && strings.Contains(le.message, fmt.Sprintf("(%d: )", id)) {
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

// emailConstraints — уникальные ограничения email в схеме Listmonk (schema.sql v6.2.0).
var emailConstraints = []string{"subscribers_email_key", "idx_subs_email"}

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
		// Занятый email: POST — 409, POST и PATCH — 500 с ошибкой Postgres по ограничению email
		// (listmonk.py:1171). Прочие ответы (409 на PATCH, другие ограничения) — не конфликт email.
		var msg struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(data, &msg)
		conflict := resp.StatusCode == http.StatusConflict && method == http.MethodPost
		if resp.StatusCode == http.StatusInternalServerError && (method == http.MethodPost || method == http.MethodPatch) {
			for _, m := range emailConstraints {
				conflict = conflict || strings.Contains(msg.Message, m)
			}
		}
		return fail(&Error{Action: action, Status: resp.StatusCode, Conflict: conflict, message: msg.Message})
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

// Restore — restore_subscriber (listmonk.py:797-874): создать подписчика сразу с желаемым статусом (POST
// принимает status; у blocklisted подписки — unsubscribed). Пока нет Н4, пропавших подписчиков
// восстанавливаем, как в проде. 409 — живая запись с этим email: её статус не меняется (в отличие от
// Python), State.Existing и фактический статус. required — LISTMONK_LIST_IDS (проверяются), extra —
// прочие сохранённые списки (по возможности). check — как у Upsert.
func (c *Client) Restore(ctx context.Context, email string, required, extra []int64, attribs map[string]any, desired string, check Check) (State, error) {
	if strings.TrimSpace(email) == "" {
		return State{}, diag.Safef("listmonk: cannot restore subscriber without email")
	}
	return c.upsert(ctx, email, required, extra, attribs, nil, normalizeStatus(desired), check)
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
