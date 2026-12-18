//go:build ignore

// Заглушки Teyca и Listmonk для разового прогона (спека, раздел 5). Только стандартная библиотека:
//
//	go build -o stub docs/specs/replay/stub.go
//	./stub -teyca :18081 -listmonk :18082 -journal go.jsonl -seed seed.csv -cards cards.csv -drop 5,17 -consent-amount 100.0
//
// Каждый запрос пишется строкой JSON в журнал; POST бонуса — строкой на каждое начисление в теле (у Python
// согласие и merge бывают в одном POST). Карты Teyca хранят summ, summ_all, visits, visits_all: PUT их
// меняет, GET отдаёт записанное (-cards — CSV «user_id,summ,summ_all,visits,visits_all» из users копии),
// GET /stub/cards — итоговые значения всех карт. На user_id из -drop заглушка принимает POST бонуса
// целиком и обрывает соединение без ответа — точка обрыва. На user_id из -hang POST бонуса принимается
// и ответ не приходит, пока клиент не отключится: так процесс убивают посреди запроса (падение в sending);
// POST /stub/hang?ids=5,17 меняет этот набор на ходу (пустой ids — снять). Listmonk держит подписчиков в памяти;
// -seed — CSV «subscriber_id,email,status,list_ids» из listmonk_users копии (см. README.md).
package main

import (
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type entry struct {
	At     time.Time `json:"at"`
	Svc    string    `json:"svc"`
	Method string    `json:"method"`
	Path   string    `json:"path"`
	UserID int64     `json:"user_id,omitempty"`
	Kind   string    `json:"kind,omitempty"` // consent | merge | update_pass | get_pass
	Body   string    `json:"body,omitempty"`
	Value  string    `json:"value,omitempty"` // сумма одного начисления
	Drop   bool      `json:"drop,omitempty"`
	Hang   bool      `json:"hang,omitempty"`
}

type list struct {
	ID                 int64  `json:"id"`
	SubscriptionStatus string `json:"subscription_status"`
	Status             string `json:"status"`
}

type sub struct {
	ID        int64          `json:"id"`
	UUID      string         `json:"uuid"`
	Email     string         `json:"email"`
	Name      string         `json:"name"`
	Status    string         `json:"status"`
	Attribs   map[string]any `json:"attribs"`
	Lists     []list         `json:"lists"`
	CreatedAt time.Time      `json:"created_at"`
	UpdatedAt time.Time      `json:"updated_at"`
}

var (
	mu        sync.Mutex
	journal   *json.Encoder
	subs      = map[int64]*sub{}
	nextID    int64
	drop      = map[int64]bool{}
	hang      = map[int64]bool{}
	consent   string
	cards     = map[int64]map[string]json.Number{}
	cardKeys  = []string{"summ", "summ_all", "visits", "visits_all"}
	passPath  = regexp.MustCompile(`^/v1/[^/]+/passes/(userid/)?(\d+)(/bonuses)?$`)
	subPath   = regexp.MustCompile(`^/api/subscribers/(\d+)$`)
	tokenPath = regexp.MustCompile(`^/v1/[^/]+/`) // токен в журнал не пишется
)

func main() {
	teycaAddr := flag.String("teyca", ":18081", "")
	lmAddr := flag.String("listmonk", ":18082", "")
	journalPath := flag.String("journal", "journal.jsonl", "")
	seed := flag.String("seed", "", "")
	cardsCSV := flag.String("cards", "", "")
	dropIDs := flag.String("drop", "", "")
	hangIDs := flag.String("hang", "", "")
	flag.StringVar(&consent, "consent-amount", "100.0", "")
	flag.Parse()
	f, err := os.OpenFile(*journalPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		log.Fatal(err)
	}
	journal = json.NewEncoder(f)
	for flagIDs, set := range map[string]map[int64]bool{*dropIDs: drop, *hangIDs: hang} {
		for _, s := range strings.Split(flagIDs, ",") {
			if id, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
				set[id] = true
			}
		}
	}
	if *seed != "" {
		loadSeed(*seed)
	}
	if *cardsCSV != "" {
		loadCards(*cardsCSV)
	}
	go func() { log.Fatal(http.ListenAndServe(*lmAddr, http.HandlerFunc(listmonk))) }()
	log.Fatal(http.ListenAndServe(*teycaAddr, http.HandlerFunc(teyca)))
}

func loadSeed(path string) {
	f, err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		log.Fatal(err)
	}
	for _, r := range rows {
		id, err := strconv.ParseInt(r[0], 10, 64)
		if err != nil {
			continue
		}
		status := "enabled"
		if r[2] == "blocked" || r[2] == "blocklisted" {
			status = "blocklisted"
		}
		s := &sub{ID: id, UUID: fmt.Sprintf("seed-%d", id), Email: r[1], Status: status, Attribs: map[string]any{},
			CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
		for _, l := range strings.Split(r[3], ",") {
			if lid, err := strconv.ParseInt(strings.TrimSpace(l), 10, 64); err == nil {
				s.Lists = append(s.Lists, list{ID: lid, SubscriptionStatus: "confirmed", Status: "active"})
			}
		}
		subs[id] = s
		nextID = max(nextID, id)
	}
}

func loadCards(path string) {
	f, err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		log.Fatal(err)
	}
	for _, r := range rows {
		id, err := strconv.ParseInt(r[0], 10, 64)
		if err != nil || len(r) < 5 {
			continue
		}
		c := card(id)
		for i, k := range cardKeys {
			if v := strings.TrimSpace(r[i+1]); v != "" {
				c[k] = json.Number(v)
			}
		}
	}
}

// card — карта пользователя; новых нулями.
func card(id int64) map[string]json.Number {
	if cards[id] == nil {
		cards[id] = map[string]json.Number{"summ": "0", "summ_all": "0", "visits": "0", "visits_all": "0"}
	}
	return cards[id]
}

func write(e entry) {
	e.At = time.Now().UTC()
	_ = journal.Encode(e)
}

func teyca(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	mu.Lock()
	defer mu.Unlock()
	e := entry{Svc: "teyca", Method: r.Method, Path: tokenPath.ReplaceAllString(r.URL.Path, "/v1/{token}/"), Body: string(body)}
	if r.URL.Path == "/stub/cards" {
		_ = json.NewEncoder(w).Encode(cards)
		return
	}
	if r.URL.Path == "/loki/api/v1/push" { // LOKI_URL Python-прогона: логи принимаются и выбрасываются
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.URL.Path == "/stub/hang" { // заменить набор -hang без перезапуска (карты и подписчики в памяти)
		hang = map[int64]bool{}
		for _, s := range strings.Split(r.URL.Query().Get("ids"), ",") {
			if id, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
				hang[id] = true
			}
		}
		return
	}
	m := passPath.FindStringSubmatch(r.URL.Path)
	if m == nil {
		write(e)
		http.NotFound(w, r)
		return
	}
	e.UserID, _ = strconv.ParseInt(m[2], 10, 64)
	switch {
	case r.Method == http.MethodGet && m[1] != "":
		e.Kind = "get_pass"
		write(e)
		out := map[string]any{"user_id": e.UserID}
		for k, v := range card(e.UserID) {
			out[k] = v
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"pass": out})
	case r.Method == http.MethodPost && m[3] != "":
		var in struct {
			Bonus []struct {
				Value json.Number `json:"value"`
			} `json:"bonus"`
		}
		_ = json.Unmarshal(body, &in)
		e.Drop, e.Hang = drop[e.UserID], hang[e.UserID]
		for _, b := range in.Bonus { // строка на каждое начисление
			e.Kind, e.Value = "merge", b.Value.String()
			if sameAmount(e.Value, consent) {
				e.Kind = "consent"
			}
			write(e)
		}
		if len(in.Bonus) == 0 {
			write(e)
		}
		if e.Hang {
			mu.Unlock() // остальные запросы идут, пока этот висит
			<-r.Context().Done()
			mu.Lock()
			return
		}
		if e.Drop {
			if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = c.Close()
			}
			return
		}
		_, _ = io.WriteString(w, `{}`)
	case r.Method == http.MethodPut && m[1] == "":
		e.Kind = "update_pass"
		write(e)
		var in map[string]json.RawMessage // в теле бывают и строки (key1, key2)
		_ = json.Unmarshal(body, &in)
		c := card(e.UserID)
		for _, k := range cardKeys {
			var v json.Number
			if raw, ok := in[k]; ok && json.Unmarshal(raw, &v) == nil {
				c[k] = v
			}
		}
		_, _ = io.WriteString(w, `{}`)
	default:
		write(e)
		http.NotFound(w, r)
	}
}

func sameAmount(a, b string) bool {
	x, err1 := strconv.ParseFloat(a, 64)
	y, err2 := strconv.ParseFloat(b, 64)
	return err1 == nil && err2 == nil && x == y
}

func listmonk(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	mu.Lock()
	defer mu.Unlock()
	write(entry{Svc: "listmonk", Method: r.Method, Path: r.URL.Path + "?" + r.URL.RawQuery, Body: string(body)})
	data := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
	var in struct {
		Email   string         `json:"email"`
		Name    string         `json:"name"`
		Status  string         `json:"status"`
		Lists   []int64        `json:"lists"`
		Attribs map[string]any `json:"attribs"`
	}
	_ = json.Unmarshal(body, &in)
	set := func(s *sub) {
		s.Email, s.Name, s.Attribs, s.Lists, s.UpdatedAt = in.Email, in.Name, in.Attribs, nil, time.Now().UTC()
		if in.Status != "" {
			s.Status = in.Status
		}
		for _, l := range in.Lists {
			s.Lists = append(s.Lists, list{ID: l, SubscriptionStatus: "confirmed", Status: "active"})
		}
	}
	m := subPath.FindStringSubmatch(r.URL.Path)
	switch {
	case r.URL.Path == "/api/health":
		data(true)
	case r.Method == http.MethodGet && r.URL.Path == "/api/subscribers":
		q := r.URL.Query()
		var res []*sub
		for _, s := range subs {
			if match(q.Get("query"), q.Get("list_id"), s) {
				res = append(res, s)
			}
		}
		sort.Slice(res, func(i, j int) bool { return res[i].UpdatedAt.After(res[j].UpdatedAt) })
		page, _ := strconv.Atoi(q.Get("page"))
		per, _ := strconv.Atoi(q.Get("per_page"))
		page, per = max(page, 1), max(per, 1)
		from, to := min((page-1)*per, len(res)), min(page*per, len(res))
		data(map[string]any{"total": len(res), "per_page": per, "page": page, "results": res[from:to]})
	case r.Method == http.MethodPost && r.URL.Path == "/api/subscribers":
		for _, s := range subs {
			if strings.EqualFold(s.Email, in.Email) {
				http.Error(w, `{"message":"E-mail already exists."}`, http.StatusConflict)
				return
			}
		}
		nextID++
		s := &sub{ID: nextID, UUID: fmt.Sprintf("new-%d", nextID), Status: "enabled", CreatedAt: time.Now().UTC()}
		set(s)
		subs[s.ID] = s
		data(s)
	case m != nil:
		id, _ := strconv.ParseInt(m[1], 10, 64)
		s := subs[id]
		switch {
		case s == nil:
			http.Error(w, `{"message":"Subscriber not found."}`, http.StatusNotFound)
		case r.Method == http.MethodGet:
			data(s)
		case r.Method == http.MethodPut:
			set(s)
			data(s)
		case r.Method == http.MethodDelete:
			delete(subs, id)
			data(true)
		}
	default:
		http.NotFound(w, r)
	}
}

// match — query Go-клиента и SDK: subscribers.id=N, subscribers.id IN (...), subscribers.email='x'.
func match(query, listID string, s *sub) bool {
	if listID != "" {
		in := false
		for _, l := range s.Lists {
			in = in || strconv.FormatInt(l.ID, 10) == listID
		}
		if !in {
			return false
		}
	}
	query = strings.TrimSpace(query)
	switch {
	case query == "":
		return true
	case strings.HasPrefix(query, "subscribers.id IN ("):
		for _, p := range strings.Split(strings.TrimSuffix(strings.TrimPrefix(query, "subscribers.id IN ("), ")"), ",") {
			if strings.TrimSpace(p) == strconv.FormatInt(s.ID, 10) {
				return true
			}
		}
		return false
	case strings.HasPrefix(query, "subscribers.id="):
		return query == fmt.Sprintf("subscribers.id=%d", s.ID)
	case strings.HasPrefix(query, "subscribers.email="):
		v := strings.Trim(strings.TrimPrefix(query, "subscribers.email="), "'")
		return strings.EqualFold(strings.ReplaceAll(v, "''", "'"), s.Email)
	}
	return false
}
