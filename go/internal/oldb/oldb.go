// Package oldb читает историю клиента из старой БД (только чтение, БД заморожена).
package oldb

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Data — история для merge (OldUserData). nil — значения нет.
type Data struct {
	Bonus, Summ, SummAll, SummLast, CheckSumm *float64
	Visits, VisitsAll                         *int64
}

// HasMergeData — хотя бы одно поле не nil и не 0 (old_db.py:30-43).
func (d *Data) HasMergeData() bool {
	for _, f := range []*float64{d.Bonus, d.Summ, d.SummAll, d.SummLast, d.CheckSumm} {
		if f != nil && *f != 0 {
			return true
		}
	}
	for _, i := range []*int64{d.Visits, d.VisitsAll} {
		if i != nil && *i != 0 {
			return true
		}
	}
	return false
}

// Алиасы колонок по приоритету (old_db.py:72-80).
var aliases = map[string][]string{
	"bonus": {"bonus", "balance"}, "summ": {"summ"}, "summ_all": {"summ_all"},
	"summ_last": {"summ_last", "average_check"}, "check_summ": {"check_summ", "check_sum"},
	"visits": {"check_count", "visits"}, "visits_all": {"visits_all"},
}

const timeout = 15 * time.Second

// Repo — ленивое подключение к старой БД. Пустой URL — истории нет ни у кого.
type Repo struct {
	url  string
	mu   sync.Mutex
	pool *pgxpool.Pool
	cols map[string]bool
}

// New не подключается сразу, как и Python.
func New(url string) *Repo { return &Repo{url: strings.TrimSpace(url)} }

// Close закрывает пул, если он был открыт.
func (r *Repo) Close() {
	if r.pool != nil {
		r.pool.Close()
	}
}

// Get ищет историю по последним 10 цифрам телефона. Ошибка запроса — ошибка (повтор события).
func (r *Repo) Get(ctx context.Context, phone *string) (*Data, error) {
	if r.url == "" {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cols, err := r.columns(ctx)
	if err != nil {
		return nil, err
	}
	if !cols["phone"] {
		return nil, nil
	}
	var selected []string
	for _, list := range aliases {
		for _, a := range list {
			if cols[a] {
				selected = append(selected, a)
			}
		}
	}
	if len(selected) == 0 {
		return nil, nil
	}
	sort.Strings(selected)
	last10 := phoneLast10(phone)
	if last10 == "" {
		return nil, nil
	}
	// Имена колонок — только из белого списка aliases. LIMIT 1 без ORDER BY — как в проде (В6).
	q := "SELECT " + strings.Join(selected, ", ") +
		" FROM users WHERE RIGHT(regexp_replace(COALESCE(phone, ''), '[^0-9]', '', 'g'), 10) = $1 LIMIT 1"
	rows, err := r.pool.Query(ctx, q, last10)
	if err != nil {
		return nil, fmt.Errorf("old db query: %w", err)
	}
	row, err := pgx.CollectExactlyOneRow(rows, pgx.RowToMap)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("old db query: %w", err)
	}
	pick := func(field string) any {
		for _, a := range aliases[field] {
			if v := row[a]; v != nil {
				return v
			}
		}
		return nil
	}
	d := &Data{
		Summ: toFloat(pick("summ")), SummAll: toFloat(pick("summ_all")),
		SummLast: toFloat(pick("summ_last")), CheckSumm: toFloat(pick("check_summ")),
		Visits: toInt(pick("visits")), VisitsAll: toInt(pick("visits_all")),
	}
	if b := toFloat(pick("bonus")); b != nil {
		// Копейки → рубли: float(int(value) // 100), деление с округлением вниз.
		n := int64(*b)
		q := n / 100
		if n%100 != 0 && n < 0 {
			q--
		}
		f := float64(q)
		d.Bonus = &f
	}
	return d, nil
}

// columns читает колонки users один раз. Ошибка не кэшируется: в Python она кэшировалась
// пустым набором до перезапуска и молча отключала merge (здесь — повтор события).
func (r *Repo) columns(ctx context.Context) (map[string]bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cols != nil {
		return r.cols, nil
	}
	if r.pool == nil {
		pool, err := pgxpool.New(ctx, r.url)
		if err != nil {
			return nil, fmt.Errorf("old db connect: %w", err)
		}
		r.pool = pool
	}
	rows, err := r.pool.Query(ctx, `SELECT column_name FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'users'`)
	if err != nil {
		return nil, fmt.Errorf("old db columns: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("old db columns: %w", err)
	}
	r.cols = map[string]bool{}
	for _, n := range names {
		r.cols[n] = true
	}
	slog.Info("old_db_columns_loaded", "count", len(names))
	return r.cols, nil
}

func phoneLast10(phone *string) string {
	if phone == nil {
		return ""
	}
	var b strings.Builder
	for _, r := range *phone {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	d := b.String()
	if len(d) < 10 {
		return ""
	}
	return d[len(d)-10:]
}

// toFloat/toInt повторяют Python: int, float и строки; numeric (Decimal в asyncpg) — None.
func toFloat(v any) *float64 {
	var f float64
	switch x := v.(type) {
	case int16:
		f = float64(x)
	case int32:
		f = float64(x)
	case int64:
		f = float64(x)
	case float32:
		f = float64(x)
	case float64:
		f = x
	case string:
		p, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err != nil {
			return nil
		}
		f = p
	default:
		return nil
	}
	return &f
}

func toInt(v any) *int64 {
	var n int64
	switch x := v.(type) {
	case int16:
		n = int64(x)
	case int32:
		n = int64(x)
	case int64:
		n = x
	case float32:
		n = int64(x)
	case float64:
		n = int64(x)
	case string:
		p, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err != nil {
			return nil
		}
		n = p
	default:
		return nil
	}
	return &n
}
