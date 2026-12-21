// Package oldb читает историю клиента из старой БД (только чтение, БД заморожена).
package oldb

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/pynum"
)

// Data — история для merge (OldUserData). nil — значения нет (SQL NULL или нечисловая строка).
// Суммы — точные десятичные строки: numeric переносится без float (В2, Н5).
type Data struct {
	// ID — неизменяемый ID записи старой БД (колонка idColumns, текстом): к нему привязан перенос, а не к
	// получателю. Ambiguous — по телефону больше одной записи с историей или у записи нет ID: переносить
	// нельзя, только ручной разбор. У такой Data прочие поля пусты.
	ID                                 string
	Ambiguous                          bool
	Bonus                              *float64 // рубли: int(value) // 100
	Summ, SummAll, SummLast, CheckSumm *json.Number
	Visits, VisitsAll                  *int64
}

// HasMergeData — хотя бы одно поле не nil и не 0 (old_db.py:30-43).
func (d *Data) HasMergeData() bool {
	if d.Bonus != nil && *d.Bonus != 0 {
		return true
	}
	for _, n := range []*json.Number{d.Summ, d.SummAll, d.SummLast, d.CheckSumm} {
		if n != nil {
			if r, ok := new(big.Rat).SetString(n.String()); ok && r.Sign() != 0 {
				return true
			}
		}
	}
	for _, i := range []*int64{d.Visits, d.VisitsAll} {
		if i != nil && *i != 0 {
			return true
		}
	}
	return false
}

// Алиасы колонок по приоритету (old_db.py:72-80). Решение владельца: check_sum — общая сумма покупок,
// идёт в summ и summ_all (в Python — в check_summ, который не переносится); check_count — визиты,
// так же в visits и visits_all; average_check (summ_last) не переносится.
var aliases = map[string][]string{
	"bonus": {"bonus", "balance"}, "summ": {"summ", "check_sum"}, "summ_all": {"summ_all", "check_sum"},
	"summ_last": {"summ_last", "average_check"}, "check_summ": {"check_summ"},
	"visits": {"check_count", "visits"}, "visits_all": {"visits_all", "check_count"},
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
	last10 := PhoneLast10(phone)
	if last10 == "" {
		return nil, nil // без 10 цифр телефона истории нет — в старую БД не ходим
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
	idCol := r.idColumn(cols)
	idExpr := "NULL::text"
	if idCol != "" {
		idExpr = idCol + "::text"
	}
	// Имена колонок — только из белого списка aliases и idColumns. Совпадений по телефону может быть несколько:
	// берётся maxMatches+1 в стабильном порядке; больше maxMatches — однозначности не проверить, только разбор.
	q := "SELECT " + strings.Join(selected, ", ") + ", " + idExpr + " AS " + idAlias + " FROM users WHERE " + phoneExpr +
		" = $1 ORDER BY " + idExpr + " LIMIT " + strconv.Itoa(maxMatches+1)
	rows, err := r.pool.Query(ctx, q, last10)
	if err != nil {
		return nil, fmt.Errorf("old db query: %w", err)
	}
	found, err := pgx.CollectRows(rows, pgx.RowToMap)
	if err != nil {
		return nil, fmt.Errorf("old db query: %w", err)
	}
	if len(found) > maxMatches {
		return &Data{Ambiguous: true}, nil
	}
	var withData []*Data
	for _, row := range found {
		d, err := parse(row)
		if err != nil {
			return nil, err
		}
		if d.HasMergeData() { // запись без истории переносить нечего — она не делает выбор неоднозначным
			withData = append(withData, d)
		}
	}
	switch {
	case len(withData) == 0 && len(found) > 0:
		return &Data{}, nil // история пустая: HasMergeData false, переноса не будет
	case len(withData) == 0:
		return nil, nil
	case len(withData) > 1 || withData[0].ID == "": // без ID запись не привязать — разбор, а не тихий пропуск
		return &Data{Ambiguous: true}, nil
	}
	return withData[0], nil
}

// IDs — ID записей старой БД по последним 10 цифрам телефонов: last10 → ID. Для закрепления записей,
// перенесённых до привязки к ID. Без колонки ID — пусто.
func (r *Repo) IDs(ctx context.Context, phones []string) (map[string][]string, error) {
	out := map[string][]string{}
	if r.url == "" || len(phones) == 0 {
		return out, nil
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cols, err := r.columns(ctx)
	if err != nil {
		return nil, err
	}
	idCol := r.idColumn(cols)
	if idCol == "" || !cols["phone"] {
		return out, nil
	}
	rows, err := r.pool.Query(ctx, "SELECT "+phoneExpr+", "+idCol+"::text FROM users WHERE "+idCol+" IS NOT NULL AND "+
		phoneExpr+" = ANY($1)", phones)
	if err != nil {
		return nil, fmt.Errorf("old db ids: %w", err)
	}
	var last10, id string
	if _, err := pgx.ForEachRow(rows, []any{&last10, &id}, func() error {
		if len(id) > maxIDLen { // Get считает такую запись неоднозначной: переноса по ней не будет
			return nil
		}
		out[last10] = append(out[last10], id)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("old db ids: %w", err)
	}
	return out, nil
}

func (r *Repo) idColumn(cols map[string]bool) string {
	for _, c := range idColumns {
		if cols[c] {
			return c
		}
	}
	return ""
}

const phoneExpr = "RIGHT(regexp_replace(COALESCE(phone, ''), '[^0-9]', '', 'g'), 10)"

// idColumns — колонки неизменяемого ID записи старой БД по приоритету; idAlias — его имя в выборке.
var idColumns = []string{"user_id", "id"}

const (
	idAlias    = "old_record_id__"
	maxMatches = 10
	maxIDLen   = 64 // длиннее не помещается в ключ журнала (varchar(128)) — такая запись считается без ID
)

// parse разбирает строку старой БД в Data.
func parse(row map[string]any) (*Data, error) {
	pick := func(field string) any {
		for _, a := range aliases[field] {
			if v := row[a]; v != nil {
				return v
			}
		}
		return nil
	}
	d := &Data{}
	if id, ok := row[idAlias].(string); ok && len(id) <= maxIDLen {
		d.ID = id
	}
	for _, f := range []struct {
		dst   **json.Number
		field string
	}{{&d.Summ, "summ"}, {&d.SummAll, "summ_all"}, {&d.SummLast, "summ_last"}, {&d.CheckSumm, "check_summ"}} {
		v, err := toRat(pick(f.field))
		if err != nil {
			return nil, diag.Safef("old db %s: %w", f.field, err)
		}
		if v != nil {
			n := json.Number(v.decimal)
			*f.dst = &n
		}
	}
	for _, f := range []struct {
		dst   **int64
		field string
	}{{&d.Visits, "visits"}, {&d.VisitsAll, "visits_all"}} {
		raw := pick(f.field)
		if str, ok := raw.(string); ok { // int(str) в Python: «4.0» и «4.5» — None
			if n, ok := pynum.Int(str); ok {
				*f.dst = &n
			}
			continue
		}
		v, err := toRat(raw)
		if err != nil {
			return nil, diag.Safef("old db %s: %w", f.field, err)
		}
		if v != nil { // числовой тип: усечение к нулю, как int()
			q := new(big.Int).Quo(v.rat.Num(), v.rat.Denom())
			if !q.IsInt64() {
				return nil, diag.Safef("old db %s: out of range", f.field)
			}
			n := q.Int64()
			*f.dst = &n
		}
	}
	bv, err := toRat(pick("bonus"))
	if err != nil {
		return nil, diag.Safef("old db bonus: %w", err)
	}
	if bv != nil { // float("150.5") в Python работает, затем int()
		// Копейки → рубли: int(value) // 100. Div — евклидово: при делителе 100 это floor, как // в Python.
		n := new(big.Int).Quo(bv.rat.Num(), bv.rat.Denom())
		q := new(big.Int).Div(n, big.NewInt(100))
		if q.CmpAbs(big.NewInt(1<<53)) > 0 { // дальше float64 неточен, а Inf сорвал бы JSON
			return nil, diag.Safef("old db bonus: out of range")
		}
		f := float64(q.Int64())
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
	if !r.cols[idColumns[0]] && !r.cols[idColumns[1]] {
		slog.Error("old_db_no_id_column", "want", idColumns) // переносы уходят на разбор: не к чему привязать
	}
	return r.cols, nil
}

// PhoneLast10 — последние 10 цифр телефона; "" — цифр меньше 10.
func PhoneLast10(phone *string) string {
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

type ratValue struct {
	rat     *big.Rat
	decimal string // точная каноничная десятичная запись для payload (JSON number)
}

// toRat переводит значение колонки в точное число. nil — SQL NULL или строка не-число
// (как None в Python); неизвестный тип и NaN/Infinity — ошибка, а не тихий nil.
func toRat(v any) (*ratValue, error) {
	var s string
	switch x := v.(type) {
	case nil:
		return nil, nil
	case int16:
		s = strconv.FormatInt(int64(x), 10)
	case int32:
		s = strconv.FormatInt(int64(x), 10)
	case int64:
		s = strconv.FormatInt(x, 10)
	case float32:
		s = strconv.FormatFloat(float64(x), 'f', -1, 32)
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, fmt.Errorf("non-finite value")
		}
		s = strconv.FormatFloat(x, 'f', -1, 64)
	case pgtype.Numeric:
		if !x.Valid {
			return nil, nil
		}
		if x.NaN || x.InfinityModifier != pgtype.Finite {
			return nil, fmt.Errorf("non-finite numeric")
		}
		dv, err := x.Value()
		if err != nil {
			return nil, err
		}
		s = dv.(string)
	case string: // float(str) в Python; не число — None. В payload — каноничная запись («+012.50» → 12.5).
		r, ok, err := pynum.Decimal(x)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}
		return &ratValue{rat: r, decimal: pynum.Canonical(r)}, nil
	default:
		return nil, fmt.Errorf("unsupported column type %T", v)
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil, fmt.Errorf("unparsable number")
	}
	return &ratValue{rat: r, decimal: s}, nil
}
