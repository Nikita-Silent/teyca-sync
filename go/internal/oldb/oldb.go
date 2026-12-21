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
	phone                              string // последние 10 цифр телефона записи (для IDs)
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

const (
	timeout     = 15 * time.Second
	bulkTimeout = 5 * time.Minute // IDs при старте: все телефоны слитых карт одним запросом
)

// Repo — ленивое подключение к старой БД. Пустой URL — истории нет ни у кого.
type Repo struct {
	url  string
	mu   sync.Mutex
	pool *pgxpool.Pool
	cols map[string]bool
	// idCol — уникальная колонка ID (idColumns); "" — её нет: все переносы уходят на разбор.
	idCol string
	// pin — колонка ID, к которой уже привязаны ключи переноса (отметка закрепления); "" — ещё не выбрана.
	pin string
}

// Pin привязывает выбор колонки ID к уже записанной: другая колонка (экспорт заменили, user_id стал
// повторяться) дала бы ключам *:old:<ID> другой смысл — тогда ID нет и переносы идут на разбор.
// Вызывать до первого обращения.
func (r *Repo) Pin(col string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pin = col
}

// IDColumn — выбранная колонка ID (после Ready).
func (r *Repo) IDColumn() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.idCol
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
	last10 := PhoneLast10(phone)
	if last10 == "" {
		return nil, nil // без 10 цифр телефона истории нет — в старую БД не ходим
	}
	// Совпадений по телефону может быть несколько: берётся maxMatches+1 в стабильном порядке;
	// больше maxMatches — однозначности не проверить, только разбор.
	found, err := r.query(ctx, timeout, "= $1", last10, maxMatches+1)
	if err != nil || found == nil {
		return nil, err
	}
	if len(found) > maxMatches {
		return &Data{Ambiguous: true}, nil
	}
	var withData []*Data
	for _, d := range found {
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

// IDs — ID записей старой БД с историей по последним 10 цифрам телефонов: last10 → ID (по возрастанию).
// Для закрепления записей, перенесённых до привязки к ID; записи без истории не переносятся и не закрепляются.
func (r *Repo) IDs(ctx context.Context, phones []string) (map[string][]string, error) {
	out := map[string][]string{}
	if len(phones) == 0 {
		return out, nil
	}
	found, err := r.query(ctx, bulkTimeout, "= ANY($1)", phones, 0)
	for _, d := range found {
		if d.ID != "" && d.HasMergeData() {
			out[d.phone] = append(out[d.phone], d.ID)
		}
	}
	return out, err
}

// Ready — старая БД настроена и у неё есть уникальная колонка ID: переносы можно привязать к записям.
func (r *Repo) Ready(ctx context.Context) (bool, error) {
	if r.url == "" {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, bulkTimeout) // при старте: проверка уникальности ID — полный проход экспорта
	defer cancel()
	cols, err := r.columns(ctx)
	return err == nil && cols["phone"] && r.idCol != "", err
}

// query читает записи с телефоном phoneExpr <cond> (cond — константа вызывающего), limit 0 — без предела.
// nil без ошибки — старой БД нет или в ней нет нужных колонок.
func (r *Repo) query(ctx context.Context, limitTime time.Duration, cond string, arg any, limit int) ([]*Data, error) {
	if r.url == "" {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, limitTime)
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
	idExpr := "NULL::text"
	if r.idCol != "" {
		idExpr = r.idCol + "::text"
	}
	// Имена колонок — только из белого списка aliases и idColumns.
	q := "SELECT " + strings.Join(selected, ", ") + ", " + idExpr + " AS " + idAlias + ", " + phoneExpr + " AS " + phoneAlias +
		" FROM users WHERE " + phoneExpr + " " + cond + " ORDER BY " + idExpr
	if limit > 0 {
		q += " LIMIT " + strconv.Itoa(limit)
	}
	rows, err := r.pool.Query(ctx, q, arg)
	if err != nil {
		return nil, fmt.Errorf("old db query: %w", err)
	}
	found, err := pgx.CollectRows(rows, pgx.RowToMap)
	if err != nil {
		return nil, fmt.Errorf("old db query: %w", err)
	}
	out := make([]*Data, 0, len(found))
	for _, row := range found {
		d, err := parse(row)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

const phoneExpr = "RIGHT(regexp_replace(COALESCE(phone, ''), '[^0-9]', '', 'g'), 10)"

// idColumns — колонки неизменяемого ID записи старой БД по приоритету: берётся первая уникальная.
// idAlias и phoneAlias — имена ID и телефона в выборке.
var idColumns = []string{"user_id", "id"}

const (
	idAlias    = "old_record_id__"
	phoneAlias = "old_record_phone__"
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
	d.phone, _ = row[phoneAlias].(string)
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
	cols := map[string]bool{}
	for _, n := range names {
		cols[n] = true
	}
	// ID — ключ переноса: две записи с одним ID дали бы одной записи право блокировать другую.
	// Уникальность проверяется по данным (ограничения в экспорте может не быть), один раз.
	r.idCol = ""
	for _, c := range idColumns {
		if !cols[c] || r.pin != "" && c != r.pin {
			continue
		}
		var unique bool
		if err := r.pool.QueryRow(ctx, "SELECT count("+c+") = count(DISTINCT "+c+"::text) FROM users").Scan(&unique); err != nil {
			return nil, fmt.Errorf("old db id check: %w", err)
		}
		if unique {
			r.idCol = c
			break
		}
		slog.Error("old_db_id_column_not_unique", "column", c)
	}
	r.cols = cols
	slog.Info("old_db_columns_loaded", "count", len(names), "id_column", r.idCol)
	if r.idCol == "" && r.pin != "" {
		slog.Error("old_db_pinned_id_column_unusable", "column", r.pin) // экспорт сменился: переносы — на разбор
	} else if r.idCol == "" {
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
