package oldb

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// oldDB создаёт пустую БД с таблицей users заданной схемы и возвращает Repo на неё.
func oldDB(t *testing.T, ddl string, rows ...string) *Repo {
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
	name := fmt.Sprintf("old_%d", time.Now().UnixNano())
	if _, err := ap.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(admin)
	u.Path = "/" + name
	p, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range append([]string{"CREATE TABLE users (" + ddl + ", id serial)"}, rows...) {
		if _, err := p.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	p.Close()
	r := New(u.String())
	t.Cleanup(func() {
		r.Close()
		_, _ = ap.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
	})
	return r
}

func ptr(s string) *string { return &s }

func TestNumericExact(t *testing.T) {
	r := oldDB(t, "phone text, summ numeric, summ_all numeric, summ_last numeric, check_summ numeric, bonus numeric, check_count numeric, visits_all integer",
		`INSERT INTO users VALUES ('+7 (900) 111-22-33', 13.40, 100000000000000000000.01, NULL, 0.1, -15099.9, 4.7, 12)`)
	d, err := r.Get(context.Background(), ptr("89001112233"))
	if err != nil {
		t.Fatal(err)
	}
	if d.Summ.String() != "13.40" || d.SummAll.String() != "100000000000000000000.01" || d.CheckSumm.String() != "0.1" {
		t.Fatalf("sums not exact: %v %v %v", d.Summ, d.SummAll, d.CheckSumm)
	}
	if d.SummLast != nil {
		t.Fatalf("NULL must be nil, got %v", d.SummLast)
	}
	// int(-15099.9) = -15099; -15099 // 100 = -151 (floor, как в Python).
	if *d.Bonus != -151 || *d.Visits != 4 || *d.VisitsAll != 12 {
		t.Fatalf("bonus/visits: %v %v %v", *d.Bonus, *d.Visits, *d.VisitsAll)
	}
}

func TestUnsupportedTypeIsError(t *testing.T) {
	for _, c := range []struct{ ddl, val string }{
		{"summ date", "'2024-01-01'"},
		{"summ numeric", "'NaN'"},
		{"summ double precision", "'Infinity'"},
		{"bonus numeric", "1e30"}, // рубли за пределами точного float64
		{"summ text", "'1e200'"},  // число, но вне поддерживаемого диапазона — ошибка, а не «нет значения»
	} {
		r := oldDB(t, "phone text, "+c.ddl, "INSERT INTO users VALUES ('9001112233', "+c.val+")")
		if _, err := r.Get(context.Background(), ptr("9001112233")); err == nil || !strings.Contains(err.Error(), strings.Fields(c.ddl)[0]) {
			t.Fatalf("%s: want error naming the column, got %v", c.ddl, err)
		}
	}
}

func TestStringNumbersLikePython(t *testing.T) {
	r := oldDB(t, "phone text, summ text, summ_all text, check_summ text, bonus text, visits text, visits_all text",
		`INSERT INTO users VALUES ('9001112233', '1/3', ' +0012.50 ', '1_000', '150.5', ' 7 ', '4.0')`)
	d, err := r.Get(context.Background(), ptr("9001112233"))
	if err != nil {
		t.Fatal(err)
	}
	// float('1/3') в Python — None; int(float('150.5')) // 100 = 1; int(' 7 ') = 7; int('4.0') — None.
	if d.Summ != nil || d.Bonus == nil || *d.Bonus != 1 || d.Visits == nil || *d.Visits != 7 || d.VisitsAll != nil {
		t.Fatalf("got summ=%v bonus=%v visits=%v visits_all=%v", d.Summ, d.Bonus, d.Visits, d.VisitsAll)
	}
	// Текст — в каноничное JSON-число.
	if d.SummAll.String() != "12.5" || d.CheckSumm.String() != "1000" {
		t.Fatalf("canonical: %v %v", d.SummAll, d.CheckSumm)
	}
}

func TestShortPhoneSkipsDB(t *testing.T) {
	r := New("postgres://nobody@127.0.0.1:1/none") // недоступна: обращение дало бы ошибку
	if d, err := r.Get(context.Background(), ptr("12-34")); d != nil || err != nil {
		t.Fatalf("got %v %v", d, err)
	}
}

// Схема старой БД, присланная владельцем: summ, summ_all, visits_all, bonus и visits нет;
// бонус — balance, средний чек — average_check, сумма покупок — check_sum (в summ и summ_all),
// визиты — check_count (все integer).
const ownerSchema = `user_id bigint, phone varchar, email varchar, card_number varchar, first_name varchar, last_name varchar,
	birth_date varchar, gender varchar, average_check integer, balance integer, check_count integer, check_sum integer,
	base_coefficient numeric, coefficient numeric, withdraw_percent integer, resto_id integer,
	last_visit_date timestamp, register_date timestamp, osmi_setup boolean, osmi_id varchar`

func TestOwnerSchema(t *testing.T) {
	r := oldDB(t, ownerSchema,
		`INSERT INTO users (user_id, phone, average_check, balance, check_count, check_sum, base_coefficient, coefficient,
			last_visit_date, osmi_setup) VALUES (1, '+7 (900) 111-22-33', 450, 15099, 7, 3150, 1.5, 0.25, now(), true),
			(2, '89004445566', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`)
	d, err := r.Get(context.Background(), ptr("79001112233"))
	if err != nil {
		t.Fatal(err)
	}
	if d.CheckSumm != nil || d.VisitsAll == nil || *d.VisitsAll != 7 {
		t.Fatalf("check_summ must be absent, visits_all from check_count: %v %v", d.CheckSumm, d.VisitsAll)
	}
	if *d.Bonus != 150 || d.SummLast.String() != "450" || d.Summ.String() != "3150" || d.SummAll.String() != "3150" ||
		*d.Visits != 7 || !d.HasMergeData() {
		t.Fatalf("got bonus=%v summ_last=%v summ=%v summ_all=%v visits=%v", *d.Bonus, d.SummLast, d.Summ, d.SummAll, *d.Visits)
	}
	d, err = r.Get(context.Background(), ptr("89004445566"))
	if err != nil || d == nil || d.HasMergeData() {
		t.Fatalf("all-NULL row: %+v %v", d, err)
	}
}

// Ключ переноса — уникальная колонка ID: повторяющийся user_id не годится, берётся id; повторяется и он —
// ID нет, перенос только через разбор.
func TestIDColumnMustBeUnique(t *testing.T) {
	r := oldDB(t, "user_id bigint, phone text, balance bigint",
		"INSERT INTO users (user_id, phone, balance) VALUES (5, '89001110001', 10000), (5, '89001110002', 20000)")
	d, err := r.Get(context.Background(), ptr("89001110002"))
	if err != nil || d == nil || d.ID != "2" {
		t.Fatalf("Get = %+v, %v", d, err)
	}
	r = oldDB(t, "user_id bigint, phone text, balance bigint",
		"INSERT INTO users (user_id, phone, balance) VALUES (5, '89001110001', 10000), (5, '89001110002', 20000)",
		"UPDATE users SET id = 1")
	if d, err := r.Get(context.Background(), ptr("89001110002")); err != nil || d == nil || !d.Ambiguous {
		t.Fatalf("no unique id: Get = %+v, %v", d, err)
	}
	if ok, err := r.Ready(context.Background()); err != nil || ok {
		t.Fatalf("Ready = %v, %v", ok, err)
	}
}

// Колонка ID закреплена отметкой: экспорт заменили и user_id стал повторяться — на id не переходим
// (ключи *:old:<ID> поменяли бы смысл), ID нет — разбор.
func TestPinnedIDColumn(t *testing.T) {
	r := oldDB(t, "user_id bigint, phone text, balance bigint",
		"INSERT INTO users (user_id, phone, balance) VALUES (5, '89001110001', 10000), (5, '89001110002', 20000)")
	r.Pin("user_id")
	if d, err := r.Get(context.Background(), ptr("89001110002")); err != nil || d == nil || !d.Ambiguous || r.IDColumn() != "" {
		t.Fatalf("Get = %+v, %v, column %q", d, err, r.IDColumn())
	}
}
