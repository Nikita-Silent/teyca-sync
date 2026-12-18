package pynum

import (
	"errors"
	"math/big"
	"strings"
	"testing"
)

// Эталон — pydantic и Python из .venv проекта (8d17e03).
func TestPydanticInt(t *testing.T) {
	ok := map[string]int64{"12": 12, " 12 ": 12, "+12": 12, "-12": -12, "1.0": 1, "1.00": 1, "1_000": 1000,
		"12.0 ": 12, "00012": 12, "  +1_2.0 ": 12, "9223372036854775807": 9223372036854775807}
	for s, want := range ok {
		if got, ok := PydanticInt(s); !ok || got != want {
			t.Errorf("%q → %d, %v", s, got, ok)
		}
	}
	// "9223372036854775808" Python принял бы, но в bigint колонки он не влезет.
	for _, s := range []string{"1.5", "1e3", "0x10", "1/1", "١٢", ".0", "1.", "", "1__0", "_1", "9223372036854775808"} {
		if _, ok := PydanticInt(s); ok {
			t.Errorf("%q must be rejected", s)
		}
	}
}

func TestInt(t *testing.T) {
	if n, ok := Int(" +1_000 "); !ok || n != 1000 {
		t.Fatal(n, ok)
	}
	if _, ok := Int("4.0"); ok { // int("4.0") в Python — ValueError
		t.Fatal("4.0 accepted")
	}
}

func TestJSONInt(t *testing.T) {
	ok := map[string]int64{"12.0": 12, "1e3": 1000, "1E+3": 1000, "0e99999": 0, "-0.0": 0, "1.0e1": 10,
		"9223372036854775807": 9223372036854775807, "9007199254740993.0": 9007199254740993, "1500e-2": 15}
	for s, want := range ok {
		if got, ok := JSONInt(s); !ok || got != want {
			t.Errorf("%q → %d, %v", s, got, ok)
		}
	}
	for _, s := range []string{"1.5", "1e400", "1e99999", "9223372036854775808", "1e-1", "+1", "0x10", "1e19"} {
		if _, ok := JSONInt(s); ok {
			t.Errorf("%q must be rejected", s)
		}
	}
}

func TestDecimalCanonical(t *testing.T) {
	for in, want := range map[string]string{"+0012.50": "12.5", " -7 ": "-7", "1_000.25": "1000.25", ".5": "0.5",
		"1.": "1", "1e2": "100", "2.5e-3": "0.0025", "100000000000000000000.01": "100000000000000000000.01",
		"1e-002": "0.01", "5E+0002": "500", "1e-100": "0." + strings.Repeat("0", 99) + "1", "0e-0001": "0"} {
		r, ok, err := Decimal(in)
		if !ok || err != nil || Canonical(r) != want {
			t.Errorf("%q → %v %v %v, want %s", in, r, ok, err, want)
		}
	}
	for _, s := range []string{"inf", "nan", "0x1p3", "1/3", "abc", "", "1__0", strings.Repeat("1", 65)} {
		if _, ok, err := Decimal(s); ok || err != nil {
			t.Errorf("%q must be not-a-number", s)
		}
	}
	for _, s := range []string{"1e101", "1e-101", "1e99999999999999999999"} {
		if _, _, err := Decimal(s); !errors.Is(err, ErrRange) {
			t.Errorf("%q: want ErrRange, got %v", s, err)
		}
	}
	if got := Canonical(big.NewRat(1, 40)); got != "0.025" {
		t.Fatal(got)
	}
}
