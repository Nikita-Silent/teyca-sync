// Package pynum — разбор чисел по правилам Python-прода, но точно и с ограниченной стоимостью:
// синтаксис проверяется регулярным выражением до построения больших чисел.
package pynum

import (
	"errors"
	"math/big"
	"regexp"
	"strconv"
	"strings"
)

var (
	pyIntRE     = regexp.MustCompile(`^[+-]?\d+(?:_\d+)*$`)
	pydIntRE    = regexp.MustCompile(`^[+-]?\d+(?:_\d+)*(?:\.0+)?$`)
	jsonNumRE   = regexp.MustCompile(`^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$`)
	pyDecimalRE = regexp.MustCompile(`^[+-]?(?:\d+(?:_\d+)*(?:\.(?:\d+(?:_\d+)*)?)?|\.\d+(?:_\d+)*)(?:[eE]([+-]?\d+))?$`)
)

const (
	maxLen = 64
	// maxExp — допустимая величина десятичной экспоненты: дальше точная запись слишком длинна
	// (и у float в Python это уже inf или потеря значения).
	maxExp = 100
)

// ErrRange — синтаксически верное число вне поддерживаемого диапазона (не путать с «не число»).
var ErrRange = errors.New("number out of supported range")

// Int — int(str) в Python: пробелы по краям, знак, цифры с одиночными «_». «1.0» — нет. Только int64.
func Int(s string) (int64, bool) {
	s = strings.TrimSpace(s)
	if len(s) > maxLen || !pyIntRE.MatchString(s) {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.ReplaceAll(s, "_", ""), 10, 64)
	return n, err == nil
}

// PydanticInt — строка в поле int модели pydantic (нестрогий режим): как Int, плюс хвост «.0…».
// Сверено с pydantic проекта: "12.0 " → 12, "1.5", "1e3", ".0", "1." — ошибка.
func PydanticInt(s string) (int64, bool) {
	s = strings.TrimSpace(s)
	if len(s) > maxLen || !pydIntRE.MatchString(s) {
		return 0, false
	}
	if i := strings.IndexByte(s, '.'); i >= 0 {
		s = s[:i]
	}
	n, err := strconv.ParseInt(strings.ReplaceAll(s, "_", ""), 10, 64)
	return n, err == nil
}

// JSONInt — JSON-число, которое точно равно целому int64 (123.0, 1e3, 0e99999 → 0).
// Python идёт через float и округляет больше 2^53; здесь точно, без больших чисел.
func JSONInt(s string) (int64, bool) {
	if len(s) > maxLen {
		return 0, false
	}
	m := jsonNumRE.FindStringSubmatch(s)
	if m == nil {
		return 0, false
	}
	digits := strings.TrimLeft(m[2]+m[3], "0")
	if digits == "" {
		return 0, true
	}
	exp := -len(m[3])
	if m[4] != "" {
		e, err := strconv.Atoi(m[4])
		if err != nil || e > maxExp || e < -maxExp { // ненулевая мантисса с такой экспонентой не целое int64
			return 0, false
		}
		exp += e
	}
	if exp < 0 { // отбрасываемые знаки должны быть нулями
		if -exp > len(digits) || strings.Trim(digits[len(digits)+exp:], "0") != "" {
			return 0, false
		}
		digits, exp = digits[:len(digits)+exp], 0
	}
	if len(digits)+exp > 19 {
		return 0, false
	}
	n, err := strconv.ParseInt(m[1]+digits+strings.Repeat("0", exp), 10, 64)
	return n, err == nil
}

// Decimal — float(str) в Python, но точно: десятичная запись, «_», экспонента (в том числе «1e-002»).
// ok=false — не число (inf/nan, hex, «a/b», мусор): у Python это тоже не значение.
// ErrRange — число, но экспонента больше maxExp по величине.
func Decimal(s string) (r *big.Rat, ok bool, err error) {
	s = strings.TrimSpace(s)
	if len(s) > maxLen {
		return nil, false, nil
	}
	m := pyDecimalRE.FindStringSubmatch(s)
	if m == nil {
		return nil, false, nil
	}
	if m[1] != "" {
		if e, err := strconv.Atoi(m[1]); err != nil || e > maxExp || e < -maxExp {
			return nil, false, ErrRange
		}
	}
	r, ok = new(big.Rat).SetString(strings.ReplaceAll(s, "_", ""))
	return r, ok, nil
}

// Canonical — точная каноничная десятичная запись (годится как JSON number): «+0012.50» → «12.5».
func Canonical(r *big.Rat) string {
	ten := big.NewInt(10)
	den := new(big.Int).Set(r.Denom())
	scale := 0
	for den.Cmp(big.NewInt(1)) != 0 { // у десятичных дробей знаменатель — 2^a·5^b
		q, m := new(big.Int).QuoRem(den, ten, new(big.Int))
		switch {
		case m.Sign() == 0:
			den = q
		case new(big.Int).Rem(den, big.NewInt(2)).Sign() == 0:
			den.Quo(den, big.NewInt(2))
		case new(big.Int).Rem(den, big.NewInt(5)).Sign() == 0:
			den.Quo(den, big.NewInt(5))
		default:
			return r.FloatString(30) // не десятичная дробь: из Decimal/numeric не возникает
		}
		scale++
	}
	s := r.FloatString(scale)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	}
	return s
}
