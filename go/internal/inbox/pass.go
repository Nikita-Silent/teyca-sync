// Package inbox принимает события Teyca из webhook_inbox и применяет их к users и outbox.
package inbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/Nikita-Silent/teyca-sync/go/internal/diag"
	"github.com/Nikita-Silent/teyca-sync/go/internal/pynum"
)

// Разбор повторяет нестрогую Python-модель PassData (app/schemas/webhook.py, спека §1.1):
// эталон снят с pydantic на коммите 8d17e03, примеры — в pass_test.go.
var (
	strFields      = []string{"email", "phone", "first_name", "last_name", "pat_name", "fio", "birthday", "gender", "barcode", "discount", "loyalty_level", "date_last", "city", "referal", "template", "key1", "key2"}
	floatFields    = []string{"bonus", "check_summ"}           // float
	floatStrFields = []string{"summ", "summ_all", "summ_last"} // float | str
	intStrFields   = []string{"visits", "visits_all"}          // int | str
)

// ErrInvalid — событие не проходит схему; строка inbox сразу становится dead.
var ErrInvalid = errors.New("invalid webhook payload")

func invalid(field string) error { return diag.Safef("%w: pass.%s", ErrInvalid, field) }

// Envelope — то, что проверяется на входе: тип и pass.user_id.
type Envelope struct {
	Type   string
	UserID int64
	Pass   map[string]json.RawMessage
}

// ParseEnvelope проверяет только type и pass.user_id (alias pass_data), как WebhookEnvelope.
func ParseEnvelope(body map[string]json.RawMessage) (Envelope, error) {
	var typ string
	if err := json.Unmarshal(body["type"], &typ); err != nil || (typ != "CREATE" && typ != "UPDATE" && typ != "DELETE") {
		return Envelope{}, diag.Safef("%w: type", ErrInvalid)
	}
	rawPass, ok := body["pass"]
	if !ok {
		rawPass = body["pass_data"]
	}
	var pass map[string]json.RawMessage
	if err := json.Unmarshal(rawPass, &pass); err != nil || pass == nil {
		return Envelope{}, diag.Safef("%w: pass", ErrInvalid)
	}
	uid, ok := parseUserID(pass["user_id"])
	if !ok {
		return Envelope{}, invalid("user_id")
	}
	return Envelope{Type: typ, UserID: uid, Pass: pass}, nil
}

// parseUserID — pass.user_id как int в нестрогом pydantic.
func parseUserID(raw json.RawMessage) (int64, bool) {
	v, err := decodeScalar(raw)
	if err != nil {
		return 0, false
	}
	switch x := v.(type) {
	case bool: // pydantic int в нестрогом режиме: true → 1
		return boolInt(x), true
	case json.Number:
		return pynum.JSONInt(x.String()) // 12.0, 1e3; точно, без float (§1.1)
	case string:
		return pynum.PydanticInt(x) // "12", " 12 ", "+1_2.0"; "1.5", "1e3" — нет
	}
	return 0, false
}

// passPhone — pass.phone так, как его записал бы приём события; nil — нет или не строка.
func passPhone(raw json.RawMessage) *string {
	p, err := ParsePass(Envelope{Pass: map[string]json.RawMessage{"phone": raw}})
	if err != nil {
		return nil
	}
	return p.Str("phone")
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// decodeScalar возвращает nil, json.Number, string или bool; объекты и массивы — ошибка.
func decodeScalar(raw json.RawMessage) (any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	switch v.(type) {
	case nil, json.Number, string, bool:
		return v, nil
	}
	return nil, errors.New("not a scalar")
}

// pyNumberString — str() числа из json.loads: целое как есть, дробное как repr(float).
func pyNumberString(n json.Number) string {
	s := n.String()
	if !strings.ContainsAny(s, ".eE") {
		if i, ok := new(big.Int).SetString(s, 10); ok {
			return i.String()
		}
	}
	f, _ := strconv.ParseFloat(s, 64)
	return pyFloatRepr(f)
}

// pyFloatRepr — repr(float) в Python: экспонента вне [1e-4, 1e16), иначе дробная запись с «.0».
func pyFloatRepr(f float64) string {
	if a := math.Abs(f); a != 0 && (a < 1e-4 || a >= 1e16) {
		return strconv.FormatFloat(f, 'e', -1, 64)
	}
	s := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

// Pass — проверенный pass события. Значения полей модели — как в PassData после проверки:
// string, float64, int64 или nil.
type Pass struct {
	UserID  int64
	raw     map[string]json.RawMessage
	scalars map[string]any
	Tags    []int64
	HasTags bool // ключ tags есть в pass (даже со значением null)
}

// ParsePass проверяет поля модели так же, как PassData; ошибка — ErrInvalid.
func ParsePass(env Envelope) (Pass, error) {
	p := Pass{UserID: env.UserID, raw: env.Pass, scalars: map[string]any{}}
	for _, k := range strFields {
		v, err := decodeScalar(env.Pass[k])
		switch x := v.(type) {
		case bool:
			err = errors.New("bool")
		case json.Number:
			v = pyNumberString(x) // coerce_numbers_to_str
		}
		if err != nil {
			return Pass{}, invalid(k)
		}
		p.scalars[k] = v
	}
	for _, k := range floatFields {
		v, err := decodeScalar(env.Pass[k])
		if err != nil {
			return Pass{}, invalid(k)
		}
		if s, ok := v.(string); ok && strings.TrimSpace(s) == "" {
			v = nil // пустая строка → null (teyca-sync-iil.2)
		} else if v != nil {
			f, ok := toFloat(v)
			if !ok || math.IsInf(f, 0) || math.IsNaN(f) { // inf/nan Python принял бы, но JSON их не выразит
				return Pass{}, invalid(k)
			}
			v = f
		}
		p.scalars[k] = v
	}
	for _, k := range floatStrFields {
		v, err := decodeScalar(env.Pass[k])
		if err != nil {
			return Pass{}, invalid(k)
		}
		if _, isStr := v.(string); !isStr && v != nil {
			v, _ = toFloat(v) // число или bool → float; строка остаётся строкой
		}
		p.scalars[k] = v
	}
	for _, k := range intStrFields {
		v, err := decodeScalar(env.Pass[k])
		if err != nil {
			return Pass{}, invalid(k)
		}
		switch x := v.(type) {
		case bool:
			v = boolInt(x)
		case json.Number:
			if n, ok := pynum.JSONInt(x.String()); ok {
				v = n // 12.0 → 12
			} else {
				v = pyNumberString(x) // 12.5 → "12.5" (вариант str)
			}
		}
		p.scalars[k] = v
	}
	rawTags, has := env.Pass["tags"]
	p.HasTags = has
	if has && string(rawTags) != "null" {
		var items []json.RawMessage
		if err := json.Unmarshal(rawTags, &items); err != nil {
			return Pass{}, invalid("tags")
		}
		p.Tags = []int64{} // [null] → [], как в Python
		for _, it := range items {
			// В Python остаются только int: null, bool, 5.0 и строки выбрасываются.
			if n, err := strconv.ParseInt(string(it), 10, 64); err == nil {
				p.Tags = append(p.Tags, n)
			}
		}
	}
	return p, nil
}

// toFloat — нестрогий float pydantic: число, bool, строка с числом (с пробелами и «+»).
func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case bool:
		return float64(boolInt(x)), true
	case json.Number:
		f, err := strconv.ParseFloat(x.String(), 64)
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	}
	return 0, false
}

// Str — строковое поле или nil.
func (p Pass) Str(k string) *string {
	if s, ok := p.scalars[k].(string); ok {
		return &s
	}
	return nil
}

// Float — как _to_optional_float: число или строка с числом, иначе nil.
func (p Pass) Float(k string) *float64 {
	switch x := p.scalars[k].(type) {
	case float64:
		return &x
	case string:
		if f, ok := toFloat(x); ok {
			return &f
		}
	}
	return nil
}

// Int — как _to_optional_int: целое или строка с целым («12», « +5 », «1_000»); «12.0» в строке — nil.
func (p Pass) Int(k string) *int64 {
	switch x := p.scalars[k].(type) {
	case int64:
		return &x
	case string:
		if n, ok := pynum.Int(x); ok {
			return &n
		}
	}
	return nil
}

// Attributes — атрибуты Listmonk из pass (common.py:90-99): поля модели — после проверки, без null (их
// пропажу Listmonk-клиент чистит по listmonk.ManagedAttribs); неизвестные — как пришли, без потери точности
// чисел, а явный null неизвестного поля сохраняется, чтобы PATCH обнулил его в Listmonk. Пропавший
// неизвестный ключ не чистится — известное ограничение (docs/specs/go-rewrite.md).
func (p Pass) Attributes() map[string]any {
	out := make(map[string]any, len(p.raw))
	for k, raw := range p.raw {
		if k == "user_id" {
			continue
		}
		if v, known := p.scalars[k]; known {
			if v != nil {
				out[k] = v
			}
			continue
		}
		switch {
		case k == "tags":
			if string(raw) != "null" {
				out[k] = p.Tags
			}
		case string(raw) == "null":
			out[k] = nil
		default:
			out[k] = raw
		}
	}
	out["user_id"] = p.UserID
	return out
}
