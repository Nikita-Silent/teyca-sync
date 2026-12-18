// Package inbox принимает события Teyca из webhook_inbox и применяет их к users и outbox.
package inbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Разбор повторяет нестрогую Python-модель PassData (app/schemas/webhook.py, спека §1.1).
var (
	strFields        = []string{"email", "phone", "first_name", "last_name", "pat_name", "fio", "birthday", "gender", "barcode", "discount", "loyalty_level", "date_last", "city", "referal", "template", "key1", "key2"}
	floatOnlyFields  = []string{"bonus", "check_summ"}
	numberOrStrField = []string{"summ", "summ_all", "summ_last", "visits", "visits_all"}
)

// ErrInvalid — событие не проходит схему; строка inbox сразу становится dead.
var ErrInvalid = errors.New("invalid webhook payload")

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
		return Envelope{}, fmt.Errorf("%w: type", ErrInvalid)
	}
	rawPass, ok := body["pass"]
	if !ok {
		rawPass = body["pass_data"]
	}
	var pass map[string]json.RawMessage
	if err := json.Unmarshal(rawPass, &pass); err != nil || pass == nil {
		return Envelope{}, fmt.Errorf("%w: pass", ErrInvalid)
	}
	uid, err := parseUserID(pass["user_id"])
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{Type: typ, UserID: uid, Pass: pass}, nil
}

// parseUserID: целое JSON-число (и 123.0) или строка с целым; bool и дроби — ошибка.
func parseUserID(raw json.RawMessage) (int64, error) {
	bad := fmt.Errorf("%w: pass.user_id", ErrInvalid)
	v, err := decodeScalar(raw)
	if err != nil {
		return 0, bad
	}
	switch x := v.(type) {
	case json.Number:
		if n, err := strconv.ParseInt(x.String(), 10, 64); err == nil {
			return n, nil
		}
		f, err := strconv.ParseFloat(x.String(), 64)
		if err != nil || f != math.Trunc(f) || math.Abs(f) > 1<<53 {
			return 0, bad
		}
		return int64(f), nil
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err != nil {
			return 0, bad
		}
		return n, nil
	}
	return 0, bad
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

// Pass — проверенный pass события.
type Pass struct {
	UserID  int64
	raw     map[string]json.RawMessage
	scalars map[string]any // поля модели после нормализации (nil — значение null)
	Tags    []int64
	HasTags bool // ключ tags есть в pass (даже со значением null)
}

// ParsePass проверяет поля модели так же, как PassData; ошибка — ErrInvalid.
func ParsePass(env Envelope) (Pass, error) {
	p := Pass{UserID: env.UserID, raw: env.Pass, scalars: map[string]any{}}
	for _, k := range strFields {
		v, err := decodeScalar(env.Pass[k])
		if _, isBool := v.(bool); err != nil || isBool {
			return Pass{}, fmt.Errorf("%w: pass.%s", ErrInvalid, k)
		}
		if n, ok := v.(json.Number); ok {
			v = n.String() // coerce_numbers_to_str
		}
		p.scalars[k] = v
	}
	for _, k := range floatOnlyFields {
		v, err := decodeScalar(env.Pass[k])
		if _, isBool := v.(bool); err != nil || isBool {
			return Pass{}, fmt.Errorf("%w: pass.%s", ErrInvalid, k)
		}
		if s, ok := v.(string); ok {
			if strings.TrimSpace(s) == "" {
				v = nil
			} else if _, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err != nil {
				return Pass{}, fmt.Errorf("%w: pass.%s", ErrInvalid, k)
			} else {
				v = json.Number(strings.TrimSpace(s))
			}
		}
		p.scalars[k] = v
	}
	for _, k := range numberOrStrField {
		v, err := decodeScalar(env.Pass[k])
		if _, isBool := v.(bool); err != nil || isBool {
			return Pass{}, fmt.Errorf("%w: pass.%s", ErrInvalid, k)
		}
		p.scalars[k] = v
	}
	rawTags, has := env.Pass["tags"]
	p.HasTags = has
	if has && string(rawTags) != "null" {
		var items []json.RawMessage
		if err := json.Unmarshal(rawTags, &items); err != nil {
			return Pass{}, fmt.Errorf("%w: pass.tags", ErrInvalid)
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

// Str — строковое поле или nil.
func (p Pass) Str(k string) *string {
	if s, ok := p.scalars[k].(string); ok {
		return &s
	}
	return nil
}

// Float — как _to_optional_float: число или строка с числом, иначе nil.
func (p Pass) Float(k string) *float64 {
	var s string
	switch x := p.scalars[k].(type) {
	case json.Number:
		s = x.String()
	case string:
		s = strings.TrimSpace(x)
	default:
		return nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil
	}
	return &f
}

// Int — как _to_optional_int: целое число, строка с целым; дробь в строке — nil.
func (p Pass) Int(k string) *int64 {
	switch x := p.scalars[k].(type) {
	case json.Number:
		if n, err := strconv.ParseInt(x.String(), 10, 64); err == nil {
			return &n
		}
		return nil // pydantic int|str кладёт дробь строкой, int("12.5") в Python — None
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err != nil {
			return nil
		}
		return &n
	}
	return nil
}

// Attributes — атрибуты Listmonk из исходного pass без null (common.py:90-99).
func (p Pass) Attributes() map[string]any {
	out := make(map[string]any, len(p.raw))
	for k, raw := range p.raw {
		if k == "user_id" || string(raw) == "null" {
			continue
		}
		if v, known := p.scalars[k]; known {
			if v != nil {
				out[k] = v
			}
			continue
		}
		if k == "tags" {
			out[k] = p.Tags
			continue
		}
		out[k] = raw // неизвестные поля — как пришли, без потери точности чисел
	}
	out["user_id"] = p.UserID
	return out
}
