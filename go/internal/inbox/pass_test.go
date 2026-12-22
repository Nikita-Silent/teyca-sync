package inbox

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/Nikita-Silent/teyca-sync/go/internal/listmonk"
)

func parse(t *testing.T, passJSON string) (Pass, error) {
	t.Helper()
	var body map[string]json.RawMessage
	if err := json.Unmarshal([]byte(`{"type":"UPDATE","pass":`+passJSON+`}`), &body); err != nil {
		t.Fatal(err)
	}
	env, err := ParseEnvelope(body)
	if err != nil {
		return Pass{}, err
	}
	return ParsePass(env)
}

// Примеры перенесены из tests/unit/test_webhook_schema.py.
func TestParsePass(t *testing.T) {
	for _, tc := range []struct {
		name, pass string
		invalid    bool
		check      func(Pass) bool
	}{
		{"tags null hole dropped", `{"user_id":1,"tags":[null]}`, false, func(p Pass) bool { return p.Tags != nil && len(p.Tags) == 0 }},
		{"tags mixed", `{"user_id":1,"tags":[12,null]}`, false, func(p Pass) bool { return len(p.Tags) == 1 && p.Tags[0] == 12 }},
		{"tags bool dropped", `{"user_id":1,"tags":[true,5,false]}`, false, func(p Pass) bool { return len(p.Tags) == 1 && p.Tags[0] == 5 }},
		{"tags null", `{"user_id":1,"tags":null}`, false, func(p Pass) bool { return p.Tags == nil && p.HasTags }},
		{"tags missing", `{"user_id":1}`, false, func(p Pass) bool { return p.Tags == nil && !p.HasTags }},
		{"tags object", `{"user_id":1,"tags":{"a":1}}`, true, nil},
		{"barcode number", `{"user_id":1,"barcode":1234567}`, false, func(p Pass) bool { return *p.Str("barcode") == "1234567" }},
		{"phone number", `{"user_id":1,"phone":79001234567}`, false, func(p Pass) bool { return *p.Str("phone") == "79001234567" }},
		{"key1 zero", `{"user_id":1,"key1":0}`, false, func(p Pass) bool { return *p.Str("key1") == "0" }},
		{"discount float", `{"user_id":1,"discount":5.5}`, false, func(p Pass) bool { return *p.Str("discount") == "5.5" }},
		{"str bool rejected", `{"user_id":1,"barcode":true}`, true, nil},
		{"bonus blank", `{"user_id":1,"bonus":"  "}`, false, func(p Pass) bool { return p.Float("bonus") == nil }},
		{"check_summ numeric str", `{"user_id":1,"check_summ":"300"}`, false, func(p Pass) bool { return *p.Float("check_summ") == 300 }},
		{"bonus junk", `{"user_id":1,"bonus":"abc"}`, true, nil},
		{"summ str", `{"user_id":1,"summ":"100.5"}`, false, func(p Pass) bool { return *p.Float("summ") == 100.5 }},
		{"visits str", `{"user_id":1,"visits":"12"}`, false, func(p Pass) bool { return *p.Int("visits") == 12 }},
		{"visits fraction", `{"user_id":1,"visits":"12.5"}`, false, func(p Pass) bool { return p.Int("visits") == nil }},
		{"user_id float int", `{"user_id":123.0}`, false, func(p Pass) bool { return p.UserID == 123 }},
		{"user_id str", `{"user_id":"77"}`, false, func(p Pass) bool { return p.UserID == 77 }},
		{"user_id big", `{"user_id":9007199254740993}`, false, func(p Pass) bool { return p.UserID == 9007199254740993 }},
		{"user_id fraction", `{"user_id":1.5}`, true, nil},
		// Эталон pydantic на 8d17e03 (нестрогий режим): числовые bool как в Python.
		{"user_id bool", `{"user_id":true}`, false, func(p Pass) bool { return p.UserID == 1 }},
		{"user_id exp", `{"user_id":1e3}`, false, func(p Pass) bool { return p.UserID == 1000 }},
		{"user_id spaced str", `{"user_id":" 12 "}`, false, func(p Pass) bool { return p.UserID == 12 }},
		{"user_id str float", `{"user_id":"1.0"}`, false, func(p Pass) bool { return p.UserID == 1 }},
		{"user_id str underscores", `{"user_id":"  +1_2.0 "}`, false, func(p Pass) bool { return p.UserID == 12 }},
		{"user_id str fraction", `{"user_id":"1.5"}`, true, nil},
		{"user_id str exp", `{"user_id":"1e3"}`, true, nil},
		{"user_id str hex", `{"user_id":"0x10"}`, true, nil},
		{"user_id str ratio", `{"user_id":"2/1"}`, true, nil},
		{"user_id huge exp", `{"user_id":1e99999}`, true, nil},
		{"visits str underscores", `{"user_id":1,"visits":"1_000"}`, false, func(p Pass) bool { return *p.Int("visits") == 1000 }},
		// Python округлил бы до 9007199254740992 (через float) — Go точен (§1.1).
		{"user_id big float", `{"user_id":9007199254740993.0}`, false, func(p Pass) bool { return p.UserID == 9007199254740993 }},
		{"visits float int", `{"user_id":1,"visits":12.0}`, false, func(p Pass) bool { return *p.Int("visits") == 12 && p.Attributes()["visits"] == int64(12) }},
		{"visits float frac", `{"user_id":1,"visits":12.5}`, false, func(p Pass) bool { return p.Int("visits") == nil && p.Attributes()["visits"] == "12.5" }},
		{"visits bool", `{"user_id":1,"visits":true}`, false, func(p Pass) bool { return *p.Int("visits") == 1 }},
		{"visits exp", `{"user_id":1,"visits":1e2}`, false, func(p Pass) bool { return *p.Int("visits") == 100 }},
		{"bonus plus str", `{"user_id":1,"bonus":"+2"}`, false, func(p Pass) bool { return *p.Float("bonus") == 2 && p.Attributes()["bonus"] == 2.0 }},
		{"bonus bool", `{"user_id":1,"bonus":true}`, false, func(p Pass) bool { return *p.Float("bonus") == 1 }},
		{"bonus inf", `{"user_id":1,"bonus":"inf"}`, true, nil},
		{"check_summ bool", `{"user_id":1,"check_summ":true}`, false, func(p Pass) bool { return *p.Float("check_summ") == 1 }},
		{"summ bool", `{"user_id":1,"summ":true}`, false, func(p Pass) bool { return *p.Float("summ") == 1 }},
		{"summ spaced str", `{"user_id":1,"summ":" +7 "}`, false, func(p Pass) bool { return *p.Float("summ") == 7 && p.Attributes()["summ"] == " +7 " }},
		{"barcode exp", `{"user_id":1,"barcode":1e3}`, false, func(p Pass) bool { return *p.Str("barcode") == "1000.0" }},
		{"referal number", `{"user_id":1,"referal":123}`, false, func(p Pass) bool { return *p.Str("referal") == "123" }},
		{"tags float dropped", `{"user_id":1,"tags":[5.0,6]}`, false, func(p Pass) bool { return len(p.Tags) == 1 && p.Tags[0] == 6 }},
		{"user_id missing", `{}`, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := parse(t, tc.pass)
			if tc.invalid {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("err = %v, want ErrInvalid", err)
				}
				return
			}
			if err != nil || !tc.check(p) {
				t.Fatalf("err = %v, pass = %+v", err, p)
			}
		})
	}
}

func TestParseEnvelopeAlias(t *testing.T) {
	var body map[string]json.RawMessage
	_ = json.Unmarshal([]byte(`{"type":"DELETE","pass_data":{"user_id":5}}`), &body)
	if env, err := ParseEnvelope(body); err != nil || env.UserID != 5 {
		t.Fatalf("env = %+v, err = %v", env, err)
	}
	_ = json.Unmarshal([]byte(`{"type":"PATCH","pass":{"user_id":5}}`), &body)
	if _, err := ParseEnvelope(body); !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v, want ErrInvalid", err)
	}
}

// Поля модели с null отбрасываются, явный null неизвестного поля сохраняется (PATCH обнулит его в Listmonk).
func TestAttributesKeepUnknownAndDropNull(t *testing.T) {
	p, err := parse(t, `{"user_id":"7","phone":79001234567,"bonus":"","extra":12345678901234567890,"gone":null,"city":null,"tags":[1,null]}`)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(p.Attributes())
	want := `{"extra":12345678901234567890,"gone":null,"phone":"79001234567","tags":[1],"user_id":7}`
	if string(got) != want {
		t.Fatalf("attributes = %s, want %s", got, want)
	}
}

// Каждый разбираемый ключ pass, который уходит в attribs Listmonk, — в listmonk.ManagedAttribs: иначе
// обнулённое в Teyca значение не очистится в Listmonk.
func TestManagedAttribsCoverPassFields(t *testing.T) {
	for _, group := range [][]string{strFields, floatFields, floatStrFields, intStrFields, {"tags", "user_id"}} {
		for _, k := range group {
			if !slices.Contains(listmonk.ManagedAttribs, k) {
				t.Errorf("%s not in listmonk.ManagedAttribs", k)
			}
		}
	}
}
