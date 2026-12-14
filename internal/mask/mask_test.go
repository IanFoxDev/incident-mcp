package mask

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func masker(t *testing.T, r Rules) *Masker {
	t.Helper()
	m, err := New(r)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestText(t *testing.T) {
	m := masker(t, Rules{})
	for _, tc := range []struct {
		in, want string
		n        int
	}{
		// Card numbers: test numbers of the networks, written the usual ways.
		{"card 4111111111111111 declined", "card [masked:pan] declined", 1},
		{"4111 1111 1111 1111", "[masked:pan]", 1},
		{"4111-1111-1111-1111", "[masked:pan]", 1},
		{"amex 378282246310005, mc 5555555555554444", "amex [masked:pan], mc [masked:pan]", 2},
		{"order 1234 4111 1111 1111 1111 paid", "order 1234 [masked:pan] paid", 1},
		{"4111 1111 1111 1111 exp 2028", "[masked:pan] exp 2028", 1},
		{"pan=4111111111111111&cvv=123", "pan=[masked:pan]&cvv=123", 1},
		{`{"pan":"4111111111111111"}`, `{"pan":"[masked:pan]"}`, 1},
		// Not card numbers.
		{"4111111111111112", "4111111111111112", 0},             // fails Luhn
		{"ts=1734180000005", "ts=1734180000005", 0},             // Unix ms, passes Luhn, starts with 1
		{"4111111111111111111111", "4111111111111111111111", 0}, // 22 digits: an id, not a card
		{"trace 4bf92f3577b34da6a3ce929d0e0e4736", "trace 4bf92f3577b34da6a3ce929d0e0e4736", 0},
		{"order_4111111111111111", "order_4111111111111111", 0}, // part of a word
		{"2026-12-14 10:00:00 took 412ms", "2026-12-14 10:00:00 took 412ms", 0},
		// Patterns.
		{"user jane.doe+test@example.com failed", "user [masked:email] failed", 1},
		{"Authorization: Bearer abc.def-123", "Authorization: [masked:bearer]", 1},
		{"jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln ok", "jwt [masked:jwt] ok", 1},
		{"UPDATE users SET email = 'a@b.io' WHERE id = 7", "UPDATE users SET email = '[masked:email]' WHERE id = 7", 1},
		{"nothing here", "nothing here", 0},
		{"", "", 0},
	} {
		got, n := m.Text(tc.in)
		if got != tc.want || n != tc.n {
			t.Errorf("Text(%q) = %q, %d; want %q, %d", tc.in, got, n, tc.want, tc.n)
		}
	}
}

func TestKey(t *testing.T) {
	m := masker(t, Rules{Keys: []string{"customer_ref"}})
	for key, want := range map[string]string{
		"email":            "email",
		"customer_email":   "email",
		"billingEmail":     "email",
		"card_number":      "card_number",
		"cardNumber":       "card_number",
		"CardNumber":       "card_number",
		"card-number":      "card_number",
		"PAN":              "pan",
		"APIKey":           "api_key",
		"access_token":     "token",
		"Set-Cookie":       "cookie",
		"customerRef":      "customer_ref",
		"company":          "",
		"card_brand":       "",
		"emailed":          "",
		"max_tokens":       "",
		"panel":            "",
		"amount":           "",
		"phone_number":     "phone",
		"cvv2":             "cvv2",
		"date_of_birth":    "date_of_birth",
		"x-request-id":     "",
		"client_secret_id": "secret",
	} {
		got, ok := m.Key(key)
		if got != want || ok != (want != "") {
			t.Errorf("Key(%q) = %q, %v; want %q", key, got, ok, want)
		}
	}
}

func TestBody(t *testing.T) {
	m := masker(t, Rules{})
	for _, tc := range []struct {
		name, in, want string
		n              int
	}{
		{
			"keys hide any value",
			`{"order":7,"customer":{"email":"a@b.io","phone":35799123456,"address":{"city":"Limassol"}},"card":{"pan":"4111111111111111","cvv":"123","brand":"visa"}}`,
			`{"card":{"brand":"visa","cvv":"[masked:cvv]","pan":"[masked:pan]"},"customer":{"email":"[masked:email]","phone":"[masked:phone]","address":{"city":"Limassol"}},"order":7}`,
			4,
		},
		{
			"text inside values and arrays",
			`{"note":"refund to 5555 5555 5555 4444","tags":["vip","jane@example.com"]}`,
			`{"note":"refund to [masked:pan]","tags":["vip","[masked:email]"]}`,
			2,
		},
		{
			"card number as a JSON number",
			`{"ref":4111111111111111,"amount":1999}`,
			`{"amount":1999,"ref":"[masked:pan]"}`,
			1,
		},
		{
			"key hides an object",
			`{"password":{"old":"a","new":"b"}}`,
			`{"password":"[masked:password]"}`,
			1,
		},
		{
			"not JSON is text",
			`order=7 email=jane@example.com`,
			`"order=7 email=[masked:email]"`,
			1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, n := m.Body([]byte(tc.in))
			if n != tc.n {
				t.Errorf("masked %d, want %d", n, tc.n)
			}
			got, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			var a, b any
			_ = json.Unmarshal(got, &a)
			_ = json.Unmarshal([]byte(tc.want), &b)
			if !reflect.DeepEqual(a, b) {
				t.Errorf("got  %s\nwant %s", got, tc.want)
			}
		})
	}
}

func TestBodyKeepsLargeNumbers(t *testing.T) {
	v, _ := masker(t, Rules{}).Body([]byte(`{"offset":9007199254740993}`))
	got, _ := json.Marshal(v)
	if string(got) != `{"offset":9007199254740993}` {
		t.Fatalf("got %s", got)
	}
}

func TestConfiguredPatterns(t *testing.T) {
	m := masker(t, Rules{Patterns: []Pattern{{Name: "account", Regexp: `\bACC-\d{8}\b`}}})
	got, n := m.Text("moved ACC-12345678 to jane@example.com")
	if got != "moved [masked:account] to [masked:email]" || n != 2 {
		t.Fatalf("got %q, %d", got, n)
	}
}

func TestBadRules(t *testing.T) {
	for name, tc := range map[string]struct {
		r    Rules
		want string
	}{
		"bad regexp":    {Rules{Patterns: []Pattern{{Name: "x", Regexp: `(`}}}, "masking pattern x"},
		"empty match":   {Rules{Patterns: []Pattern{{Name: "x", Regexp: `a*`}}}, "empty string"},
		"bad name":      {Rules{Patterns: []Pattern{{Name: "Has Space", Regexp: `a`}}}, "lower case"},
		"key no letter": {Rules{Keys: []string{"__"}}, "no letters"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := New(tc.r)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %v, want one that mentions %q", err, tc.want)
			}
		})
	}
}

func FuzzText(f *testing.F) {
	for _, s := range []string{"4111 1111 1111 1111", "a@b.io", "Bearer x", "1734180000001", ""} {
		f.Add(s)
	}
	m, err := New(Rules{})
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, s string) {
		out, n := m.Text(s)
		if n == 0 && out != s {
			t.Fatalf("changed %q to %q without counting", s, out)
		}
		again, n2 := m.Text(out)
		if n2 != 0 || again != out {
			t.Fatalf("masking %q twice changed it again: %q", out, again)
		}
	})
}
