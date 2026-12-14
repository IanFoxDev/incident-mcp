// Package mask replaces personal and card data with [masked:<rule>] before a result
// reaches the agent. Three kinds of rules apply: names of JSON keys whose values are
// always hidden, regular expressions over text, and card numbers found by the Luhn
// check. The built-in rules are always on; the configuration file can only add to
// them.
package mask

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"unicode"
)

// Keys are hidden whatever their value. A key matches when its words contain the
// rule's words in a row: "email" matches customer_email and billingEmail, and
// "pan" does not match company.
var Keys = []string{
	"password", "passwd", "secret", "token", "api_key", "authorization", "cookie",
	"card_number", "pan", "cvv", "cvv2", "cvc", "email", "phone", "iban", "ssn",
	"first_name", "last_name", "full_name", "birth_date", "date_of_birth", "dob",
}

// Pattern is a named regular expression; each match is replaced.
type Pattern struct {
	Name   string `yaml:"name"`
	Regexp string `yaml:"regexp"`
}

// Patterns run over every string, in this order, before the card number check.
var Patterns = []Pattern{
	{"bearer", `(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+`},
	{"jwt", `\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*`},
	{"email", `[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}`},
}

// Rules are what the configuration file adds to the built-in ones.
type Rules struct {
	Keys     []string  `yaml:"keys"`
	Patterns []Pattern `yaml:"patterns"`
}

type pattern struct {
	name string
	re   *regexp.Regexp
}

// Masker applies the rules. It is safe for concurrent use.
type Masker struct {
	keys     [][]string
	patterns []pattern
}

var ruleName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// New builds a masker from the built-in rules plus r.
func New(r Rules) (*Masker, error) {
	m := &Masker{}
	for _, k := range append(append([]string{}, Keys...), r.Keys...) {
		w := words(k)
		if len(w) == 0 {
			return nil, fmt.Errorf("masking key %q has no letters", k)
		}
		m.keys = append(m.keys, w)
	}
	for i, p := range append(append([]Pattern{}, Patterns...), r.Patterns...) {
		if !ruleName.MatchString(p.Name) {
			return nil, fmt.Errorf("masking pattern %d: name %q must be lower case letters, digits and _", i+1, p.Name)
		}
		re, err := regexp.Compile(p.Regexp)
		if err != nil {
			return nil, fmt.Errorf("masking pattern %s: %w", p.Name, err)
		}
		if re.MatchString("") {
			return nil, fmt.Errorf("masking pattern %s matches an empty string", p.Name)
		}
		m.patterns = append(m.patterns, pattern{p.Name, re})
	}
	return m, nil
}

func label(name string) string { return "[masked:" + name + "]" }

// Text masks free text: a log line, a query from pg_stat_activity, an error. It
// returns the text and how many values it replaced.
func (m *Masker) Text(s string) (string, int) {
	n := 0
	for _, p := range m.patterns {
		s = p.re.ReplaceAllStringFunc(s, func(string) string {
			n++
			return label(p.name)
		})
	}
	s, c := cards(s)
	return s, n + c
}

// Key reports the rule a key matches, if any.
func (m *Masker) Key(key string) (string, bool) {
	w := words(key)
	for _, k := range m.keys {
		if contains(w, k) {
			return strings.Join(k, "_"), true
		}
	}
	return "", false
}

// Value masks a decoded JSON value: under a matching key any value, object or
// array is replaced whole; every other string, and every number that is a card
// number, goes through Text. The value is changed in place where it can be.
func (m *Masker) Value(v any) (any, int) {
	switch v := v.(type) {
	case map[string]any:
		n := 0
		for k, x := range v {
			if name, ok := m.Key(k); ok {
				v[k] = label(name)
				n++
				continue
			}
			var c int
			v[k], c = m.Value(x)
			n += c
		}
		return v, n
	case []any:
		n := 0
		for i, x := range v {
			var c int
			v[i], c = m.Value(x)
			n += c
		}
		return v, n
	case string:
		return m.Text(v)
	case json.Number:
		if s, c := cards(v.String()); c > 0 {
			return s, c
		}
		return v, 0
	}
	return v, 0
}

// Body masks a payload such as a Kafka message: JSON is decoded and masked by key
// and text, so the agent still sees its structure; anything else is masked as text.
func (m *Masker) Body(raw []byte) (any, int) {
	if json.Valid(raw) {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err == nil {
			return m.Value(v)
		}
	}
	return m.Text(strings.ToValidUTF8(string(raw), "?"))
}

// words splits a key into lower case words: card_number, cardNumber, card-number
// and CardNumber all give [card number]; APIKey gives [api key].
func words(key string) []string {
	var out []string
	var cur []rune
	flush := func() {
		if len(cur) > 0 {
			out = append(out, strings.ToLower(string(cur)))
			cur = cur[:0]
		}
	}
	rs := []rune(key)
	for i, r := range rs {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			flush()
			continue
		}
		if unicode.IsUpper(r) && len(cur) > 0 {
			prev := rs[i-1]
			nextLower := i+1 < len(rs) && unicode.IsLower(rs[i+1])
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
				flush()
			}
		}
		cur = append(cur, r)
	}
	flush()
	return out
}

// contains reports whether sub appears in w as consecutive words.
func contains(w, sub []string) bool {
	for i := 0; i+len(sub) <= len(w); i++ {
		ok := true
		for j := range sub {
			if w[i+j] != sub[j] {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}
