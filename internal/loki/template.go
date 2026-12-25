package loki

import (
	"fmt"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// KeepKeys are the keys whose values a template keeps: times, levels, where a
// line came from, codes and ids. A key matches case-insensitively; keys in
// camel case that end in Id or ID match too.
var KeepKeys = []string{
	"time", "ts", "timestamp", "datetime", "@timestamp",
	"level*", "severity*", "detected_level",
	"service*", "job", "app", "namespace", "pod", "container", "cluster", "env", "environment",
	"host*", "instance", "component", "channel", "logger", "caller", "topic", "queue",
	"status*", "code", "*_code", "method", "route", "event", "type", "kind", "action", "operation",
	"id", "*_id", "*.id",
}

// messageKeys hold what a line says. Their values are templated, not dropped.
var messageKeys = []string{"msg", "message", "error", "err", "exception", "reason"}

// AllowWords are capitalized words a template keeps: names of common systems and
// the words of HTTP status texts.
var AllowWords = []string{
	"Kafka", "Postgres", "Redis", "Mongo", "Loki", "Tempo", "Docker", "Kubernetes", "Linux", "Go",
	"Bad", "Request", "Not", "Found", "Internal", "Server", "Error", "Service", "Unavailable",
	"Gateway", "Timeout", "Forbidden", "Unauthorized", "Conflict", "Too", "Many", "Requests",
	"Unprocessable", "Entity", "Method", "Allowed", "Payment", "Required", "Gone",
	"True", "False", "None", "Null",
}

// shape turns log lines into templates for a store with text: template
// (ADR 0005).
type shape struct {
	keep  []string
	allow map[string]bool
}

func newShape(keep, allow []string) *shape {
	s := &shape{allow: map[string]bool{}}
	for _, k := range append(slices.Clone(KeepKeys), keep...) {
		s.keep = append(s.keep, strings.ToLower(k))
	}
	for _, w := range append(slices.Clone(AllowWords), allow...) {
		s.allow[w] = true
	}
	return s
}

func (s *shape) kept(key string) bool {
	if n := len(key); n > 2 && (strings.HasSuffix(key, "Id") || strings.HasSuffix(key, "ID")) && unicode.IsLower(rune(key[n-3])) {
		return true
	}
	k := strings.ToLower(key)
	for _, p := range s.keep {
		if ok, _ := path.Match(p, k); ok {
			return true
		}
	}
	return false
}

func isMessage(key string) bool { return slices.Contains(messageKeys, strings.ToLower(key)) }

// masked says a value is already a mask, which tells the agent more than <v>.
func masked(v string) bool {
	return strings.HasPrefix(v, "[masked:") && strings.HasSuffix(v, "]") && !strings.ContainsAny(v, " \t")
}

// line is the template of a line that masking has already run over: a JSON
// object as an object, anything else as text.
func (s *shape) line(body any) any {
	switch b := body.(type) {
	case map[string]any:
		return s.object(b)
	case string:
		if pairs, ok := logfmt(b); ok {
			return s.logfmt(pairs)
		}
		return s.text(b)
	default:
		return s.value("", b)
	}
}

func (s *shape) object(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = s.value(k, v)
	}
	return out
}

// value is what a template keeps of the value of key.
func (s *shape) value(key string, v any) any {
	if key != "" && s.kept(key) {
		return v
	}
	switch v := v.(type) {
	case map[string]any:
		return s.object(v)
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = s.value(key, e)
		}
		return out
	case string:
		switch {
		case masked(v):
			return v
		case isMessage(key):
			return s.text(v)
		}
		return "<v>"
	default:
		// Numbers, booleans and null carry no names.
		return v
	}
}

// labels keeps the values of kept keys and numbers.
func (s *shape) labels(l map[string]string) map[string]string {
	out := make(map[string]string, len(l))
	for k, v := range l {
		if _, err := strconv.ParseFloat(v, 64); err == nil || s.kept(k) || masked(v) {
			out[k] = v
		} else {
			out[k] = "<v>"
		}
	}
	return out
}

type pair struct{ key, value string }

var logfmtPair = regexp.MustCompile(`([^\s="]+)=("(?:[^"\\]|\\.)*"|[^\s"]*)`)

// logfmt splits a line that is nothing but key=value pairs.
func logfmt(line string) ([]pair, bool) {
	var out []pair
	rest := strings.TrimSpace(line)
	for rest != "" {
		m := logfmtPair.FindStringSubmatchIndex(rest)
		if m == nil || m[0] != 0 {
			return nil, false
		}
		v := rest[m[4]:m[5]]
		if u, err := strconv.Unquote(v); err == nil && strings.HasPrefix(v, `"`) {
			v = u
		}
		out = append(out, pair{rest[m[2]:m[3]], v})
		rest = strings.TrimLeft(rest[m[1]:], " \t")
	}
	return out, len(out) > 0
}

func (s *shape) logfmt(pairs []pair) string {
	var b strings.Builder
	for i, p := range pairs {
		v := p.value
		_, number := strconv.ParseFloat(v, 64)
		switch {
		case s.kept(p.key) || number == nil || masked(v) || v == "true" || v == "false":
		case isMessage(p.key):
			v = s.text(v)
		default:
			v = "<v>"
		}
		if strings.ContainsAny(v, " \t\"=") || v == "" {
			v = strconv.Quote(v)
		}
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(p.key + "=" + v)
	}
	return b.String()
}

var (
	quoted = regexp.MustCompile(`"(?:[^"\\]|\\.)*"|` + "`[^`]*`" + `|(^|[^\pL\pN])'[^'\n]*'`)
	words  = regexp.MustCompile(`\pL[\pL\pN_]*`)
)

// text is the template of what a line says: Template, quoted strings as <s>,
// and capitalized words as <w>. The first word stays, and so do words in
// capitals, words with a capital inside and allowed words.
func (s *shape) text(msg string) string {
	msg = quoted.ReplaceAllString(msg, "$1<s>")
	msg = Template(msg)
	first := true
	return words.ReplaceAllStringFunc(msg, func(w string) string {
		if first {
			first = false
			return w
		}
		if s.allow[w] || !capitalized(w) {
			return w
		}
		return "<w>"
	})
}

// capitalized is a word with only its first letter in capitals, as names are.
func capitalized(w string) bool {
	r, n := utf8.DecodeRuneInString(w)
	if !unicode.IsUpper(r) || n == len(w) {
		return false
	}
	return !strings.ContainsFunc(w[n:], unicode.IsUpper)
}

// lineFilters checks that a query is a stream selector followed only by line
// filters, so no stage can turn a field into a label or into the line.
func lineFilters(q string) error {
	bad := fmt.Errorf("this log store returns templates (text: template), so a query may have a stream selector "+
		"and line filters (|=, !=, |~, !~) and nothing else, such as {service_name=\"orders\"} |= \"timeout\": %q", q)
	rest := strings.TrimSpace(q)
	if !strings.HasPrefix(rest, "{") {
		return bad
	}
	end := selectorEnd(rest)
	if end < 0 {
		return bad
	}
	rest = strings.TrimSpace(rest[end+1:])
	for rest != "" {
		op := rest[:min(2, len(rest))]
		if !slices.Contains([]string{"|=", "!=", "|~", "!~", "|>", "!>"}, op) {
			return bad
		}
		rest = strings.TrimSpace(rest[2:])
		for {
			n := literal(rest)
			if n == 0 {
				return bad
			}
			rest = strings.TrimSpace(rest[n:])
			after, ok := strings.CutPrefix(rest, "or ")
			if !ok {
				break
			}
			rest = strings.TrimSpace(after)
		}
	}
	return nil
}

// selectorEnd is the index of the brace that closes the selector at the start of q.
func selectorEnd(q string) int {
	for i := 1; i < len(q); i++ {
		switch q[i] {
		case '}':
			return i
		case '"', '`':
			n := literal(q[i:])
			if n == 0 {
				return -1
			}
			i += n - 1
		}
	}
	return -1
}

// literal is the length of the string literal at the start of s, or 0.
func literal(s string) int {
	if s == "" {
		return 0
	}
	switch s[0] {
	case '`':
		if i := strings.IndexByte(s[1:], '`'); i >= 0 {
			return i + 2
		}
	case '"':
		for i := 1; i < len(s); i++ {
			switch s[i] {
			case '\\':
				i++
			case '"':
				return i + 1
			}
		}
	}
	return 0
}
