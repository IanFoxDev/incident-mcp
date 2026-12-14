package postgres

import (
	"strconv"
	"strings"
)

// Strip replaces the constants in a query with $n parameters and drops its
// comments, the way pg_stat_statements normalizes a statement. Query text in
// pg_stat_activity holds the values a session sent: names, amounts, emails in a
// WHERE clause. Masking catches the ones with a shape; Strip removes the rest
// before masking runs. Text that pg_stat_activity cut short in the middle of a
// string ends with a parameter.
func Strip(q string) string {
	next := maxParam(q) + 1
	var b strings.Builder
	// param writes the next parameter, with a space when the text before it would
	// run into it, as in the broken "$'x'".
	param := func() string {
		if s := b.String(); s != "" && (s[len(s)-1] == '$' || identChar(s, len(s)-1)) {
			b.WriteByte(' ')
		}
		s := "$" + strconv.Itoa(next)
		next++
		return s
	}
	for i := 0; i < len(q); {
		c := q[i]
		switch {
		case c == '-' && at(q, i+1) == '-':
			end := strings.IndexByte(q[i:], '\n')
			if end < 0 {
				i = len(q)
			} else {
				i += end
			}
			space(&b)
		case c == '/' && at(q, i+1) == '*':
			i = blockComment(q, i)
			space(&b)
		case c == '"':
			end := quoted(q, i, '"', false)
			b.WriteString(q[i:end])
			i = end
		case c == '\'':
			i = quoted(q, i, '\'', false)
			b.WriteString(param())
		case prefix(q, i) > 0:
			n := prefix(q, i)
			i = quoted(q, i+n, '\'', q[i] == 'E' || q[i] == 'e')
			b.WriteString(param())
		case c == '$' && dollarTag(q, i) != "":
			tag := dollarTag(q, i)
			end := strings.Index(q[i+len(tag):], tag)
			if end < 0 {
				i = len(q)
			} else {
				i += 2*len(tag) + end
			}
			b.WriteString(param())
		case isDigit(c) && !identChar(q, i-1) && at(q, i-1) != '$' || c == '.' && isDigit(at(q, i+1)) && !identChar(q, i-1):
			i = number(q, i)
			b.WriteString(param())
		case identStart(c):
			j := i
			for j < len(q) && (identStart(q[j]) || isDigit(q[j]) || q[j] == '$') {
				j++
			}
			b.WriteString(q[i:j])
			i = j
		case c == ' ' && strings.HasSuffix(b.String(), " "):
			i++
		default:
			b.WriteByte(c)
			i++
		}
	}
	return strings.Trim(b.String(), " \t\r\n")
}

func at(q string, i int) byte {
	if i < 0 || i >= len(q) {
		return 0
	}
	return q[i]
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }
func identStart(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= 0x80
}

func identChar(q string, i int) bool {
	c := at(q, i)
	return c != 0 && (identStart(c) || isDigit(c))
}

// space writes one space where a comment was, unless one is there already.
func space(b *strings.Builder) {
	if s := b.String(); s != "" && s[len(s)-1] != ' ' && s[len(s)-1] != '\n' {
		b.WriteByte(' ')
	}
}

// quoted returns the index after a quoted string that starts at q[i]. A doubled
// quote is part of the string; with backslash, so is an escaped character.
func quoted(q string, i int, quote byte, backslash bool) int {
	for j := i + 1; j < len(q); j++ {
		switch {
		case backslash && q[j] == '\\':
			j++
		case q[j] == quote && at(q, j+1) == quote:
			j++
		case q[j] == quote:
			return j + 1
		}
	}
	return len(q)
}

// prefix returns the length of a string constant prefix at q[i]: E'..', B'..',
// X'..', N'..' and U&'..'. A letter that ends an identifier is not a prefix.
func prefix(q string, i int) int {
	if identChar(q, i-1) {
		return 0
	}
	switch q[i] {
	case 'E', 'e', 'B', 'b', 'X', 'x', 'N', 'n':
		if at(q, i+1) == '\'' {
			return 1
		}
	case 'U', 'u':
		if at(q, i+1) == '&' && at(q, i+2) == '\'' {
			return 2
		}
	}
	return 0
}

// dollarTag returns the $tag$ that opens a dollar-quoted string at q[i], or "".
// A parameter such as $1 is not a tag.
func dollarTag(q string, i int) string {
	if identChar(q, i-1) {
		return ""
	}
	j := i + 1
	if j < len(q) && isDigit(q[j]) {
		return ""
	}
	for j < len(q) && (identStart(q[j]) || isDigit(q[j])) {
		j++
	}
	if at(q, j) != '$' {
		return ""
	}
	return q[i : j+1]
}

func blockComment(q string, i int) int {
	depth := 0
	for j := i; j < len(q)-1; j++ {
		switch {
		case q[j] == '/' && q[j+1] == '*':
			depth++
			j++
		case q[j] == '*' && q[j+1] == '/':
			depth--
			j++
			if depth == 0 {
				return j + 1
			}
		}
	}
	return len(q)
}

// number returns the index after a numeric constant: 42, 3.14, .5, 1e-3, 1_000.
func number(q string, i int) int {
	j := i
	for j < len(q) && (isDigit(q[j]) || q[j] == '.' || q[j] == '_') {
		j++
	}
	if (at(q, j) == 'e' || at(q, j) == 'E') && (isDigit(at(q, j+1)) || (at(q, j+1) == '-' || at(q, j+1) == '+') && isDigit(at(q, j+2))) {
		j += 2
		for j < len(q) && isDigit(q[j]) {
			j++
		}
	}
	return j
}

// maxParam is the highest $n already in q, so new parameters do not repeat it.
func maxParam(q string) int {
	most := 0
	for i := 0; i < len(q); i++ {
		if q[i] != '$' || identChar(q, i-1) {
			continue
		}
		j := i + 1
		for j < len(q) && isDigit(q[j]) {
			j++
		}
		if n, err := strconv.Atoi(q[i+1 : j]); err == nil && n > most {
			most = n
		}
	}
	return most
}

// statement returns the first keyword of a stripped query, in lower case, and
// whether the text holds more than one statement.
func statement(stripped string) (string, bool) {
	s := strings.TrimSpace(strings.TrimRight(strings.TrimSpace(stripped), ";"))
	more := false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"':
			i = quoted(s, i, '"', false) - 1
		case ';':
			more = true
		}
	}
	s = strings.TrimLeft(s, "( \t\n")
	end := strings.IndexFunc(s, func(r rune) bool { return r != '_' && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') })
	if end < 0 {
		end = len(s)
	}
	return strings.ToLower(s[:end]), more
}
