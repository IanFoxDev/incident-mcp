package mask

import (
	"regexp"
	"strings"
)

// A run of digit groups split by single spaces or dashes, as card numbers are
// written: 4111111111111111, 4111 1111 1111 1111, 4111-1111-1111-1111.
var digitRun = regexp.MustCompile(`\d+(?:[ -]\d+)*`)

// cards replaces card numbers in s. A card number is 13 to 19 digits that pass
// the Luhn check and start with 2 to 6, the first digits of the card networks.
// The first-digit rule keeps millisecond and nanosecond Unix times, which start
// with 1 and pass Luhn one time in ten, out of the masked values. Digits that are
// part of a word, such as a hex trace id, are not looked at.
func cards(s string) (string, int) {
	runs := digitRun.FindAllStringIndex(s, -1)
	if runs == nil {
		return s, 0
	}
	var b strings.Builder
	n, last := 0, 0
	for _, r := range runs {
		if wordChar(s, r[0]-1) || wordChar(s, r[1]) {
			continue
		}
		for _, c := range cardsIn(s[r[0]:r[1]]) {
			b.WriteString(s[last : r[0]+c[0]])
			b.WriteString(label("pan"))
			last = r[0] + c[1]
			n++
		}
	}
	if n == 0 {
		return s, 0
	}
	b.WriteString(s[last:])
	return b.String(), n
}

// cardsIn finds card numbers in a run of digit groups. A card may be the whole
// run or a span of whole groups inside it, as in "order 1234 4111 1111 1111 1111";
// the longest span from each group wins.
func cardsIn(run string) [][2]int {
	var groups [][2]int
	start := 0
	for i := 0; i <= len(run); i++ {
		if i == len(run) || run[i] == ' ' || run[i] == '-' {
			groups = append(groups, [2]int{start, i})
			start = i + 1
		}
	}
	var out [][2]int
	for i := 0; i < len(groups); i++ {
		for j := len(groups) - 1; j >= i; j-- {
			if isCard(run[groups[i][0]:groups[j][1]]) {
				out = append(out, [2]int{groups[i][0], groups[j][1]})
				i = j
				break
			}
		}
	}
	return out
}

func isCard(s string) bool {
	digits := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			digits = append(digits, s[i]-'0')
		}
	}
	if len(digits) < 13 || len(digits) > 19 || digits[0] < 2 || digits[0] > 6 {
		return false
	}
	return luhn(digits)
}

// luhn is the check digit test used by every card network.
func luhn(digits []byte) bool {
	sum := 0
	for i := range digits {
		d := int(digits[len(digits)-1-i])
		if i%2 == 1 {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
	}
	return sum%10 == 0
}

// wordChar reports whether s[i] is a letter, digit or underscore, so a digit run
// next to it is part of a longer token.
func wordChar(s string, i int) bool {
	if i < 0 || i >= len(s) {
		return false
	}
	c := s[i]
	return c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}
