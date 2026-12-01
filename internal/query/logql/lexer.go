package logql

// The LogQL lexer: query text to tokens.

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

type tokKind int

const (
	tEOF tokKind = iota
	tIdent
	tString
	tNumber
	tDuration
	tOp
)

type token struct {
	kind tokKind
	val  string
	pos  int
}

var lexOps = []string{"|=", "|~", "!=", "!~", "=~", "==", ">=", "<=", "|", "{", "}", "(", ")", "[", "]", ",", "=", ">", "<", "+", "-", "*", "/", "%", "^"}

func lex(in string) ([]token, error) {
	var out []token
	i := 0
	for i < len(in) {
		c := in[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '#':
			for i < len(in) && in[i] != '\n' {
				i++
			}
		case c == '"':
			tok, next, err := lexQuotedString(in, i)
			if err != nil {
				return nil, err
			}
			out = append(out, tok)
			i = next
		case c == '`':
			tok, next, err := lexRawString(in, i)
			if err != nil {
				return nil, err
			}
			out = append(out, tok)
			i = next
		case isNumberStart(in, i):
			tok, next := lexNumberOrDuration(in, i)
			out = append(out, tok)
			i = next
		case unicode.IsLetter(rune(c)) || c == '_':
			tok, next := lexIdent(in, i)
			out = append(out, tok)
			i = next
		default:
			tok, next, ok := lexOp(in, i)
			if !ok {
				return nil, fmt.Errorf("unexpected character %q at %d", c, i)
			}
			out = append(out, tok)
			i = next
		}
	}
	out = append(out, token{tEOF, "", len(in)})
	return out, nil
}

func isNumberStart(in string, i int) bool {
	c := in[i]
	return (c >= '0' && c <= '9') || (c == '.' && i+1 < len(in) && in[i+1] >= '0' && in[i+1] <= '9')
}

func lexQuotedString(in string, i int) (token, int, error) {
	j := i + 1
	var b strings.Builder
	for j < len(in) && in[j] != '"' {
		if in[j] == '\\' && j+1 < len(in) {
			j++
		}
		b.WriteByte(in[j])
		j++
	}
	if j >= len(in) {
		return token{}, 0, fmt.Errorf("unterminated string at %d", i)
	}
	s, err := strconv.Unquote(in[i : j+1])
	if err != nil {
		s = b.String()
	}
	return token{tString, s, i}, j + 1, nil
}

func lexRawString(in string, i int) (token, int, error) {
	j := strings.IndexByte(in[i+1:], '`')
	if j < 0 {
		return token{}, 0, fmt.Errorf("unterminated raw string at %d", i)
	}
	return token{tString, in[i+1 : i+1+j], i}, i + j + 2, nil
}

func lexNumberOrDuration(in string, i int) (token, int) {
	j := i
	for j < len(in) && (unicode.IsLetter(rune(in[j])) || unicode.IsDigit(rune(in[j])) || in[j] == '.') {
		j++
	}
	if j < len(in) && (in[j] == '+' || in[j] == '-') && j > i && (in[j-1] == 'e' || in[j-1] == 'E') {
		j++
		for j < len(in) && unicode.IsDigit(rune(in[j])) {
			j++
		}
	}
	s := in[i:j]
	if _, err := strconv.ParseFloat(s, 64); err == nil {
		return token{tNumber, s, i}, j
	}
	return token{tDuration, s, i}, j
}

func lexIdent(in string, i int) (token, int) {
	j := i
	for j < len(in) && (unicode.IsLetter(rune(in[j])) || unicode.IsDigit(rune(in[j])) || in[j] == '_' || in[j] == '.') {
		j++
	}
	return token{tIdent, in[i:j], i}, j
}

func lexOp(in string, i int) (token, int, bool) {
	for _, op := range lexOps {
		if strings.HasPrefix(in[i:], op) {
			return token{tOp, op, i}, i + len(op), true
		}
	}
	return token{}, 0, false
}

// ---- parser ----
