package rules

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

// maxNesting is how many objects and arrays deep the server reads.
const maxNesting = 127

// eof stands for the end of the input. It is not a valid rune.
const eof rune = -1

// number stands in for a JSON5 number: no rule takes one, so its value is
// never needed.
type number struct{}

// ParseJSON5 parses a JSON5 document, the format lark-server reads rules in, into nil, bool, number, string, []any
// and map[string]any. A repeated key keeps its last value.
func ParseJSON5(src string) (any, error) {
	p := &json5Parser{src: src}
	value, err := p.value(0)
	if err != nil {
		return nil, err
	}
	if err := p.skipSpace(); err != nil {
		return nil, err
	}
	if p.peek() != eof {
		return nil, p.errorf(p.pos, "unexpected %s after the end of the rules", p.describe())
	}
	return value, nil
}

type json5Parser struct {
	src string
	pos int
}

func (p *json5Parser) peek() rune {
	if p.pos >= len(p.src) {
		return eof
	}
	r, _ := utf8.DecodeRuneInString(p.src[p.pos:])
	return r
}

func (p *json5Parser) next() rune {
	if p.pos >= len(p.src) {
		return eof
	}
	r, size := utf8.DecodeRuneInString(p.src[p.pos:])
	p.pos += size
	return r
}

// describe names the next character for an error message.
func (p *json5Parser) describe() string {
	r := p.peek()
	if r == eof {
		return "end of input"
	}
	return strconv.QuoteRune(r)
}

func (p *json5Parser) errorf(pos int, format string, args ...any) error {
	before := p.src[:pos]
	line := strings.Count(before, "\n") + 1
	column := utf8.RuneCountInString(before[strings.LastIndexByte(before, '\n')+1:]) + 1
	return fmt.Errorf("line %d, column %d: %s", line, column, fmt.Sprintf(format, args...))
}

func (p *json5Parser) skipSpace() error {
	for {
		switch r := p.peek(); {
		case isJSON5Space(r):
			p.next()
		case r == '/':
			start := p.pos
			p.next()
			switch p.next() {
			case '/':
				for r := p.next(); r != eof && !isLineTerminator(r); r = p.next() {
				}
			case '*':
				end := strings.Index(p.src[p.pos:], "*/")
				if end < 0 {
					return p.errorf(start, "unterminated comment")
				}
				p.pos += end + len("*/")
			default:
				return p.errorf(start, "unexpected '/'")
			}
		default:
			return nil
		}
	}
}

func (p *json5Parser) value(depth int) (any, error) {
	if err := p.skipSpace(); err != nil {
		return nil, err
	}
	switch r := p.peek(); r {
	case '{', '[':
		if depth == maxNesting {
			return nil, p.errorf(p.pos, "nested more than %d levels deep", maxNesting)
		}
		p.next()
		if r == '{' {
			return p.object(depth + 1)
		}
		return p.array(depth + 1)
	case '"', '\'':
		return p.string()
	case 't':
		return true, p.literal("true")
	case 'f':
		return false, p.literal("false")
	case 'n':
		return nil, p.literal("null")
	case '+', '-', '.', 'I', 'N', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return number{}, p.number()
	default:
		return nil, p.errorf(p.pos, "expected a value, found %s", p.describe())
	}
}

func (p *json5Parser) literal(word string) error {
	if !strings.HasPrefix(p.src[p.pos:], word) {
		return p.errorf(p.pos, "expected %s", word)
	}
	p.pos += len(word)
	return nil
}

func (p *json5Parser) object(depth int) (any, error) {
	object := map[string]any{}
	for {
		if err := p.skipSpace(); err != nil {
			return nil, err
		}
		if p.peek() == '}' {
			p.next()
			return object, nil
		}
		key, err := p.key()
		if err != nil {
			return nil, err
		}
		if err := p.skipSpace(); err != nil {
			return nil, err
		}
		if p.peek() != ':' {
			return nil, p.errorf(p.pos, "expected ':' after %q, found %s", key, p.describe())
		}
		p.next()
		if object[key], err = p.value(depth); err != nil {
			return nil, err
		}
		if err := p.separator('}'); err != nil {
			return nil, err
		}
	}
}

func (p *json5Parser) array(depth int) (any, error) {
	array := []any{}
	for {
		if err := p.skipSpace(); err != nil {
			return nil, err
		}
		if p.peek() == ']' {
			p.next()
			return array, nil
		}
		value, err := p.value(depth)
		if err != nil {
			return nil, err
		}
		array = append(array, value)
		if err := p.separator(']'); err != nil {
			return nil, err
		}
	}
}

// separator reads the comma after an element. It leaves a closing bracket for
// the caller.
func (p *json5Parser) separator(closing rune) error {
	if err := p.skipSpace(); err != nil {
		return err
	}
	switch p.peek() {
	case ',':
		p.next()
		return nil
	case closing:
		return nil
	default:
		return p.errorf(p.pos, "expected ',' or %q, found %s", closing, p.describe())
	}
}

func (p *json5Parser) key() (string, error) {
	if r := p.peek(); r == '"' || r == '\'' {
		return p.string()
	}
	var key strings.Builder
	for {
		start := p.pos
		r := p.peek()
		escaped := r == '\\'
		if escaped {
			p.next()
			if p.next() != 'u' {
				return "", p.errorf(start, "invalid escape in a key")
			}
			var err error
			if r, err = p.unicodeEscape(start); err != nil {
				return "", err
			}
		}
		if !isIdentifier(r, key.Len() == 0) {
			if escaped {
				return "", p.errorf(start, "%q can't be used in an unquoted key", r)
			}
			if key.Len() == 0 {
				return "", p.errorf(start, "expected a key, found %s", p.describe())
			}
			return key.String(), nil
		}
		if !escaped {
			p.next()
		}
		key.WriteRune(r)
	}
}

func (p *json5Parser) string() (string, error) {
	start := p.pos
	quote := p.next()
	var value strings.Builder
	for {
		pos := p.pos
		switch r := p.next(); r {
		case eof:
			return "", p.errorf(start, "unterminated string")
		case quote:
			return value.String(), nil
		case '\n', '\r':
			return "", p.errorf(start, "string isn't closed on the line it starts on")
		case '\\':
			r, ok, err := p.escape(pos)
			if err != nil {
				return "", err
			}
			if ok {
				value.WriteRune(r)
			}
		default:
			value.WriteRune(r)
		}
	}
}

// escape reads the rest of an escape sequence whose backslash is at start. ok
// is false for a line continuation, which adds nothing to the string.
func (p *json5Parser) escape(start int) (r rune, ok bool, err error) {
	switch r := p.next(); r {
	case '\r':
		if p.peek() == '\n' {
			p.next()
		}
		return 0, false, nil
	case '\n', '\u2028', '\u2029':
		return 0, false, nil
	case 'b':
		return '\b', true, nil
	case 't':
		return '\t', true, nil
	case 'n':
		return '\n', true, nil
	case 'v':
		return '\v', true, nil
	case 'f':
		return '\f', true, nil
	case 'r':
		return '\r', true, nil
	case '0':
		if next := p.peek(); next >= '0' && next <= '9' {
			return 0, false, p.errorf(start, "invalid escape in a string")
		}
		return 0, true, nil
	case eof, '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return 0, false, p.errorf(start, "invalid escape in a string")
	case 'x':
		r, err := p.hexDigits(start, 2)
		return r, true, err
	case 'u':
		r, err := p.unicodeEscape(start)
		return r, true, err
	default:
		return r, true, nil
	}
}

// unicodeEscape reads the digits after \u, and the second half of a surrogate
// pair if there is one.
func (p *json5Parser) unicodeEscape(start int) (rune, error) {
	r, err := p.hexDigits(start, 4)
	if err != nil || !utf16.IsSurrogate(r) {
		return r, err
	}
	if !strings.HasPrefix(p.src[p.pos:], `\u`) {
		return 0, p.errorf(start, "incomplete surrogate pair")
	}
	p.pos += len(`\u`)
	low, err := p.hexDigits(start, 4)
	if err != nil {
		return 0, err
	}
	r = utf16.DecodeRune(r, low)
	if r == utf8.RuneError {
		return 0, p.errorf(start, "incomplete surrogate pair")
	}
	return r, nil
}

func (p *json5Parser) hexDigits(start, count int) (rune, error) {
	var value rune
	for range count {
		digit := p.next()
		if !isHexDigit(digit) {
			return 0, p.errorf(start, "invalid escape")
		}
		n, _ := strconv.ParseUint(string(digit), 16, 8)
		value = value<<4 | rune(n)
	}
	return value, nil
}

func (p *json5Parser) number() error {
	start := p.pos
	negative := p.peek() == '-'
	if negative || p.peek() == '+' {
		p.next()
	}
	rest := p.src[p.pos:]
	switch {
	case strings.HasPrefix(rest, "Infinity"):
		p.pos += len("Infinity")
		return nil
	case strings.HasPrefix(rest, "NaN"):
		p.pos += len("NaN")
		return nil
	case strings.HasPrefix(rest, "0x"), strings.HasPrefix(rest, "0X"):
		p.pos += len("0x")
		digits := p.pos
		for isHexDigit(p.peek()) {
			p.next()
		}
		if p.pos == digits {
			return p.errorf(start, "invalid number")
		}
		return p.checkInteger(start, p.src[digits:p.pos], 16, negative)
	}
	digits := p.pos
	for strings.ContainsRune("+-.eE0123456789", p.peek()) {
		p.next()
	}
	text := p.src[digits:p.pos]
	if len(text) > 1 && text[0] == '0' && text[1] >= '0' && text[1] <= '9' {
		return p.errorf(start, "a number can't start with 0")
	}
	if text == "" || text[0] == '+' || text[0] == '-' {
		return p.errorf(start, "invalid number")
	}
	if _, err := strconv.ParseFloat(text, 64); err != nil && !errors.Is(err, strconv.ErrRange) {
		return p.errorf(start, "invalid number")
	}
	if strings.ContainsAny(text, ".eE") {
		return nil
	}
	return p.checkInteger(start, text, 10, negative)
}

// checkInteger refuses an integer that doesn't fit in 64 bits, as the server
// does.
func (p *json5Parser) checkInteger(start int, digits string, base int, negative bool) error {
	n, err := strconv.ParseUint(digits, base, 64)
	if err != nil || negative && n > 1<<63 {
		return p.errorf(start, "number is out of range")
	}
	return nil
}

func isHexDigit(r rune) bool {
	return r >= '0' && r <= '9' || r >= 'a' && r <= 'f' || r >= 'A' && r <= 'F'
}

func isLineTerminator(r rune) bool {
	return r == '\n' || r == '\r' || r == '\u2028' || r == '\u2029'
}

func isJSON5Space(r rune) bool {
	return r >= '\t' && r <= '\r' || isLineTerminator(r) || r == '\uFEFF' || unicode.Is(unicode.Zs, r)
}

// isIdentifier reports whether r can be in an unquoted key, or start one.
func isIdentifier(r rune, first bool) bool {
	if r == '$' || r == '_' || unicode.IsLetter(r) || unicode.Is(unicode.Nl, r) {
		return true
	}
	return !first && (r == '\u200C' || r == '\u200D' ||
		unicode.In(r, unicode.Mn, unicode.Mc, unicode.Nd, unicode.Pc))
}
