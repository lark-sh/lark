package rulecheck

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// Limits from server/src/rules/expr/parser.rs.
const (
	maxExprDepth = 50
	maxExprNodes = 1000
)

// checkExpr reports whether the server can parse a rule expression.
func checkExpr(src string) error {
	tokens, err := tokenize(src)
	if err != nil {
		return err
	}
	p := &exprParser{tokens: tokens}
	if err := p.expr(); err != nil {
		return err
	}
	if p.peek().kind != tokenEnd {
		return p.unexpected()
	}
	if p.nodes > maxExprNodes {
		return fmt.Errorf("expression is too complex: %d parts, the maximum is %d", p.nodes, maxExprNodes)
	}
	return nil
}

type tokenKind int

const (
	tokenEnd tokenKind = iota
	tokenName
	tokenLiteral // string, regex, number, true, false or null
	tokenSymbol  // an operator or punctuation
)

type token struct {
	kind tokenKind
	text string
	pos  int
}

// Longest first, so that "===" isn't read as "==".
var symbols = []string{
	"===", "!==",
	"==", "!=", "&&", "||", ">=", "<=",
	"(", ")", "[", "]", ".", ",", "?", ":", "!", ">", "<", "+", "-", "*", "/", "%",
}

func tokenize(src string) ([]token, error) {
	var tokens []token
	pos := 0
	for {
		for pos < len(src) && strings.IndexByte(" \t\n\f\r", src[pos]) >= 0 {
			pos++
		}
		if pos == len(src) {
			return append(tokens, token{kind: tokenEnd, text: "end of expression", pos: pos}), nil
		}

		start := pos
		kind := tokenLiteral
		switch c := src[pos]; {
		case isNameByte(c) && !isDigit(c):
			for pos < len(src) && isNameByte(src[pos]) {
				pos++
			}
			switch src[start:pos] {
			case "true", "false", "null":
			default:
				kind = tokenName
			}

		case isDigit(c), c == '.' && pos+1 < len(src) && isDigit(src[pos+1]):
			seenPoint := false
			for pos < len(src) {
				if src[pos] == '.' && !seenPoint && pos+1 < len(src) && isDigit(src[pos+1]) {
					seenPoint = true
				} else if !isDigit(src[pos]) {
					break
				}
				pos++
			}

		case c == '"', c == '\'':
			end := closingDelimiter(src, pos)
			if end < 0 {
				return nil, fmt.Errorf("unterminated string at position %d", start)
			}
			pos = end + 1

		case c == '/' && !endsValue(tokens):
			end := closingDelimiter(src, pos)
			if end < 0 {
				return nil, fmt.Errorf("unterminated regular expression at position %d", start)
			}
			pos = end + 1
			for pos < len(src) && isLetter(src[pos]) { // flags
				pos++
			}

		default:
			i := slices.IndexFunc(symbols, func(s string) bool { return strings.HasPrefix(src[pos:], s) })
			if i < 0 {
				r, _ := utf8.DecodeRuneInString(src[pos:])
				return nil, fmt.Errorf("unexpected character %q at position %d", r, start)
			}
			kind = tokenSymbol
			pos += len(symbols[i])
		}
		tokens = append(tokens, token{kind: kind, text: src[start:pos], pos: start})
	}
}

// closingDelimiter finds the unescaped match for the quote or slash at open,
// or returns -1.
func closingDelimiter(src string, open int) int {
	for i := open + 1; i < len(src); i++ {
		switch src[i] {
		case '\\':
			i++
		case src[open]:
			return i
		}
	}
	return -1
}

// endsValue reports whether the last token could end a value. A slash after
// one divides; anywhere else it starts a regular expression.
func endsValue(tokens []token) bool {
	if len(tokens) == 0 {
		return false
	}
	last := tokens[len(tokens)-1]
	return last.kind != tokenSymbol || last.text == ")" || last.text == "]"
}

func isDigit(c byte) bool  { return c >= '0' && c <= '9' }
func isLetter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }
func isNameByte(c byte) bool {
	return isLetter(c) || isDigit(c) || c == '_' || c == '$'
}

// exprParser checks tokens against the server's expression grammar. It builds
// no tree, only counting what would be in one.
type exprParser struct {
	tokens []token
	pos    int
	depth  int
	nodes  int
}

func (p *exprParser) peek() token { return p.tokens[p.pos] }

// accept consumes the next token if it's one of the given symbols.
func (p *exprParser) accept(symbols ...string) bool {
	t := p.peek()
	if t.kind != tokenSymbol || !slices.Contains(symbols, t.text) {
		return false
	}
	p.pos++
	return true
}

func (p *exprParser) expect(symbol string) error {
	if p.accept(symbol) {
		return nil
	}
	return fmt.Errorf("expected %q at position %d, found %q", symbol, p.peek().pos, p.peek().text)
}

func (p *exprParser) unexpected() error {
	return fmt.Errorf("unexpected %q at position %d", p.peek().text, p.peek().pos)
}

// nested runs parse one level deeper.
func (p *exprParser) nested(parse func() error) error {
	p.depth++
	defer func() { p.depth-- }()
	if p.depth > maxExprDepth {
		return fmt.Errorf("expression is nested more than %d levels deep", maxExprDepth)
	}
	return parse()
}

func (p *exprParser) expr() error {
	if err := p.binary(0); err != nil {
		return err
	}
	if !p.accept("?") {
		return nil
	}
	p.nodes++
	return p.nested(func() error {
		if err := p.expr(); err != nil {
			return err
		}
		if err := p.expect(":"); err != nil {
			return err
		}
		return p.expr()
	})
}

// Binary operators, loosest first.
var precedence = [][]string{
	{"||"},
	{"&&"},
	{"===", "!==", "==", "!="},
	{">", "<", ">=", "<="},
	{"+", "-"},
	{"*", "/", "%"},
}

func (p *exprParser) binary(level int) error {
	if level == len(precedence) {
		return p.unary()
	}
	if err := p.binary(level + 1); err != nil {
		return err
	}
	for p.accept(precedence[level]...) {
		p.nodes++
		if err := p.binary(level + 1); err != nil {
			return err
		}
	}
	return nil
}

func (p *exprParser) unary() error {
	if p.accept("!", "-") {
		p.nodes++
		return p.nested(p.unary)
	}
	if err := p.primary(); err != nil {
		return err
	}
	for {
		switch {
		case p.accept("."):
			p.nodes++
			if p.peek().kind != tokenName {
				return fmt.Errorf("expected a name after \".\" at position %d", p.peek().pos)
			}
			p.pos++
		case p.accept("("):
			p.nodes++
			if p.accept(")") {
				continue
			}
			if err := p.nested(func() error { return p.list(")") }); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

func (p *exprParser) primary() error {
	switch t := p.peek(); t.kind {
	case tokenName, tokenLiteral:
		p.nodes++
		p.pos++
		return nil
	case tokenEnd:
		if p.pos == 0 {
			return errors.New("expression is empty")
		}
		return errors.New("expression is incomplete")
	}
	switch {
	case p.accept("("):
		if err := p.nested(p.expr); err != nil {
			return err
		}
		return p.expect(")")
	case p.accept("["):
		p.nodes++
		return p.nested(func() error { return p.list("]") })
	default:
		return p.unexpected()
	}
}

// list checks comma-separated expressions up to and including the closing
// symbol.
func (p *exprParser) list(closing string) error {
	if p.accept(closing) {
		return nil
	}
	for {
		if err := p.expr(); err != nil {
			return err
		}
		if !p.accept(",") {
			return p.expect(closing)
		}
	}
}
