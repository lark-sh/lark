package rulecheck

import (
	"strings"
	"testing"
)

func TestCheck_Accepts(t *testing.T) {
	for name, rules := range map[string]string{
		"empty":            "",
		"blank":            " \n\t",
		"no rules":         `{}`,
		"plain":            `{"rules":{".read":true,".write":"auth != null"}}`,
		"no wrapper":       `{".read":true,"a":{".write":false}}`,
		"starter rules":    `{"rules":{".read":"now < 1799000000000",".write":"now < 1799000000000"}}`,
		"ignored index":    `{"rules":{"a":{".indexOn":["x","y"]}}}`,
		"volatile":         `{"rules":{"players":{"$id":{".volatile":true}}}}`,
		"single quotes":    `{rules:{'.read':'auth.uid === "x"'}}`,
		"block comment":    "/* rules\n for this app */ {\"rules\":{}}",
		"slashes in value": `{"rules":{".read":"root.child('a//b/*').exists()"}}`,
		"line comments and trailing commas": `//auth = player or gm
{
  "rules": {
    ".read": "auth != null", // signed in
    ".write": "auth != null",
  },
}`,
		"expression": `{"rules":{"$uid":{".validate":"newData.hasChildren(['a', 'b']) && !(data.child('n').val() / 2 >= -1.5) ? newData.val().matches(/^[a-z\\/]+$/i) : auth.token.admin === true"}}}`,
		"depth":      `{"rules":{".read":"` + strings.Repeat("(", 50) + "a" + strings.Repeat(")", 50) + `"}}`,
	} {
		if err := Check(rules); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestCheck_Refuses(t *testing.T) {
	for name, c := range map[string]struct{ rules, want string }{
		"not JSON":             {"allow everyone", "line 1, column 1: expected a value"},
		"missing brace":        {"{\"rules\": {\n  \".read\": true\n", "line 2, column 16: expected ',' or '}'"},
		"missing comma":        {"{\"rules\": {\n  \".read\": true\n  \".write\": true\n}}", "line 3, column 3: expected ',' or '}'"},
		"unterminated string":  {`{"rules":{".read":"auth}}`, "unterminated string"},
		"unterminated comment": {`{"rules":{}} /* x`, "unterminated comment"},
		"text after the rules": {`{"rules":{}} {}`, "line 1, column 14: unexpected '{' after the end"},
		"array":                {`[]`, "must be a JSON object"},
		"rules not an object":  {`{"rules":true}`, "/rules: expected an object"},
		"unknown rule":         {`{"rules":{"a":{".raed":true}}}`, "/a/.raed: unknown rule"},
		"number as a rule":     {`{"rules":{".read":1}}`, "/.read: expected a string or boolean"},
		"volatile not boolean": {`{"rules":{".volatile":"true"}}`, "/.volatile: expected a boolean"},
		"child not an object":  {`{"rules":{"a":true}}`, "/a: expected an object"},
		"two wildcards":        {`{"rules":{"$a":{},"$b":{}}}`, "only one wildcard"},
		"empty expression":     {`{"rules":{".read":""}}`, "/.read: expression is empty"},
		"half an expression":   {`{"rules":{"$u":{".read":"auth.uid ==="}}}`, "/$u/.read: expression is incomplete"},
		"assignment":           {`{"rules":{".read":"auth = null"}}`, "unexpected character '=' at position 5"},
		"unbalanced":           {`{"rules":{".read":"(auth != null"}}`, `expected ")"`},
		"index access":         {`{"rules":{".read":"auth['uid'] === 'x'"}}`, `unexpected "["`},
		"open regex":           {`{"rules":{".read":"data.val().matches(/^a)"}}`, "unterminated regular expression"},
		"nested too deep":      {`{"rules":{".read":"` + strings.Repeat("(", 51) + "a" + strings.Repeat(")", 51) + `"}}`, "nested more than 50"},
		"too complex":          {`{"rules":{".read":"` + strings.Repeat("a && ", 500) + `a"}}`, "too complex"},
		"tree too deep":        {strings.Repeat(`{"a":`, 200) + "{}" + strings.Repeat("}", 200), "nested more than 127"},
	} {
		err := Check(c.rules)
		if err == nil {
			t.Errorf("%s: accepted", name)
		} else if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %q, want it to contain %q", name, err, c.want)
		}
	}
}
