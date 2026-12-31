// Package rulecheck reports whether lark-server will accept a project's
// rules, so that broken rules can be refused when they're saved.
//
// It follows the server's parser: JSON5 (edge/rules), then the structure of the
// rules tree (this file, server/src/rules/parser.rs), then the syntax of each
// expression (expr.go, server/src/rules/expr). It evaluates nothing.
package rulecheck

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lark-sh/lark/edge/rules"
)

// Check returns an error describing the first problem in rulesJSON, or nil if
// the server accepts it. Blank rules are valid and leave a project open.
func Check(rulesJSON string) error {
	src := strings.TrimSpace(rulesJSON)
	if src == "" {
		return nil
	}
	value, err := rules.ParseJSON5(src)
	if err != nil {
		return err
	}
	root, ok := value.(map[string]any)
	if !ok {
		return errors.New("rules must be a JSON object")
	}
	// The "rules" wrapper is optional.
	if wrapped, ok := root["rules"].(map[string]any); ok {
		root = wrapped
	}
	return checkNode(root, "/")
}

func checkNode(node map[string]any, path string) error {
	// Sorted, so the same rules always give the same error.
	keys := make([]string, 0, len(node))
	for key := range node {
		keys = append(keys, key)
	}
	slices.Sort(keys)

	wildcard := ""
	for _, key := range keys {
		value := node[key]
		switch key {
		case ".read", ".write", ".validate":
			switch v := value.(type) {
			case bool:
			case string:
				if err := checkExpr(v); err != nil {
					return fmt.Errorf("%s%s: %w", path, key, err)
				}
			default:
				return fmt.Errorf("%s%s: expected a string or boolean", path, key)
			}
		case ".volatile":
			if _, ok := value.(bool); !ok {
				return fmt.Errorf("%s%s: expected a boolean", path, key)
			}
		case ".indexOn":
			// The server ignores it.
		default:
			if strings.HasPrefix(key, ".") {
				return fmt.Errorf("%s%s: unknown rule", path, key)
			}
			child, ok := value.(map[string]any)
			if !ok {
				return fmt.Errorf("%s%s: expected an object", path, key)
			}
			if strings.HasPrefix(key, "$") {
				if wildcard != "" {
					return fmt.Errorf("%s: only one wildcard is allowed, found %s and %s", path, wildcard, key)
				}
				wildcard = key
			}
			if err := checkNode(child, path+key+"/"); err != nil {
				return err
			}
		}
	}
	return nil
}
