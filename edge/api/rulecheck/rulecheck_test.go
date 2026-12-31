package rulecheck

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// The server's tests read the same examples (server/src/rules/parser.rs), so
// that this check and the server agree about which rules are valid.
func TestCheck_Examples(t *testing.T) {
	data, err := os.ReadFile("../../../test/rules/examples.json")
	if err != nil {
		t.Fatal(err)
	}
	var examples struct {
		Accepted map[string]string
		Refused  map[string]struct{ Rules, Error string }
	}
	if err := json.Unmarshal(data, &examples); err != nil {
		t.Fatal(err)
	}
	if len(examples.Accepted) == 0 || len(examples.Refused) == 0 {
		t.Fatal("no examples")
	}
	for name, rules := range examples.Accepted {
		if err := Check(rules); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, c := range examples.Refused {
		err := Check(c.Rules)
		if err == nil {
			t.Errorf("%s: accepted", name)
		} else if !strings.Contains(err.Error(), c.Error) {
			t.Errorf("%s: got %q, want it to contain %q", name, err, c.Error)
		}
	}
}
