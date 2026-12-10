package workflow

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestValidate_Diamond: A, then B and C, then D. The order must respect
// every dependency.
func TestValidate_Diamond(t *testing.T) {
	order, err := Validate(map[string][]string{
		"create_user":     nil,
		"send_email":      {"create_user"},
		"provision_trial": {"create_user"},
		"notify_slack":    {"send_email", "provision_trial"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"create_user", "provision_trial", "send_email", "notify_slack"}
	if !slices.Equal(order, want) {
		t.Fatalf("order %v, want %v", order, want)
	}
}

func TestValidate_Rejects(t *testing.T) {
	cases := map[string]struct {
		steps map[string][]string
		want  string
	}{
		"two-step cycle":            {map[string][]string{"a": {"b"}, "b": {"a"}}, "cycle"},
		"three-step loop":           {map[string][]string{"a": {"c"}, "b": {"a"}, "c": {"b"}, "d": nil}, "cycle"},
		"cycle after a valid start": {map[string][]string{"root": nil, "x": {"root", "y"}, "y": {"x"}}, "cycle"},
		"self dependency":           {map[string][]string{"a": {"a"}}, "itself"},
		"unknown step":              {map[string][]string{"a": {"ghost"}}, "unknown step"},
		"duplicate dep":             {map[string][]string{"a": nil, "b": {"a", "a"}}, "twice"},
		"empty":                     {map[string][]string{}, "no steps"},
	}
	for name, c := range cases {
		_, err := Validate(c.steps)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want it to mention %q", name, err, c.want)
		}
		if c.want == "cycle" && !errors.Is(err, ErrCycle) {
			t.Errorf("%s: not ErrCycle", name)
		}
	}
}

// A long chain and a wide fan-out are both fine.
func TestValidate_ChainAndFanOut(t *testing.T) {
	chain := map[string][]string{"s0": nil}
	wide := map[string][]string{"root": nil}
	for i := 1; i < 200; i++ {
		chain["s"+strconv.Itoa(i)] = []string{"s" + strconv.Itoa(i-1)}
		wide["leaf"+strconv.Itoa(i)] = []string{"root"}
	}
	if order, err := Validate(chain); err != nil || order[0] != "s0" || order[199] != "s199" {
		t.Fatalf("chain: %v %v", err, order)
	}
	if order, err := Validate(wide); err != nil || order[0] != "root" {
		t.Fatalf("fan-out: %v", err)
	}
}
