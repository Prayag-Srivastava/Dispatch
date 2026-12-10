// Package workflow validates workflow graphs (Extension 6).
//
// A workflow is a set of steps with dependencies, forming a DAG (directed
// acyclic graph): step B "depends on" A means B runs only after A succeeded.
// Two B and C that both depend on A run in parallel after it (FAN-OUT); a D
// that depends on both B and C waits for both (FAN-IN).
package workflow

import (
	"errors"
	"fmt"
	"slices"
)

// ErrCycle means some steps depend on each other in a loop (A needs B, B
// needs A), so none of them could ever start.
var ErrCycle = errors.New("workflow has a cycle")

// Validate checks a graph given as step -> the steps it depends on. It
// rejects dependencies on unknown steps, a step depending on itself or on
// the same step twice, and cycles.
//
// Cycles are found with KAHN'S ALGORITHM: repeatedly remove steps that have
// no remaining dependencies (they could run now), and pretend they finished.
// If every step gets removed, there's a valid order. If some never do, each
// of them is waiting on another one that's also stuck: a cycle.
//
// It returns the steps in one valid run order (useful for tests and display).
func Validate(steps map[string][]string) ([]string, error) {
	if len(steps) == 0 {
		return nil, errors.New("workflow has no steps")
	}
	indeg := map[string]int{}         // step -> dependencies not yet "finished"
	children := map[string][]string{} // step -> steps that depend on it
	for s, deps := range steps {
		indeg[s] += 0 // make sure every step has an entry, even with no deps
		seen := map[string]bool{}
		for _, d := range deps {
			if _, ok := steps[d]; !ok {
				return nil, fmt.Errorf("step %q depends on unknown step %q", s, d)
			}
			if d == s {
				return nil, fmt.Errorf("step %q depends on itself", s)
			}
			if seen[d] {
				return nil, fmt.Errorf("step %q lists %q twice", s, d)
			}
			seen[d] = true
			indeg[s]++
			children[d] = append(children[d], s)
		}
	}

	var ready []string // steps with no remaining dependencies
	for s, n := range indeg {
		if n == 0 {
			ready = append(ready, s)
		}
	}
	slices.Sort(ready) // map order is random; sort so the result is stable
	var order []string
	for len(ready) > 0 {
		s := ready[0]
		ready = ready[1:]
		order = append(order, s)
		var next []string
		for _, c := range children[s] {
			indeg[c]--
			if indeg[c] == 0 {
				next = append(next, c)
			}
		}
		slices.Sort(next)
		ready = append(ready, next...)
	}
	if len(order) != len(steps) {
		var stuck []string
		for s, n := range indeg {
			if n > 0 {
				stuck = append(stuck, s)
			}
		}
		slices.Sort(stuck)
		return nil, fmt.Errorf("%w (steps involved: %v)", ErrCycle, stuck)
	}
	return order, nil
}
