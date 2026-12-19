//go:build race

package fuzzy_test

// raceEnabled: the race detector slows code 5-10x, so latency budgets are not checked under it.
const raceEnabled = true
