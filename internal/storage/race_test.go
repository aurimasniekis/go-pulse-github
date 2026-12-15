//go:build race

package storage

// raceEnabled scales timing bounds: the race detector slows the pure-Go SQLite driver by more than an order of
// magnitude.
const raceEnabled = true
