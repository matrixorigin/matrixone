package helper

import "sync"

// Spawn starts work concurrently.
func Spawn(f func()) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); f() }()
	wg.Wait()
}

// Plain runs f on the caller's goroutine.
func Plain(f func()) { f() }

// Indirect reaches Spawn only through another helper.
func Indirect(f func()) { Plain(func() { Spawn(f) }) }
