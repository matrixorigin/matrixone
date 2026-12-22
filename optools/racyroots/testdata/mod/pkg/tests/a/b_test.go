//go:build race

package a

import "testing"

// Roots behind a build constraint are listed like any other.
func TestRaceOnly(t *testing.T) {}
