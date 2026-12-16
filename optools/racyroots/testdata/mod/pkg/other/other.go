package other

// Spawn is outside pkg/tests: production code is not followed.
func Spawn(f func()) { go f() }
