package a

import (
	"context"
	"sync"
	"testing"
	"time"

	"example.com/m/pkg/other"
	"example.com/m/pkg/tests/helper"
	"golang.org/x/sync/errgroup"
)

func TestMain(m *testing.M) { go func() {}(); m.Run() }

func Testlowercase(t *testing.T) { go func() {}() }

func TestSequential(t *testing.T) {
	sequentialHelper()
	helper.Plain(func() {})
	other.Spawn(func() {})
	t.Run("sub", func(t *testing.T) { sequentialHelper() })
}

func TestGoStatement(t *testing.T) { go func() {}() }

func TestClosure(t *testing.T) {
	t.Run("sub", func(t *testing.T) { go func() {}() })
}

func TestLocalWaitGroup(t *testing.T) { waitGroupHelper() }

func TestErrgroup(t *testing.T) { _ = errgroup.Group{} }

func TestGoMethod(t *testing.T) {
	var f fixture
	f.running.Go(func() {})
}

func TestStartMethod(t *testing.T) {
	var f fixture
	f.start()
}

func TestParallel(t *testing.T) { t.Parallel() }

func TestTimeAfterFunc(t *testing.T) { time.AfterFunc(time.Second, func() {}) }

func TestContextAfterFunc(t *testing.T) { context.AfterFunc(context.Background(), func() {}) }

func TestCrossPackage(t *testing.T) { helper.Spawn(func() {}) }

func TestCrossPackageIndirect(t *testing.T) { helper.Indirect(func() {}) }

// ut:race
func TestDirective(t *testing.T) {}

//ut:race
func TestDirectiveNoSpace(t *testing.T) {}

// TestMentionsDirective explains ut:race in prose; that is not the directive.
func TestMentionsDirective(t *testing.T) {}

// Cycle: cycleA is in progress when cycleB reaches it, so cycleB's first
// result is incomplete. TestCycleB must still find cycleA's goroutine.
func TestCycleA(t *testing.T) { cycleA(0) }

func TestCycleB(t *testing.T) { cycleB(0) }

func cycleA(n int) {
	if n > 0 {
		cycleB(n - 1)
	}
	go func() {}()
}

func cycleB(n int) { cycleA(n) }

type fixture struct{ running sync.WaitGroup }

func (f *fixture) start() { f.running.Go(func() {}) }

func sequentialHelper() {}

func waitGroupHelper() {
	var wg sync.WaitGroup
	wg.Wait()
}
