// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package xcall

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/ebitengine/purego"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// hookCounts reads how often the test kernels' _init and _free hooks ran.
func hookCounts(t *testing.T) (inits, frees, badFrees int64) {
	t.Helper()
	p, err := purego.Dlsym(sdk.loaded.Load().handle, "XCall_test_hook_counts")
	require.NoError(t, err)
	callC(p, Ptr(&inits), Ptr(&frees), Ptr(&badFrees))
	return
}

// callsOf runs an instance of XCall_test_calls over n rows and returns the
// number it reports: its calls so far on the instance.
func callsOf(t *testing.T, nat *Native, out []Vector, n int) int64 {
	t.Helper()
	out[0].SetOutput(types.T_int64.ToType(), n)
	require.NoError(t, nat.Call(context.Background(), nil, out))
	vals := out[0].Int64s(n)
	require.Len(t, vals, n)
	for _, v := range vals {
		require.Equal(t, vals[0], v)
	}
	return vals[0]
}

// The hooks bracket an instance: _init before its first call, _free once
// when Reset or Free closes it; the state _init made lives across calls.
func TestNativeInstanceLifecycle(t *testing.T) {
	mustLoad(t)
	f, err := Lookup("test_calls", "C")
	require.NoError(t, err)
	inits0, frees0, _ := hookCounts(t)

	nat := NewNative(f)
	out := make([]Vector, 1)
	require.Zero(t, nat.RetainedBytes())
	for want := int64(1); want <= 3; want++ {
		require.Equal(t, want, callsOf(t, nat, out, 100))
	}
	inits, frees, _ := hookCounts(t)
	require.Equal(t, inits0+1, inits, "one _init per instance")
	require.Equal(t, frees0, frees)
	require.NotZero(t, nat.RetainedBytes())

	// Reset closes the instance but keeps the output buffers.
	dataCap := out[0].DataCap
	nat.Reset()
	_, frees, _ = hookCounts(t)
	require.Equal(t, frees0+1, frees)
	require.Equal(t, dataCap, out[0].DataCap)
	nat.Reset() // closing a closed instance does nothing
	_, frees, _ = hookCounts(t)
	require.Equal(t, frees0+1, frees)

	// The next call opens a new instance with fresh state.
	require.Equal(t, int64(1), callsOf(t, nat, out, 10))
	inits, _, _ = hookCounts(t)
	require.Equal(t, inits0+2, inits)

	nat.Free()
	nat.Free()
	inits, frees, _ = hookCounts(t)
	require.Equal(t, inits0+2, inits)
	require.Equal(t, frees0+2, frees)
	require.Equal(t, Vector{}, out[0], "Free releases the outputs")
	require.Zero(t, nat.RetainedBytes())
}

// A failed _init is the call's error, and _free never runs for it.
func TestNativeInitFailure(t *testing.T) {
	mustLoad(t)
	f, err := Lookup("test_badinit", "C")
	require.NoError(t, err)
	_, _, bad0 := hookCounts(t)

	nat := NewNative(f)
	err = nat.Call(context.Background(), nil, nil)
	require.ErrorContains(t, err, "xcall XCall_test_badinit init failed (99): test failure: init refused")
	require.Zero(t, nat.ctx, "no instance is open after a failed init")
	nat.Reset()
	nat.Free()
	_, _, bad := hookCounts(t)
	require.Equal(t, bad0, bad)
}

// A cancel of the statement's context reaches a running call through its
// context's flag; once the instance is closed, a cancel no longer touches it.
func TestNativeCancel(t *testing.T) {
	mustLoad(t)
	f, err := Lookup("test_wait_cancel", "C")
	require.NoError(t, err)
	nat := NewNative(f)
	defer nat.Free()

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	start := time.Now()
	err = nat.Call(ctx, nil, nil)
	require.True(t, errors.Is(err, context.Canceled), "%v", err)
	require.Less(t, time.Since(start), 5*time.Second)

	// A context that is cancelled after the instance closed.
	calls, err := Lookup("test_calls", "C")
	require.NoError(t, err)
	nat.SetFunc(calls)
	ctx2, cancel2 := context.WithCancel(context.Background())
	out := make([]Vector, 1)
	out[0].SetOutput(types.T_int64.ToType(), 4)
	require.NoError(t, nat.Call(ctx2, nil, out))
	nat.Reset()
	cancel2()
}

// The message is bounded by the context's buffer, and a reported message is
// cleared, so the next failure does not repeat it.
func TestNativeMessage(t *testing.T) {
	mustLoad(t)
	f, err := Lookup("test_fail", "C")
	require.NoError(t, err)
	mp := mpool.MustNewZero()
	src := buildVec(t, types.T_int64.ToType(), 1, func(int) (any, bool) { return int64(5000), false }, mp)
	defer src.Free(mp)

	nat := NewNative(f)
	defer nat.Free()
	in := make([]Vector, 1)
	keep := in[0].SetInput(src)
	err = nat.Call(context.Background(), in, nil)
	runtime.KeepAlive(keep)
	require.Error(t, err)
	require.Contains(t, err.Error(), strings.Repeat("x", contextErrCap-1))
	require.NotContains(t, err.Error(), strings.Repeat("x", contextErrCap))
	cc := contextAt(nat.ctx)
	require.Zero(t, *(*byte)(cptr(cc.err)), "the message is cleared once reported")

	err = nat.Call(context.Background(), nil, nil)
	require.ErrorContains(t, err, "test failure: injected detail")
	require.NotContains(t, err.Error(), "xx")

	// A message without its NUL is read up to the buffer's end, no further.
	unterminated := buildVec(t, types.T_int64.ToType(), 1, func(int) (any, bool) { return int64(-1), false }, mp)
	defer unterminated.Free(mp)
	keep = in[0].SetInput(unterminated)
	err = nat.Call(context.Background(), in, nil)
	runtime.KeepAlive(keep)
	require.Error(t, err)
	require.True(t, strings.HasSuffix(err.Error(), ": "+strings.Repeat("y", contextErrCap)), "%.80s...", err.Error())
}

// Outputs other than the last call's release the last call's buffers: the
// instance never loses track of memory it holds.
func TestNativeOutputsReplaced(t *testing.T) {
	mustLoad(t)
	f, err := Lookup("test_calls", "C")
	require.NoError(t, err)
	nat := NewNative(f)
	defer nat.Free()
	first := make([]Vector, 1)
	callsOf(t, nat, first, 100)
	require.NotZero(t, first[0].DataCap)

	second := make([]Vector, 1)
	callsOf(t, nat, second, 100)
	require.Equal(t, Vector{}, first[0], "the first outputs were released")
	require.Equal(t, RetainedBytes(second)+uint64(unsafe.Sizeof(cContext{}))+contextErrCap, nat.RetainedBytes())

	// a call with no outputs releases them too
	in := []Vector{}
	_ = nat.Call(context.Background(), in, nil)
	require.Equal(t, Vector{}, second[0])
}

// The Go mirror of XCContext matches the SDK's (also checked at Load).
func TestContextLayout(t *testing.T) {
	var c cContext
	require.Equal(t, uintptr(80), unsafe.Sizeof(c))
	require.Equal(t, uintptr(16), unsafe.Offsetof(c.user))
	require.Equal(t, uintptr(24), unsafe.Offsetof(c.cancelled))
	require.Equal(t, uintptr(32), unsafe.Offsetof(c.err))
	require.Equal(t, uintptr(40), unsafe.Offsetof(c.errCap))
}
