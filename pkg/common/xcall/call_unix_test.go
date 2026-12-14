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

//go:build linux || darwin

package xcall

import (
	"runtime"
	"testing"

	"github.com/ebitengine/purego"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// libc resolves the libc functions the call tests use.
func libc(t testing.TB, names ...string) []uintptr {
	lib := "libc.so.6"
	if runtime.GOOS == "darwin" {
		lib = "/usr/lib/libSystem.B.dylib"
	}
	h, err := purego.Dlopen(lib, purego.RTLD_NOW|purego.RTLD_GLOBAL)
	require.NoError(t, err)
	fns := make([]uintptr, len(names))
	for i, n := range names {
		fns[i], err = purego.Dlsym(h, n)
		require.NoError(t, err)
	}
	return fns
}

func TestCFrameLayout(t *testing.T) {
	i, p, r := cFrameLayout()
	require.Equal(t, [3]uintptr{8, 56, 104}, [3]uintptr{i, p, r}, "call_*.s offsets")
}

// Six arguments in order, a pointer to Go stack memory, and no allocation.
func TestCallC(t *testing.T) {
	fns := libc(t, "mmap", "munmap", "memset", "memcpy", "malloc", "free")
	mmap, munmap, memset, memcpy, malloc, free := fns[0], fns[1], fns[2], fns[3], fns[4], fns[5]

	const protRW, mapPrivateAnon = unix.PROT_READ | unix.PROT_WRITE, unix.MAP_PRIVATE | unix.MAP_ANON
	p := callC(mmap, Int(0), Int(4096), Int(protRW), Int(mapPrivateAnon), Int(-1), Int(0))
	require.NotEqual(t, ^uintptr(0), p, "mmap failed: arguments out of order")
	require.Zero(t, callC(munmap, Int(p), Int(4096)))

	var src, dst [16]byte
	callC(memset, Ptr(&src), Int('x'), Int(len(src)))
	callC(memcpy, Ptr(&dst), Ptr(&src), Int(len(dst)))
	require.Equal(t, [16]byte{'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x', 'x'}, dst)

	allocs := testing.AllocsPerRun(1000, func() {
		callC(free, Int(callC(malloc, Int(4096))))
		var buf [64]byte
		callC(memset, Ptr(&buf), Int(0), Int(len(buf)))
	})
	require.Zero(t, allocs)
}

// malloc+free through callC, against purego.SyscallN.
func BenchmarkCallC(b *testing.B) {
	fns := libc(b, "malloc", "free")
	malloc, free := fns[0], fns[1]
	b.Run("callC", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			callC(free, Int(callC(malloc, Int(4096))))
		}
	})
	b.Run("callC-parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				callC(free, Int(callC(malloc, Int(4096))))
			}
		})
	})
	b.Run("purego.SyscallN", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			r, _, _ := purego.SyscallN(malloc, 4096)
			purego.SyscallN(free, r)
		}
	})
}
