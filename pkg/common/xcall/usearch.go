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
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// UsearchSearch is XCUsearchSearch (cgo/xcall/xcall_usearch.h): one usearch
// filtered search. Index and Filter are C memory; it holds no Go pointers.
type UsearchSearch struct {
	Index      unsafe.Pointer // usearch_index_t
	Filter     unsafe.Pointer // membership handle, or nil to keep every key
	QueryKind  int64          // usearch_scalar_kind_t of the query
	FilterKind int64          // MO_MEMBERSHIP_* (cgo/membership.h)
	Exact      int64          // non-zero scans every key instead of the graph
	Count      uint64         // slots in keys and distances
	found      uint64
	err        uintptr // usearch's message, 0 on success
}

func errNoUsearchSearch() error {
	return moerr.NewInternalErrorNoCtx("xcall: the loaded SDK has no XCUsearch_FilteredSearch")
}

// UsearchFilteredSearch runs s in the SDK: usearch searches s.Index for the
// len(keys) nearest keys to query, and tests every candidate against the
// membership in C. It returns how many keys it found; keys and distances
// hold them. keys and distances must have the same, non-zero length.
//
// A process that has not loaded the SDK (an embedded service, a test) loads
// it from the default places on first use.
func UsearchFilteredSearch(s *UsearchSearch, query unsafe.Pointer, keys []uint64, distances []float32) (int, error) {
	if len(keys) == 0 || len(keys) != len(distances) {
		return 0, moerr.NewInternalErrorNoCtx("xcall: usearch search needs result slots")
	}
	f := sdk.loaded.Load()
	if f == nil {
		LoadAtStartup(Config{})
		if f = sdk.loaded.Load(); f == nil {
			sdk.mu.Lock()
			defer sdk.mu.Unlock()
			return 0, notLoaded()
		}
	}
	if f.usearchSearch == 0 {
		return 0, errNoUsearchSearch()
	}
	s.Count = uint64(len(keys))
	s.found, s.err = 0, 0
	// The SDK refuses a struct of another size rather than write into it.
	rc := callC(f.usearchSearch, Ptr(s), Int(unsafe.Sizeof(*s)), Arg{p: query}, Ptr(&keys[0]), Ptr(&distances[0]))
	if int32(rc) != 0 {
		return 0, moerr.NewInternalErrorNoCtx("xcall: the loaded SDK's XCUsearchSearch layout differs from this binary's")
	}
	if s.err != 0 {
		return 0, moerr.NewInternalErrorNoCtx(goString(s.err))
	}
	return int(min(s.found, s.Count)), nil
}
