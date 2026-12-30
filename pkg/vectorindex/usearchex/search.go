// Copyright 2021 Matrix Origin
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

package usearchex

import (
	"runtime"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	usearch "github.com/unum-cloud/usearch/golang"
)

// FilteredSearchUnsafeWithMembership runs a usearch search that keeps only the
// candidate keys present in the doc_id membership filter f. f must be built in C
// memory (docfilter.CMembershipOf: cbitmap, sorted64, paged bitmap or bloom). The
// search runs in the XCall SDK (cgo/xcall/usearch_search.c), which tests each
// candidate key in C through the filter's handle and kind. A nil filter passes all
// keys. With exact and a cbitmap, sorted64 or paged bitmap filter, the keys of the
// filter are measured instead of every indexed key; equal distances are then ordered
// by ascending key.
func FilteredSearchUnsafeWithMembership(
	index *usearch.Index,
	query unsafe.Pointer,
	limit uint,
	f docfilter.MembershipFilter,
	exact bool,
) (keys []usearch.Key, distances []float32, err error) {
	return filteredSearch(index, query, limit, f, exact, true)
}

// filteredSearch is FilteredSearchUnsafeWithMembership; without allowByKeys an exact
// search tests every indexed key against f.
func filteredSearch(
	index *usearch.Index,
	query unsafe.Pointer,
	limit uint,
	f docfilter.MembershipFilter,
	exact bool,
	allowByKeys bool,
) (keys []usearch.Key, distances []float32, err error) {
	return searchInto(index, query, limit, f, exact, allowByKeys, xcall.UsearchFilteredSearch, metric.CheckFiniteDists)
}

var l2Mode = func() xcall.UsearchL2Mode {
	var mode xcall.UsearchL2Mode
	if metric.L2Float64SIMD() {
		mode |= xcall.UsearchL2SIMD
	}
	if runtime.GOARCH == "amd64" {
		// GOAMD64=v3/v4 normally fuse the second square, independently of
		// AVX-512. Probe the compiled SQL kernel once, including non-SIMD
		// builds. Separate rounding gives 1.1600000000000001 instead.
		sq, err := metric.L2DistanceSq([]float64{1, 0.4}, []float64{0, 0})
		if err == nil && sq == 1.16 {
			mode |= xcall.UsearchL2FMA
		}
	}
	return mode
}()

// FilteredSearch64 uses the same membership and exact-search selection as
// FilteredSearchUnsafeWithMembership, with double scores. Floating IP returns -dot, byte IP returns 1-dot.
func FilteredSearch64(index *usearch.Index, query unsafe.Pointer, limit uint, f docfilter.MembershipFilter, exact bool) ([]usearch.Key, []float64, error) {
	// Match the active SQL reduction before native top-k discards any keys.
	// Never widen the per-round budget to repair a rounded cutoff.
	search := func(s *xcall.UsearchSearch, q unsafe.Pointer, keys []uint64, scores []float64) (int, error) {
		return xcall.UsearchFilteredSearch64(s, q, keys, scores, l2Mode)
	}
	return searchInto(index, query, limit, f, exact, true, search, metric.CheckFiniteDists64)
}

func searchInto[D float32 | float64](
	index *usearch.Index, query unsafe.Pointer, limit uint, f docfilter.MembershipFilter, exact, allowByKeys bool,
	searchFn func(*xcall.UsearchSearch, unsafe.Pointer, []uint64, []D) (int, error),
	check func([]D, string) error,
) (keys []usearch.Key, distances []D, err error) {
	search := newSearch(index)
	if search.Index == nil {
		panic("index is uninitialized")
	}

	if query == nil {
		return nil, nil, moerr.NewInternalErrorNoCtx("query pointer cannot be nil")
	}

	if limit == 0 {
		return []usearch.Key{}, []D{}, nil
	}

	// The filter's C handle + kind. A nil filter means "unfiltered" and leaves the
	// handle NULL (the C predicate keeps all); an unusable non-nil filter is an error.
	membership, err := docfilter.CMembershipOf(f)
	if err != nil {
		return nil, nil, err
	}

	keys = make([]usearch.Key, limit)
	distances = make([]D, limit)
	conf := index.GetConfig()
	search.Filter = membership.Handle
	search.FilterKind = int64(membership.Kind)
	if exact {
		search.Exact = 1
		if allowByKeys && byKeys(membership, conf) {
			search.Exact = xcall.UsearchExactByKeys
			search.MetricKind = int64(conf.Metric.CValue())
		}
	}
	found, err := searchFn(&search, query, keys, distances)
	runtime.KeepAlive(f)
	if err != nil {
		return nil, nil, err
	}
	keys = keys[:found]
	distances = distances[:found]
	if err := check(distances, "vector index search"); err != nil {
		return nil, nil, err
	}
	return keys, distances, nil
}

// byKeys reports whether an exact search iterates the keys of membership instead of
// the nodes of the index: membership is a cbitmap, sorted64 or paged bitmap, the index
// holds one vector per key and its scalar kind is one usearch_get reads.
func byKeys(membership docfilter.CMembership, conf usearch.IndexConfig) bool {
	if membership.Handle == nil || conf.Multi {
		return false
	}
	switch membership.Kind {
	case docfilter.TagCbitmap, docfilter.TagSorted64, docfilter.TagPagedBitmap:
	default:
		return false
	}
	switch conf.Quantization {
	case usearch.F64, usearch.F32, usearch.BF16, usearch.F16, usearch.I8, usearch.U8:
		return true
	default:
		return false
	}
}

func newSearch(index *usearch.Index) xcall.UsearchSearch {
	return xcall.UsearchSearch{
		Index:     unsafe.Pointer(index.GetHandle()),
		QueryKind: int64(index.GetConfig().Quantization.CValue()),
	}
}

// GetVector reads the stored candidate without a float32 conversion.
func GetVector[T float32 | float64 | ~uint16](index *usearch.Index, key usearch.Key, dst []T) error {
	if index == nil {
		return moerr.NewInternalErrorNoCtx("usearch index is nil")
	}
	if len(dst) == 0 || uint(len(dst)) != index.GetConfig().Dimensions {
		return moerr.NewInternalErrorNoCtx("usearch dimension not match")
	}
	search := newSearch(index)
	err := xcall.UsearchGet(&search, key, dst)
	runtime.KeepAlive(index)
	return err
}
