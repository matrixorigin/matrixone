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
	"context"
	"math"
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
	keys, distances, err = searchInto(index, query, limit, f, exact, allowByKeys, xcall.UsearchFilteredSearch)
	if err != nil {
		return nil, nil, err
	}
	if err := metric.CheckFiniteDists(distances, "vector index search"); err != nil {
		return nil, nil, err
	}
	return keys, distances, nil
}

// FilteredCandidates64 returns native candidates for SQL rescoring. Floating
// IP returns -dot, byte IP returns 1-dot. F64 L2 may return more than limit
// when the native reduction cannot reliably separate the kth and next score.
func FilteredCandidates64(ctx context.Context, index *usearch.Index, query unsafe.Pointer, limit, count uint, f docfilter.MembershipFilter, exact bool) ([]usearch.Key, []float64, error) {
	cfg := index.GetConfig()
	probe := limit
	if cfg.Metric == usearch.L2sq && cfg.Quantization == usearch.F64 && limit > 0 && limit < count {
		probe++
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		keys, scores, err := searchInto(index, query, probe, f, exact, true, xcall.UsearchFilteredSearch64)
		if err != nil {
			return nil, nil, err
		}
		if uint(len(scores)) > limit {
			end := limit
			cut := scores[limit-1]
			// Both kernels sum nonnegative squares of the same differences.
			// Allow n rounding steps per reduction, with slack for products,
			// comparison in both directions and gradual underflow. A zero
			// native sum means every square individually rounded to zero.
			tolerance := 8 * float64(cfg.Dimensions) * (cut*0x1p-52 + math.SmallestNonzeroFloat64)
			for cut > 0 && end < uint(len(scores)) && scores[end]-cut <= tolerance {
				end++
			}
			// A full page can end inside the ambiguous group. Grow only
			// until a separating score, exhaustion, or the shard size.
			if end == probe && probe < count {
				probe += min(probe, count-probe)
				continue
			}
			keys, scores = keys[:end], scores[:end]
		}
		if err := metric.CheckFiniteDists64(scores, "vector index search"); err != nil {
			return nil, nil, err
		}
		return keys, scores, nil
	}
}

func searchInto[D float32 | float64](
	index *usearch.Index, query unsafe.Pointer, limit uint, f docfilter.MembershipFilter, exact, allowByKeys bool,
	searchFn func(*xcall.UsearchSearch, unsafe.Pointer, []uint64, []D) (int, error),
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
	return keys[:found], distances[:found], nil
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
