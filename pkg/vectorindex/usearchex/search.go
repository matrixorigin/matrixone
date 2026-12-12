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

/*
// libmo (cgo/usearchex.c, linked via CGO_LDFLAGS) and its native dependencies.
// This package is libmo's only Go caller, so it owns that link closure; the
// mo-cgo-test wrapper reads these flags.
#cgo LDFLAGS: -lm
#cgo LDFLAGS: -L${SRCDIR}/../../../thirdparties/install/lib -Wl,-rpath,${SRCDIR}/../../../thirdparties/install/lib -lusearch_c
#include <stdlib.h>
#include <string.h>
#include "../../../cgo/usearchex.h"
*/
import "C"
import (
	"runtime"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	usearch "github.com/unum-cloud/usearch/golang"
)

// FilteredSearchUnsafeWithMembership runs a usearch search that keeps only the
// candidate keys present in the doc_id membership filter f. f must be built in C
// memory (docfilter.CMembershipOf: cbitmap, sorted64 or bloom); the C
// predicate tests each candidate key through its handle and kind. A nil filter
// passes all keys. With exact and a cbitmap, sorted64 or paged bitmap filter, the keys of
// the filter are measured instead of every indexed key; equal distances are then
// ordered by ascending key.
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
	var errorMessage *C.char

	if index.GetHandle() == nil {
		panic("index is uninitialized")
	}
	handle := C.usearch_index_t(index.GetHandle())

	if query == nil {
		return nil, nil, moerr.NewInternalErrorNoCtx("query pointer cannot be nil")
	}

	if limit == 0 {
		return []usearch.Key{}, []float32{}, nil
	}

	// The filter's C handle + kind. A nil filter means "unfiltered" and leaves the
	// handle NULL (the C predicate keeps all); an unusable non-nil filter is an error.
	membership, err := docfilter.CMembershipOf(f)
	if err != nil {
		return nil, nil, err
	}
	fptr, kind := membership.Handle, C.int(membership.Kind)

	keys = make([]usearch.Key, limit)
	distances = make([]float32, limit)

	conf := index.GetConfig()
	var resultCount uint
	if exact && allowByKeys && byKeys(membership, conf) {
		resultCount = uint(C.usearchex_exact_search_by_keys(
			handle,
			query,
			C.usearch_scalar_kind_t(conf.Quantization.CValue()),
			C.usearch_metric_kind_t(conf.Metric.CValue()),
			C.size_t(limit),
			fptr,
			kind,
			(*C.usearch_key_t)(&keys[0]),
			(*C.usearch_distance_t)(&distances[0]),
			(*C.usearch_error_t)(&errorMessage)))
	} else {
		resultCount = uint(C.usearchex_filtered_search_with_membership(
			handle,
			query,
			C.usearch_scalar_kind_t(conf.Quantization.CValue()),
			C.size_t(limit),
			fptr,
			kind,
			cExact(exact),
			(*C.usearch_key_t)(&keys[0]),
			(*C.usearch_distance_t)(&distances[0]),
			(*C.usearch_error_t)(&errorMessage)))
	}

	if errorMessage != nil {
		return nil, nil, moerr.NewInternalErrorNoCtx(C.GoString(errorMessage))
	}

	runtime.KeepAlive(f)
	keys = keys[:resultCount]
	distances = distances[:resultCount]
	if err := metric.CheckFiniteDists(distances, "vector index search"); err != nil {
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

func cExact(exact bool) C.int {
	if exact {
		return 1
	}
	return 0
}
