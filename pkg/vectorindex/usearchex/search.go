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
// memory (docfilter.CMembershipOf: cbitmap, sorted64 or bloom). The search runs
// in the XCall SDK (cgo/xcall/usearch_search.c), which tests each candidate key
// in C through the filter's handle and kind. A nil filter passes all keys.
func FilteredSearchUnsafeWithMembership(
	index *usearch.Index,
	query unsafe.Pointer,
	limit uint,
	f docfilter.MembershipFilter,
	exact bool,
) (keys []usearch.Key, distances []float32, err error) {
	handle := unsafe.Pointer(index.GetHandle())
	if handle == nil {
		panic("index is uninitialized")
	}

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

	keys = make([]usearch.Key, limit)
	distances = make([]float32, limit)
	search := xcall.UsearchSearch{
		Index:      handle,
		Filter:     membership.Handle,
		QueryKind:  int64(index.GetConfig().Quantization.CValue()),
		FilterKind: int64(membership.Kind),
	}
	if exact {
		search.Exact = 1
	}
	found, err := xcall.UsearchFilteredSearch(&search, query, keys, distances)
	runtime.KeepAlive(f)
	if err != nil {
		return nil, nil, err
	}
	keys = keys[:found]
	distances = distances[:found]
	if err := metric.CheckFiniteDists(distances, "vector index search"); err != nil {
		return nil, nil, err
	}
	return keys, distances, nil
}
