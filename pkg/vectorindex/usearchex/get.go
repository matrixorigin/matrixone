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

package usearchex

// #include <usearch.h>
import "C"

import (
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	usearch "github.com/unum-cloud/usearch/golang"
)

// GetVector reads a single HNSW candidate into reusable storage. The Go
// binding's Index.Get always narrows to float32, even for a float64 index.
func GetVector[T float32 | float64](index *usearch.Index, key usearch.Key, dst []T) error {
	if index == nil || index.GetHandle() == nil {
		return moerr.NewInternalErrorNoCtx("usearch index is nil")
	}
	dim, err := index.Dimensions()
	if err != nil {
		return err
	}
	if dim == 0 || uint(len(dst)) != dim {
		return moerr.NewInternalErrorNoCtx("usearch dimension not match")
	}
	kind := C.usearch_scalar_kind_t(C.usearch_scalar_f32_k)
	if _, ok := any(dst).([]float64); ok {
		kind = C.usearch_scalar_f64_k
	}
	var msg C.usearch_error_t
	found := C.usearch_get(C.usearch_index_t(unsafe.Pointer(index.GetHandle())), C.usearch_key_t(key),
		1, unsafe.Pointer(&dst[0]), kind, &msg)
	if msg != nil {
		return moerr.NewInternalErrorNoCtx(C.GoString((*C.char)(msg)))
	}
	if found != 1 {
		return moerr.NewInternalErrorNoCtx("usearch candidate vector not found")
	}
	return nil
}
