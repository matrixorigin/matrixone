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

package docfilter

import (
	"context"
	"math"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// NewForCKeys builds one exact native membership from the complete payload,
// for a consumer that tests it from C or C++ (usearch, cuVS). Global
// cardinality/range choose the representation once; no whole-build Vector is
// needed. The caller owns a payload reference until return.
func NewForCKeys(ctx context.Context, keys *keycodec.KeyPayload, admission MemoryAdmission) (MembershipFilter, error) {
	if keys == nil {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: missing runtime keys")
	}
	if keys.ChunkCount() == 1 {
		var filter MembershipFilter
		err := keys.Visit(ctx, func(v *vector.Vector) (err error) { filter, err = NewForC(v, admission); return err })
		return filter, err
	}
	var rng integerRange
	err := keys.Visit(ctx, func(v *vector.Vector) error {
		r, ok := integerValueRange(v)
		if !ok {
			return moerr.NewInvalidInputNoCtx("docfilter: C membership needs integer keys")
		}
		if r.count == 0 {
			return nil
		}
		if rng.count == 0 {
			rng = r
			return nil
		}
		rng.count += r.count
		rng.min = min(rng.min, r.min)
		rng.max = max(rng.max, r.max)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return buildNativeMembership(rng, keys.Rows(), func(fn func(*vector.Vector)) error {
		return keys.Visit(ctx, func(v *vector.Vector) error { fn(v); return nil })
	}, admission)
}

// NewForC builds the exact membership of an integer key vector in native
// memory, for a consumer that tests it from C or C++ (usearch, cuVS): a
// cbitmap when its span bitmap is eligible, else a sorted64 array. The size is
// reserved with admission before the build and released when the filter is
// freed.
func NewForC(v *vector.Vector, admission MemoryAdmission) (MembershipFilter, error) {
	rng, ok := integerValueRange(v)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("docfilter: C membership needs integer keys")
	}
	return buildNativeMembership(rng, rng.count, func(fn func(*vector.Vector)) error {
		fn(v)
		return nil
	}, admission)
}

// buildNativeMembership builds the cbitmap or sorted64 of the keys visit
// yields, which span rng and number at most rows.
func buildNativeMembership(rng integerRange, rows uint64, visit func(func(*vector.Vector)) error, admission MemoryAdmission) (MembershipFilter, error) {
	if base, nbits, ok := cbitmapSpan(rng, cbitmapBitCapForCount(rng.count), CbitmapUseOffset); ok && rng.count != 0 {
		size, ok := cbitmapPayloadBytes(nbits)
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx("docfilter: membership size overflow")
		}
		release, err := acquireMemory(admission, int64(size))
		if err != nil {
			return nil, err
		}
		f, err := newCbitmapFilter(base, nbits, release)
		if err != nil {
			if release != nil {
				release()
			}
			return nil, err
		}
		if err = visit(func(v *vector.Vector) { eachIntegerKey(v, f.set) }); err != nil {
			f.Free()
			return nil, err
		}
		return f, nil
	}
	sortedBytes, ok := csorted64BuildUpperBound(rows)
	if !ok {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: membership size overflow")
	}
	release, err := acquireMemory(admission, sortedBytes)
	if err != nil {
		return nil, err
	}
	f, err := newNativeSorted64Filter(rows, release)
	if err != nil {
		if release != nil {
			release()
		}
		return nil, err
	}
	words := nativeWords(f.data)
	n := 0
	err = visit(func(v *vector.Vector) {
		eachIntegerKey(v, func(k uint64) {
			if uint64(n) < rows {
				words[1+n] = k
				n++
			}
		})
	})
	if err != nil {
		f.Free()
		return nil, err
	}
	f.finish(n)
	return f, nil
}

// csorted64BuildUpperBound is the native allocation of a sorted64 membership
// over rows physical rows: the count word and one word per row.
func csorted64BuildUpperBound(rows uint64) (int64, bool) {
	if rows > uint64(math.MaxInt64/8)-1 {
		return 0, false
	}
	return int64((rows + 1) * 8), true
}

// VectorVisitor calls fn on each key vector of a key set, stopping at its first error.
type VectorVisitor func(fn func(*vector.Vector) error) error

// NewForCVectors builds the exact native set of the integer keys of vecs, which may
// repeat keys and hold NULLs. distinct, when non-zero, is the number of distinct
// non-NULL keys; it chooses the representation as for that many unique keys.
func NewForCVectors(ctx context.Context, vecs []*vector.Vector, distinct uint64, admission MemoryAdmission) (MembershipFilter, error) {
	var rng integerRange
	rows := uint64(0)
	for _, v := range vecs {
		r, ok := integerValueRange(v)
		if !ok {
			return nil, moerr.NewInvalidInputNoCtx("docfilter: C membership needs integer keys")
		}
		if r.count == 0 {
			continue
		}
		rows += r.count
		if rng.count == 0 {
			rng = r
			continue
		}
		rng.count += r.count
		rng.min = min(rng.min, r.min)
		rng.max = max(rng.max, r.max)
	}
	if distinct != 0 && rng.count != 0 {
		rng.count = min(rng.count, distinct)
	}
	return buildNativeMembership(rng, rows, func(fn func(*vector.Vector)) error {
		for _, v := range vecs {
			if err := ctx.Err(); err != nil {
				return err
			}
			fn(v)
		}
		return nil
	}, admission)
}

// ExactKeyCount returns the number of keys of a *CbitmapFilter, *Sorted64Filter or
// *CPagedBitmapFilter.
func ExactKeyCount(f MembershipFilter) (uint64, error) {
	switch t := f.(type) {
	case *CbitmapFilter:
		if !t.Valid() {
			return 0, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		n := uint64(0)
		for _, w := range t.words {
			n += uint64(bits.OnesCount64(w))
		}
		return n, nil
	case *Sorted64Filter:
		if !t.Valid() {
			return 0, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		return uint64(t.cardinality()), nil
	case *CPagedBitmapFilter:
		if !t.Valid() {
			return 0, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		return t.count(), nil
	default:
		return 0, moerr.NewInternalErrorNoCtxf("docfilter: membership %T has no key count", f)
	}
}
