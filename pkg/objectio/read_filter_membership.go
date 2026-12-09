// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objectio

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// ReadFilterMembership combines the existing PK search with an exact integer
// membership filter. It borrows the reader's filter; it neither retains nor
// frees it. Cached vectors stay inside ObjectIO and only the row bitmap escapes.
type ReadFilterMembership struct {
	pk     *ReadFilterSearch
	member docfilter.MembershipFilter
}

// NewReadFilterMembership only admits concrete read-only implementations.
// Accepting an arbitrary TestVector implementation would let a callback mutate
// or retain the sealed cache backing. Unsupported filters use the old snapshot
// path. A nil pk means that there is no additional primary-key predicate.
func NewReadFilterMembership(pk *ReadFilterSearch, member docfilter.MembershipFilter) *ReadFilterMembership {
	switch member.(type) {
	case *docfilter.CbitmapFilter, *docfilter.Sorted64Filter, *docfilter.CRoaringFilter, *docfilter.CSorted64Filter,
		*docfilter.CPagedBitmapFilter:
	default:
		return nil
	}
	if !member.Valid() {
		return nil
	}
	return &ReadFilterMembership{pk: pk, member: member}
}

// search sets in out, which covers the block's rows, the rows that pass the
// PK search (when there is one) and the membership filter.
func (s *ReadFilterMembership) search(vectors []*vector.Vector, sorted bool, out *bitmap.Bitmap) {
	rowCount := vectors[0].Length()
	if s.pk != nil {
		s.pk.search(vectors[0], sorted, out)
		if out.IsEmpty() {
			return
		}
	}
	memberVector := vectors[0]
	if len(vectors) > 1 && vectors[1].Length() != 0 {
		if vectors[1].Length() != rowCount {
			// Fail open: keep the PK search's rows, or every row without one.
			if s.pk == nil {
				out.AddRange(0, uint64(rowCount))
			}
			return
		}
		memberVector = vectors[1]
	}
	hits := s.member.TestVector(memberVector, nil)
	if len(hits) != rowCount {
		if s.pk == nil {
			out.AddRange(0, uint64(rowCount))
		}
		return
	}
	if s.pk == nil {
		for row, hit := range hits {
			if hit != 0 {
				out.Add(uint64(row))
			}
		}
		return
	}
	itr := out.IteratorValue()
	for itr.HasNext() {
		if row := itr.Next(); hits[row] == 0 {
			out.Remove(row)
		}
	}
}
