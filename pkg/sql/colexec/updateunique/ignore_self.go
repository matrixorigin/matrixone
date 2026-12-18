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

package updateunique

import (
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// IgnoreSelfReferences arbitrates unique keys and optional self-referencing
// foreign keys in one ordered stream, including across batches.
// A rejected row must neither supply a parent nor consume a unique key.
type IgnoreSelfReferences struct {
	ForeignKeys         int
	ExternalForeignKeys int
	Observe             func(ordinal int64, duplicate bool) error
	ReportDuplicate     func(ordinal int64, key int, value *vector.Vector, row int)
	Duplicates          uint64
	sets                []*updateKeyLedger
	buf                 *batch.Batch
	alloc               *updateKeyLedgerAllocations
}

func (s *IgnoreSelfReferences) reset(proc *process.Process) {
	for _, set := range s.sets {
		set.close(proc.Mp())
	}
	if s.buf != nil {
		s.buf.Clean(proc.Mp())
	}
	s.buf, s.sets, s.alloc, s.Duplicates = nil, nil, nil, 0
}

// The private projection suffix contains an ordinal, external parent marks,
// one (satisfied, serialized child, serialized parent) triple per self FK, then a snapshot
// hit and a candidate for each unique key. See ignoreSelfPlan.admit.
func (s *IgnoreSelfReferences) filter(proc *process.Process, account *mpool.AllocationAccount, b *batch.Batch, pos int) (*batch.Batch, error) {
	self := pos + 1 + s.ExternalForeignKeys
	base := self + 3*s.ForeignKeys
	if base > len(b.Vecs) || (len(b.Vecs)-base)%2 != 0 {
		return nil, moerr.NewInternalErrorNoCtx("invalid self reference projection")
	}
	for _, v := range b.Vecs[pos:] {
		if v == nil || v.Length() != b.RowCount() {
			return nil, moerr.NewInternalErrorNoCtx("invalid self reference column")
		}
	}
	ordinal := b.Vecs[pos]
	if ordinal.GetType().Oid != types.T_int64 || ordinal.HasNull() {
		return nil, moerr.NewInternalErrorNoCtx("invalid self reference ordinal")
	}
	external := b.Vecs[pos+1 : self]
	refs, keys := b.Vecs[self:base], b.Vecs[base:]
	for _, mark := range external {
		if mark.GetType().Oid != types.T_bool {
			return nil, moerr.NewInternalErrorNoCtx("invalid foreign-key parent marker")
		}
	}
	for i := 0; i < len(refs); i += 3 {
		if refs[i].GetType().Oid != types.T_bool || !refs[i+1].GetType().IsVarlen() || !refs[i+2].GetType().IsVarlen() {
			return nil, moerr.NewInternalErrorNoCtx("invalid self reference key")
		}
	}
	for i := 0; i < len(keys); i += 2 {
		if keys[i].GetType().Oid != types.T_bool {
			return nil, moerr.NewInternalErrorNoCtx("invalid stored conflict marker")
		}
	}

	n := s.ForeignKeys + len(keys)/2
	if s.sets == nil {
		var err error
		s.alloc, err = newUpdateKeyLedgerAllocations(account)
		if err != nil {
			return nil, err
		}
		s.sets = make([]*updateKeyLedger, n)
		for i := range s.sets {
			s.sets[i], err = newUpdateKeyLedger(proc.Mp(), s.alloc)
			if err != nil {
				return nil, err
			}
		}
	} else if len(s.sets) != n {
		return nil, moerr.NewInternalErrorNoCtx("self reference key count changed")
	}

	sels := vector.GetSels()[:0]
	defer func() { vector.PutSels(sels) }()
rows:
	for row := 0; row < b.RowCount(); row++ {
		if row%hashmap.UnitLimit == 0 {
			if err := context.Cause(proc.Ctx); err != nil {
				return nil, err
			}
		}

		duplicate := -1
		for i := 0; i < len(keys); i += 2 {
			hit, key := keys[i], keys[i+1]
			if key.IsNull(uint64(row)) {
				continue
			}
			if !hit.IsNull(uint64(row)) && vector.GetFixedAtNoTypeCheck[bool](hit, row) {
				duplicate = i / 2
				break
			}
			found, err := s.sets[s.ForeignKeys+i/2].find(key, row)
			if err != nil {
				return nil, err
			}
			if found >= 0 {
				duplicate = i / 2
				break
			}
		}
		position := vector.GetFixedAtNoTypeCheck[int64](ordinal, row)
		if duplicate >= 0 {
			if err := s.Observe(position, true); err != nil {
				return nil, err
			}
			if s.ReportDuplicate != nil {
				s.ReportDuplicate(position, duplicate, keys[2*duplicate+1], row)
			}
			s.Duplicates++
			continue
		}

		for _, mark := range external {
			if mark.IsNull(uint64(row)) || !vector.GetFixedAtNoTypeCheck[bool](mark, row) {
				continue rows
			}
		}
		for i := 0; i < len(refs); i += 3 {
			ok, child, parent := refs[i], refs[i+1], refs[i+2]
			if !ok.IsNull(uint64(row)) && vector.GetFixedAtNoTypeCheck[bool](ok, row) || child.IsNull(uint64(row)) {
				continue
			}
			if !parent.IsNull(uint64(row)) && bytes.Equal(child.GetBytesAt(row), parent.GetBytesAt(row)) {
				continue
			}
			found, err := s.sets[i/3].find(child, row)
			if err != nil {
				return nil, err
			}
			if found < 0 {
				continue rows
			}
		}
		if err := s.Observe(position, false); err != nil {
			return nil, err
		}

		// Claim all keys only after all checks passed.
		for i := 0; i < len(refs); i += 3 {
			if _, err := s.sets[i/3].insert(proc.Mp(), refs[i+2], row); err != nil {
				return nil, err
			}
		}
		for i := 0; i < len(keys); i += 2 {
			if _, err := s.sets[s.ForeignKeys+i/2].insert(proc.Mp(), keys[i+1], row); err != nil {
				return nil, err
			}
		}
		sels = append(sels, int64(row))
	}
	if len(sels) == b.RowCount() {
		return b, nil
	}
	if len(sels) == 0 {
		return batch.EmptyBatch, nil
	}
	// Projections can alias the child. Do not shrink borrowed vectors.
	if s.buf == nil {
		s.buf = batch.NewWithSize(len(b.Vecs))
		for i, v := range b.Vecs {
			var err error
			s.buf.Vecs[i], err = vector.NewOffHeapVecWithTypeAndAllocation(*v.GetType(), s.alloc.vector)
			if err != nil {
				return nil, err
			}
		}
	} else {
		s.buf.CleanOnlyData()
	}
	if err := s.buf.Union(b, sels, proc.Mp()); err != nil {
		return nil, err
	}
	return s.buf, nil
}
