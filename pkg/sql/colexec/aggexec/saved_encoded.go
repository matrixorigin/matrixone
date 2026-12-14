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

package aggexec

import (
	"encoding/binary"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// RowEncoder makes the saved entries of the rows of one batch: Size is the
// length of a row's entry and Append appends it. Rows are the batch's
// logical rows.
type RowEncoder struct {
	Size   func(row int) (int, error)
	Append func(dst []byte, row int) ([]byte, error)
}

// SavedEncoder binds a RowEncoder to the arguments of a batch.
type SavedEncoder func(args []*vector.Vector) (RowEncoder, error)

// Distinct reports, for a SavedArgs column with an Encode, whether the query
// said DISTINCT: the column keeps every row, and Final removes duplicates.
func (s *States) Distinct() bool {
	return s.distinct
}

// SaveEncoded is the Step of a SavedArgs column with an Encode: it saves the
// entry of each row in its group, after the group's earlier entries.
func SaveEncoded(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	enc, err := s.encode(args)
	if err != nil {
		return err
	}
	ae := s.ae
	const header = kAggArgPrefixSz + kAggArgOrdinalSz
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		row := offset + i
		n, err := enc.Size(row)
		if err != nil {
			return err
		}
		if n < 0 || n > math.MaxInt-header {
			return mpool.ErrAllocationAllocatorLimit
		}
		x, y := ae.getXY(group - 1)
		st := &ae.state[x]
		key, err := st.resizeArgScratch(ae.mp, header+n)
		if err != nil {
			return err
		}
		binary.BigEndian.PutUint16(key[:kAggArgPrefixSz], y)
		binary.BigEndian.PutUint32(key[kAggArgPrefixSz:header], st.argCnt[y])
		entry, err := enc.Append(key[header:header], row)
		if err != nil {
			return err
		}
		if len(entry) != n {
			return mpool.ErrAllocationAccountInvariant
		}
		if err = st.insertPreparedArg(ae.mp, y, key[:header+n], false); err != nil {
			return err
		}
	}
	return nil
}

// preflightEncoded reserves the arena room SaveEncoded takes for the rows.
func (exec *groupAggExec) preflightEncoded(offset int, groups []uint64, vectors []*vector.Vector) error {
	if exec.allocation == nil {
		return nil
	}
	if len(vectors) != len(exec.argTypes) || len(groups) > hashmap.UnitLimit {
		return mpool.ErrAllocationAccountInvalid
	}
	if err := validatePreflightVectors(vectors, offset, len(groups)); err != nil {
		return err
	}
	enc, err := exec.states.encode(vectors)
	if err != nil {
		return err
	}
	var needs [hashmap.UnitLimit]argumentChunkCapacity
	needCount := 0
	var progress [hashmap.UnitLimit]argumentTargetProgress
	progressCount := 0
	const header = kAggArgPrefixSz + kAggArgOrdinalSz
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		row := offset + i
		n, err := enc.Size(row)
		if err != nil {
			return err
		}
		if n < 0 || n > math.MaxInt-header {
			return mpool.ErrAllocationAllocatorLimit
		}
		x, y, state, err := exec.validatePreflightTarget(group)
		if err != nil {
			return err
		}
		ordinal, err := nextArgumentOrdinal(
			&progress, &progressCount, x, y, state.argCnt[y])
		if err != nil {
			return err
		}
		key, err := state.resizeArgScratch(exec.mp, header+n)
		if err != nil {
			return err
		}
		binary.BigEndian.PutUint16(key[:kAggArgPrefixSz], y)
		binary.BigEndian.PutUint32(key[kAggArgPrefixSz:header], ordinal)
		entry, err := enc.Append(key[header:header], row)
		if err != nil {
			return err
		}
		if len(entry) != n {
			return mpool.ErrAllocationAccountInvariant
		}
		if err = addArgumentChunkCapacity(&needs, &needCount, x, key[:header+n]); err != nil {
			return err
		}
	}
	return exec.applyArgumentChunkCapacity(&needs, needCount)
}
