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
	"bytes"
	"encoding/binary"
	"math"

	"github.com/cespare/xxhash/v2"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// RowEncoder makes the saved entries of the rows of one batch: Size is the
// length of a row's entry, negative for a row that saves none, and Append
// appends it. Rows are the batch's logical rows.
type RowEncoder struct {
	Size   func(row int) (int, error)
	Append func(dst []byte, row int) ([]byte, error)
	// Tag is what a column that keeps distinct entries (EncodeDistinct)
	// keeps with each, from its first row; EachSavedTagged returns it.
	Tag func(row int) uint64
}

// SavedEncoder binds a RowEncoder to the arguments of a batch.
type SavedEncoder func(args []*vector.Vector) (RowEncoder, error)

// Distinct reports, for a SavedArgs column with an Encode, whether the query
// said DISTINCT. The column keeps every row, and Final removes duplicates,
// unless the executor keeps distinct entries (EncodeDistinct).
func (s *States) Distinct() bool {
	return s.distinct
}

// distinctEntries: the executor keeps each distinct entry once, in the order
// of the first of its rows, with that row's tag.
func (s *States) distinctEntries() bool {
	return s.ae.preserveDistinctInputOrder
}

// setEncodeDistinct decides, from the column's EncodeDistinct, whether the
// executor keeps distinct entries. The executor decides when it is built,
// and again after Configure.
func (exec *groupAggExec) setEncodeDistinct() {
	if exec.states.encode == nil {
		return
	}
	col := &exec.def.State[0]
	keep := exec.states.distinct && col.EncodeDistinct != nil && col.EncodeDistinct()
	exec.aggInfo.isDistinct = keep
	exec.aggInfo.preserveDistinctInputOrder = keep
}

// SaveEncoded is the Step of a SavedArgs column with an Encode: it saves the
// entry of each row in its group, after the group's earlier entries.
func SaveEncoded(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	return saveEncoded(s, offset, groups, args, nil)
}

// saveEncoded is SaveEncoded calling after, when not nil, after each saved
// row.
func saveEncoded(s *States, offset int, groups []uint64, args []*vector.Vector, after func() error) error {
	enc, err := s.encode(args)
	if err != nil {
		return err
	}
	ae := s.ae
	distinct := s.distinctEntries()
	header := kAggArgPrefixSz + kAggArgOrdinalSz
	if distinct {
		header = kAggArgPrefixSz
	}
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		row := offset + i
		n, err := enc.Size(row)
		if err != nil {
			return err
		}
		if n < 0 {
			continue
		}
		if n > math.MaxInt-header {
			return mpool.ErrAllocationAllocatorLimit
		}
		x, y := ae.getXY(group - 1)
		st := &ae.state[x]
		key, err := st.resizeArgScratch(ae.mp, header+n)
		if err != nil {
			return err
		}
		binary.BigEndian.PutUint16(key[:kAggArgPrefixSz], y)
		if !distinct {
			binary.BigEndian.PutUint32(key[kAggArgPrefixSz:header], st.argCnt[y])
		}
		entry, err := enc.Append(key[header:header], row)
		if err != nil {
			return err
		}
		if len(entry) != n {
			return mpool.ErrAllocationAccountInvariant
		}
		if distinct {
			err = st.fillDistinctArgInInputOrder(ae.mp, y, key[:header+n], enc.Tag(row))
		} else {
			err = st.insertPreparedArg(ae.mp, y, key[:header+n], false)
		}
		if err != nil {
			return err
		}
		if after != nil {
			if err = after(); err != nil {
				return err
			}
		}
	}
	return nil
}

// preflightEncoded reserves the arena room SaveEncoded takes for the rows.
// Keeping distinct entries, it reserves none for an entry the group has, or
// an earlier row of the batch brings.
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
	distinct := exec.states.distinctEntries()
	header, valueSize := kAggArgPrefixSz+kAggArgOrdinalSz, 0
	if distinct {
		header, valueSize = kAggArgPrefixSz, exec.aggInfo.distinctInputOrderValueSize()
	}
	// batch finds duplicate entries within this batch by hash, comparing
	// candidates by encoding the earlier row again into the accounted object
	// scratch: it keeps no copy of an entry.
	var batch distinctArgumentBatch
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		row := offset + i
		n, err := enc.Size(row)
		if err != nil {
			return err
		}
		if n < 0 {
			continue
		}
		if n > math.MaxInt-header {
			return mpool.ErrAllocationAllocatorLimit
		}
		x, y, state, err := exec.validatePreflightTarget(group)
		if err != nil {
			return err
		}
		key, err := state.resizeArgScratch(exec.mp, header+n)
		if err != nil {
			return err
		}
		binary.BigEndian.PutUint16(key[:kAggArgPrefixSz], y)
		if !distinct {
			ordinal, err := nextArgumentOrdinal(
				&progress, &progressCount, x, y, state.argCnt[y])
			if err != nil {
				return err
			}
			binary.BigEndian.PutUint32(key[kAggArgPrefixSz:header], ordinal)
		}
		entry, err := enc.Append(key[header:header], row)
		if err != nil {
			return err
		}
		if len(entry) != n {
			return mpool.ErrAllocationAccountInvariant
		}
		key = key[:header+n]
		if distinct {
			hash := keycodec.HashCombine(group*0x9e3779b97f4a7c15, xxhash.Sum64(entry))
			dup, err := batch.seenOrInsertHashed(groups, i, hash, func(earlier int) (bool, error) {
				m, err := enc.Size(offset + earlier)
				if err != nil || m != n {
					return false, err
				}
				buf, err := exec.resizeObjectScratch(n)
				if err != nil {
					return false, err
				}
				other, err := enc.Append(buf[:0], offset+earlier)
				if err != nil {
					return false, err
				}
				return bytes.Equal(other, entry), nil
			})
			if err != nil {
				return err
			}
			if dup || (state.argSkl != nil && state.argSkl.Contains(key)) {
				continue
			}
		}
		if err = addArgumentChunkCapacityWithValue(&needs, &needCount, x, key, valueSize); err != nil {
			return err
		}
	}
	return exec.applyArgumentChunkCapacity(&needs, needCount)
}

// saveEntry saves entry, with its tag, as a distinct entry of group, counted
// from zero.
func (s *States) saveEntry(group uint64, entry []byte, tag uint64) error {
	ae := s.ae
	x, y := ae.getXY(group)
	st := &ae.state[x]
	key, err := st.resizeArgScratch(ae.mp, kAggArgPrefixSz+len(entry))
	if err != nil {
		return err
	}
	binary.BigEndian.PutUint16(key, y)
	copy(key[kAggArgPrefixSz:], entry)
	return st.fillDistinctArgInInputOrder(ae.mp, y, key, tag)
}

// EachSavedTagged is EachSaved with the tag of each entry of a column that
// keeps distinct entries (RowEncoder.Tag), else zero.
func (s *States) EachSavedTagged(chunk, row int, fn func(entry []byte, tag uint64) error) error {
	info := &s.ae.aggInfo
	st := &s.ae.state[chunk]
	if info.preserveDistinctInputOrder {
		return st.iterInputOrderWithValue(s.ae.mp, uint16(row), func(k, value []byte) error {
			return fn(k[kAggArgPrefixSz:], distinctInputOrderSourceRow(value))
		})
	}
	return st.iterWithValue(uint16(row), func(k, value []byte) error {
		return fn(aggPayloadFromKeyValue(info, k, value), 0)
	})
}
