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

package aggexec

import (
	"io"

	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
)

type prefixFrequencyState struct{ pb.IndexPrefixStats }

func newPrefixFrequencyState(*mpool.MPool) (MarshalerUnmarshaler, error) {
	return &prefixFrequencyState{pb.IndexPrefixStats{Frequent: make(map[uint64]uint64)}}, nil
}
func (s *prefixFrequencyState) MarshalBinary() ([]byte, error) { return s.Marshal() }
func (s *prefixFrequencyState) UnmarshalBinary(b []byte) error {
	if len(b) > maxFrequencyWireSize {
		return moerr.NewInvalidInputNoCtx("oversized index frequency sketch")
	}
	s.Reset()
	if err := s.Unmarshal(b); err != nil {
		return err
	}
	if !s.ValidFrequencies() {
		return moerr.NewInvalidInputNoCtx("invalid index frequency sketch")
	}
	if s.Frequent == nil {
		s.Frequent = make(map[uint64]uint64)
	}
	return nil
}

// Each of the fixed number of map entries has one hash and one varint count.
const maxFrequencyWireSize = 32 * (pb.MaxFrequentKeys + 1)

func (s *prefixFrequencyState) UnmarshalFromReader(r io.Reader) error {
	b, err := io.ReadAll(io.LimitReader(r, maxFrequencyWireSize+1))
	if err != nil {
		return err
	}
	return s.UnmarshalBinary(b)
}

type prefixFrequenciesExec struct{ aggExec }

func makePrefixFrequencies(mp *mpool.MPool, id int64, arg types.Type) AggFuncExec {
	e := &prefixFrequenciesExec{}
	e.mp = mp
	e.aggInfo = aggInfo{aggId: id, argTypes: []types.Type{arg}, retType: types.T_varbinary.ToType(), makeMarshalerUnmarshaler: newPrefixFrequencyState}
	return e
}
func (e *prefixFrequenciesExec) sketch(group uint64) *prefixFrequencyState {
	x, y := e.getXY(group)
	if e.state[x].mobs[y] == nil {
		e.state[x].mobs[y], _ = newPrefixFrequencyState(e.mp)
	}
	return e.state[x].mobs[y].(*prefixFrequencyState)
}
func (e *prefixFrequenciesExec) Fill(group, row int, vs []*vector.Vector) error {
	v := vs[0]
	if v.IsConst() {
		row = 0
	}
	if !v.IsNull(uint64(row)) {
		s := e.sketch(uint64(group))
		s.Rows++
		s.AddFrequency(xxhash.Sum64(v.GetBytesAt(row)), 1)
	}
	return nil
}
func (e *prefixFrequenciesExec) BulkFill(group int, vs []*vector.Vector) error {
	v := vs[0]
	s := e.sketch(uint64(group))
	if v.IsConst() {
		if !v.IsConstNull() && v.Length() > 0 {
			n := uint64(v.Length())
			s.Rows += n
			s.AddFrequency(xxhash.Sum64(v.GetBytesAt(0)), n)
		}
		return nil
	}
	for i := 0; i < v.Length(); i++ {
		if !v.IsNull(uint64(i)) {
			s.Rows++
			s.AddFrequency(xxhash.Sum64(v.GetBytesAt(i)), 1)
		}
	}
	return nil
}
func (e *prefixFrequenciesExec) BatchFill(offset int, groups []uint64, vs []*vector.Vector) error {
	for i, g := range groups {
		if g != GroupNotMatched {
			if err := e.Fill(int(g-1), offset+i, vs); err != nil {
				return err
			}
		}
	}
	return nil
}
func (e *prefixFrequenciesExec) Merge(other AggFuncExec, dst, src int) error {
	a, b := e.sketch(uint64(dst)), other.(*prefixFrequenciesExec).sketch(uint64(src))
	a.MergeFrequencies(&b.IndexPrefixStats)
	return nil
}
func (e *prefixFrequenciesExec) BatchMerge(other AggFuncExec, offset int, groups []uint64) error {
	for i, g := range groups {
		if g != GroupNotMatched {
			if err := e.Merge(other, int(g-1), offset+i); err != nil {
				return err
			}
		}
	}
	return nil
}
func (*prefixFrequenciesExec) SetExtraInformation(any, int) error { return nil }
func (e *prefixFrequenciesExec) Size() int64 {
	var n int64
	for _, st := range e.state {
		n += int64(cap(st.mobs)) * 8
		for _, s := range st.mobs[:st.length] {
			if s != nil {
				n += maxFrequencyWireSize
			}
		}
	}
	return n
}
func (e *prefixFrequenciesExec) Flush() ([]*vector.Vector, error) {
	return flushMarshaledSketches(&e.aggExec)
}
