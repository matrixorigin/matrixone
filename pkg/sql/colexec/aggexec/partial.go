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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// A partial result travels as batch columns next to the group keys (RFC
// section 2.2), one row per group. An aggregate's columns are its state
// columns in their declared types, then, for an Object state, the encoded
// object of each group (NULL for a group without one). A SavedArgs state is
// one column: the encoded saved arguments of each group.

// partialBytesType is the type of an encoded Object or SavedArgs column.
var partialBytesType = types.New(types.T_varbinary, types.MaxVarBinaryLen, 0)

// PartialTypes returns the types of the executor's partial-result columns.
func (ae *aggExec) PartialTypes() []types.Type {
	if ae.saveArg {
		return []types.Type{partialBytesType}
	}
	typs := append([]types.Type(nil), ae.stateTypes...)
	if ae.makeObject != nil {
		typs = append(typs, partialBytesType)
	}
	return typs
}

// PartialColumns appends the groups of chunk to vecs, which have the types
// PartialTypes returns and allocate from mp.
func (ae *aggExec) PartialColumns(chunk int, vecs []*vector.Vector, mp *mpool.MPool) error {
	if chunk < 0 || chunk >= len(ae.state) {
		return moerr.NewInternalErrorNoCtx("chunk index out of range")
	}
	ag, err := ae.wireChunk(chunk)
	if err != nil {
		return err
	}
	if ae.saveArg {
		if ag.argSkl == nil && !ag.dense && ag.length != 0 {
			return moerr.NewInternalErrorNoCtx("argSkl is not initialized")
		}
		for i := range ag.length {
			// Count the encoding first, then write it into the vector's area:
			// a group's saved arguments are never held twice.
			var counter byteCounter
			if err := ag.writeStateArg(ae.mp, i, &counter, &ae.aggInfo, false); err != nil {
				return err
			}
			if err := vector.AppendBytesWithWriter(vecs[0], counter.n, mp, func(dst []byte) error {
				return fill(dst, func(w *sliceWriter) error {
					return ag.writeStateArg(ae.mp, i, w, &ae.aggInfo, false)
				})
			}); err != nil {
				return err
			}
		}
		return nil
	}
	for i, vec := range ag.vecs {
		if err := vecs[i].UnionBatch(vec, 0, int(ag.length), nil, mp); err != nil {
			return err
		}
	}
	if ae.makeObject == nil {
		return nil
	}
	out := vecs[len(ag.vecs)]
	for _, object := range ag.objects[:ag.length] {
		if object == nil {
			if err := vector.AppendBytes(out, nil, true, mp); err != nil {
				return err
			}
			continue
		}
		if err := vector.AppendBytesWithWriter(out, object.MarshaledSize(), mp, func(dst []byte) error {
			return fill(dst, func(w *sliceWriter) error { return object.MarshalTo(w) })
		}); err != nil {
			return err
		}
	}
	return nil
}

// LoadPartial makes the executor's state the groups in vecs, columns that
// PartialColumns wrote.
func (ae *aggExec) LoadPartial(vecs []*vector.Vector, mp *mpool.MPool) (retErr error) {
	mp = ae.accountedMP(mp)
	ae.narrowState = false
	defer func() {
		if retErr != nil {
			ae.Free()
		}
	}()
	ae.freeStandby()
	if len(ae.state) != 1 {
		ae.Free()
		ae.state = make([]aggState, 1)
	}
	ag := &ae.state[0]
	cnt := int32(vecs[0].Length())
	if err := ag.prepareLoad(mp, cnt, &ae.aggInfo, ae.allocation); err != nil || cnt == 0 {
		return err
	}
	if ae.saveArg {
		var reader bytes.Reader
		for i := range cnt {
			reader.Reset(vecs[0].GetBytesAt(int(i)))
			if err := ag.readStateArg(mp, i, &reader, &ae.aggInfo, false); err != nil {
				return err
			}
			if reader.Len() != 0 {
				return moerr.NewInvalidInputNoCtx("saved arguments of a partial result have extra bytes")
			}
		}
		return nil
	}
	for i, vec := range ag.vecs {
		if err := vec.UnionBatch(vecs[i], 0, int(cnt), nil, mp); err != nil {
			return err
		}
	}
	if ae.makeObject != nil {
		in := vecs[len(ag.vecs)]
		var reader bytes.Reader
		for i := range cnt {
			if in.IsNull(uint64(i)) {
				continue
			}
			object, err := ae.makeObject(mp, ae.allocation)
			if err != nil {
				return err
			}
			ag.objects[i] = object
			reader.Reset(in.GetBytesAt(int(i)))
			if err := object.UnmarshalFromReader(&reader); err != nil {
				return err
			}
			if reader.Len() != 0 {
				return moerr.NewInvalidInputNoCtx("object of a partial result has extra bytes")
			}
		}
	}
	// Keep a normal Group's chunk-sized reservation, as UnmarshalFromReader.
	for _, vec := range ag.vecs {
		if vec.Capacity() < AggBatchSize {
			if err := vec.PreExtend(AggBatchSize-vec.Length(), mp); err != nil {
				return err
			}
		}
	}
	if ae.makeObject == nil {
		ag.capacity = AggBatchSize
	}
	return nil
}

// byteCounter is an io.Writer that only counts the bytes written to it.
type byteCounter struct{ n int }

func (c *byteCounter) Write(p []byte) (int, error) {
	c.n += len(p)
	return len(p), nil
}

// sliceWriter is an io.Writer into a fixed slice.
type sliceWriter struct {
	dst []byte
	n   int
}

func (w *sliceWriter) Write(p []byte) (int, error) {
	if len(p) > len(w.dst)-w.n {
		return 0, moerr.NewInternalErrorNoCtx("partial-result encoding exceeds its size")
	}
	w.n += copy(w.dst[w.n:], p)
	return len(p), nil
}

// fill runs write into dst and requires it to fill dst exactly.
func fill(dst []byte, write func(*sliceWriter) error) error {
	w := sliceWriter{dst: dst}
	if err := write(&w); err != nil {
		return err
	}
	if w.n != len(dst) {
		return moerr.NewInternalErrorNoCtx("partial-result encoding is shorter than its size")
	}
	return nil
}
