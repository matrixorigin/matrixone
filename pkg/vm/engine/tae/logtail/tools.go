// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logtail

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
)

func ToStringTemplate(vec containers.Vector, printN int, opts ...common.TypePrintOpt) string {
	var w bytes.Buffer
	_, _ = w.WriteString(fmt.Sprintf("[%d]: ", vec.Length()))
	if printN < 0 || printN > vec.Length() {
		printN = vec.Length()
	}
	first := true
	typ := vec.GetType()
	for i := 0; i < printN; i++ {
		if !first {
			_ = w.WriteByte(',')
		}
		v := vec.GetValue(i)
		vIsNull := vec.IsNull(uint64(i))
		_, _ = w.WriteString(common.TypeStringValue(*typ, v, vIsNull, opts...))
		first = false
	}

	return w.String()
}

// make batch, append necessary field like commit ts
func makeRespBatchFromSchema(schema *catalog.Schema, mp *mpool.MPool) *batch.BatchWithDeletes {
	bat := batch.NewBatchWithDeletes(0)

	bat.AddVector(containers.MakeVector(types.T_Rowid.ToType(), mp))
	bat.AddVector(containers.MakeVector(types.T_TS.ToType(), mp))
	for _, def := range schema.ColDefs {
		if def.Name == catalog.PhyAddrColumnName {
			continue
		}
		bat.AddVector(containers.MakeVector(def.Type, mp))
	}
	return bat
}

// respAttrs names the columns of makeRespBatchFromSchema(schema).
func respAttrs(schema *catalog.Schema) []string {
	attrs := make([]string, 0, respColumns+len(schema.ColDefs))
	attrs = append(attrs, BaseAttr...)
	for _, def := range schema.ColDefs {
		if def.Name != catalog.PhyAddrColumnName {
			attrs = append(attrs, def.Name)
		}
	}
	return attrs
}

// respVector returns column attr of bat, made by makeRespBatchFromSchema(schema).
func respVector(bat *batch.BatchWithDeletes, schema *catalog.Schema, attr string) containers.Vector {
	idx := schema.GetColIdx(attr)
	if idx < 0 {
		panic(fmt.Sprintf("schema %s has no column %s", schema.Name, attr))
	}
	return bat.Vecs[respColumns+idx]
}

// inMemorySeqnums returns the seqnums of a batch collected by ScanInMemory,
// which has all the columns of schema, the commit timestamps and maybe the
// abort flags.
func inMemorySeqnums(src *batch.BatchWithDeletes, schema *catalog.Schema) []uint16 {
	seqnums := append(schema.AllSeqnums(), objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT)
	if len(src.Vecs) != len(seqnums) && len(src.Vecs) != len(seqnums)-1 {
		panic(fmt.Sprintf("in-memory batch has %d columns, its schema %d", len(src.Vecs), len(schema.ColDefs)))
	}
	return seqnums[:len(src.Vecs)]
}

// DataChangeToLogtailBatch returns the batch of src, rows collected by
// ScanInMemory from objects of schema, and its column names. The columns are
// sorted by seqnum and vacancies are filled with placeholders.
func DataChangeToLogtailBatch(
	src *batch.BatchWithDeletes, schema *catalog.Schema,
) (bat *batch.BatchWithDeletes, attrs []string, err error) {
	seqnums := inMemorySeqnums(src, schema)
	filterAbortedLogtailRows(src, seqnums)

	rowIDPos := slices.Index(seqnums, objectio.SEQNUM_ROWID)
	commitTSPos := slices.Index(seqnums, objectio.SEQNUM_COMMITTS)
	// Abort is a storage-only column. Rolled-back rows were compacted above
	// and are never emitted in logtail.
	if rowIDPos == -1 || commitTSPos == -1 {
		panic(fmt.Sprintf("missing required logtail seqnums in %v", seqnums))
	}
	bat = batch.NewBatchWithDeletes(len(seqnums) + 2)
	bat.AddVector(src.Vecs[rowIDPos])
	bat.AddVector(src.Vecs[commitTSPos])
	attrs = append(attrs, schema.ColDefs[rowIDPos].Name, objectio.TombstoneAttr_CommitTs_Attr)

	// converted holds the flat copies made here, released on failure.
	var converted []containers.Vector
	for _, i := range columnsBySeqnum(seqnums) {
		seqnum := seqnums[i]
		if seqnum >= objectio.SEQNUM_UPPER {
			// two special column has been moved
			continue
		}
		for len(bat.Vecs) < 2+int(seqnum) {
			bat.AppendPlaceholder()
			attrs = append(attrs, "")
		}
		vec := src.Vecs[i]
		if vec.IsConst() {
			// logtail consumers expect flat vectors: expand a const one.
			mp := vec.MPool()
			if mp == nil {
				mp = common.LogtailAllocator
			}
			flat := vector.NewVec(*vec.GetType(), mp)
			if err := flat.UnionBatch(vec, 0, vec.Length(), nil, mp); err != nil {
				flat.Free(mp)
				for _, v := range converted {
					containers.ReleaseVector(v)
				}
				return nil, nil, err
			}
			converted = append(converted, flat)
			vec = flat
		}
		bat.AddVector(vec)
		attrs = append(attrs, schema.ColDefs[i].Name)
	}
	return bat, attrs, nil
}

// columnsBySeqnum returns the column positions in ascending seqnum order.
func columnsBySeqnum(seqnums []uint16) []int {
	order := make([]int, len(seqnums))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(seqnums[a], seqnums[b]) })
	return order
}

// tombstoneLogtailAttrs names the columns of TombstoneChangeToLogtailBatch.
var tombstoneLogtailAttrs = []string{
	objectio.TombstoneAttr_Rowid_Attr,
	objectio.TombstoneAttr_CommitTs_Attr,
	objectio.TombstoneAttr_PK_Attr,
	catalog.PhyAddrColumnName,
}

// TombstoneChangeToLogtailBatch is DataChangeToLogtailBatch for tombstones,
// whose schema is fixed but for the type of the primary key.
func TombstoneChangeToLogtailBatch(src *batch.BatchWithDeletes) *batch.BatchWithDeletes {
	seqnums := []uint16{
		objectio.TombstoneAttr_Rowid_SeqNum,
		objectio.TombstoneAttr_PK_SeqNum,
		objectio.SEQNUM_ROWID,
		objectio.SEQNUM_COMMITTS,
		objectio.SEQNUM_ABORT,
	}
	if len(src.Vecs) != len(seqnums) && len(src.Vecs) != len(seqnums)-1 {
		panic(fmt.Sprintf("in-memory tombstone batch has %d columns", len(src.Vecs)))
	}
	filterAbortedLogtailRows(src, seqnums[:len(src.Vecs)])

	bat := batch.NewBatchWithDeletes(len(tombstoneLogtailAttrs))
	bat.AddVector(src.Vecs[objectio.TombstoneAttr_Rowid_Idx])
	bat.AddVector(src.Vecs[objectio.TombstoneAttr_A_CommitTs_Idx])
	bat.AddVector(src.Vecs[objectio.TombstoneAttr_PK_Idx])
	bat.AddVector(src.Vecs[objectio.TombstoneAttr_A_PhyAddr_Idx])
	return bat
}

func filterAbortedLogtailRows(src *batch.BatchWithDeletes, seqnums []uint16) {
	abortPos, commitTSPos := -1, -1
	for i, seqnum := range seqnums {
		switch seqnum {
		case objectio.SEQNUM_ABORT:
			abortPos = i
		case objectio.SEQNUM_COMMITTS:
			commitTSPos = i
		}
	}
	var aborts []bool
	if abortPos != -1 && !src.Vecs[abortPos].IsConstNull() {
		aborts = vector.MustFixedColWithTypeCheck[bool](src.Vecs[abortPos])
	}
	var commitTSs []types.TS
	if commitTSPos != -1 && !src.Vecs[commitTSPos].IsConstNull() {
		commitTSs = vector.MustFixedColWithTypeCheck[types.TS](src.Vecs[commitTSPos])
	}
	for row := 0; row < src.Length(); row++ {
		if (row < len(aborts) && aborts[row]) ||
			(row < len(commitTSs) && commitTSs[row].Equal(&txnif.UncommitTS)) {
			src.Delete(row, common.LogtailAllocator)
		}
	}
	if src.HasDelete() {
		src.Compact()
	}
}

// marshalContainersBatch encodes bat for an api.Entry, The encoding borrows bat's buffers: the builders close their
// batches only through the callback that runs after the response is sent.
//
// A dropped column's placeholder (AppendPlaceholder) is an empty vector; it
// is encoded as a constant null of the batch's length, so every vector of
// the entry holds its row count and the column keeps its seqnum position.
func marshalContainersBatch(bat *batch.BatchWithDeletes) (api.EncodedBatch, error) {
	cnBat := containers.ToCNBatch(bat)
	for i, vec := range bat.Vecs {
		if batch.IsPlaceholder(vec) {
			cnBat.Vecs[i] = vector.NewConstNull(*vec.GetType(), bat.Length(), nil)
		}
	}
	return batch.Encode(cnBat)
}
