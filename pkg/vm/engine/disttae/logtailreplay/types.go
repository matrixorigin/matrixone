// Copyright 2023 Matrix Origin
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

package logtailreplay

import (
	"bytes"
	"fmt"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

// sharedStates is shared among all PartitionStates
type sharedStates struct {
	sync.Mutex
}

// RowEntry represents a version of a row
// ReplayBatch is one replayed logtail batch shared by the RowEntries it
// holds, with the column names the logtail carried for it. An empty name marks
// a dropped column. A delete's retained batch carries no names.
type ReplayBatch struct {
	*batch.Batch
	Attrs []string
}

// DataColumn resolves a physical sequence in an INSERT logtail batch. A
// dropped slot can contain a placeholder vector, so the name matters too.
func (bat *ReplayBatch) DataColumn(seq uint16, spec *objectio.ColumnReadSpec) (*vector.Vector, error) {
	if bat == nil || bat.Batch == nil {
		return nil, moerr.NewInternalErrorNoCtx("missing logtail batch layout")
	}
	pos := 2 + int(seq) // rowid and commit timestamp precede data
	if pos >= len(bat.Vecs) {
		return nil, spec.ValidateMissingColumn(seq)
	}
	if pos >= len(bat.Attrs) || bat.Attrs[pos] == "" || bat.Vecs[pos] == nil {
		if spec != nil {
			return nil, moerr.NewInternalErrorNoCtxf("column sequence %d is missing within logtail batch layout", seq)
		}
		return nil, nil
	}
	return bat.Vecs[pos], nil
}

// Int32Column returns only a complete, flat physical INT32 column. Never
// flatten a dictionary in place on a batch shared by published snapshots.
func (bat *ReplayBatch) Int32Column(seq uint16, name string) *vector.Vector {
	pos := 2 + int(seq)
	if bat == nil || bat.Batch == nil || pos >= len(bat.Attrs) || name == "" || bat.Attrs[pos] != name || pos >= len(bat.Vecs) {
		return nil
	}
	v := bat.Vecs[pos]
	if v == nil || v.IsConst() || v.IsDict() || v.GetType().Oid != types.T_int32 || v.GetType().Size != 4 ||
		v.Length() != bat.RowCount() || len(v.GetData())/4 < v.Length() {
		return nil
	}
	return v
}

type RowEntry struct {
	BlockID objectio.Blockid // we need to iter by block id, so put it first to allow faster iteration
	RowID   objectio.Rowid
	Time    types.TS

	ID                int64 // a unique version id, for primary index building and validating
	Deleted           bool
	Batch             *ReplayBatch
	Offset            int64
	PrimaryIndexBytes []byte
}

func (r RowEntry) String() string {
	t, _ := types.Unpack(r.PrimaryIndexBytes)
	return fmt.Sprintf("RID(%s)-EID(%d)-DEL(%v)-OFF(%d)-TIME(%s)-PK(%s | %v)",
		r.RowID.String(),
		r.ID,
		r.Deleted,
		r.Offset,
		r.Time.ToString(),
		t.SQLStrings(nil),
		r.PrimaryIndexBytes,
	)
}

func (r *RowEntry) Less(than *RowEntry) bool {
	// asc
	if cmp := r.BlockID.Compare(&than.BlockID); cmp != 0 {
		return cmp < 0
	}

	// asc
	if cmp := r.RowID.Compare(&than.RowID); cmp != 0 {
		return cmp < 0
	}

	// desc
	return r.Time.Compare(&than.Time) > 0
}

type PrimaryIndexEntry struct {
	Bytes      []byte
	RowEntryID int64

	// fields for validating
	BlockID objectio.Blockid
	RowID   objectio.Rowid
	Time    types.TS
	Deleted bool
}

func (p *PrimaryIndexEntry) Less(than *PrimaryIndexEntry) bool {
	if res := bytes.Compare(p.Bytes, than.Bytes); res != 0 {
		return res < 0
	}

	// desc
	if res := p.Time.Compare(&than.Time); res != 0 {
		return res > 0
	}

	// desc
	return p.RowEntryID > than.RowEntryID
}

type ObjectIndexByTSEntry struct {
	Time         types.TS // insert or delete time
	ShortObjName objectio.ObjectNameShort

	IsDelete     bool
	IsAppendable bool
}

func (b ObjectIndexByTSEntry) Less(than ObjectIndexByTSEntry) bool {
	// asc
	if cmp := b.Time.Compare(&than.Time); cmp != 0 {
		return cmp < 0
	}

	// asc
	return bytes.Compare(b.ShortObjName[:], than.ShortObjName[:]) < 0
}

var nextRowEntryID = int64(1)
