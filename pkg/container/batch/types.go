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

package batch

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// special batch that will never been free.
var (
	EmptyBatch = &Batch{rowCount: 0}

	EmptyForConstFoldBatch = &Batch{
		Vecs:     make([]*vector.Vector, 0),
		rowCount: 1,
	}

	CteEndBatch = &Batch{
		Recursive: 2,
		rowCount:  1,
	}
)

// Batch represents a part of a relationship,
// it's the basic unit for data transmission in the computing layer of MatrixOne.
//
// this includes information such as
// column data (Vecs), the number of rows (rowCount),
// and some specific flags like Recursive, ShuffleIDX.
//
// A batch carries no column names: names belong to whoever defines the
// columns (the plan, a table definition, a workspace entry), and travel beside
// the batch when an API needs them.
type Batch struct {
	// For recursive CTE, 1 is last batch, 2 is end of batch
	Recursive  int32
	ShuffleIDX int32 //used only in shuffle
	// SkippedGroups counts groups that the scan dropped, because they fail the
	// aggregation's HAVING, before this batch or in it. SkippedKeys holds their
	// keys if a local shuffle has to count them for each bucket; the scan owns
	// it. Both only travel from the scan to that aggregation and are never
	// encoded.
	SkippedGroups int64
	SkippedKeys   *vector.Vector
	// Vecs col data
	Vecs []*vector.Vector

	// extraBuf is an opaque payload carried with the batch (today: group's
	// partial aggregate state). It is allocated from mp when mp is non-nil;
	// with a nil mp it borrows memory the batch does not own.
	extraBuf []byte

	// row count of batch, to instead of old len(Zs). For a selected batch it
	// is the logical (selected) row count.
	rowCount int

	// selection, when non-nil, marks the physical rows that are the batch's
	// logical rows (see selection.go). Its length is the vectors' physical
	// row count. It points either at ownSel (the batch owns it) or at a
	// bitmap borrowed from the producer of the batch's input.
	selection *bitmap.Bitmap
	// ownSel is the batch's own selection storage, reused for every batch it
	// carries (OwnSelection) and released by Clean or FreeSelection.
	ownSel bitmap.Bitmap

	// mp is the pool for the batch's own memory allocations; today that is
	// only extraBuf. nil means the batch owns nothing from a pool, as for
	// a view or a batch decoded without a pool.
	mp *mpool.MPool
}
