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

package sqlexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// RelationScanRequest is the typed replacement for an internal SELECT issued
// by a vector-index access method.  It is deliberately relational rather than
// algorithm-specific: the caller supplies bound columns, predicates and
// physical top-k parameters; the execution adapter opens readers in the
// current transaction and returns owned batches.
type RelationScanRequest struct {
	// ReadPolicy augments the caller policy for this scan without changing session state.
	ReadPolicy   fileservice.Policy
	Schema       string
	Table        string
	Columns      []string
	Filter       *plan.Expr
	BlockFilters []*plan.Expr
	IndexParam   *plan.IndexReaderParam
	// BatchTransform runs after the exact row filter and before post-filter
	// Top-K compaction. It may mutate the batch in place (for example append a
	// computed distance and apply a distance range).
	BatchTransform func(*batch.Batch) error
	// PostFilterTopOnly prevents storage-level Top-K from running before the
	// exact row filter/BatchTransform while retaining bounded Top-K compaction
	// in the relation scanner.
	PostFilterTopOnly bool
	// FilterBeforeTopK asks capable readers to apply the exact row filter before
	// storage vector Top-K. Readers without that capability fall back to the
	// caller's local distance calculation and final Top-K compaction.
	FilterBeforeTopK bool
	// FilterHint.BF, when nonnil, transfers one owned reference to ScanRelation,
	// which must release it on every return. BuildReaders borrows that reference.
	FilterHint     engine.FilterHint
	PartitionCount int32
	PartitionIndex int32
}

type RelationScanExecutor interface {
	ScanRelation(RelationScanRequest) (executor.Result, error)
}

// RelationSelectRequest reads every row of a relation that passes Filter.
type RelationSelectRequest struct {
	ReadPolicy   fileservice.Policy
	Schema       string
	Table        string
	Columns      []string
	Filter       *plan.Expr
	BlockFilters []*plan.Expr
	// BlockColumns, a subset of Columns, are the columns of the passing rows of a
	// persisted block; nil for Columns. The filter may read other columns.
	BlockColumns []string
	// MemoryColumns are read, after Columns, only for rows that are not in a
	// persisted block.
	MemoryColumns []string
	// Parallel is the number of readers of the persisted blocks.
	Parallel int
	// Consume receives the rows that pass Filter. Rows of a persisted block
	// arrive with that block, their offsets in it, ascending, and a batch whose
	// first columns are BlockColumns. Other rows arrive with a nil block, nil
	// offsets and the columns Columns, MemoryColumns and the row id. worker is
	// in [0, Parallel]; calls with the same worker are sequential. offsets and
	// bat are valid until Consume returns.
	Consume func(worker int, block *objectio.BlockInfo, offsets []uint32, bat *batch.Batch) error
}

// RelationSelection reads rows of the persisted blocks a RelationSelectRequest
// returned, until Close.
type RelationSelection interface {
	// ReadRows returns columns for the rows of block in rows. With top, it
	// returns the at most top.Limit of those rows nearest by top's order, the
	// vector column of top's order empty, and their distance as a last vector.
	// It is safe for concurrent use.
	ReadRows(block *objectio.BlockInfo, columns []string, rows *bitmap.Bitmap, top *plan.IndexReaderParam, mp *mpool.MPool) (*batch.Batch, error)
	Close()
}

// RelationSelectExecutor is an optional RelationScanExecutor capability.
type RelationSelectExecutor interface {
	SelectRelation(RelationSelectRequest) (RelationSelection, error)
}
