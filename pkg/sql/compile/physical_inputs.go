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

package compile

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/physical"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// projectedInput is the materialized edge, not the scan or Stats.Rowsize.
// Missing metadata cannot be recovered from a default row width.
type projectedInput struct {
	Rows, DenseRowBytes, DeclaredRowBytes physical.Quantity
}

func (p projectedInput) payload() physical.Transfer {
	if !p.Rows.Known {
		return physical.Transfer{}
	}
	return physical.Transfer{Dense: p.DenseRowBytes.Scale(p.Rows.Value), Declared: p.DeclaredRowBytes.Scale(p.Rows.Value)}
}

func (p projectedInput) batchBytes() physical.Quantity {
	return p.DeclaredRowBytes.Scale(float64(objectio.BlockMaxRows))
}

// A local rejection bound, never a reservation or a memory grant on a peer.
func (c *Compile) localQueryRemaining() uint64 {
	if c.proc == nil {
		return 0
	}
	limit, err := c.proc.ExecutionQueryCapHint()
	if err != nil {
		return 0
	}
	if s := c.proc.ExecutionResourceSnapshot(); s.ID != 0 {
		if s.Closed || s.Used >= s.Cap {
			return 0
		}
		limit = min(limit, s.Cap-s.Used)
	}
	return limit
}

func projectInput(node *plan.Node) projectedInput {
	var r projectedInput
	if node == nil {
		return r
	}
	if node.Stats != nil && !plan2.IsDefaultStats(node.Stats) && finiteEstimate(node.Stats.Outcnt) {
		r.Rows = physical.Known(node.Stats.Outcnt)
	}
	rowTypes := make([]plan.Type, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		if expr == nil {
			return r
		}
		rowTypes[i] = expr.Typ
	}
	declared, ok := plan2.MaterializedDeclaredRowSize(rowTypes)
	if !ok {
		return r
	}
	dense := float64(0)
	for _, typ := range rowTypes {
		t, err := types.TypeFromPlan(typ)
		if err != nil || t.TypeSize() <= 0 {
			return r
		}
		dense += float64(t.TypeSize())
	}
	if finiteEstimate(dense) && dense > 0 {
		r.DenseRowBytes = physical.Known(dense)
		r.DeclaredRowBytes = physical.Known(declared)
	}
	return r
}

func finiteEstimate(v float64) bool {
	return v >= 0 && !math.IsNaN(v) && !math.IsInf(v, 0)
}

// Resident components under a row/bucket scenario: declared rows plus the
// runtime's worst-key-width hash-cell projection. No claim of a full peak
// bound (e.g. row-estimation error, selection arrays and other stages).
func buildResident(rows, width physical.Quantity, totalBuckets, ownedBuckets int) physical.Quantity {
	if !rows.Known || !width.Known || totalBuckets <= 0 || ownedBuckets <= 0 || ownedBuckets > totalBuckets {
		return physical.Quantity{}
	}
	perBucket := math.Ceil(rows.Value / float64(totalBuckets))
	if perBucket == 0 {
		return physical.Known(0)
	}
	if !finiteEstimate(perBucket) || perBucket >= float64(math.MaxUint64) {
		return physical.Quantity{}
	}
	cells := hashtable.EstimateStringHashMapSize(uint64(perBucket))
	resident := (perBucket*width.Value + float64(cells)) * float64(ownedBuckets)
	if cells == math.MaxUint64 || !finiteEstimate(resident) || resident >= float64(math.MaxUint64) {
		return physical.Quantity{}
	}
	return physical.Known(resident)
}
