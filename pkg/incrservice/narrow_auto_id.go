// Copyright 2023 Matrix Origin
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

package incrservice

import (
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"golang.org/x/exp/constraints"
)

// insertNarrowDemandValues reserves only the statement's actual generated
// values and explicit high-water mark. The plan is evaluated against the
// durable, locked offset, not a possibly stale CN cache or planner estimate.
func insertNarrowDemandValues[T constraints.Integer](
	ctx context.Context,
	tableID uint64,
	values []T,
	nsp *nulls.Nulls,
	limit uint64,
	col *columnCache,
	outOfRangeError func(uint64) error,
	txnOp client.TxnOperator,
	options AutoIncrementOptions,
) (uint64, error) {
	type row struct {
		manual uint64
		auto   bool
	}
	// The accepted allocator action may outlive the caller after cancellation.
	// Do not capture the vector, its NULL bitmap, or its backing memory.
	rows := make([]row, len(values))
	manuals := make(map[uint64]struct{})
	for i, v := range values {
		if nsp.Contains(uint64(i)) {
			rows[i].auto = true
		} else if v > 0 {
			rows[i].manual = uint64(v)
			manuals[uint64(v)] = struct{}{}
		}
	}
	generated := make([]uint64, len(rows))
	plan := func(offset, step uint64) (uint64, error) {
		if step == 0 {
			return 0, moerr.NewInternalError(ctx, "zero AUTO_INCREMENT step")
		}
		for i, row := range rows {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			if !row.auto {
				offset = max(offset, row.manual)
				continue
			}
			for {
				start, overflow := addUint64(offset, step)
				if overflow {
					return 0, outOfRangeError(0)
				}
				v, _, ok := nextValueInRange(start, math.MaxUint64, step, options.Increment, options.Offset)
				if !ok {
					return 0, outOfRangeError(0)
				}
				if v > limit {
					return 0, outOfRangeError(v)
				}
				offset = v
				// A future explicit value is not available to an automatic row,
				// but it changes the minimum only at its own row position.
				if _, explicitlyUsed := manuals[v]; !explicitlyUsed {
					generated[i] = v
					break
				}
			}
		}
		return offset, nil
	}
	col.Lock()
	defer col.Unlock()
	if err := col.waitPrevAllocatingLocked(ctx); err != nil {
		return 0, err
	}
	if col.retired {
		return 0, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	// A default narrow column never owns a speculative suffix. Discard any
	// obsolete local range before handing the plan to the durable allocator.
	col.ranges = &ranges{step: col.col.Step}
	col.terminal = false
	col.terminalValue = 0
	col.terminalTS = timestamp.Timestamp{}
	if err := col.allocator.allocatePlanned(ctx, tableID, col.col.ColName, plan, txnOp); err != nil {
		return 0, err
	}
	var first uint64
	for i, row := range rows {
		if row.auto {
			v := generated[i]
			values[i] = T(v)
			if first == 0 {
				first = v
			}
		}
	}
	return first, nil
}
