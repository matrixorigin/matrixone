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
	"context"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

// effectiveNCPU is the per-query local budget. ncpu remains the physical CN
// capacity and must not be changed by query admission.
func (c *Compile) effectiveNCPU() int32 {
	if c == nil {
		return 0
	}
	if c.queryNCPU > 0 {
		return c.queryNCPU
	}
	return int32(c.ncpu)
}

func adaptiveDOP(execType plan2.ExecType, qry *planpb.Query) bool {
	return execType == plan2.ExecTypeAP_ONECN && qry != nil && qry.MaxDop <= 0
}

// classifyQueryExecType is shared by early admission, offload and native placement.
func (c *Compile) classifyQueryExecType(qry *planpb.Query) plan2.ExecType {
	if c == nil || qry == nil {
		return plan2.ExecTypeTP
	}
	execType := vectorQueryExecType(
		sequenceExecType(plan2.GetExecType(qry, c.getHaveDDL(), c.isPrepare), qry),
		qry)
	if plan2.HasCapturedExecutionIndexScans(qry) && execType != plan2.ExecTypeTP {
		return plan2.ExecTypeAP_ONECN
	}
	if c.proc != nil && executor.RequiresLocalExecution(c.proc.Ctx) && execType == plan2.ExecTypeAP_MULTICN {
		execType = plan2.ExecTypeAP_ONECN
	}
	return execType
}

func adaptiveBudget(ncpu int, active int64) int32 {
	if ncpu <= 1 || active <= 1 {
		return 0
	}
	budget := (ncpu + int(active) - 1) / int(active)
	if budget < 1 {
		budget = 1
	}
	if budget > ncpu {
		budget = ncpu
	}
	return int32(budget)
}

// Nested SQL and retries can borrow only a live slot in this generation
// of the local service. The parent remains responsible for releasing it.
func (c *Compile) admitAdaptiveDOP(ctx context.Context, qry *planpb.Query, execType plan2.ExecType) {
	if c == nil || !adaptiveDOP(execType, qry) || c.proc == nil {
		return
	}
	tracker := moruntime.QueryConcurrencyTrackerForService(c.proc.GetService())
	if tracker == nil {
		return
	}
	if c.adaptiveMarker != nil {
		// Native compilation follows early admission on the same Compile.
		if c.adaptiveMarker.Tracker == tracker && c.adaptiveMarker.Active.Load() {
			c.queryNCPU = adaptiveBudget(c.ncpu, tracker.Active())
			return
		}
		c.releaseAdaptiveDOPSlot()
	}
	if ctx == nil {
		ctx = c.proc.GetTopContext()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.dopReleased.Store(false)
	if marker := moruntime.QueryConcurrencyMarkerFromContext(ctx); marker != nil && marker.Tracker == tracker {
		c.adaptiveMarker = marker
		c.queryNCPU = adaptiveBudget(c.ncpu, tracker.Active())
		return
	}
	active := tracker.Acquire()
	c.adaptiveWrappedCtx, c.adaptiveMarker = moruntime.WithQueryConcurrencyMarker(ctx, tracker)
	c.adaptivePreviousTop = c.proc.GetTopContext()
	c.proc.ReplaceTopCtx(c.adaptiveWrappedCtx)
	c.queryNCPU = adaptiveBudget(c.ncpu, active)
}

// A Compile has one owner. Admission, Run, Release and pool reuse must be
// serialized. Only the winning cleanup may touch the generation's fields.
// A borrowed marker has no wrapper here and is deactivated by its owner.
func (c *Compile) releaseAdaptiveDOPSlot() {
	if c == nil || c.dopReleased.Swap(true) {
		return
	}
	if c.adaptiveWrappedCtx != nil {
		c.adaptiveMarker.Active.Store(false)
		c.adaptiveMarker.Tracker.Release()
		if c.proc.GetTopContext() == c.adaptiveWrappedCtx {
			c.proc.ReplaceTopCtx(c.adaptivePreviousTop)
		}
	}
	c.queryNCPU = 0
	c.adaptiveMarker = nil
	c.adaptiveWrappedCtx = nil
	c.adaptivePreviousTop = nil
}
