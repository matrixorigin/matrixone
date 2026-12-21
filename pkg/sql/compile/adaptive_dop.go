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

func (c *Compile) adaptiveExecType(qry *planpb.Query) plan2.ExecType {
	if c == nil || qry == nil {
		return plan2.ExecTypeTP
	}
	execType := vectorQueryExecType(
		sequenceExecType(plan2.GetExecType(qry, c.getHaveDDL(), c.isPrepare), qry),
		qry)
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

// admitAdaptiveDOP admits only implicit, local AP queries. A marker in the
// incoming context means this is nested internal SQL or a retry generation,
// so it reuses the parent slot and observes the current active count.
func (c *Compile) admitAdaptiveDOP(ctx context.Context, qry *planpb.Query, execType plan2.ExecType) {
	if c == nil {
		return
	}
	c.queryNCPU = 0
	if !adaptiveDOP(execType, qry) || c.proc == nil {
		return
	}
	if c.dopSlotHeld.Load() {
		if c.adaptiveTracker != nil {
			c.queryNCPU = adaptiveBudget(c.ncpu, c.adaptiveTracker.Active())
		}
		return
	}
	if ctx == nil {
		ctx = c.proc.GetTopContext()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if marker := moruntime.QueryConcurrencyMarkerFromContext(ctx); marker != nil {
		c.adaptiveTracker = marker.Tracker
		c.adaptiveMarker = marker
		c.queryNCPU = adaptiveBudget(c.ncpu, marker.Tracker.Active())
		return
	}
	tracker := moruntime.QueryConcurrencyTrackerForService(c.proc.GetService())
	if tracker == nil {
		return
	}
	active := tracker.Acquire()
	wrapped, marker := moruntime.WithQueryConcurrencyMarker(ctx, tracker)
	if marker == nil {
		tracker.Release()
		return
	}
	c.adaptiveTracker = tracker
	c.adaptiveMarker = marker
	c.adaptiveWrappedCtx = wrapped
	c.adaptivePreviousTop = c.proc.GetTopContext()
	c.dopSlotHeld.Store(true)
	c.proc.ReplaceTopCtx(wrapped)
	c.queryNCPU = adaptiveBudget(c.ncpu, active)
}

// releaseAdaptiveDOPSlot is safe on every terminal path and on pooled Compile
// reuse. The marker is deactivated before the count is decremented so a child
// that still holds the old context cannot observe a released slot as active.
func (c *Compile) releaseAdaptiveDOPSlot() {
	if c == nil {
		return
	}
	c.queryNCPU = 0
	if !c.dopSlotHeld.CompareAndSwap(true, false) {
		c.adaptiveTracker = nil
		c.adaptiveMarker = nil
		c.adaptiveWrappedCtx = nil
		c.adaptivePreviousTop = nil
		return
	}
	if c.adaptiveMarker != nil {
		c.adaptiveMarker.Active.Store(false)
	}
	if c.adaptiveTracker != nil {
		c.adaptiveTracker.Release()
	}
	if c.proc != nil && c.adaptiveWrappedCtx != nil && c.proc.GetTopContext() == c.adaptiveWrappedCtx {
		c.proc.ReplaceTopCtx(c.adaptivePreviousTop)
	}
	c.adaptiveTracker = nil
	c.adaptiveMarker = nil
	c.adaptiveWrappedCtx = nil
	c.adaptivePreviousTop = nil
}
