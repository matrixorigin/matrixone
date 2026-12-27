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

// Package spoolcleanup implements the local spool lifecycle shared by
// connector and dispatch. The senders own publication and their registers.
package spoolcleanup

import (
	"errors"

	"github.com/matrixorigin/matrixone/pkg/container/pSpool"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Delivery summarizes durable terminal publication, even when the data
// channel was full. Its zero value also covers a sender with no local edges.
type Delivery struct {
	incomplete bool
	failed     bool
	cause      error
}

// Record folds the effective result of one PublishTerminal into d. A later
// success cannot repair a missing publication or an earlier fatal terminal.
func (d *Delivery) Record(effective process.PipelineSignal, published bool) {
	if !published {
		d.incomplete = true
		return
	}
	if effective.EventType == process.EventEnd {
		return
	}
	d.failed = true
	if err := effective.TerminalErr(); d.cause == nil && !deliveryOnly(err) {
		d.cause = err
	}
}

// A joined failure can match the delivery sentinel and still contain an
// execution error. Keep the complete chain if any leaf is substantive.
func deliveryOnly(err error) bool {
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		for _, child := range children {
			if !deliveryOnly(child) {
				return false
			}
		}
		return len(children) > 0
	case interface{ Unwrap() error }:
		if cause := e.Unwrap(); cause != nil {
			return deliveryOnly(cause)
		}
	}
	return errors.Is(err, process.ErrPipelineEndSignalDeliveryFailed)
}

// Policy describes the two reasons a local sender can have a post-join
// cleanup owner. An ordinary sender has neither.
type Policy struct {
	PreservePrefix bool
	Accounted      bool
}

// keepQueued decides whether a receiver may still observe earlier batches.
// A requested End superseded by a fatal edge is not a producer error prefix.
// For a requested Error, a sibling may still need its prefix even if another
// reader has already failed.
func (p Policy) keepQueued(requested process.PipelineEventType, d Delivery, proc *process.Process) bool {
	switch requested {
	case process.EventEnd:
		return !d.incomplete && !d.failed
	case process.EventError:
		return p.PreservePrefix && !d.incomplete && (proc == nil || proc.GetQueryContextError() == nil)
	default:
		return false
	}
}

// Finish returns the spool to hand off to deferred cleanup, if any. Consult
// the registers only on abort, after publication to every sibling. A specific
// recorded failure takes precedence, but delivery fallout must never displace
// a real producer error. This does not change the terminal on any edge.
func (p Policy) Finish(
	sp *pSpool.PipelineSpool,
	proc *process.Process,
	requested process.PipelineSignal,
	d Delivery,
	regs ...*process.WaitRegister,
) *pSpool.PipelineSpool {
	if p.keepQueued(requested.EventType, d, proc) {
		return sp
	}
	cause := d.cause
	if cause == nil {
		cause = requested.TerminalErr()
		if d.incomplete || d.failed {
			// Publication yielded no specific cause. A shared edge may have
			// recorded a sibling's failure since it reported End to us.
			recorded := process.ResolvePipelineSpoolAbortError(regs...)
			if cause == nil || recorded != process.ErrPipelineEndSignalDeliveryFailed {
				cause = recorded
			}
		}
	}
	sp.Abort(cause)
	if p.Accounted {
		// A reader can still hold its current batch after Abort.
		return sp
	}
	return nil
}

// ReleaseCache drops reusable batches as soon as the sender is done. Keep
// the handle for pending slots until the owning scopes have joined.
func (p Policy) ReleaseCache(sp *pSpool.PipelineSpool) *pSpool.PipelineSpool {
	sp.ReleaseCache()
	if p.Accounted || p.PreservePrefix {
		return sp
	}
	return nil
}
