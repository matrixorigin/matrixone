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

package process

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// GroupConcatAttempt collects strict cuts independently of the bounded
// warning batch. A remote sender captures this generation before sending.
type GroupConcatAttempt struct {
	remote     bool
	first      atomic.Uint64
	incomplete atomic.Bool

	mu     sync.Mutex
	writes []pendingWrite
}

type pendingWrite struct {
	commit func(context.Context) error
	abort  func(context.Context, error) error
}

// BeginGroupConcatAttempt runs before any pipelines start. Only a strict
// write needs deferred publication or mandatory remote completion.
func (proc *Process) BeginGroupConcatAttempt() {
	if proc.StrictDataWrite() {
		proc.Base.sqlContext.groupConcat = &GroupConcatAttempt{}
	}
}

// A worker only reports facts. Non-transactional writers for plans that
// can cut are placed on the coordinator, which owns the publication barrier.
func (proc *Process) BeginRemoteGroupConcatAttempt() {
	if proc.StrictDataWrite() {
		proc.Base.sqlContext.groupConcat = &GroupConcatAttempt{remote: true}
	}
}

func (proc *Process) GroupConcatWrites() *GroupConcatAttempt {
	a := proc.GroupConcatAttempt()
	if a == nil || a.remote {
		return nil
	}
	return a
}

func (proc *Process) GroupConcatAttempt() *GroupConcatAttempt {
	return proc.Base.sqlContext.groupConcat
}

func (a *GroupConcatAttempt) Report(row uint64, complete bool) {
	if row != 0 {
		a.first.CompareAndSwap(0, row)
	}
	if !complete {
		a.incomplete.Store(true)
	}
}

func (a *GroupConcatAttempt) Status() (uint64, bool) {
	if a == nil {
		return 0, false
	}
	return a.first.Load(), !a.incomplete.Load()
}

func (proc *Process) GroupConcatCutError() error {
	if a := proc.GroupConcatAttempt(); a != nil {
		row, complete := a.Status()
		if row != 0 {
			return moerr.NewGroupConcatCut(proc.Ctx, row)
		}
		if !complete {
			return moerr.NewNotSupportedNoCtx("strict write requires complete remote GROUP_CONCAT reporting")
		}
	}
	return nil
}

// StageWrite transfers one open file or snapshot per writer at clean EOF.
// Commit and abort must own their resources independently of operator Reset.
func (a *GroupConcatAttempt) StageWrite(commit func(context.Context) error, abort func(context.Context, error) error) {
	a.mu.Lock()
	a.writes = append(a.writes, pendingWrite{commit, abort})
	a.mu.Unlock()
}

// FinishWrites runs only on the coordinator, after all producers have joined.
// No lock spans file or catalog I/O. An unsuccessful commit leaves the current
// writer queued for abort, including when the commit panics.
func (a *GroupConcatAttempt) FinishWrites(ctx context.Context, cause error) error {
	if a == nil {
		return cause
	}
	for len(a.writes) > 0 {
		write := a.writes[0]
		if cause == nil {
			cause = write.commit(ctx)
		}
		a.writes[0] = pendingWrite{}
		a.writes = a.writes[1:]
		if cause != nil {
			if err := write.abort(ctx, cause); err != nil {
				cause = errors.Join(cause, err)
			}
		}
	}
	return cause
}
