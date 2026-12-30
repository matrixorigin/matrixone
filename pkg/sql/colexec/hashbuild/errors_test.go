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

package hashbuild

import (
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestTerminalBudgetError(t *testing.T) {
	t.Run("nil and unrelated pass through", func(t *testing.T) {
		require.NoError(t, TerminalBudgetError(context.Background(), nil))
		other := errors.New("other")
		require.Same(t, other, TerminalBudgetError(context.Background(), other))
	})

	for _, tc := range []struct {
		name      string
		component process.ExecutionResourceComponent
		want      []string
	}{
		{"memory", process.ExecutionResourceComponentMemory, []string{"memory", "requested=3", "used=5", "limit=7", "build width", "processLimitationSize", "join_spill_mem", "recovery headroom"}},
		{"spill disk", process.ExecutionResourceComponentSpillDisk, []string{"spill disk", "requested=3", "used=5", "limit=7", "sizes are in bytes", "LOCAL", "processLimitationSpillSize", "CN TOML", "[cn.frontend]", "0 = automatic"}},
		{"spill fd", process.ExecutionResourceComponentSpillFD, []string{"spill file descriptor", "requested=3", "used=5", "limit=7", "open-file limit"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := TerminalBudgetError(context.Background(), &process.ExecutionResourceError{
				Kind:      process.ExecutionResourceErrorAdmission,
				Component: tc.component,
				Requested: 3,
				Used:      5,
				Cap:       7,
				Message:   process.ErrExecutionResourceAdmission.Error() + ": requested=3 used=5 cap=7",
			})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM))
			require.NotErrorIs(t, err, process.ErrExecutionResourceAdmission)
			for _, want := range tc.want {
				require.Contains(t, err.Error(), want)
			}
			require.NotContains(t, err.Error(), process.ErrExecutionResourceAdmission.Error())
		})
	}

	t.Run("synthetic admission keeps reason without fake counters", func(t *testing.T) {
		err := TerminalBudgetError(context.Background(), &process.ExecutionResourceError{
			Kind:    process.ExecutionResourceErrorAdmission,
			Message: "join spill cannot make progress at depth 8: " + process.ErrExecutionResourceAdmission.Error(),
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM))
		require.Contains(t, err.Error(), "join spill cannot make progress at depth 8")
		require.NotContains(t, err.Error(), "requested=0")
		require.NotContains(t, err.Error(), process.ErrExecutionResourceAdmission.Error())
	})

	t.Run("resource admission keeps spill depth context", func(t *testing.T) {
		err := TerminalBudgetError(context.Background(), &process.ExecutionResourceError{
			Kind:      process.ExecutionResourceErrorAdmission,
			Component: process.ExecutionResourceComponentMemory,
			Requested: 3,
			Used:      5,
			Cap:       7,
			Message:   "join spill cannot make progress at depth 3",
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM))
		require.Contains(t, err.Error(), "hash build memory budget exceeded")
		require.Contains(t, err.Error(), "join spill cannot make progress at depth 3")
		require.NotContains(t, err.Error(), process.ErrExecutionResourceAdmission.Error())
	})

	t.Run("raw admission is generic resource exhaustion", func(t *testing.T) {
		err := TerminalBudgetError(context.Background(), process.ErrExecutionResourceAdmission)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM))
		require.Contains(t, err.Error(), "hash build resource budget exceeded")
		require.NotContains(t, err.Error(), process.ErrExecutionResourceAdmission.Error())
	})

	t.Run("physical capacity is terminal resource exhaustion", func(t *testing.T) {
		err := TerminalBudgetError(
			context.Background(), mpool.ErrAllocationAccountCapacity)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM))
		require.Contains(t, err.Error(), "hash build memory budget exceeded")
		require.Contains(t, err.Error(), "processLimitationSize")
	})

	t.Run("mpool capacity preserves allocator error", func(t *testing.T) {
		capacity := moerr.NewMPoolCapacityNoCtxf("mpool out of space")
		require.Same(t, capacity,
			TerminalBudgetError(context.Background(), capacity))
	})

	t.Run("physical lifecycle failure stays fatal", func(t *testing.T) {
		joined := errors.Join(
			mpool.ErrAllocationAccountCapacity,
			mpool.ErrAllocationAccountSealed,
		)
		require.Same(t, joined,
			TerminalBudgetError(context.Background(), joined))
	})

	for _, lifecycle := range []error{
		process.ErrExecutionResourceClosed,
		process.ErrExecutionResourceInvalid,
		process.ErrExecutionMemoryCeilingMissing,
	} {
		t.Run(lifecycle.Error(), func(t *testing.T) {
			joined := errors.Join(process.ErrExecutionResourceAdmission, lifecycle)
			require.Same(t, joined, TerminalBudgetError(context.Background(), joined))
		})
	}
}

func TestTerminalBudgetErrorForOperator(t *testing.T) {
	err := TerminalBudgetErrorForOperator(context.Background(), "merge order", &process.ExecutionResourceError{
		Kind:      process.ExecutionResourceErrorAdmission,
		Component: process.ExecutionResourceComponentSpillDisk,
		Requested: 64 << 10,
		Used:      8 << 20,
		Cap:       8 << 20,
		Message:   process.ErrExecutionResourceAdmission.Error() + ": requested=65536 used=8388608 cap=8388608",
	})

	require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM))
	require.Contains(t, err.Error(), "merge order spill disk budget exceeded (requested=65536, used=8388608, limit=8388608)")
	require.Contains(t, err.Error(), "CN TOML")
	require.NotContains(t, err.Error(), process.ErrExecutionResourceAdmission.Error())
	require.NotContains(t, err.Error(), "hash build")
}

func TestTerminalBudgetErrorPreservesPhysicalHeadroom(t *testing.T) {
	err := TerminalBudgetError(context.Background(), &process.ExecutionResourceError{
		Kind:      process.ExecutionResourceErrorAdmission,
		Component: process.ExecutionResourceComponentMemory,
		Requested: 8,
		PhysicalMemory: &process.ExecutionPhysicalMemoryPressure{
			SampledAvailable:      1 << 28,
			SafetyReserve:         1 << 30,
			ConfirmationAttempted: true,
		},
	})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM))
	require.ErrorContains(t, err, "hash build memory budget exceeded (requested=8, used=0, limit=0)")
	require.ErrorContains(t, err, "physical memory headroom: sampled_available=268435456 safety_reserve=1073741824")
	require.ErrorContains(t, err, "growth_headroom=0 confirmation_attempted=true")
	require.NotContains(t, err.Error(), "processLimitationSize")
}
