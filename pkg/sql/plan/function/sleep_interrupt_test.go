// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestSleepInterrupt(t *testing.T) {
	proc := testutil.NewProcess(t)
	wake := make(chan struct{}, 1)
	ended := false
	proc.GetSessionInfo().BeginSleep = func() (<-chan struct{}, func()) {
		return wake, func() { ended = true }
	}
	wake <- struct{}{}
	value, err := sleepSeconds(proc, 3600)
	require.NoError(t, err)
	require.EqualValues(t, 1, value)
	require.True(t, ended)
	proc.GetSessionInfo().BeginSleep = nil
	value, err = sleepSeconds(proc, 0)
	require.NoError(t, err)
	require.Zero(t, value)
	ctx, cancel := context.WithCancel(proc.Ctx)
	defer cancel()
	proc.Ctx = ctx
	cancel()
	_, err = sleepSeconds(proc, 3600)
	require.ErrorIs(t, err, context.Canceled)
}

func TestSleepHugeDurationWaitsForCancellation(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	input, err := vector.NewConstFixed(types.T_uint64.ToType(), uint64(5000000000+5000000000), 1, proc.Mp())
	require.NoError(t, err)
	defer input.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_uint8.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(1))
	baseCtx := proc.Ctx
	defer func() { proc.Ctx = baseCtx }()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		proc.Ctx = ctx
		done := make(chan error, 1)
		go func() {
			done <- Sleep[uint64]([]*vector.Vector{input}, result, proc, 1, nil)
		}()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("SLEEP returned before cancellation: %v", err)
		default:
		}
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}
