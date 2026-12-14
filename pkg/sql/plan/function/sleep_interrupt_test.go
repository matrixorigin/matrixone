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
