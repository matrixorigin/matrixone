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
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSequenceStateSharedByChildren(t *testing.T) {
	parent := &Process{Base: &BaseProcess{}}
	child := parent.NewNoContextChildProc(0)
	other := &Process{Base: &BaseProcess{}}
	baseline := map[uint64]string{1: "old"}
	parent.InitSeq(baseline, "previous")
	baseline[1] = "changed"

	value, ok := child.Sequence().Value(1)
	require.True(t, ok)
	require.Equal(t, "old", value)
	child.Sequence().RecordValue(1, "new")
	child.Sequence().RecordValue(2, "second")
	child.Sequence().MarkDeleted(3)
	child.Sequence().SetLastValue("second")
	value, ok = parent.Sequence().Value(1)
	require.True(t, ok)
	require.Equal(t, "new", value)
	value, ok = parent.Sequence().CurrentValue(1)
	require.True(t, ok)
	require.Equal(t, "old", value)
	require.Equal(t, "second", parent.Sequence().LastValue())
	require.Equal(t, []uint64{3}, parent.Sequence().DeletedKeys())
	_, ok = other.Sequence().Value(1)
	require.False(t, ok)

	added := parent.Sequence().AddedValues()
	added[1] = "changed"
	deleted := parent.Sequence().DeletedKeys()
	deleted[0] = 4
	require.Equal(t, map[uint64]string{1: "new", 2: "second"}, child.Sequence().AddedValues())
	require.Equal(t, []uint64{3}, child.Sequence().DeletedKeys())

	parent.InitSeq(map[uint64]string{4: "next"}, "next")
	require.Empty(t, child.Sequence().AddedValues())
	require.Empty(t, child.Sequence().DeletedKeys())
	_, ok = child.Sequence().Value(1)
	require.False(t, ok)
	value, ok = child.Sequence().Value(4)
	require.True(t, ok)
	require.Equal(t, "next", value)
	require.Equal(t, "next", child.Sequence().LastValue())
}

func TestSequenceStateConcurrent(t *testing.T) {
	parent := &Process{Base: &BaseProcess{}}
	child := parent.NewNoContextChildProc(0)
	const workers, iterations = 8, 20
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			state := child.Sequence()
			for i := 0; i < iterations; i++ {
				key := uint64(worker*iterations + i)
				state.RecordValue(key, strconv.FormatUint(key, 10))
				state.MarkDeleted(key)
				state.SetLastValue(strconv.FormatUint(key, 10))
				_, _ = parent.Sequence().Value(key)
				_ = parent.Sequence().AddedValues()
				_ = parent.Sequence().DeletedKeys()
				_ = parent.Sequence().LastValue()
			}
		}(worker)
	}
	wg.Wait()
	added := parent.Sequence().AddedValues()
	require.Len(t, added, workers*iterations)
	for key := uint64(0); key < workers*iterations; key++ {
		require.Equal(t, strconv.FormatUint(key, 10), added[key])
	}
	deleted := parent.Sequence().DeletedKeys()
	require.Len(t, deleted, workers*iterations)
	seen := make(map[uint64]bool, len(deleted))
	for _, key := range deleted {
		require.False(t, seen[key])
		seen[key] = true
	}
}

func TestSequenceGateCancellationAndIsolation(t *testing.T) {
	parent := &Process{Base: &BaseProcess{}}
	child := parent.NewNoContextChildProc(0)
	other := &Process{Base: &BaseProcess{}}
	release, err := parent.AcquireSequence(context.Background())
	require.NoError(t, err)
	defer func() {
		if release != nil {
			release()
		}
	}()

	otherRelease, err := other.AcquireSequence(context.Background())
	require.NoError(t, err)
	otherRelease()

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		waiterRelease, acquireErr := child.AcquireSequence(ctx)
		if acquireErr == nil {
			waiterRelease()
		}
		done <- acquireErr
	}()
	<-started
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled sequence waiter did not return")
	}

	release()
	release = nil
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = child.AcquireSequence(canceled)
	require.ErrorIs(t, err, context.Canceled)
	followup, err := child.AcquireSequence(context.Background())
	require.NoError(t, err)
	followup()
}

func TestSequenceGateScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	parent := &Process{Base: &BaseProcess{}, Ctx: ctx, InsertWarningRowBase: 17}
	err := parent.WithSequenceGate(func(child *Process) error {
		require.EqualValues(t, 17, child.InsertWarningRowBase)
		child.InsertWarningRowBase++
		release, err := child.AcquireSequence(ctx)
		require.NoError(t, err)
		release()
		require.Empty(t, parent.Sequence().gate)
		require.False(t, child.NewNoContextChildProc(0).holdsSequenceGate)
		canceled, stop := context.WithCancel(ctx)
		stop()
		_, err = child.AcquireSequence(canceled)
		return err
	})
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 17, parent.InsertWarningRowBase)
	release, err := parent.AcquireSequence(ctx)
	require.NoError(t, err)
	release()
}
