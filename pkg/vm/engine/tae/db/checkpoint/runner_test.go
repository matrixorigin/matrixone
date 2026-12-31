// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package checkpoint

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/stretchr/testify/assert"
)

func TestTableIDPredecessorUsesPublishedCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name                                     string
		globalState                              State
		legacy, differentBoundary, noIncremental bool
		wantGlobal                               bool
	}{
		{name: "published_global_replaces_compactable_incremental", globalState: ST_Finished, wantGlobal: true},
		{name: "pending_global", globalState: ST_Pending},
		{name: "running_global", globalState: ST_Running},
		{name: "legacy_global", globalState: ST_Finished, legacy: true},
		{name: "different_boundary", globalState: ST_Finished, differentBoundary: true},
		{name: "incremental_already_collected", globalState: ST_Finished, noIncremental: true, wantGlobal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRunnerStore("", time.Hour, time.Hour)
			predecessorEnd := types.BuildTS(100, 0)
			start := predecessorEnd.Next()
			newIndex := func() objectio.LocationSlice {
				var locations objectio.LocationSlice
				locations.AppendLocation(objectio.BuildLocation(objectio.MockObjectName(), objectio.NewExtent(1, 1, 1, 1), 1, 0))
				return locations
			}
			incrementalIndex, globalIndex := newIndex(), newIndex()
			if !tc.noIncremental {
				incremental := NewCheckpointEntry("", types.TS{}, predecessorEnd, ET_Incremental)
				incremental.SetState(ST_Finished)
				incremental.SetTableIDLocation(incrementalIndex)
				assert.True(t, store.AddICKPFinishedEntry(incremental))
			}
			globalEnd := start
			if tc.differentBoundary {
				globalEnd = types.BuildTS(50, 0)
			}
			global := NewCheckpointEntry("", types.TS{}, globalEnd, ET_Global)
			global.SetState(tc.globalState)
			if !tc.legacy {
				global.SetTableIDLocation(globalIndex)
			}
			// Use the real store: pending/running intents must remain invisible.
			if tc.globalState == ST_Finished {
				store.AddGCKPFinishedEntry(global)
			} else {
				assert.True(t, store.AddGCKPIntent(global))
			}
			job := &checkpointJob{executor: &checkpointExecutor{runner: &runner{store: store}}}
			entry := NewCheckpointEntry("", start, types.BuildTS(200, 0), ET_Incremental)
			location, requiredEnd, err := job.resolveICKPTableIDPredecessor(entry)
			assert.NoError(t, err)
			expected := incrementalIndex
			if tc.wantGlobal {
				expected = globalIndex
			}
			assert.Equal(t, expected, location)
			assert.Equal(t, predecessorEnd, requiredEnd)
		})
	}
}

func TestContextForForceICKP(t *testing.T) {
	t.Run("add the default timeout when the caller has none", func(t *testing.T) {
		ctx, cancel := contextForForceICKP(context.Background())
		defer cancel()

		deadline, hasDeadline := ctx.Deadline()
		assert.True(t, hasDeadline)
		assert.WithinDuration(t, time.Now().Add(defaultForceICKPTimeout), deadline, time.Second)
	})

	t.Run("preserve a longer caller deadline", func(t *testing.T) {
		callerDeadline := time.Now().Add(10 * time.Minute)
		parent, cancelParent := context.WithDeadline(context.Background(), callerDeadline)
		defer cancelParent()

		ctx, cancel := contextForForceICKP(parent)
		defer cancel()

		deadline, hasDeadline := ctx.Deadline()
		assert.True(t, hasDeadline)
		assert.Equal(t, callerDeadline, deadline)
	})
}

func TestForceICKPRetryBackoffIsBoundedAndCancelable(t *testing.T) {
	delay := time.Duration(0)
	for i := 0; i < 32; i++ {
		next := nextForceICKPRetryDelay(delay)
		assert.Greater(t, next, time.Duration(0))
		assert.LessOrEqual(t, next, forceICKPRetryMaximumDelay)
		assert.GreaterOrEqual(t, next, delay)
		delay = next
	}
	assert.Equal(t, forceICKPRetryMaximumDelay, delay)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	started := time.Now()
	err := waitForCheckpointRetry(ctx, context.Background(), time.Hour)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(started), time.Second)
}

func TestCkpCheck(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			defer testutils.AfterTest(t)()
			r := NewRunner(context.Background(), nil, nil, nil, nil, nil)

			for i := 0; i < 100; i += 10 {
				r.store.incrementals.Set(&CheckpointEntry{
					start:      types.BuildTS(int64(i), 0),
					end:        types.BuildTS(int64(i+9), 0),
					state:      ST_Finished,
					cnLocation: objectio.Location(fmt.Sprintf("loc-%d", i)),
					version:    1,
					entryType:  ET_Incremental,
				})
			}

			r.store.incrementals.Set(&CheckpointEntry{
				start:      types.BuildTS(int64(100), 0),
				end:        types.BuildTS(int64(109), 0),
				state:      ST_Running,
				cnLocation: objectio.Location("2;loc-100"),
				version:    1,
				entryType:  ET_Incremental,
			})

			ctx := context.Background()

			loc, e, err := r.CollectCheckpointsInRange(ctx, types.BuildTS(4, 0), types.BuildTS(5, 0))
			assert.NoError(t, err)
			assert.True(t, e.Equal(types.BuildTSForTest(9, 0)))
			assert.Equal(t, "2;loc-0;1;[0-0_9-0]", loc)

			loc, e, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(12, 0), types.BuildTS(25, 0))
			assert.NoError(t, err)
			assert.True(t, e.Equal(types.BuildTSForTest(29, 0)))
			assert.Equal(t, "2;loc-10;1;loc-20;1;[10-0_29-0]", loc)
		},
	)
}

func TestGetCheckpoints1(t *testing.T) {
	defer testutils.AfterTest(t)()
	r := NewRunner(context.Background(), nil, nil, nil, nil, nil)

	// ckp0[0,10]
	// ckp1[10,20]
	// ckp2[20,30]
	// ckp3[30,40]
	// ckp4[40,50(unfinished)]
	timestamps := make([]types.TS, 0)
	for i := 0; i < 6; i++ {
		ts := types.BuildTS(int64(i*10), 0)
		timestamps = append(timestamps, ts)
	}
	for i := 0; i < 5; i++ {
		entry := &CheckpointEntry{
			start:      timestamps[i].Next(),
			end:        timestamps[i+1],
			state:      ST_Finished,
			cnLocation: objectio.Location(fmt.Sprintf("ckp%d", i)),
			version:    1,
			entryType:  ET_Incremental,
		}
		if i == 4 {
			entry.state = ST_Pending
		}
		r.store.incrementals.Set(entry)
	}

	ctx := context.Background()
	// [0,10]
	location, checkpointed, err := r.CollectCheckpointsInRange(ctx, types.BuildTS(0, 1), types.BuildTS(10, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;ckp0;1;[0-1_10-0]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(10, 0)))

	// [45,50]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(45, 0), types.BuildTS(50, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "", location)
	assert.True(t, checkpointed.IsEmpty())

	// [30,45]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(30, 1), types.BuildTS(45, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;ckp3;1;[30-1_40-0]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(40, 0)))

	// [25,45]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(25, 1), types.BuildTS(45, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;ckp2;1;ckp3;1;[20-1_40-0]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(40, 0)))

	// [22,25]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(22, 1), types.BuildTS(25, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;ckp2;1;[20-1_30-0]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(30, 0)))

	// [22,35]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(22, 1), types.BuildTS(35, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;ckp2;1;ckp3;1;[20-1_40-0]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(40, 0)))
}
func TestGetCheckpoints2(t *testing.T) {
	defer testutils.AfterTest(t)()
	r := NewRunner(context.Background(), nil, nil, nil, nil, nil)

	// ckp0[0,10]
	// ckp1[10,20]
	// ckp2[20,30]
	// global3[0,30]
	// ckp3[30,40]
	// ckp4[40,50(unfinished)]
	timestamps := make([]types.TS, 0)
	for i := 0; i < 6; i++ {
		ts := types.BuildTS(int64(i*10), 0)
		timestamps = append(timestamps, ts)
	}
	for i := 0; i < 5; i++ {
		addGlobal := false
		if i == 3 {
			addGlobal = true
		}
		if addGlobal {
			entry := &CheckpointEntry{
				start:      types.TS{},
				end:        timestamps[i].Next(),
				state:      ST_Finished,
				cnLocation: objectio.Location(fmt.Sprintf("global%d", i)),
				version:    100,
				entryType:  ET_Global,
			}
			r.store.globals.Set(entry)
		}
		start := timestamps[i].Next()
		if addGlobal {
			start = start.Next()
		}
		entry := &CheckpointEntry{
			start:      start,
			end:        timestamps[i+1],
			state:      ST_Finished,
			cnLocation: objectio.Location(fmt.Sprintf("ckp%d", i)),
			version:    uint32(i),
			entryType:  ET_Incremental,
		}
		if i == 4 {
			entry.state = ST_Pending
		}
		r.store.incrementals.Set(entry)
	}

	ctx := context.Background()
	// [0,10]
	location, checkpointed, err := r.CollectCheckpointsInRange(ctx, types.BuildTS(0, 1), types.BuildTS(10, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;global3;100;[30-1_30-1]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(30, 1)))

	// [45,50]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(45, 0), types.BuildTS(50, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "", location)
	assert.True(t, checkpointed.IsEmpty())

	// [30,45]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(30, 2), types.BuildTS(45, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;ckp3;3;[30-2_40-0]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(40, 0)))

	// [25,45]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(25, 1), types.BuildTS(45, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;global3;100;ckp3;3;[30-1_40-0]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(40, 0)))

	// [22,25]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(22, 1), types.BuildTS(25, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;global3;100;[30-1_30-1]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(30, 1)))

	// [22,35]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(22, 1), types.BuildTS(35, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;global3;100;ckp3;3;[30-1_40-0]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(40, 0)))

	// [22,29]
	location, checkpointed, err = r.CollectCheckpointsInRange(ctx, types.BuildTS(22, 1), types.BuildTS(29, 0))
	assert.NoError(t, err)
	t.Log(location)
	t.Log(checkpointed.ToString())
	assert.Equal(t, "2;global3;100;[30-1_30-1]", location)
	assert.True(t, checkpointed.Equal(types.BuildTSForTest(30, 1)))
}
func TestICKPSeekLT(t *testing.T) {
	defer testutils.AfterTest(t)()
	r := NewRunner(context.Background(), nil, nil, nil, nil, nil)

	// ckp0[0,10]
	// ckp1[10,20]
	// ckp2[20,30]
	// ckp3[30,40]
	// ckp4[40,50(unfinished)]
	timestamps := make([]types.TS, 0)
	for i := 0; i < 6; i++ {
		ts := types.BuildTS(int64(i*10), 0)
		timestamps = append(timestamps, ts)
	}
	for i := 0; i < 5; i++ {
		entry := &CheckpointEntry{
			start:      timestamps[i].Next(),
			end:        timestamps[i+1],
			state:      ST_Finished,
			cnLocation: objectio.Location(fmt.Sprintf("ckp%d", i)),
			version:    uint32(i),
		}
		if i == 4 {
			entry.state = ST_Pending
		}
		r.store.incrementals.Set(entry)
	}

	// 0, 1
	ckps := r.ICKPSeekLT(types.BuildTS(0, 0), 1)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 1, len(ckps))
	assert.Equal(t, "ckp0", ckps[0].cnLocation.String())

	// 0, 0
	ckps = r.ICKPSeekLT(types.BuildTS(0, 0), 0)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 0, len(ckps))

	// 0, 2
	ckps = r.ICKPSeekLT(types.BuildTS(0, 0), 4)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 4, len(ckps))
	assert.Equal(t, "ckp0", ckps[0].cnLocation.String())
	assert.Equal(t, "ckp1", ckps[1].cnLocation.String())

	// 0, 4
	ckps = r.ICKPSeekLT(types.BuildTS(0, 0), 4)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 4, len(ckps))
	assert.Equal(t, "ckp0", ckps[0].cnLocation.String())
	assert.Equal(t, "ckp1", ckps[1].cnLocation.String())
	assert.Equal(t, "ckp2", ckps[2].cnLocation.String())
	assert.Equal(t, "ckp3", ckps[3].cnLocation.String())

	// 0,10
	ckps = r.ICKPSeekLT(types.BuildTS(0, 0), 10)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 4, len(ckps))
	assert.Equal(t, "ckp0", ckps[0].cnLocation.String())
	assert.Equal(t, "ckp1", ckps[1].cnLocation.String())
	assert.Equal(t, "ckp2", ckps[2].cnLocation.String())
	assert.Equal(t, "ckp3", ckps[3].cnLocation.String())

	// 5,1
	ckps = r.ICKPSeekLT(types.BuildTS(5, 0), 1)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 1, len(ckps))
	assert.Equal(t, "ckp1", ckps[0].cnLocation.String())

	// 50,1
	ckps = r.ICKPSeekLT(types.BuildTS(50, 0), 1)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 0, len(ckps))

	// 55,3
	ckps = r.ICKPSeekLT(types.BuildTS(55, 0), 3)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 0, len(ckps))

	// 40,3
	ckps = r.ICKPSeekLT(types.BuildTS(40, 0), 3)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 0, len(ckps))

	// 35,3
	ckps = r.ICKPSeekLT(types.BuildTS(35, 0), 3)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 0, len(ckps))

	// 30,3
	ckps = r.ICKPSeekLT(types.BuildTS(30, 0), 3)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 1, len(ckps))
	assert.Equal(t, "ckp3", ckps[0].cnLocation.String())

	// 30-2,3
	ckps = r.ICKPSeekLT(types.BuildTS(30, 2), 3)
	for _, e := range ckps {
		t.Log(e.String())
	}
	assert.Equal(t, 0, len(ckps))
}

func Test_RunnerStore1(t *testing.T) {
	store := newRunnerStore("", time.Second, time.Second*1000)
	_ = types.NextGlobalTsForTest()
	_ = types.NextGlobalTsForTest()
	t3 := types.NextGlobalTsForTest()
	intent, updated := store.UpdateICKPIntent(&t3, true, true)
	assert.True(t, updated)
	assert.True(t, intent.IsPolicyChecked())
	assert.True(t, intent.IsFlushChecked())
	assert.True(t, intent.IsPendding())
	assert.True(t, intent.AllChecked())
	assert.True(t, intent.end.EQ(&t3))

	taken, rollback := store.TakeICKPIntent()
	assert.NotNil(t, taken)
	assert.NotNil(t, rollback)
	assert.True(t, taken.IsRunning())
	assert.True(t, taken.end.EQ(&t3))

	prepared := store.PrepareCommitICKPIntent(taken)
	assert.True(t, prepared)

	store.CommitICKPIntent(taken)

	intent, updated = store.UpdateICKPIntent(&t3, true, true)
	assert.False(t, updated)
	assert.Nilf(t, intent, intent.String())
}

func Test_RunnerStore2(t *testing.T) {
	store := newRunnerStore("", time.Second, time.Second*1000)
	t1 := types.NextGlobalTsForTest()
	intent, updated := store.UpdateICKPIntent(&t1, false, false)
	assert.True(t, updated)
	assert.True(t, intent.start.IsEmpty())
	assert.True(t, intent.end.EQ(&t1))
	assert.True(t, intent.IsPendding())
	assert.False(t, intent.AllChecked())

	intent, updated = store.UpdateICKPIntent(&t1, true, false)
	assert.True(t, updated)
	assert.True(t, intent.IsPolicyChecked())
	assert.False(t, intent.IsFlushChecked())
	assert.True(t, intent.IsPendding())
	assert.False(t, intent.AllChecked())

	intent, updated = store.UpdateICKPIntent(&t1, false, true)
	assert.False(t, updated)
	assert.True(t, intent.IsPolicyChecked())
	assert.False(t, intent.IsFlushChecked())
	assert.True(t, intent.IsPendding())
	assert.False(t, intent.AllChecked())
	bornTime := intent.bornTime

	intent, updated = store.UpdateICKPIntent(&t1, true, true)
	assert.True(t, updated)
	assert.True(t, intent.IsPolicyChecked())
	assert.True(t, intent.IsFlushChecked())
	assert.True(t, intent.IsPendding())
	assert.True(t, intent.AllChecked())
	assert.True(t, intent.end.EQ(&t1))
	assert.True(t, bornTime.Equal(intent.bornTime))

	t2 := types.NextGlobalTsForTest()
	intent2, updated := store.UpdateICKPIntent(&t2, true, false)
	assert.False(t, updated)
	assert.Equal(t, intent, intent2)
	intent2, updated = store.UpdateICKPIntent(&t2, false, true)
	assert.False(t, updated)
	assert.Equal(t, intent, intent2)

	intent2, updated = store.UpdateICKPIntent(&t2, true, true)
	assert.True(t, updated)
	assert.True(t, intent2.IsPolicyChecked())
	assert.True(t, intent2.IsFlushChecked())
	assert.True(t, intent2.IsPendding())
	assert.True(t, intent2.AllChecked())
	assert.True(t, intent2.end.EQ(&t2))
}

func Test_RunnerStore3(t *testing.T) {
	store := newRunnerStore("", time.Second, time.Second*1000)

	t1 := types.NextGlobalTsForTest()
	intent, updated := store.UpdateICKPIntent(&t1, false, false)
	assert.True(t, updated)
	assert.True(t, intent.start.IsEmpty())
	assert.True(t, intent.end.EQ(&t1))
	assert.True(t, intent.IsPendding())

	intent2 := store.incrementalIntent.Load()
	assert.Equal(t, intent, intent2)

	t2 := types.NextGlobalTsForTest()
	intent3, updated := store.UpdateICKPIntent(&t2, true, true)
	assert.True(t, updated)
	assert.True(t, intent3.start.IsEmpty())
	assert.True(t, intent3.end.EQ(&t2))
	assert.True(t, intent3.IsPendding())
	intent4 := store.incrementalIntent.Load()
	assert.Equal(t, intent3, intent4)

	ii, updated := store.UpdateICKPIntent(&t1, true, true)
	assert.False(t, updated)
	assert.Equal(t, ii, intent4)

	taken, rollback := store.TakeICKPIntent()
	assert.NotNil(t, taken)
	assert.NotNil(t, rollback)
	assert.True(t, taken.IsRunning())
	intent5 := store.incrementalIntent.Load()
	assert.Equal(t, intent5, taken)

	taken2, rollback2 := store.TakeICKPIntent()
	assert.Nil(t, taken2)
	assert.Nil(t, rollback2)

	t3 := types.NextGlobalTsForTest()
	ii2, updated := store.UpdateICKPIntent(&t3, true, true)
	assert.False(t, updated)
	assert.Equal(t, ii2, intent5)

	rollback()
	intent6 := store.incrementalIntent.Load()
	assert.Nil(t, intent6)
	// assert.True(t, intent6.IsPendding())
	// assert.True(t, intent6.end.EQ(&t2))
	// assert.True(t, intent6.start.IsEmpty())
	// assert.Equal(t, intent6.bornTime, intent5.bornTime)
	// assert.Equal(t, intent6.refreshCnt, intent5.refreshCnt)
	// assert.Equal(t, intent6.policyChecked, intent5.policyChecked)
	// assert.Equal(t, intent6.flushChecked, intent5.flushChecked)

	ii2, updated = store.UpdateICKPIntent(&t3, true, true)
	assert.True(t, updated)
	assert.True(t, ii2.IsPendding())
	assert.True(t, ii2.end.EQ(&t3))
	assert.True(t, ii2.start.IsEmpty())

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-ii2.Wait()
	}()

	taken, rollback = store.TakeICKPIntent()
	assert.NotNil(t, taken)
	assert.NotNil(t, rollback)
	assert.True(t, taken.IsRunning())
	intent7 := store.incrementalIntent.Load()
	assert.Equal(t, intent7, taken)

	maxEntry := store.MaxIncrementalCheckpoint()
	assert.Nil(t, maxEntry)

	prepared := store.PrepareCommitICKPIntent(taken)
	assert.True(t, prepared)
	store.CommitICKPIntent(taken)
	assert.True(t, taken.IsFinished())

	wg.Wait()

	maxEntry = store.MaxIncrementalCheckpoint()
	assert.Equal(t, maxEntry, taken)

	intent8 := store.incrementalIntent.Load()
	assert.Nil(t, intent8)

	// UpdateICKPIntent with a smaller ts than the finished one
	intent9, updated := store.UpdateICKPIntent(&t3, true, true)
	assert.False(t, updated)
	assert.Nil(t, intent9)

	t4 := types.NextGlobalTsForTest()
	t4 = t4.Next()

	// UpdateICKPIntent with a larger ts than the finished one
	// check if the intent is updated
	// check if the start ts is equal to the last end ts
	intent10, updated := store.UpdateICKPIntent(&t4, true, true)
	assert.True(t, updated)
	assert.True(t, intent10.IsPendding())
	assert.True(t, intent10.end.EQ(&t4))
	prev := intent10.start.Prev()
	assert.True(t, prev.EQ(&t3))

	taken2, rollback2 = store.TakeICKPIntent()
	assert.NotNil(t, taken2)
	assert.NotNil(t, rollback2)
	assert.True(t, taken2.IsRunning())
	intent11 := store.incrementalIntent.Load()
	assert.Equal(t, intent11, taken2)
	t.Logf("taken2: %s", taken2.String())
	entries := store.incrementals.Items()
	for i, entry := range entries {
		t.Logf("entry[%d]: %s", i, entry.String())
	}

	// cannot commit a different intent with the incremental intent
	t5 := types.NextGlobalTsForTest()
	taken2_1 := InheritCheckpointEntry(taken2, WithEndEntryOption(t5))
	prepared = store.PrepareCommitICKPIntent(taken2_1)
	assert.False(t, prepared)

	prepared = store.PrepareCommitICKPIntent(taken2)
	assert.True(t, prepared)

	store.CommitICKPIntent(taken2)
	assert.True(t, taken2.IsFinished())
	entries = store.incrementals.Items()
	assert.Equal(t, 2, len(entries))
	for _, entry := range entries {
		assert.True(t, entry.IsFinished())
	}
	assert.Equalf(
		t,
		taken2.end.Next(),
		store.GetCheckpointed(),
		"%s:%s",
		taken2.end.ToString(),
		store.GetCheckpointed().ToString(),
	)

	timer := time.After(time.Second * 10)
	select {
	case <-intent10.Wait():
	case <-timer:
		assert.Equal(t, 1, 0)
	}
}

func Test_RunnerStore4(t *testing.T) {
	store := newRunnerStore("", time.Second, time.Second*1000)

	t1 := types.NextGlobalTsForTest()
	intent, updated := store.UpdateICKPIntent(&t1, true, false)
	assert.True(t, updated)
	assert.True(t, intent.start.IsEmpty())
	assert.True(t, intent.end.EQ(&t1))
	assert.True(t, intent.IsPendding())

	t2 := types.NextGlobalTsForTest()
	intent2, updated := store.UpdateICKPIntent(&t2, true, true)
	assert.True(t, updated)
	assert.True(t, intent2.start.IsEmpty())
	assert.True(t, intent2.end.EQ(&t2))
	assert.True(t, intent2.IsPendding())
	assert.True(t, intent2.AllChecked())

	taken, rollback := store.TakeICKPIntent()
	assert.NotNil(t, taken)
	assert.NotNil(t, rollback)

	t3 := types.NextGlobalTsForTest()
	intent3, updated := store.UpdateICKPIntent(&t3, true, true)
	assert.False(t, updated)
	assert.True(t, intent3.IsRunning())
	assert.True(t, intent3.end.EQ(&t2))

	rollback()
	intent4 := store.incrementalIntent.Load()
	assert.Nil(t, intent4)
	<-taken.Wait()
}

func Test_RunnerStore5(t *testing.T) {
	store := newRunnerStore("", time.Second, time.Second*1000)

	t1 := types.NextGlobalTsForTest()
	t2 := types.NextGlobalTsForTest()
	intent, updated := store.UpdateICKPIntent(&t2, true, false)
	assert.True(t, updated)
	assert.True(t, intent.start.IsEmpty())
	assert.True(t, intent.end.EQ(&t2))
	t.Log(intent.String())

	intent2, updated := store.UpdateICKPIntent(&t1, true, true)
	assert.True(t, updated)
	assert.True(t, intent2.end.EQ(&t1))
	assert.True(t, intent2.start.IsEmpty())
	assert.True(t, intent2.IsPendding())
	assert.True(t, intent2.AllChecked())
	assert.True(t, intent2.bornTime.After(intent.bornTime))
	t.Log(intent2.String())

	// sid string, start, end types.TS, typ EntryType, opts ...EntryOption,
	intent3 := NewCheckpointEntry(
		"", types.TS{}, types.NextGlobalTsForTest(), ET_Global,
	)
	assert.False(t, store.AddGCKPIntent(intent2))
	assert.False(t, store.AddGCKPIntent(nil))
	intent3.SetState(ST_Finished)
	assert.False(t, store.AddGCKPIntent(intent3))
	intent3.state = ST_Pending
	assert.True(t, store.AddGCKPIntent(intent3))
	assert.False(t, store.AddGCKPIntent(intent3))
	intent3.state = ST_Finished
	assert.False(t, store.RemoveGCKPIntent())
	intent3.state = ST_Pending
	assert.True(t, store.RemoveGCKPIntent())

}
func Test_RunnerStore6(t *testing.T) {
	store := newRunnerStore("", time.Second, time.Second*1000)

	t1 := types.NextGlobalTsForTest()
	entry1 := NewCheckpointEntry("", types.TS{}, t1, ET_Global)
	entry1.SetState(ST_Running)

	assert.True(t, store.AddGCKPIntent(entry1))

	locations, checkpointed, err := store.CollectCheckpointsInRange(
		context.Background(), types.TS{}, types.NextGlobalTsForTest(),
	)
	assert.NoError(t, err)

	// obj1 := objectio.MockObjectName()
	// loc1 := objectio.BuildLocation(obj1, objectio.NewExtent(1, 1, 1, 1), 1, 1)
	t.Log(locations)
	assert.Equalf(t, checkpointed, types.TS{}, checkpointed.ToString())
	words := strings.Split(locations, ";")
	_, err = objectio.StringToLocation(words[0])
	t.Log(err)
}

func Test_RunnerStore7(t *testing.T) {
	store := newRunnerStore("", time.Second, time.Second*1000)

	t1 := types.NextGlobalTsForTest()
	entry1 := NewCheckpointEntry("", types.TS{}, t1, ET_Global)
	entry1.SetState(ST_Running)

	entry2 := NewCheckpointEntry("", types.TS{}, t1, ET_Incremental)
	entry2.SetState(ST_Finished)
	nobjid := objectio.NewObjectid()
	objName := objectio.BuildObjectNameWithObjectID(&nobjid)
	entry2.SetLocation(objectio.MockLocation(objName), objectio.MockLocation(objName))

	assert.True(t, store.AddGCKPIntent(entry1))
	assert.True(t, store.AddICKPFinishedEntry(entry2))

	locations, checkpointed, err := store.CollectCheckpointsInRange(
		context.Background(), types.TS{}, types.NextGlobalTsForTest(),
	)
	assert.NoError(t, err)

	// obj1 := objectio.MockObjectName()
	// loc1 := objectio.BuildLocation(obj1, objectio.NewExtent(1, 1, 1, 1), 1, 1)
	t.Log(locations)
	assert.Equalf(t, checkpointed, t1, checkpointed.ToString())
	words := strings.Split(locations, ";")
	_, err = objectio.StringToLocation(words[1])
	assert.NoError(t, err)

}

func TestRunnerStoreMaxCheckpoint(t *testing.T) {
	store := newRunnerStore("", time.Second, time.Second*1000)

	previousGlobalEnd := types.NextGlobalTsForTest()
	previousGlobal := NewCheckpointEntry("", types.TS{}, previousGlobalEnd, ET_Global)
	previousGlobal.SetState(ST_Finished)
	assert.True(t, store.AddGCKPFinishedEntry(previousGlobal))
	assert.Same(t, previousGlobal, store.MaxCheckpoint())

	incrementalEnd := types.NextGlobalTsForTest()
	incremental := NewCheckpointEntry("", previousGlobalEnd, incrementalEnd, ET_Incremental)
	incremental.SetState(ST_Finished)
	assert.True(t, store.AddICKPFinishedEntry(incremental))
	assert.Same(t, incremental, store.MaxCheckpoint())
	inFlightGlobal := gckpContext{end: incrementalEnd, predecessor: incremental}

	globalEnd := incrementalEnd.Next()
	global := NewCheckpointEntry("", types.TS{}, globalEnd, ET_Global)
	assert.True(t, store.AddGCKPIntent(global))

	// A pending GCKP must not advance the durable GC boundary or remove the
	// predecessor it still needs to commit.
	_, updated := store.UpdateGCIntent(&globalEnd)
	assert.True(t, updated)
	globalDeleted, incrementalDeleted := store.TryGC()
	assert.Zero(t, globalDeleted)
	assert.Zero(t, incrementalDeleted)
	assert.Same(t, incremental, store.MaxIncrementalCheckpoint())
	assert.Same(t, incremental, store.MaxCheckpoint())

	// Once the GCKP is finished it durably replaces both the old global and its
	// incremental predecessor, so the same GC intent can collect them.
	global.SetState(ST_Finished)
	globalDeleted, incrementalDeleted = store.TryGC()
	assert.Equal(t, 1, globalDeleted)
	assert.Equal(t, 1, incrementalDeleted)
	assert.Nil(t, store.MaxIncrementalCheckpoint())
	assert.Same(t, global, store.MaxCheckpoint())
	assert.Same(t, incremental, inFlightGlobal.predecessor)
	assert.True(t, inFlightGlobal.predecessor.IsFinished())
	assert.Equal(t, incrementalEnd, inFlightGlobal.predecessor.GetEnd())

	newIncrementalEnd := types.NextGlobalTsForTest()
	newIncremental := NewCheckpointEntry("", globalEnd, newIncrementalEnd, ET_Incremental)
	newIncremental.SetState(ST_Finished)
	assert.True(t, store.AddICKPFinishedEntry(newIncremental))
	assert.Same(t, newIncremental, store.MaxCheckpoint())
}

func TestResolveCheckpointLSNAfterIncrementalGC(t *testing.T) {
	store := newRunnerStore("", time.Second, time.Second*1000)

	global := NewCheckpointEntry("", types.TS{}, types.NextGlobalTsForTest(), ET_Global)
	global.SetLSN(42, 42)
	global.SetState(ST_Finished)
	assert.True(t, store.AddGCKPFinishedEntry(global))
	assert.Nil(t, store.MaxIncrementalCheckpoint())

	assert.Equal(t, uint64(42), resolveCheckpointLSN(store, 0))
	assert.Equal(t, uint64(43), resolveCheckpointLSN(store, 43))
}

func TestForceGCKPPreservesRequestedRetention(t *testing.T) {
	r := NewRunner(context.Background(), nil, nil, nil, nil, nil)
	defer r.StopExecutor(ErrStopRunner)

	existingEnd := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	existing := NewCheckpointEntry("", types.TS{}, existingEnd, ET_Incremental)
	existing.SetState(ST_Finished)
	assert.True(t, r.store.AddICKPFinishedEntry(existing))

	requestedRetention := 2 * time.Hour
	executor := r.executor.Load()
	var executed *gckpContext
	executor.runGCKPFunc = func(_ context.Context, request *gckpContext, r *runner) error {
		executed = request
		entry := NewCheckpointEntry("", types.TS{}, request.end.Next(), ET_Global)
		entry.SetState(ST_Finished)
		r.store.AddGCKPFinishedEntry(entry)
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	assert.NoError(t, r.ForceGCKP(ctx, existingEnd, requestedRetention))
	if assert.NotNil(t, executed) {
		assert.Equal(t, requestedRetention, executed.histroyRetention)
		assert.Same(t, existing, executed.predecessor)
	}
	assert.NotNil(t, r.store.MaxGlobalCheckpoint())
}

func TestForceGCKPRequiresFreshICKPAfterGlobal(t *testing.T) {
	r := NewRunner(context.Background(), nil, nil, nil, nil, nil)
	defer r.StopExecutor(ErrStopRunner)

	existingEnd := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	existing := NewCheckpointEntry("", types.TS{}, existingEnd, ET_Global)
	existing.SetState(ST_Finished)
	assert.True(t, r.store.AddGCKPFinishedEntry(existing))

	executed := false
	r.executor.Load().runGCKPFunc = func(context.Context, *gckpContext, *runner) error {
		executed = true
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	assert.ErrorIs(t, r.ForceGCKP(ctx, existingEnd, 2*time.Hour), ErrGCKPNeedsFreshICKP)
	assert.False(t, executed)
	assert.Same(t, existing, r.store.MaxGlobalCheckpoint())
}

func TestForceGCKPReportsGlobalRebuildFailure(t *testing.T) {
	r := NewRunner(context.Background(), nil, nil, nil, nil, nil)
	defer r.StopExecutor(ErrStopRunner)

	existingEnd := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	existing := NewCheckpointEntry("", types.TS{}, existingEnd, ET_Incremental)
	existing.SetState(ST_Finished)
	assert.True(t, r.store.AddICKPFinishedEntry(existing))
	r.executor.Load().runGCKPFunc = func(context.Context, *gckpContext, *runner) error {
		return ErrBadIntent
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	assert.ErrorIs(t, r.ForceGCKP(ctx, existingEnd, 2*time.Hour), ErrBadIntent)
	assert.Nil(t, r.store.MaxGlobalCheckpoint())
}

func TestReleaseForceGCKPReservationRetriggersUncoveredICKP(t *testing.T) {
	r := NewRunner(context.Background(), nil, nil, nil, nil, nil)
	defer r.StopExecutor(ErrStopRunner)

	end := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	incremental := NewCheckpointEntry("", types.TS{}, end, ET_Incremental)
	incremental.SetState(ST_Finished)
	assert.True(t, r.store.AddICKPFinishedEntry(incremental))

	executed := make(chan *gckpContext, 1)
	executor := r.executor.Load()
	executor.globalPolicy.minCount = 1
	executor.runGCKPFunc = func(_ context.Context, request *gckpContext, _ *runner) error {
		executed <- request
		return nil
	}

	r.forceGCKPRequests.Add(1)
	r.releaseForceGCKPReservation()
	select {
	case request := <-executed:
		assert.Same(t, incremental, request.predecessor)
		assert.Equal(t, end, request.end)
	case <-time.After(time.Second):
		t.Fatal("suppressed automatic GCKP was not handed back")
	}
	assert.Zero(t, r.forceGCKPRequests.Load())
}

func Test_Executor1(t *testing.T) {
	var (
		gctx1, gctx2 gckpContext
	)
	gctx1.force = true
	gctx1.end = types.NextGlobalTsForTest()
	gctx1.histroyRetention = time.Duration(2)
	gctx2.end = types.NextGlobalTsForTest()
	gctx2.histroyRetention = time.Duration(1)
	gctx2.ckpLSN = 100
	gctx2.truncateLSN = 10
	gctx2.predecessor = NewCheckpointEntry("", gctx1.end, gctx2.end, ET_Incremental)
	gctx1.Merge(&gctx2)
	assert.True(t, gctx1.force)
	assert.Equal(t, gctx2.end, gctx1.end)
	assert.Equal(t, time.Duration(2), gctx1.histroyRetention)
	assert.Equal(t, gctx2.ckpLSN, gctx1.ckpLSN)
	assert.Equal(t, gctx2.truncateLSN, gctx1.truncateLSN)
	assert.Same(t, gctx2.predecessor, gctx1.predecessor)

	executor := newCheckpointExecutor(nil, nil)
	assert.True(t, executor.active.Load())

	done := make(chan struct{})
	running := make(chan struct{})
	mockRunICKP := func(ctx context.Context, _ *runner) (err error) {
		close(running)
		<-ctx.Done()
		close(done)
		err = context.Cause(ctx)
		return
	}
	executor.runICKPFunc = mockRunICKP
	go func() {
		err := executor.RunICKP()
		assert.Equal(t, err, ErrPendingCheckpoint)
	}()
	// wait running
	<-running
	// stop executor
	executor.StopWithCause(ErrPendingCheckpoint)
	<-done

	assert.False(t, executor.active.Load())
	err := executor.RunICKP()
	assert.Equal(t, err, ErrCheckpointDisabled)
	executor.StopWithCause(nil)
}

func TestGlobalCheckpointMaxInterval(t *testing.T) {
	r := NewRunner(context.Background(), nil, nil, nil, nil, nil)
	defer r.StopExecutor(ErrStopRunner)
	executor := r.executor.Load()
	runs := 0
	executor.runGCKPFunc = func(context.Context, *gckpContext, *runner) error {
		runs++
		return nil
	}
	var start types.TS
	at := func(minutes int) *CheckpointEntry {
		end := types.BuildTS(int64(time.Duration(minutes+1)*time.Minute), 0)
		entry := NewCheckpointEntry("", start, end, ET_Incremental)
		entry.SetState(ST_Finished)
		assert.True(t, r.store.AddICKPFinishedEntry(entry))
		start = end.Next()
		return entry
	}
	for _, c := range []struct{ minutes, runs int }{{0, 0}, {29, 0}, {30, 1}} {
		entry := at(c.minutes)
		executor.onGCKPEntries(&gckpContext{end: entry.GetEnd(), predecessor: entry})
		assert.Equal(t, c.runs, runs, "after %d minutes", c.minutes)
	}

	// The time counts from the last global checkpoint.
	global := NewCheckpointEntry("", types.TS{}, r.store.MaxIncrementalCheckpoint().GetEnd(), ET_Global)
	global.SetState(ST_Finished)
	assert.True(t, r.store.AddGCKPFinishedEntry(global))
	for _, c := range []struct{ minutes, runs int }{{59, 1}, {60, 2}} {
		entry := at(c.minutes)
		executor.onGCKPEntries(&gckpContext{end: entry.GetEnd(), predecessor: entry})
		assert.Equal(t, c.runs, runs, "after %d minutes", c.minutes)
	}
}
