// Copyright 2025 Matrix Origin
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

package merge

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/stretchr/testify/require"
)

type settingsRetryClock struct {
	*fakeClock
	waiting chan struct{}
}

func (c *settingsRetryClock) NewTimer(d time.Duration) clockwork.Timer {
	timer := c.fakeClock.NewTimer(d)
	if d == mergeSettingsRetryDelay {
		c.waiting <- struct{}{}
	}
	return timer
}

func settingsTestBatch(t *testing.T, mp *mpool.MPool, setting *MergeSettings, secondVersion uint32) *batch.Batch {
	t.Helper()
	bat := batch.New([]string{"account_id", "tid", "version", "settings"})
	bat.Vecs[1] = vector.NewVec(types.T_uint64.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_uint32.ToType())
	bat.Vecs[3] = vector.NewVec(types.T_json.ToType())
	encoded, err := types.ParseStringToByteJson(setting.String())
	require.NoError(t, err)
	for i, version := range []uint32{0, secondVersion} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], uint64(1001+i), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], version, false, mp))
		require.NoError(t, vector.AppendByteJson(bat.Vecs[3], encoded, false, mp))
	}
	bat.SetRowCount(2)
	return bat
}

func awaitSettingsPhase[T any](t *testing.T, ctx context.Context, phase <-chan T) T {
	t.Helper()
	select {
	case value := <-phase:
		return value
	case <-ctx.Done():
		t.Fatal("timed out waiting for the merge settings loader")
		var zero T
		return zero
	}
}

func TestMergeSettingsLookupPropagatesMissingCatalog(t *testing.T) {
	source := &TNCatalogEventSource{Catalog: &catalog.Catalog{RWMutex: new(sync.RWMutex)}}
	bat, release, _, err := source.GetMergeSettingsBatchFn()(context.Background())
	require.Error(t, err)
	require.Nil(t, bat)
	require.Nil(t, release)
}

func TestMergeSettingsBootstrapRetriesAtomically(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	setting := DefaultMergeSettings.Clone()
	setting.L0MaxCountStart = 43
	bad := settingsTestBatch(t, mp, setting, MergeSettingsVersion_Curr+1)
	defer bad.Clean(mp)
	good := settingsTestBatch(t, mp, setting, MergeSettingsVersion_Curr)
	defer good.Clean(mp)
	clock := &settingsRetryClock{fakeClock: newFakeClock(), waiting: make(chan struct{}, 1)}
	table1 := &observedVacuumTable{MergeTable: catalog.ToMergeTable(
		catalog.MockTableEntryWithDB(catalog.MockDBEntryWithAccInfo(1, 1001), 1001))}
	table2 := catalog.ToMergeTable(catalog.MockTableEntryWithDB(catalog.MockDBEntryWithAccInfo(1, 1002), 1002))
	var attempts, released atomic.Int32
	secondRead := make(chan struct{}, 1)
	readTS := types.BuildTS(100, 0)
	sched := NewMergeScheduler(time.Nanosecond, &dummyCatalogSource{
		initTables: []catalog.MergeTable{table1, table2},
		settingsFn: func(context.Context) (*batch.Batch, func(), types.TS, error) {
			release := func() { released.Add(1) }
			if attempts.Add(1) == 1 {
				return bad, release, readTS, nil
			}
			secondRead <- struct{}{}
			return good, release, readTS, nil
		},
	}, &dummyExecutor{}, clock)
	sched.Start()
	defer func() {
		sched.Stop()
		// Keep the fixture's batches alive through the cooperative read cleanup.
		sched.settingsReaderSlot <- struct{}{}
		<-sched.settingsReaderSlot
	}()
	awaitSettingsPhase(t, ctx, clock.waiting)

	// A manual vacuum requested during the failed bootstrap stays queued.
	require.NoError(t, sched.SendTrigger(NewMMsgTaskTrigger(table1).WithVacuumCheck(DefaultVacuumOpts).WithByUser(true)))
	require.Contains(t, requireQuery(t, sched, table1).Triggers, "VacuumOpts{")
	clock.Advance(time.Nanosecond)
	for _, table := range []catalog.MergeTable{table1, table2} {
		answer, err := sched.Query(ctx, table)
		require.NoError(t, err)
		require.True(t, sched.settingsPending.Load())
		require.Empty(t, answer.BaseTrigger)
		require.LessOrEqual(t, answer.NextCheckDue, time.Duration(0), "due work stayed gated")
	}
	require.Nil(t, sched.vacuumInFlight.Load())
	require.False(t, table1.scanned.Load())
	require.EqualValues(t, 1, released.Load())
	require.Error(t, sched.SendTrigger(NewMMsgTaskTrigger(table1).WithExpire(clock.Now().Add(time.Minute))))
	// A successful runtime unset supersedes the snapshot while it is loading.
	require.NoError(t, sched.SendConfig(table2.ID(), nil, readTS.Next()))
	require.Empty(t, requireQuery(t, sched, table2).BaseTrigger)

	clock.Advance(mergeSettingsRetryDelay)
	awaitSettingsPhase(t, ctx, secondRead)
	// The worker releases its slot after enqueueing the complete snapshot.
	select {
	case sched.settingsReaderSlot <- struct{}{}:
		<-sched.settingsReaderSlot
	case <-ctx.Done():
		t.Fatal("settings snapshot was not published")
	}
	want, err := setting.ToMMsgTaskTrigger()
	require.NoError(t, err)
	answer, err := sched.Query(ctx, table1)
	require.NoError(t, err)
	require.False(t, sched.settingsPending.Load())
	require.Equal(t, want.String(), answer.BaseTrigger)
	require.Empty(t, requireQuery(t, sched, table2).BaseTrigger)
	require.EqualValues(t, 2, released.Load())

	updated := setting.Clone()
	updated.L0MaxCountStart++
	require.NoError(t, sched.SendConfig(table1.ID(), updated, readTS.Next()))
	beforeStop := requireQuery(t, sched, table1).BaseTrigger
	require.NotEqual(t, want.String(), beforeStop)
	sched.Stop()
	// A successfully committed runtime update may arrive while stopped.
	require.NoError(t, sched.SendConfig(table2.ID(), setting, types.BuildTS(101, 0)))
	sched.Start()
	require.Equal(t, beforeStop, requireQuery(t, sched, table1).BaseTrigger)
	require.Equal(t, want.String(), requireQuery(t, sched, table2).BaseTrigger)
	require.EqualValues(t, 2, attempts.Load())
}

func TestMergeSettingsBootstrapCancelsAcrossRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	started := make(chan context.Context, 2)
	unblock := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(unblock) }) }
	defer release()
	var attempts atomic.Int32
	sched := NewMergeScheduler(time.Hour, &dummyCatalogSource{
		settingsFn: func(ctx context.Context) (*batch.Batch, func(), types.TS, error) {
			attempt := attempts.Add(1)
			started <- ctx
			if attempt == 1 {
				<-unblock // model a catalog wait that cannot observe cancellation
				return nil, nil, types.TS{}, errors.New("injected catalog error")
			}
			return nil, nil, types.BuildTS(100, 0), nil // authoritative empty snapshot
		},
	}, &dummyExecutor{}, NewStdClock())
	sched.Start()
	defer sched.Stop()
	first := awaitSettingsPhase(t, ctx, started)
	_, hasDeadline := first.Deadline()
	require.True(t, hasDeadline)

	stopped := make(chan struct{})
	go func() {
		sched.Stop()
		close(stopped)
	}()
	awaitSettingsPhase(t, ctx, stopped)
	require.ErrorIs(t, first.Err(), context.Canceled)

	sched.Start()
	_, err := sched.Query(ctx, nil)
	require.NoError(t, err)
	require.True(t, sched.settingsPending.Load())
	require.EqualValues(t, 1, attempts.Load())

	release()
	awaitSettingsPhase(t, ctx, started)
	select {
	case sched.settingsReaderSlot <- struct{}{}:
		<-sched.settingsReaderSlot
	case <-ctx.Done():
		t.Fatal("empty settings snapshot was not published")
	}
	_, err = sched.Query(ctx, nil)
	require.NoError(t, err)
	require.False(t, sched.settingsPending.Load())
	require.EqualValues(t, 2, attempts.Load())
}
