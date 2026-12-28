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

package txnimpl

import (
	"context"
	"fmt"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/data"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// These decorators park real ownership boundaries without a production hook.
type materializationFactory struct {
	catalog.DataFactory
	before           func()
	beforeFreeze     func(data.ObjectAppender, bool)
	beforePrepare    func(data.ObjectAppender, bool)
	beforeLockAppend func()
}

func (f *materializationFactory) MakeTableFactory() catalog.TableDataFactory {
	return func(e *catalog.TableEntry) data.Table {
		return &materializationTable{Table: f.DataFactory.MakeTableFactory()(e), factory: f}
	}
}

type materializationTable struct {
	data.Table
	factory *materializationFactory
}

func (t *materializationTable) LockAppend() {
	if t.factory.beforeLockAppend != nil {
		t.factory.beforeLockAppend()
	}
	t.Table.LockAppend()
}

func (t *materializationTable) GetHandle(tombstone bool) data.TableHandle {
	return &materializationHandle{TableHandle: t.Table.GetHandle(tombstone), factory: t.factory, tombstone: tombstone}
}
func (t *materializationTable) ApplyHandle(h data.TableHandle, tombstone bool) {
	t.Table.ApplyHandle(h.(*materializationHandle).TableHandle, tombstone)
}

type materializationHandle struct {
	data.TableHandle
	factory   *materializationFactory
	tombstone bool
}

func (h *materializationHandle) GetAppender() (data.ObjectAppender, error) {
	a, err := h.TableHandle.GetAppender()
	if err != nil {
		return nil, err
	}
	return &materializationAppender{ObjectAppender: a, factory: h.factory, tombstone: h.tombstone}, nil
}
func (h *materializationHandle) SetAppender(id *model.ID) data.ObjectAppender {
	return &materializationAppender{ObjectAppender: h.TableHandle.SetAppender(id), factory: h.factory, tombstone: h.tombstone}
}

type materializationAppender struct {
	data.ObjectAppender
	factory   *materializationFactory
	tombstone bool
}

func (a *materializationAppender) LockFreeze() {
	if a.factory.beforeFreeze != nil {
		a.factory.beforeFreeze(a.ObjectAppender, a.tombstone)
	}
	a.ObjectAppender.LockFreeze()
}
func (a *materializationAppender) PrepareAppend(ctx context.Context, merge bool, rows uint32, txn txnif.AsyncTxn) (txnif.AppendNode, bool, uint32, error) {
	if a.factory.beforeFreeze != nil {
		a.factory.beforeFreeze(a.ObjectAppender, a.tombstone)
	}
	if a.factory.beforePrepare != nil {
		a.factory.beforePrepare(a.ObjectAppender, a.tombstone)
	}
	return a.ObjectAppender.PrepareAppend(ctx, merge, rows, txn)
}
func (a *materializationAppender) ReserveAppend(offset, rows uint32) {
	if a.factory.before != nil {
		a.factory.before()
	}
	a.ObjectAppender.ReserveAppend(offset, rows)
}

func TestFreezeMaterializationDoesNotHoldAllocatorLocks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var blocked, armed atomic.Bool
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	dir := t.TempDir()
	c, mgr, driver := initTestContext(ctx, t, dir, func(factory catalog.DataFactory) catalog.DataFactory {
		return &materializationFactory{DataFactory: factory, before: func() {
			if armed.Load() && blocked.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
		}}
	})
	defer driver.Close()
	defer c.Close()
	defer mgr.Stop()
	schema := catalog.MockSchema(2, 0)
	setup, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	db, err := setup.CreateDatabase("db", "", "")
	require.NoError(t, err)
	seedRel, err := db.CreateRelation(schema)
	require.NoError(t, err)
	input := testutils.MockSchemaBatch(schema, 3)
	defer input.Close()
	seed := input.CloneWindow(0, 1, engine.DefaultAllocator)
	err = seedRel.Append(ctx, seed)
	seed.Close()
	require.NoError(t, err)
	require.NoError(t, setup.Commit(ctx))
	armed.Store(true)
	txns := make([]txnif.AsyncTxn, 2)
	for i := range txns {
		txns[i], err = mgr.StartTxn(nil)
		require.NoError(t, err)
		defer txns[i].Rollback(context.Background())
		db, err := txns[i].GetDatabase("db")
		require.NoError(t, err)
		rel, err := db.GetRelationByName(schema.Name)
		require.NoError(t, err)
		bat := input.CloneWindow(i+1, 1, engine.DefaultAllocator)
		err = rel.Append(ctx, bat)
		bat.Close()
		require.NoError(t, err)
	}
	freezeCount := func() uint64 {
		var metric dto.Metric
		require.NoError(t, v2.TxnTNFreezeDurationHistogram.Write(&metric))
		return metric.GetHistogram().GetSampleCount()
	}
	beforeFreeze := freezeCount()
	done := make(chan error, 1)
	go func() { done <- txns[0].Commit(ctx) }()
	// Cleanup unblocks and joins the owner before stopping its manager/catalog.
	defer func() { unblock(); require.NoError(t, <-done) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	secondDone := make(chan error, 1)
	go func() { secondDone <- txns[1].Commit(ctx) }()
	select {
	case err := <-secondDone:
		require.NoError(t, err)
	case <-ctx.Done():
		unblock()
		<-secondDone
		t.Fatal("later reservation blocked behind materialization")
	}
	unblock()
	// Join A before reading; retain the error for the deferred join oracle.
	err = <-done
	done <- err
	require.NoError(t, err)
	require.Equal(t, beforeFreeze+2, freezeCount())
	read, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	defer read.Rollback(context.Background())
	db, err = read.GetDatabase("db")
	require.NoError(t, err)
	rel, err := db.GetRelationByName(schema.Name)
	require.NoError(t, err)
	for row := 0; row < input.Length(); row++ {
		pk := input.Vecs[0].GetValue(row)
		value, isNull, err := rel.GetValueByFilter(ctx, handle.NewEQFilter(pk), 0)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, pk, value)
	}
	require.NoError(t, read.Commit(ctx))
}

func allocatorRelation(t *testing.T, txn txnif.AsyncTxn, schema *catalog.Schema) handle.Relation {
	t.Helper()
	db, err := txn.GetDatabase("db")
	require.NoError(t, err)
	rel, err := db.GetRelationByName(schema.Name)
	require.NoError(t, err)
	return rel
}

func appendAllocatorRow(t *testing.T, ctx context.Context, txn txnif.AsyncTxn, schema *catalog.Schema, input *batch.BatchWithDeletes, row int) {
	t.Helper()
	rel := allocatorRelation(t, txn, schema)
	batch := input.CloneWindow(row, 1, engine.DefaultAllocator)
	defer batch.Close()
	require.NoError(t, rel.Append(ctx, batch))
}

func TestFreezeReservationDoesNotBlockOtherObjectKind(t *testing.T) {
	for _, pauseTombstone := range []bool{false, true} {
		t.Run(fmt.Sprintf("pause_tombstone_%v", pauseTombstone), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			var armed, blocked atomic.Bool
			c, mgr, driver := initTestContext(ctx, t, t.TempDir(), func(f catalog.DataFactory) catalog.DataFactory {
				return &materializationFactory{DataFactory: f, beforePrepare: func(_ data.ObjectAppender, tombstone bool) {
					if armed.Load() && tombstone == pauseTombstone && blocked.CompareAndSwap(false, true) {
						close(entered)
						<-release
					}
				}}
			})
			defer driver.Close()
			defer c.Close()
			defer mgr.Stop()
			defer unblock()
			schema := catalog.MockSchema(2, 0)
			input := testutils.MockSchemaBatch(schema, 3)
			defer input.Close()
			setup, err := mgr.StartTxn(nil)
			require.NoError(t, err)
			defer setup.Rollback(context.Background())
			db, err := setup.CreateDatabase("db", "", "")
			require.NoError(t, err)
			rel, err := db.CreateRelation(schema)
			require.NoError(t, err)
			seed := input.CloneWindow(0, 2, engine.DefaultAllocator)
			err = rel.Append(ctx, seed)
			seed.Close()
			require.NoError(t, err)
			require.NoError(t, setup.Commit(ctx))
			insert, err := mgr.StartTxn(nil)
			require.NoError(t, err)
			defer insert.Rollback(context.Background())
			appendAllocatorRow(t, ctx, insert, schema, input, 2)
			remove, err := mgr.StartTxn(nil)
			require.NoError(t, err)
			defer remove.Rollback(context.Background())
			rel = allocatorRelation(t, remove, schema)
			id, row, err := rel.GetByFilter(ctx, handle.NewEQFilter(input.Vecs[0].GetValue(0)))
			require.NoError(t, err)
			require.NoError(t, rel.RangeDelete(id, row, row, handle.DT_Normal))
			first, second := insert, remove
			if pauseTombstone {
				first, second = remove, insert
			}
			armed.Store(true)
			done := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Add(1)
			go func() { defer wg.Done(); done <- first.Commit(ctx) }()
			defer func() { unblock(); wg.Wait() }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			secondDone := make(chan error, 1)
			wg.Add(1)
			go func() { defer wg.Done(); secondDone <- second.Commit(ctx) }()
			select {
			case err := <-secondDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("independent object kind blocked behind reservation")
			}
			unblock()
			require.NoError(t, <-done)
			wg.Wait()
			read, err := mgr.StartTxn(nil)
			require.NoError(t, err)
			defer read.Rollback(context.Background())
			rel = allocatorRelation(t, read, schema)
			_, _, err = rel.GetValueByFilter(ctx, handle.NewEQFilter(input.Vecs[0].GetValue(0)), 0)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound), "%v", err)
			for _, row := range []int{1, 2} {
				pk := input.Vecs[0].GetValue(row)
				value, isNull, err := rel.GetValueByFilter(ctx, handle.NewEQFilter(pk), 0)
				require.NoError(t, err)
				require.False(t, isNull)
				require.Equal(t, pk, value)
			}
			require.NoError(t, read.Commit(ctx))
		})
	}
}

func TestFreezeSelectedOwnersRollOverWithoutExtraCarriers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const owners = 4
	arrived, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	var armed atomic.Bool
	var arrivals atomic.Int32
	var mu sync.Mutex
	selected := make([]objectio.ObjectId, 0, owners)
	prepared := map[objectio.ObjectId]int{}
	c, mgr, driver := initTestContext(ctx, t, t.TempDir(), func(f catalog.DataFactory) catalog.DataFactory {
		return &materializationFactory{DataFactory: f, beforeFreeze: func(a data.ObjectAppender, tombstone bool) {
			if !armed.Load() || tombstone {
				return
			}
			n := arrivals.Add(1)
			if n <= owners {
				mu.Lock()
				selected = append(selected, *a.GetMeta().(*catalog.ObjectEntry).ID())
				if len(selected) == owners {
					close(arrived)
				}
				mu.Unlock()
				<-release
			}
		}, beforePrepare: func(a data.ObjectAppender, tombstone bool) {
			if !tombstone {
				mu.Lock()
				prepared[*a.GetMeta().(*catalog.ObjectEntry).ID()]++
				mu.Unlock()
			}
		}}
	})
	defer driver.Close()
	defer c.Close()
	defer mgr.Stop()
	defer unblock()
	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 2
	input := testutils.MockSchemaBatch(schema, owners+2)
	defer input.Close()
	setup, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	defer setup.Rollback(context.Background())
	db, err := setup.CreateDatabase("db", "", "")
	require.NoError(t, err)
	rel, err := db.CreateRelation(schema)
	require.NoError(t, err)
	entry := rel.GetMeta().(*catalog.TableEntry)
	seed := input.CloneWindow(0, 1, engine.DefaultAllocator)
	err = rel.Append(ctx, seed)
	seed.Close()
	require.NoError(t, err)
	require.NoError(t, setup.Commit(ctx))
	txns := make([]txnif.AsyncTxn, owners)
	for i := range txns {
		txns[i], err = mgr.StartTxn(nil)
		require.NoError(t, err)
		defer txns[i].Rollback(context.Background())
		appendAllocatorRow(t, ctx, txns[i], schema, input, i+1)
	}
	armed.Store(true)
	errs := make(chan error, owners)
	var wg sync.WaitGroup
	defer func() { unblock(); wg.Wait() }()
	for _, txn := range txns {
		wg.Add(1)
		go func(txn txnif.AsyncTxn) { defer wg.Done(); errs <- txn.Commit(ctx) }(txn)
	}
	select {
	case <-arrived:
	case <-ctx.Done():
		t.Fatal("referenced owners did not reach the reservation boundary")
	}
	mu.Lock()
	ids := append([]objectio.ObjectId(nil), selected...)
	mu.Unlock()
	require.Len(t, ids, owners)
	for _, id := range ids {
		require.Equal(t, ids[0], id)
	}
	unblock()
	wg.Wait()
	for range owners {
		require.NoError(t, <-errs)
	}
	require.Equal(t, 3, entry.ObjectCnt(false))
	mu.Lock()
	var partial objectio.ObjectId
	for id, rows := range prepared {
		if rows == 1 {
			partial = id
		}
	}
	mu.Unlock()
	require.NotEqual(t, objectio.ObjectId{}, partial)
	last, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	defer last.Rollback(context.Background())
	appendAllocatorRow(t, ctx, last, schema, input, owners+1)
	require.NoError(t, last.Commit(ctx))
	require.Equal(t, 3, entry.ObjectCnt(false), "the last writer must reuse remaining capacity")
	mu.Lock()
	partialRows := prepared[partial]
	mu.Unlock()
	require.Equal(t, 2, partialRows)
	read, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	defer read.Rollback(context.Background())
	rel = allocatorRelation(t, read, schema)
	for row := 0; row < input.Length(); row++ {
		pk := input.Vecs[0].GetValue(row)
		value, isNull, err := rel.GetValueByFilter(ctx, handle.NewEQFilter(pk), 0)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, pk, value)
	}
	require.NoError(t, read.Commit(ctx))
}

func TestFreezeCancelledCreatorLeavesSharedCarrierUsable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	freezeCtx, cancelFreeze := context.WithCancel(ctx)
	defer cancelFreeze()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	var blocked atomic.Bool
	var carrier objectio.ObjectId
	c, mgr, driver := initTestContext(ctx, t, t.TempDir(), func(f catalog.DataFactory) catalog.DataFactory {
		return &materializationFactory{DataFactory: f, beforeFreeze: func(a data.ObjectAppender, tombstone bool) {
			if !tombstone && blocked.CompareAndSwap(false, true) {
				carrier = *a.GetMeta().(*catalog.ObjectEntry).ID()
				close(entered)
				<-release
			}
		}}
	})
	defer driver.Close()
	defer c.Close()
	defer mgr.Stop()
	defer unblock()
	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 4
	input := testutils.MockSchemaBatch(schema, 3)
	defer input.Close()
	setup, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	defer setup.Rollback(context.Background())
	db, err := setup.CreateDatabase("db", "", "")
	require.NoError(t, err)
	rel, err := db.CreateRelation(schema)
	require.NoError(t, err)
	entry := rel.GetMeta().(*catalog.TableEntry)
	require.NoError(t, setup.Commit(ctx))
	first, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	defer first.Rollback(context.Background())
	appendAllocatorRow(t, ctx, first, schema, input, 0)
	done := make(chan error, 1)
	var wg sync.WaitGroup
	var second txnif.AsyncTxn
	wg.Add(1)
	go func() { defer wg.Done(); done <- first.Commit(freezeCtx) }()
	defer func() {
		unblock()
		wg.Wait()
		if second != nil {
			_ = second.Rollback(context.Background())
		}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second, err = mgr.StartTxn(nil)
	require.NoError(t, err)
	appendAllocatorRow(t, ctx, second, schema, input, 1)
	secondDone := make(chan error, 1)
	wg.Add(1)
	go func() { defer wg.Done(); secondDone <- second.Commit(ctx) }()
	select {
	case err := <-secondDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("shared carrier user blocked behind its selected creator")
	}
	cancelFreeze()
	unblock()
	require.ErrorIs(t, <-done, context.Canceled)
	wg.Wait()
	require.NoError(t, mgr.WaitEmpty(ctx))
	require.Equal(t, 1, entry.ObjectCnt(false), "cancellation must not create another carrier")
	obj, err := entry.GetObjectByID(&carrier, false)
	require.NoError(t, err)
	require.Zero(t, obj.GetObjectData().(interface{ RefCount() int64 }).RefCount())
	third, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	defer third.Rollback(context.Background())
	appendAllocatorRow(t, ctx, third, schema, input, 2)
	require.NoError(t, third.Commit(ctx))
	require.Equal(t, 1, entry.ObjectCnt(false))
	require.Equal(t, uint64(2), entry.GetRows())
	read, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	defer read.Rollback(context.Background())
	rel = allocatorRelation(t, read, schema)
	_, _, err = rel.GetValueByFilter(ctx, handle.NewEQFilter(input.Vecs[0].GetValue(0)), 0)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound), "%v", err)
	for _, row := range []int{1, 2} {
		pk := input.Vecs[0].GetValue(row)
		value, isNull, err := rel.GetValueByFilter(ctx, handle.NewEQFilter(pk), 0)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, pk, value)
	}
	require.NoError(t, read.Commit(ctx))
}

func TestEvolvedLayoutSealsOldCarriers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	writerSelected := make(chan struct{})
	releaseWriter := make(chan struct{})
	var arm, parked atomic.Bool
	c, mgr, driver := initTestContext(ctx, t, t.TempDir(), func(f catalog.DataFactory) catalog.DataFactory {
		return &materializationFactory{DataFactory: f, beforePrepare: func(_ data.ObjectAppender, tombstone bool) {
			if !tombstone && arm.Load() && parked.CompareAndSwap(false, true) {
				close(writerSelected)
				select {
				case <-releaseWriter:
				case <-ctx.Done():
				}
			}
		}}
	})
	defer driver.Close()
	defer c.Close()
	defer mgr.Stop()
	defer cancel()

	schema := catalog.MockSchema(2, 0)
	schema.Extra.FeatureFlag |= features.SchemaEvolved
	input := testutils.MockSchemaBatch(schema, 2)
	defer input.Close()
	setup, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	db, err := setup.CreateDatabase("db", "", "")
	require.NoError(t, err)
	rel, err := db.CreateRelation(schema)
	require.NoError(t, err)
	first := input.CloneWindow(0, 1, engine.DefaultAllocator)
	err = rel.Append(ctx, first)
	first.Close()
	require.NoError(t, err)
	table := rel.GetMeta().(*catalog.TableEntry)
	require.NoError(t, setup.Commit(ctx))
	id := objectio.NewObjectid()
	old, err := table.CreateCommittedObject(types.BuildTS(0, 1),
		&objectio.CreateObjOpt{Stats: objectio.NewObjectStatsWithObjectID(&id, true, false, false)},
		c.DataFactory.MakeObjectFactory())
	require.NoError(t, err)
	require.True(t, old.GetObjectData().IsAppendable())

	drop, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	dropRel := allocatorRelation(t, drop, schema)
	require.NoError(t, dropRel.SoftDeleteObject(old.ID(), false))

	writer, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	appendAllocatorRow(t, ctx, writer, schema, input, 1)
	add, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	addRel := allocatorRelation(t, add, schema)
	require.NoError(t, addRel.AlterTable(ctx, newInstantAddTailReq(2)))

	addApplying, releaseAdd := make(chan struct{}), make(chan struct{})
	base := add.GetBase().(*txnbase.Txn)
	base.SetApplyCommitFn(func(_ txnif.AsyncTxn) error {
		close(addApplying)
		select {
		case <-releaseAdd:
		case <-ctx.Done():
		}
		base.SetApplyCommitFn(nil)
		return base.ApplyCommit()
	})
	addDone := make(chan error, 1)
	go func() { addDone <- add.Commit(ctx) }()
	select {
	case <-addApplying:
	case <-ctx.Done():
		t.Fatal("ADD did not reach apply")
	}
	arm.Store(true)
	writerDone := make(chan error, 1)
	go func() { writerDone <- writer.Commit(ctx) }()
	select {
	case <-writerSelected:
	case <-ctx.Done():
		t.Fatal("writer did not acquire an old appender")
	}
	close(releaseAdd)
	select {
	case err := <-addDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("ADD could not publish with an old appender pinned")
	}
	require.Equal(t, uint16(2), table.GetLastestSchema(false).GetSeqnum("tail"))
	require.NoError(t, drop.Rollback(ctx))
	require.False(t, old.GetObjectData().IsAppendable(), "old carrier stays sealed after its drop rolls back")
	close(releaseWriter)
	select {
	case err := <-writerDone:
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	case <-ctx.Done():
		t.Fatal("old writer did not terminate")
	}
	require.Equal(t, uint64(1), table.GetRows())
}

func TestEvolvedLayoutCommitOrders(t *testing.T) {
	for _, name := range []string{"writer-first", "add-first", "add-rollback", "delete-after-add"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			c, mgr, driver := initTestContext(ctx, t, t.TempDir())
			defer driver.Close()
			defer c.Close()
			defer mgr.Stop()
			schema := catalog.MockSchema(2, 0)
			schema.Extra.FeatureFlag |= features.SchemaEvolved
			input := testutils.MockSchemaBatch(schema, 2)
			defer input.Close()
			setup, err := mgr.StartTxn(nil)
			require.NoError(t, err)
			db, err := setup.CreateDatabase("db", "", "")
			require.NoError(t, err)
			rel, err := db.CreateRelation(schema)
			require.NoError(t, err)
			seed := input.CloneWindow(0, 1, engine.DefaultAllocator)
			err = rel.Append(ctx, seed)
			seed.Close()
			require.NoError(t, err)
			entry := rel.GetMeta().(*catalog.TableEntry)
			require.NoError(t, setup.Commit(ctx))

			writer, err := mgr.StartTxn(nil)
			require.NoError(t, err)
			if name == "delete-after-add" {
				old := allocatorRelation(t, writer, schema)
				id, off, err := old.GetByFilter(ctx, handle.NewEQFilter(input.Vecs[0].GetValue(0)))
				require.NoError(t, err)
				require.NoError(t, old.RangeDelete(id, off, off, handle.DT_Normal))
			} else {
				appendAllocatorRow(t, ctx, writer, schema, input, 1)
			}
			add, err := mgr.StartTxn(nil)
			require.NoError(t, err)
			rel = allocatorRelation(t, add, schema)
			require.NoError(t, rel.AlterTable(ctx, newInstantAddTailReq(2)))

			switch name {
			case "writer-first":
				require.NoError(t, writer.Commit(ctx))
				require.NoError(t, add.Commit(ctx))
				writerTS, addTS := writer.GetPrepareTS(), add.GetPrepareTS()
				require.True(t, writerTS.LT(&addTS))
				require.Equal(t, uint64(2), entry.GetRows())
			case "add-first":
				require.NoError(t, add.Commit(ctx))
				err := writer.Commit(ctx)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
				require.Equal(t, uint64(1), entry.GetRows())
			case "add-rollback":
				require.NoError(t, add.Rollback(ctx))
				require.NoError(t, writer.Commit(ctx))
				require.Equal(t, -1, entry.GetLastestSchema(false).GetColIdx("tail"))
				require.Equal(t, uint64(2), entry.GetRows())
			case "delete-after-add":
				require.NoError(t, add.Commit(ctx))
				require.NoError(t, writer.Commit(ctx))
				require.Equal(t, uint64(0), entry.GetRows())
			}
		})
	}
}

func TestEvolvedLayoutBoundAppend(t *testing.T) {
	ctx := t.Context()
	c, mgr, driver := initTestContext(ctx, t, t.TempDir())
	defer driver.Close()
	defer c.Close()
	defer mgr.Stop()
	schema := catalog.MockSchema(2, 0)
	schema.Extra.FeatureFlag |= features.SchemaEvolved
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()

	setup, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	db, err := setup.CreateDatabase("db", "", "")
	require.NoError(t, err)
	rel, err := db.CreateRelation(schema)
	require.NoError(t, err)
	table := rel.GetMeta().(*catalog.TableEntry)
	require.NoError(t, setup.Commit(ctx))
	old, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	oldRel := allocatorRelation(t, old, schema)

	add, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	addRel := allocatorRelation(t, add, schema)
	require.NoError(t, addRel.AlterTable(ctx, newInstantAddTailReq(2)))
	require.NoError(t, add.Commit(ctx))

	// Both writes carry the same vectors. Only the first transaction has an
	// older schema binding that explains the missing column.
	require.True(t, moerr.IsMoErrCode(oldRel.Append(ctx, bat), moerr.ErrTxnNeedRetryWithDefChanged))
	current, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	currentRel := allocatorRelation(t, current, schema)
	require.True(t, moerr.IsMoErrCode(currentRel.Append(ctx, bat), moerr.ErrInvalidInput))
	require.NoError(t, old.Rollback(ctx))
	require.NoError(t, current.Rollback(ctx))
	require.Zero(t, table.GetRows())
	require.Zero(t, table.ObjectCnt(false))
}

func TestEvolvedLayoutUploadChecksEveryBlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	publishing, resume := make(chan struct{}), make(chan struct{})
	var pause atomic.Bool
	c, mgr, driver := initTestContext(ctx, t, t.TempDir(), func(f catalog.DataFactory) catalog.DataFactory {
		return &materializationFactory{DataFactory: f, beforeLockAppend: func() {
			if pause.CompareAndSwap(true, false) {
				close(publishing)
				<-resume
			}
		}}
	})
	defer driver.Close()
	defer c.Close()
	defer mgr.Stop()

	schema := catalog.MockSchema(3, 2)
	require.NoError(t, schema.ApplyAlterTable(api.NewRemoveColumnReq(0, 0, 1, 1)))
	schema.Extra.FeatureFlag |= features.SchemaEvolved
	require.Equal(t, 1, schema.GetSingleSortKeyIdx())
	require.Equal(t, uint16(2), schema.GetSingleSortKey().SeqNum)

	setup, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	db, err := setup.CreateDatabase("db", "", "")
	require.NoError(t, err)
	rel, err := db.CreateRelation(schema)
	require.NoError(t, err)
	entry := rel.GetMeta().(*catalog.TableEntry)
	fs := setup.GetStore().(*txnStore).rt.Fs
	require.NoError(t, setup.Commit(ctx))

	writeFile := func(layout *catalog.Schema, corrupt bool) (objectio.ObjectStats, any, any) {
		t.Helper()
		var seqnums []uint16
		for _, col := range layout.ColDefs {
			if !col.IsPhyAddr() {
				seqnums = append(seqnums, col.SeqNum)
			}
		}
		id := objectio.NewObjectid()
		w, err := ioutil.NewBlockWriterNew(fs, objectio.BuildObjectNameWithObjectID(&id), 0, seqnums, false)
		require.NoError(t, err)
		w.SetPrimaryKey(uint16(layout.GetSingleSortKeyIdx()))
		input := testutils.MockSchemaBatch(layout, 2)
		defer input.Close()
		for i := range 2 {
			window := input.CloneWindow(i, 1, engine.DefaultAllocator)
			block, err := w.WriteBatch(window.AsBatch())
			window.Close()
			require.NoError(t, err)
			if i == 1 && corrupt {
				// Preserve the offsets while clearing the second block's key type.
				block.ColumnMeta(layout.GetSingleSortKey().SeqNum)[0] = 0
			}
		}
		_, _, err = w.Sync(ctx)
		require.NoError(t, err)
		var tail any
		if idx := layout.GetColIdx("tail"); idx >= 0 {
			tail = input.Vecs[idx].GetValue(0)
		}
		return w.GetObjectStats(objectio.WithCNCreated(), objectio.WithSorted()), input.Vecs[layout.GetSingleSortKeyIdx()].GetValue(0), tail
	}
	importFile := func(rel handle.Relation, stats objectio.ObjectStats) error {
		t.Helper()
		vec := vector.NewVec(types.T_varbinary.ToType(), engine.DefaultAllocator)
		defer vector.ReleaseVector(vec)
		require.NoError(t, vector.AppendBytes(vec, stats[:], false, vec.MPool()))
		return rel.AddDataFiles(ctx, vec)
	}

	old, _, _ := writeFile(schema, false)
	writer, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	oldRel := allocatorRelation(t, writer, schema)

	add, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	require.NoError(t, allocatorRelation(t, add, schema).AlterTable(
		ctx, newInstantAddTailReq(3)))
	next := entry.GetVisibleSchema(add, false)
	valid, key, expected := writeFile(next, false)
	pause.Store(true)
	addDone := make(chan struct{})
	var addErr error
	go func() {
		defer close(addDone)
		addErr = add.Commit(ctx)
	}()
	release := sync.OnceFunc(func() { close(resume) })
	defer func() {
		release()
		<-addDone
	}()
	select {
	case <-publishing:
	case <-ctx.Done():
		t.Fatal("ADD did not reach the candidate lock")
	}
	// An incoming CN transaction can provide a snapshot at the DDL's commit
	// timestamp even while the TN is still applying the transaction.
	fresh, err := mgr.StartTxnWithStartTSAndSnapshotTS(nil, add.GetCommitTS(), types.TS{})
	require.NoError(t, err)
	visible := entry.GetVisibleSchema(fresh, false)
	if visible.GetColIdx("tail") >= 0 {
		// Before the fix, binding the new layout already succeeded here, but
		// AddDataFiles rejected a complete file as invalid against the shortcut.
		require.NoError(t, importFile(allocatorRelation(t, fresh, visible), valid))
	}
	require.Same(t, schema, visible, "the new layout must remain invisible while candidate selection is held")
	release()
	<-addDone
	require.NoError(t, addErr)

	err = importFile(oldRel, old)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	require.NoError(t, writer.Rollback(ctx))

	current := entry.GetLastestSchema(false)
	rel = allocatorRelation(t, fresh, current)
	err = importFile(rel, old)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
	corrupt, _, _ := writeFile(current, true)
	err = importFile(rel, corrupt)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
	require.ErrorContains(t, err, "invalid data object column sequence 2")
	require.Zero(t, entry.ObjectCnt(false))

	require.NoError(t, importFile(rel, valid))
	require.NoError(t, fresh.Commit(ctx))
	require.Equal(t, 1, entry.ObjectCnt(false))

	read, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	rel = allocatorRelation(t, read, current)
	obj, err := rel.GetObject(valid.ObjectName().ObjectId(), false)
	require.NoError(t, err)
	defer obj.Close()
	var rows *batch.BatchWithDeletes
	require.NoError(t, obj.HybridScan(ctx, &rows, 0, []int{current.GetColIdx("tail"), current.GetSingleSortKeyIdx()}, engine.DefaultAllocator))
	defer rows.Close()
	require.Equal(t, 1, rows.Length())
	require.False(t, rows.Vecs[0].IsNull(0))
	require.Equal(t, expected, rows.Vecs[0].GetValue(0))
	require.Equal(t, key, rows.Vecs[1].GetValue(0))
	keyValue := key.(int32)
	require.True(t, valid.SortKeyZoneMap().ContainsKey(types.EncodeInt32(&keyValue)))
	_, _, err = rel.GetValueByFilter(ctx, handle.NewEQFilter(key), 0)
	require.NoError(t, err)
	require.NoError(t, read.Commit(ctx))
}

func TestEvolvedLayoutUploadChecksObjectHeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c, mgr, driver := initTestContext(ctx, t, t.TempDir())
	defer driver.Close()
	defer c.Close()
	defer mgr.Stop()

	schema := catalog.MockSchema(3, 2)
	require.NoError(t, schema.ApplyAlterTable(api.NewRemoveColumnReq(0, 0, 1, 1)))
	schema.Extra.FeatureFlag |= features.SchemaEvolved

	setup, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	db, err := setup.CreateDatabase("db", "", "")
	require.NoError(t, err)
	rel, err := db.CreateRelation(schema)
	require.NoError(t, err)
	entry := rel.GetMeta().(*catalog.TableEntry)
	fs := setup.GetStore().(*txnStore).rt.Fs
	require.NoError(t, setup.Commit(ctx))

	add, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	require.NoError(t, allocatorRelation(t, add, schema).AlterTable(
		ctx, newInstantAddTailReq(3)))
	require.NoError(t, add.Commit(ctx))

	current := entry.GetLastestSchema(false)
	var seqnums []uint16
	for _, col := range current.ColDefs {
		if !col.IsPhyAddr() {
			seqnums = append(seqnums, col.SeqNum)
		}
	}

	writeWithCorruptedMeta := func(corrupt func(meta objectio.ObjectMeta) []byte) objectio.ObjectStats {
		t.Helper()
		id := objectio.NewObjectid()
		objName := objectio.BuildObjectNameWithObjectID(&id)
		w, err := ioutil.NewBlockWriterNew(fs, objName, 0, seqnums, false)
		require.NoError(t, err)
		w.SetPrimaryKey(uint16(current.GetSingleSortKeyIdx()))
		input := testutils.MockSchemaBatch(current, 2)
		defer input.Close()
		for i := range 2 {
			window := input.CloneWindow(i, 1, engine.DefaultAllocator)
			_, err := w.WriteBatch(window.AsBatch())
			window.Close()
			require.NoError(t, err)
		}
		_, _, err = w.Sync(ctx)
		require.NoError(t, err)
		stats := w.GetObjectStats(objectio.WithCNCreated(), objectio.WithSorted())
		if corrupt == nil {
			return stats
		}

		// Load the decompressed ObjectMeta, mutate it, append uncompressed to
		// a new object file, and point ObjectStats.Extent at it.
		loc := stats.BlockLocation(0, current.Extra.BlockMaxRows)
		meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
		require.NoError(t, err)
		mutMeta := corrupt(objectio.ObjectMeta(append([]byte(nil), meta...)))

		fileName := stats.ObjectName().String()
		ent, err := fs.StatFile(ctx, fileName)
		require.NoError(t, err)
		ioVec := &fileservice.IOVector{
			FilePath: fileName,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: ent.Size}},
		}
		require.NoError(t, fs.Read(ctx, ioVec))
		raw := append([]byte(nil), ioVec.Entries[0].Data...)
		ioVec.Release()
		metaOffset := uint32(len(raw))
		raw = append(raw, mutMeta...)

		newID := objectio.NewObjectid()
		newName := objectio.BuildObjectNameWithObjectID(&newID)
		require.NoError(t, fs.Write(ctx, fileservice.IOVector{
			FilePath: newName.String(),
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(raw)), Data: raw}},
		}))
		require.NoError(t, objectio.SetObjectStatsObjectName(&stats, newName))
		require.NoError(t, objectio.SetObjectStatsExtent(&stats, objectio.NewExtent(compress.None, metaOffset, uint32(len(mutMeta)), uint32(len(mutMeta)))))
		return stats
	}

	// expandMetaColumns constructs a structurally valid ObjectMeta (passes
	// CheckedDataBlocks) with MetaColumnCount incremented by 1 on the object
	// header, and optionally on every block as well.
	expandMetaColumns := func(tb testing.TB, meta objectio.ObjectMeta, alsoBlocks bool) []byte {
		tb.Helper()
		origData := meta.MustDataMeta()
		dataStart := len(meta) - len(origData)
		colSlotLen := uint32(len(objectio.BuildObjectMeta(1)) - len(objectio.BuildObjectMeta(0)))
		origObjLen := origData.Length()
		blkCnt := origData.BlockCount()
		origIdx := origData.BlockIndex()
		// BlockIndex is 4-byte block count followed by blkCnt * (4-byte offset + 4-byte length).
		idxSize := uint32(4) + blkCnt*uint32(8)

		var out []byte
		out = append(out, meta[:dataStart]...)
		out = append(out, origData[:origObjLen]...)
		out = append(out, make([]byte, colSlotLen)...)
		out = append(out, origData[origObjLen:origObjLen+idxSize]...)

		newBlkStarts := make([]uint32, blkCnt)
		newBlkLens := make([]uint32, blkCnt)
		for i := range blkCnt {
			oldOff, oldLen := origIdx.BlockMetaPos(i)
			blkBytes := append([]byte(nil), origData[oldOff:oldOff+oldLen]...)
			if alsoBlocks {
				blkObj := objectio.BlockObject(blkBytes)
				blkObj.BlockHeader().SetMetaColumnCount(blkObj.GetMetaColumnCount() + 1)
				blkBytes = append(blkBytes, make([]byte, colSlotLen)...)
			}
			newBlkStarts[i] = uint32(len(out) - dataStart)
			newBlkLens[i] = uint32(len(blkBytes))
			out = append(out, blkBytes...)
		}
		newData := objectio.ObjectMeta(out).MustDataMeta()
		newData.BlockHeader().SetMetaColumnCount(origData.BlockHeader().MetaColumnCount() + 1)
		newIdx := newData.BlockIndex()[:idxSize]
		for i := range blkCnt {
			newIdx.SetBlockMetaPos(i, newBlkStarts[i], newBlkLens[i])
		}
		// Verify CheckedDataBlocks accepts this mutated metadata so the test
		// genuinely exercises B5 rather than failing earlier in CheckedDataBlocks.
		_, checkedOK := objectio.ObjectMeta(out).CheckedDataBlocks(uint16(blkCnt))
		require.True(tb, checkedOK, "mutated meta must pass CheckedDataBlocks to test B5")
		return out
	}

	importFile := func(stats objectio.ObjectStats) error {
		txn, err := mgr.StartTxn(nil)
		require.NoError(t, err)
		defer func() { _ = txn.Rollback(ctx) }()
		vec := vector.NewVec(types.T_varbinary.ToType(), engine.DefaultAllocator)
		defer vector.ReleaseVector(vec)
		require.NoError(t, vector.AppendBytes(vec, stats[:], false, vec.MPool()))
		err = allocatorRelation(t, txn, current).AddDataFiles(ctx, vec)
		if err != nil {
			return err
		}
		return txn.Commit(ctx)
	}

	cases := []struct {
		name    string
		wantMsg string
		corrupt func(tb testing.TB, meta objectio.ObjectMeta) []byte
	}{
		{
			name:    "header_max_seqnum_mismatch",
			wantMsg: "inconsistent data object header metadata",
			corrupt: func(_ testing.TB, meta objectio.ObjectMeta) []byte {
				meta.MustDataMeta().BlockHeader().SetMaxSeqnum(current.MaxSeqnum() - 1)
				return meta
			},
		},
		{
			name:    "header_rows_mismatch",
			wantMsg: "inconsistent data object header metadata",
			corrupt: func(_ testing.TB, meta objectio.ObjectMeta) []byte {
				hdr := meta.MustDataMeta().BlockHeader()
				hdr.SetRows(hdr.Rows() - 1)
				return meta
			},
		},
		{
			name:    "header_column_count_mismatch",
			wantMsg: "inconsistent data object header metadata",
			corrupt: func(_ testing.TB, meta objectio.ObjectMeta) []byte {
				hdr := meta.MustDataMeta().BlockHeader()
				hdr.SetColumnCount(hdr.ColumnCount() - 1)
				return meta
			},
		},
		{
			name:    "joint_header_and_blocks_column_count_mismatch",
			wantMsg: "inconsistent data object header metadata",
			corrupt: func(tb testing.TB, meta objectio.ObjectMeta) []byte {
				data := meta.MustDataMeta()
				hdr := data.BlockHeader()
				hdr.SetColumnCount(hdr.ColumnCount() - 1)
				blocks, ok := meta.CheckedDataBlocks(uint16(data.BlockCount()))
				require.True(tb, ok)
				for _, blk := range blocks {
					blk.BlockHeader().SetColumnCount(blk.GetColumnCount() - 1)
				}
				return meta
			},
		},
		{
			name:    "header_meta_column_count_mismatch_passes_checked_blocks",
			wantMsg: "inconsistent data object header metadata",
			corrupt: func(tb testing.TB, meta objectio.ObjectMeta) []byte {
				return expandMetaColumns(tb, meta, false)
			},
		},
		{
			name:    "joint_header_and_blocks_meta_column_count_mismatch",
			wantMsg: "inconsistent data object header metadata",
			corrupt: func(tb testing.TB, meta objectio.ObjectMeta) []byte {
				return expandMetaColumns(tb, meta, true)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := writeWithCorruptedMeta(func(meta objectio.ObjectMeta) []byte {
				return tc.corrupt(t, meta)
			})
			err := importFile(bad)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
			require.ErrorContains(t, err, tc.wantMsg)
		})
	}
	require.Zero(t, entry.ObjectCnt(false))

	// Appendable data object uploads are rejected explicitly for evolved tables.
	t.Run("appendable_upload_rejected", func(t *testing.T) {
		goodStats := writeWithCorruptedMeta(nil)
		objectio.WithAppendable()(&goodStats)
		err := importFile(goodStats)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
		require.ErrorContains(t, err, "appendable data object upload is not supported")
	})
	require.Zero(t, entry.ObjectCnt(false))

	// Positive control: uncorrupted full-column object passes B5 and commits.
	good := writeWithCorruptedMeta(nil)
	require.NoError(t, importFile(good))
	require.Equal(t, 1, entry.ObjectCnt(false))
}

func newInstantAddTailReq(seq uint32) *api.AlterTableReq {
	return api.NewAddColumnDefReq(0, 0, &plan.ColDef{
		Name:    "tail",
		Seqnum:  seq,
		Typ:     types.T_int32.ToType().PlanType(),
		Default: &plan.Default{NullAbility: true},
	}, 2)
}

func TestLegacyZeroWidthAppend(t *testing.T) {
	for _, oid := range []types.T{types.T_char, types.T_varchar, types.T_binary, types.T_varbinary} {
		original := types.New(oid, 0, 0)
		widened := types.New(oid, 10, 0)
		require.Equal(t, oid == types.T_char || oid == types.T_varchar, isLosslessVarlenaWidening(original, widened), oid)
		require.False(t, isLosslessVarlenaWidening(widened, original))
		widened.CollationVersion++
		require.False(t, isLosslessVarlenaWidening(original, widened))
	}
}

func TestEvolvedAppendAllowsLosslessVarlenaWidening(t *testing.T) {
	ctx := t.Context()
	c, mgr, driver := initTestContext(ctx, t, t.TempDir())
	defer driver.Close()
	defer c.Close()
	defer mgr.Stop()

	schema := catalog.NewEmptySchema("evolved_varlena")
	require.NoError(t, schema.AppendPKCol("id", types.T_int32.ToType(), 0))
	require.NoError(t, schema.AppendCol("vc", types.New(types.T_varchar, 10, 0)))
	require.NoError(t, schema.AppendCol("ch", types.New(types.T_char, 10, 0)))
	require.NoError(t, schema.AppendCol("vb", types.New(types.T_varbinary, 10, 0)))
	require.NoError(t, schema.AppendCol("bi", types.New(types.T_binary, 10, 0)))
	require.NoError(t, schema.AppendCol("dec", types.New(types.T_decimal64, 10, 2)))
	require.NoError(t, schema.Finalize(false))
	schema.Extra.FeatureFlag |= features.SchemaEvolved

	setup, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	db, err := setup.CreateDatabase("db", "", "")
	require.NoError(t, err)
	_, err = db.CreateRelation(schema)
	require.NoError(t, err)
	require.NoError(t, setup.Commit(ctx))

	makeRow := func(vcTyp, chTyp, vbTyp, biTyp, decTyp types.Type, id int32, payload string) *batch.BatchWithDeletes {
		bat := batch.NewBatchWithDeletes(6)
		idVec := vector.NewVec(types.T_int32.ToType(), engine.DefaultAllocator)
		require.NoError(t, vector.AppendFixed(idVec, id, false, engine.DefaultAllocator))
		bat.AddVector(idVec)
		for _, typ := range []types.Type{vcTyp, chTyp, vbTyp, biTyp} {
			v := vector.NewVec(typ, engine.DefaultAllocator)
			require.NoError(t, vector.AppendBytes(v, []byte(payload), false, engine.DefaultAllocator))
			bat.AddVector(v)
		}
		dVec := vector.NewVec(decTyp, engine.DefaultAllocator)
		require.NoError(t, vector.AppendFixed(dVec, types.Decimal64(100), false, engine.DefaultAllocator))
		bat.AddVector(dVec)
		return bat
	}

	// Widened varlena types (CN ReplaceDef in-place widening) must be accepted.
	widened := makeRow(
		types.New(types.T_varchar, 20, 0),
		types.New(types.T_char, 20, 0),
		types.New(types.T_varbinary, 20, 0),
		types.New(types.T_binary, 20, 0),
		types.New(types.T_decimal64, 10, 2),
		1, "0123456789abcdef",
	)
	defer widened.Close()
	wTxn, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	require.NoError(t, allocatorRelation(t, wTxn, schema).Append(ctx, widened))
	require.NoError(t, wTxn.Commit(ctx))

	// Narrowing, cross-Oid varlena mismatch, and non-varlena width/scale changes must be rejected.
	for _, tc := range []struct {
		name string
		bat  *batch.BatchWithDeletes
	}{
		{
			name: "narrow_varchar",
			bat: makeRow(
				types.New(types.T_varchar, 5, 0), types.New(types.T_char, 10, 0),
				types.New(types.T_varbinary, 10, 0), types.New(types.T_binary, 10, 0),
				types.New(types.T_decimal64, 10, 2), 2, "abc",
			),
		},
		{
			name: "cross_oid_varchar_to_char",
			bat: makeRow(
				types.New(types.T_char, 20, 0), types.New(types.T_char, 10, 0),
				types.New(types.T_varbinary, 10, 0), types.New(types.T_binary, 10, 0),
				types.New(types.T_decimal64, 10, 2), 3, "abc",
			),
		},
		{
			name: "cross_oid_varbinary_to_varchar",
			bat: makeRow(
				types.New(types.T_varchar, 10, 0), types.New(types.T_char, 10, 0),
				types.New(types.T_varchar, 20, 0), types.New(types.T_binary, 10, 0),
				types.New(types.T_decimal64, 10, 2), 4, "abc",
			),
		},
		{
			name: "decimal_width_widening_rejected",
			bat: makeRow(
				types.New(types.T_varchar, 10, 0), types.New(types.T_char, 10, 0),
				types.New(types.T_varbinary, 10, 0), types.New(types.T_binary, 10, 0),
				types.New(types.T_decimal64, 12, 2), 5, "abc",
			),
		},
		{
			name: "same_width_different_charset_rejected",
			bat: func() *batch.BatchWithDeletes {
				vc := types.New(types.T_varchar, 10, 0)
				vc.Charset = types.CharsetUTF8MB4UnicodeCI
				return makeRow(
					vc, types.New(types.T_char, 10, 0),
					types.New(types.T_varbinary, 10, 0), types.New(types.T_binary, 10, 0),
					types.New(types.T_decimal64, 10, 2), 6, "abc",
				)
			}(),
		},
		{
			name: "widened_different_collation_version_rejected",
			bat: func() *batch.BatchWithDeletes {
				vc := types.New(types.T_varchar, 20, 0)
				vc.CollationVersion = 1
				return makeRow(
					vc, types.New(types.T_char, 10, 0),
					types.New(types.T_varbinary, 10, 0), types.New(types.T_binary, 10, 0),
					types.New(types.T_decimal64, 10, 2), 7, "abc",
				)
			}(),
		},
		{
			name: "zero_width_rejected",
			bat: makeRow(
				types.New(types.T_varchar, 0, 0), types.New(types.T_char, 10, 0),
				types.New(types.T_varbinary, 10, 0), types.New(types.T_binary, 10, 0),
				types.New(types.T_decimal64, 10, 2), 8, "abc",
			),
		},
		{
			name: "widened_varbinary_charset_change_rejected",
			bat: func() *batch.BatchWithDeletes {
				vb := types.New(types.T_varbinary, 20, 0)
				vb.Charset = types.CharsetUTF8MB4UnicodeCI
				return makeRow(
					types.New(types.T_varchar, 10, 0), types.New(types.T_char, 10, 0),
					vb, types.New(types.T_binary, 10, 0),
					types.New(types.T_decimal64, 10, 2), 9, "abc",
				)
			}(),
		},
		{
			name: "widened_binary_charset_change_rejected",
			bat: func() *batch.BatchWithDeletes {
				bi := types.New(types.T_binary, 20, 0)
				bi.Charset = types.CharsetUTF8MB4UnicodeCI
				return makeRow(
					types.New(types.T_varchar, 10, 0), types.New(types.T_char, 10, 0),
					types.New(types.T_varbinary, 10, 0), bi,
					types.New(types.T_decimal64, 10, 2), 10, "abc",
				)
			}(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.bat.Close()
			txn, err := mgr.StartTxn(nil)
			require.NoError(t, err)
			defer func() { _ = txn.Rollback(ctx) }()
			err = allocatorRelation(t, txn, schema).Append(ctx, tc.bat)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
		})
	}
}

func TestInstantAddRejectsSameTxnPriorWrite(t *testing.T) {
	ctx := t.Context()
	c, mgr, driver := initTestContext(ctx, t, t.TempDir())
	defer driver.Close()
	defer c.Close()
	defer mgr.Stop()

	schema := catalog.MockSchema(2, 0)
	setup, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	db, err := setup.CreateDatabase("db", "", "")
	require.NoError(t, err)
	_, err = db.CreateRelation(schema)
	require.NoError(t, err)
	require.NoError(t, setup.Commit(ctx))

	input := testutils.MockSchemaBatch(schema, 1)
	defer input.Close()

	txn, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	defer func() { _ = txn.Rollback(ctx) }()
	rel := allocatorRelation(t, txn, schema)
	require.NoError(t, rel.Append(ctx, input))
	err = rel.AlterTable(ctx, newInstantAddTailReq(2))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
}
