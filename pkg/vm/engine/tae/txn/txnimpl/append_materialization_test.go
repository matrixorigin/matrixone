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
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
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
	require.NoError(t, addRel.AlterTable(ctx, api.NewAddColumnReq(0, 0, "tail", types.T_int32.ToType().PlanType(), 2)))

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
			require.NoError(t, rel.AlterTable(ctx, api.NewAddColumnReq(0, 0, "tail", types.T_int32.ToType().PlanType(), 2)))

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
	require.NoError(t, addRel.AlterTable(ctx, api.NewAddColumnReq(0, 0, "tail", types.T_int32.ToType().PlanType(), 2)))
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
		ctx, api.NewAddColumnReq(0, 0, "tail", types.T_int32.ToType().PlanType(), 2)))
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
