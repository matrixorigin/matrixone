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

package disttae

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	testfront "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
)

func TestEqualityDomainBlockBound(t *testing.T) {
	// Exercise both ends and the interior of signed ranges including nulls.
	for _, values := range [][]int32{{0, 0, 0, 1}, {-2, -1, -2, 2}, {0, 0}, {-1, 1}, {-2147483648, 2147483647}} {
		zm := index.NewZM(types.T_int32, 0)
		var sum int64
		for _, x := range values {
			require.NoError(t, zm.Update(x))
			sum += int64(x)
		}
		zm.SetSum(types.EncodeInt64(&sum))
		col := objectio.BuildColumnMeta()
		col.SetZoneMap(zm)
		col.SetNullCnt(1)
		for _, v := range values {
			d := equalityDomain{value: int64(v)}
			actual := uint64(1)
			for _, x := range values {
				if x != v {
					actual++
				}
			}
			n := d.nonMatches(col, uint32(len(values)+1))
			require.LessOrEqual(t, n, actual)
			if sum == 0 {
				require.Zero(t, n)
			}
			if len(values) == 4 && values[0] == 0 {
				require.Equal(t, actual, n)
			}
		}
	}
}

func TestEqualityDomainLiveKeys(t *testing.T) {
	var d equalityDomain
	// The object-name index orders these file numbers by their encoded bytes.
	// Tombstone row IDs order them numerically across the 255/256 boundary.
	segment := objectio.NewSegmentid()
	for _, record := range []struct {
		file        uint16
		rows, known uint32
	}{
		{256, 120000, 119760},
		{257, 90000, 89820},
		{255, 90000, 180},
	} {
		id := objectio.NewObjectidWithSegmentIDAndNum(segment, record.file)
		stats := objectio.NewObjectStatsWithObjectID(id, false, true, true)
		zm := index.NewZM(types.T_int32, 0)
		require.NoError(t, zm.Update(int32(0)))
		require.NoError(t, zm.Update(int32(record.rows-1)))
		require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(stats, zm))
		require.NoError(t, objectio.SetObjectStatsRowCnt(stats, record.rows))
		require.True(t, d.add(objectio.ObjectEntry{ObjectStats: *stats}, uint64(record.known)))
	}
	// Before the tombstone debit, historical nonmatches may exceed the key span.
	require.True(t, d.prepareDiscounts(300000, 0, 0))
	var del objectio.ObjectEntry
	zm := index.NewZM(types.T_Rowid, 0)
	for _, file := range []uint16{255, 256} {
		id := objectio.NewObjectidWithSegmentIDAndNum(segment, file)
		require.NoError(t, zm.Update(types.NewRowIDWithObjectIDBlkNumAndRowID(*id, 0, 0)))
	}
	require.NoError(t, objectio.SetObjectStatsRowCnt(&del.ObjectStats, 90000))
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&del.ObjectStats, zm))
	d.discount(del)
	bound, total := d.estimate(0, 0)
	require.Equal(t, uint64(420), bound)
	require.Equal(t, uint64(120000), total)
	// A duplicate debit can only weaken the estimate.
	d.discount(del)
	weak, _ := d.estimate(10, 5)
	require.Equal(t, uint64(30195), weak)
	d.discount(objectio.ObjectEntry{})
	_, total = d.estimate(0, 0)
	require.Zero(t, total)
}

func TestBoundEqualityRows(t *testing.T) {
	// MemoryFS shares allocator channels across test cases.
	_ = fileservice.DefaultCacheDataAllocator()
	for _, tc := range []struct {
		name                      string
		keys                      []int32
		updated                   bool
		partial, rare, hot, total uint64
		wantProbes                int
	}{
		{"append only", []int32{-4, -3, -2, -1, 0, 1, 2, 100}, false, 0, 1, 7, 8, 0},
		{"dense", []int32{-4, -3, -2, -1, 0, 1, 2, 3}, true, 7, 2, 7, 8, 1},
		{"sparse", []int32{-4, -3, -2, -1, 0, 1, 2, 100}, true, 10, 10, 10, 10, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			proc := testutil.NewProcess(t)
			mp := proc.Mp()
			t.Cleanup(func() {
				defer mpool.DeleteMPool(mp)
				require.Zero(t, mp.CurrNB())
				require.Zero(t, mp.OnHeapCurrNB())
			})
			defer proc.Free()
			fs := testutil.NewSharedFS()
			defer fs.Close(ctx)
			typ := plan.Type{Id: int32(types.T_int32)}
			table := &plan.TableDef{
				DbId: 10, TblId: 100001,
				Cols:          []*plan.ColDef{{Name: "k", Primary: true, Typ: typ}, {Name: "g", Typ: typ, Seqnum: 1}},
				Name2ColIndex: map[string]int32{"k": 0, "g": 1},
				Pkey:          &plan.PrimaryKeyDef{PkeyColName: "k", Names: []string{"k"}},
			}
			e, p := newSubscribedTestPartition(t, table)
			state, publish := p.MutateState()
			state.UpdateDuration(types.TS{}, types.MaxTs())
			state.UpdateAppliedTo(types.BuildTS(10, 0))

			ints := func(values []int32) *vector.Vector {
				return testutil.NewInt32Vector(len(values), types.T_int32.ToType(), mp, false, nil, values)
			}
			write := func(at int64, key *vector.Vector, values []int32) objectio.ObjectStats {
				t.Helper()
				bat := batch.NewWithSize(2)
				defer bat.Clean(mp)
				bat.Vecs[0], bat.Vecs[1] = key, ints(values)
				bat.SetRowCount(len(values))
				tombstone := key.GetType().Oid == types.T_Rowid
				w, err := ioutil.NewBlockWriterNew(fs, objectio.MockObjectName(), 0, []uint16{0, 1}, tombstone)
				require.NoError(t, err)
				w.SetPrimaryKey(0)
				_, err = w.WriteBatch(bat)
				require.NoError(t, err)
				_, _, err = w.Sync(ctx)
				require.NoError(t, err)
				stats := w.GetObjectStats()
				require.NoError(t, state.HandleObjectEntry(ctx, nil, objectio.ObjectEntry{
					ObjectStats: stats, CreateTime: types.BuildTS(at, 0),
				}, tombstone))
				return stats
			}
			old := write(1, ints(tc.keys), []int32{0, 0, 0, 0, 0, 0, 0, 1})
			var replacement objectio.ObjectStats
			if tc.updated {
				// Replace the first two keys. Both blocks contain both values.
				replacement = write(2, ints(tc.keys[:2]), []int32{1, 0})
				rows := make([]types.Rowid, 2)
				for i := range rows {
					rows[i] = types.NewRowIDWithObjectIDBlkNumAndRowID(*old.ObjectName().ObjectId(), 0, uint32(i))
				}
				write(2, testutil.NewRowidVector(len(rows), types.T_Rowid.ToType(), mp, false, nil, rows), tc.keys[:2])
			}
			publish()

			// Keep both the blocked probe and the successful in-memory read on
			// the same virtual clock. Only waiting for cancellation advances it.
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				txn := &Transaction{engine: e}
				txn.readOnly.Store(true)
				op := testfront.NewMockTxnOperator(gomock.NewController(t))
				op.EXPECT().IsSnapOp().Return(false).AnyTimes()
				op.EXPECT().GetWorkspace().Return(txn).AnyTimes()
				op.EXPECT().SnapshotTS().Return(types.BuildTS(10, 0).ToTimestamp()).AnyTimes()
				var probeLimit uint64
				check := func(v int32, want, total uint64) {
					t.Helper()
					col := plan2.GetColExpr(typ, 1, 1)
					col.GetCol().Name = "g"
					lit := &plan.Expr{Typ: typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I32Val{I32Val: v}}}}
					eq, err := plan2.BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{col, lit})
					require.NoError(t, err)
					rows, n := e.BoundEqualityRows(ctx, op, proc, table, table.Cols[1], eq, probeLimit)
					require.Equal(t, want, rows)
					require.Equal(t, total, n)
				}

				reads := 0
				e.fs = countSealedReadFS{FileService: fs, read: func(ctx context.Context, v *fileservice.IOVector) error {
					reads++
					deadline, ok := ctx.Deadline()
					require.True(t, ok)
					require.Equal(t, 5*time.Millisecond, time.Until(deadline))
					<-ctx.Done()
					require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
					return ctx.Err()
				}}
				probeLimit = 3
				physical := uint64(old.Rows()) + uint64(replacement.Rows())
				check(1, physical, physical) // A fully cold cache supplies no evidence.
				require.Zero(t, reads)
				probeLimit = 0
				load := func(loc objectio.Location) {
					t.Helper()
					_, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
					require.NoError(t, err)
				}
				if tc.updated {
					load(replacement.ObjectLocation())
					// The uncached original still contributes its full key span.
					check(1, tc.partial, tc.total)
					probeLimit = 1
					check(1, tc.partial, tc.total) // even a perfect block cannot offset the deletes
					require.Zero(t, reads)
					probeLimit = 3
					check(1, tc.partial, tc.total) // deadline preserves partial evidence
					require.Equal(t, tc.wantProbes, reads)
					require.NoError(t, ctx.Err())
					e.fs = fs
					check(1, tc.rare, tc.total)
					probeLimit = 0
				}
				load(old.ObjectLocation())
				// After an update two original nonmatches are deleted and one is added.
				check(1, tc.rare, tc.total)
				check(0, tc.hot, tc.total)
				// Direct block evidence does not depend on primary key layout.
				want := tc.rare
				if tc.updated {
					want = physical
				}
				table.ClusterBy = &plan.ClusterByDef{Name: "g"}
				check(1, want, physical)
				table.ClusterBy = nil
				table.Cols[0].Typ.Id = int32(types.T_int64)
				check(1, want, physical)
				table.Cols[0].Typ = typ
				txn.readOnly.Store(false)
				check(1, 0, 0)

			})
		})
	}
}

func TestEqualityProbeNeedsOneDecisiveObject(t *testing.T) {
	// Two unknown objects together could clear the limit, but even excluding
	// every row in the larger one would only reach it. Admission is strict.
	var d equalityDomain
	for _, rows := range []uint32{30, 40} {
		id := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, true, true)
		require.NoError(t, objectio.SetObjectStatsRowCnt(stats, rows))
		require.NoError(t, objectio.SetObjectStatsExtent(stats, objectio.NewExtent(0, 1, 128, 128)))
		d.objects[d.n] = domainNonMatches{id: id}
		d.n++
		require.Nil(t, d.probeTarget(stats, 70, 30))
		if rows == 40 {
			require.NotNil(t, d.probeTarget(stats, 69, 30))
		}
	}
}
