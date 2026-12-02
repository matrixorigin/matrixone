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

package disttae

import (
	"context"
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

func TestDropTablePreservesOneShotRangeTracing(t *testing.T) {
	if fault.Enable() {
		t.Cleanup(func() { fault.Disable() })
	}
	require.NoError(t, fault.AddFaultPoint(t.Context(), objectio.FJ_Debug19524, "1:1::", "echo", 0, "", false))
	t.Cleanup(func() { _, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_Debug19524) })

	readErr := errors.New("stop after checking table range tracing")
	var sqlRead string
	var traceTarget string
	var traceInstalled bool
	exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		sqlRead = sql
		_, traceTarget, traceInstalled = fault.TriggerFault(objectio.FJ_TraceRanges)
		return executor.Result{}, readErr
	})
	_, db, txn, ctx := newResultOwnershipFixture(t, exec, false)
	key := genTableKey(db.accountId, "tbl", db.databaseId, db.databaseName)
	txn.tableCache.Store(key, &txnTableDelegate{origin: &txnTable{
		db:        db,
		tableId:   42,
		tableName: "tbl",
		tableDef:  &plan.TableDef{},
	}})

	require.ErrorIs(t, db.Delete(ctx, "tbl"), readErr)
	require.Contains(t, sqlRead, catalog.MO_TABLES)
	require.True(t, traceInstalled, "the SQL fallback must retain the one-shot range trace")
	require.Equal(t, catalog.MO_TABLES, traceTarget)
	_, _, traceInstalled = fault.TriggerFault(objectio.FJ_TraceRanges)
	require.False(t, traceInstalled, "a failed SQL read must remove the temporary range trace")
}

func TestDropCatalogFilterAndCanceledRead(t *testing.T) {
	for _, tc := range []struct {
		name string
		op   int
	}{{catalog.MO_TABLES, function.EQUAL}, {catalog.MO_COLUMNS, function.PREFIX_EQ}} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			cat := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			r := mock_frontend.NewMockReader(ctrl)
			txn := &Transaction{proc: testutil.NewProcess(t)}
			db := &txnDatabase{op: newTxnOperatorForTestWithWorkspace(t, txn)}
			pk := catalog.CPrimaryKeyColName
			def := &plan.TableDef{Cols: []*plan.ColDef{{Name: pk, Typ: types.T_varchar.ToType().PlanType()}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: pk}, Name2ColIndex: map[string]int32{pk: 0}}
			ctx := context.Background()
			key := []byte{'x', 0, 'y'}
			cat.EXPECT().Relation(ctx, tc.name, txn.proc).Return(rel, nil)
			rel.EXPECT().GetTableDef(ctx).Return(def)
			rel.EXPECT().Ranges(ctx, gomock.Any()).Return(nil, nil)
			rel.EXPECT().BuildReaders(ctx, txn.proc, gomock.Any(), nil, 1, 0, false, engine.TombstoneApplyPolicy(engine.Policy_CheckAll), engine.FilterHint{}).Return([]engine.Reader{r}, nil)
			mp := txn.proc.Mp()
			baseline := resultOwnershipBytes(mp)
			r.EXPECT().Read(ctx, gomock.Any(), gomock.Any(), mp, gomock.Any()).DoAndReturn(
				func(_ context.Context, _ []string, expr *plan.Expr, mp *mpool.MPool, b *batch.Batch) (bool, error) {
					f, err := readutil.ConstructBasePKFilter(expr, def, mp)
					require.NoError(t, err)
					defer f.Cleanup()
					require.True(t, f.Valid)
					require.Equal(t, tc.op, f.Op)
					require.Equal(t, key, f.LB)
					require.NoError(t, vector.AppendBytes(b.Vecs[0], key, false, mp))
					return false, context.Canceled
				})
			r.EXPECT().Close().Return(nil)
			err := db.scanDropCatalog(ctx, cat, tc.name, key, func(*batch.Batch) { t.Fatal("partial read visited") })
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, baseline, resultOwnershipBytes(mp))
		})
	}
}
