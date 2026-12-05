// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"io"
	"slices"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func tableQueryPublicationRestoreFixture() *pubsub.QueryPublicationDefinition {
	out := pubsub.QueryPublicationColumn{Name: "id", Type: plan.Type{Id: int32(types.T_int64)}}
	return &pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "48284f4a-54d3-44a5-bcb8-844b63b8c878",
		SQL: "select o.id from orders o join customers c on o.id = c.id",
		Sources: []pubsub.QueryPublicationSource{
			{Name: "customers", LogicalID: 1, PhysicalID: 11, Columns: []pubsub.QueryPublicationColumn{out}},
			{Name: "orders", LogicalID: 2, PhysicalID: 22, Columns: []pubsub.QueryPublicationColumn{out}},
		},
		Columns: []pubsub.QueryPublicationColumn{out},
	}
}

func TestTableQueryPublicationRestoreHistoryRequiresColumnProvenance(t *testing.T) {
	tests := []struct {
		name   string
		change func(*pubsub.QueryPublicationSource, *pubsub.QueryPublicationDefinition)
		want   bool
	}{
		{name: "same physical and same column", want: true},
		{name: "same physical with replacement column", change: func(old *pubsub.QueryPublicationSource, _ *pubsub.QueryPublicationDefinition) {
			old.Columns[0].Sequence++
		}},
		{name: "same logical with proven copy mapping", want: true, change: func(old *pubsub.QueryPublicationSource, previous *pubsub.QueryPublicationDefinition) {
			old.PhysicalID--
			old.Columns[0].Sequence++
			previous.Sources[1] = *old
		}},
		{name: "same logical with unproved physical ID", change: func(old *pubsub.QueryPublicationSource, _ *pubsub.QueryPublicationDefinition) {
			old.PhysicalID--
		}},
		{name: "same shape with unproved logical ID", change: func(old *pubsub.QueryPublicationSource, _ *pubsub.QueryPublicationDefinition) {
			old.LogicalID++
			old.PhysicalID--
		}},
		{name: "different logical ID after a proven restore", want: true, change: func(old *pubsub.QueryPublicationSource, previous *pubsub.QueryPublicationDefinition) {
			old.LogicalID++
			old.PhysicalID--
			previous.Sources[1] = *old
		}},
		{name: "same name with retired publication UUID", change: func(old *pubsub.QueryPublicationSource, previous *pubsub.QueryPublicationDefinition) {
			old.PhysicalID--
			previous.Sources[1] = *old
			previous.ID = "26e15e7e-5ec3-4353-aa87-6e5ea52cef40"
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current := tableQueryPublicationRestoreFixture()
			previous := tableQueryPublicationRestoreFixture()
			oldSource := current.Sources[1]
			oldSource.Columns = slices.Clone(oldSource.Columns)
			if tt.change != nil {
				tt.change(&oldSource, previous)
			}
			require.Equal(t, tt.want, tableQueryPublicationHistoryMatches(current, 1, oldSource, previous))
		})
	}
}

func TestTableQueryPublicationRestoreBeforeRegistrationRequiresOrigin(t *testing.T) {
	oldVersion := tableQueryPublicationVersion{PhysicalID: 22, SchemaVersion: 8}
	newVersion := tableQueryPublicationVersion{PhysicalID: 33}
	for _, test := range []struct {
		name   string
		change func(*pubsub.QueryPublicationSource, *pubsub.QueryPublicationSource, *tableQueryPublicationSourceIdentity, *tableQueryPublicationSourceIdentity)
		want   bool
	}{
		{name: "shared truncate origin", want: true},
		{name: "alter changed original schema", change: func(_, _ *pubsub.QueryPublicationSource, current, _ *tableQueryPublicationSourceIdentity) {
			current.origin.SchemaVersion++
		}},
		{name: "ALTER COPY reused column layout", change: func(_, _ *pubsub.QueryPublicationSource, current, _ *tableQueryPublicationSourceIdentity) {
			current.origin = current.version
		}},
		{name: "unrelated clone has a different origin", change: func(source, _ *pubsub.QueryPublicationSource, current, _ *tableQueryPublicationSourceIdentity) {
			source.LogicalID++
			current.origin = current.version
		}},
		{name: "restored table shares origin across logical IDs", want: true, change: func(source, _ *pubsub.QueryPublicationSource, _, _ *tableQueryPublicationSourceIdentity) {
			source.LogicalID++
		}},
		{name: "restore another snapshot from the same origin", want: true, change: func(source, old *pubsub.QueryPublicationSource, _, historical *tableQueryPublicationSourceIdentity) {
			source.LogicalID++
			old.PhysicalID++
			historical.version = tableQueryPublicationVersion{PhysicalID: old.PhysicalID}
		}},
		{name: "historical origin did not come from bound source", change: func(_, _ *pubsub.QueryPublicationSource, _, historical *tableQueryPublicationSourceIdentity) {
			historical.version.PhysicalID++
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			historical := tableQueryPublicationRestoreFixture().Sources[1]
			current := tableQueryPublicationRestoreFixture().Sources[1]
			current.PhysicalID = newVersion.PhysicalID
			historicalIdentity := tableQueryPublicationSourceIdentity{version: oldVersion, origin: oldVersion}
			currentIdentity := tableQueryPublicationSourceIdentity{version: newVersion, origin: oldVersion}
			if test.change != nil {
				test.change(&current, &historical, &currentIdentity, &historicalIdentity)
			}
			require.Equal(t, test.want, tableQueryPublicationOriginMatches(current, historical, currentIdentity, historicalIdentity))
		})
	}
}

func TestTableQueryPublicationRestoreRemapsOnlyRecreatedSource(t *testing.T) {
	const recreated, index = 33, 1
	tests := []struct {
		name   string
		change func(*pubsub.QueryPublicationDefinition, *pubsub.QueryPublicationDefinition)
		want   bool
	}{
		{name: "only restored source changed", want: true},
		{name: "unproven target identity", change: func(_ *pubsub.QueryPublicationDefinition, bound *pubsub.QueryPublicationDefinition) {
			bound.Sources[index].PhysicalID++
		}},
		{name: "other join source changed", change: func(_ *pubsub.QueryPublicationDefinition, bound *pubsub.QueryPublicationDefinition) {
			bound.Sources[0].PhysicalID++
		}},
		{name: "old column already invalid", change: func(current *pubsub.QueryPublicationDefinition, _ *pubsub.QueryPublicationDefinition) {
			current.Sources[index].Columns[0].Sequence = pubsub.InvalidQueryPublicationColumn
		}},
		{name: "referenced source schema changed", change: func(_ *pubsub.QueryPublicationDefinition, bound *pubsub.QueryPublicationDefinition) {
			bound.Sources[index].Columns[0].Type.Id = int32(types.T_varchar)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current := tableQueryPublicationRestoreFixture()
			bound := tableQueryPublicationRestoreFixture()
			bound.Sources[index].PhysicalID, bound.Sources[index].LogicalID = recreated, recreated
			bound.Sources[index].Columns[0].Sequence++
			if tt.change != nil {
				tt.change(current, bound)
			}
			result := remapRestoredTableQueryPublication(current, bound, index, recreated)
			if !tt.want {
				require.Nil(t, result)
				return
			}
			expected := tableQueryPublicationRestoreFixture()
			expected.Sources[index] = bound.Sources[index]
			require.Equal(t, expected, result)
			require.Equal(t, tableQueryPublicationRestoreFixture(), current)
		})
	}
}

func TestTableQueryPublicationRestoreBindingPropagatesStorageFailures(t *testing.T) {
	compiler := plan2.NewMockCompilerContext(false)
	compiler.SetContext(t.Context())
	definition := tableQueryPublicationRestoreFixture()
	definition.SQL = "select id from orders"
	pub := &pubsub.PubInfo{PubAccountId: 4, DbName: "src", DbId: 51}
	for _, test := range []struct {
		name     string
		failure  error
		wantSkip bool
	}{
		{name: "storage IO", failure: io.ErrUnexpectedEOF},
		{name: "missing dependency inside catalog lookup", failure: moerr.NewNoSuchTableNoCtx("mo_catalog", "mo_tables")},
		{name: "database dropped", failure: moerr.GetOkExpectedEOB(), wantSkip: true},
		{name: "database identity changed", failure: moerr.NewInvalidInput(t.Context(), queryPublicationDatabaseIdentityChanged), wantSkip: true},
		{name: "source table dropped", failure: moerr.NewNoSuchTableNoCtx(pub.DbName, "orders"), wantSkip: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			resolve := func(meta *plan.SubscriptionMeta, name string, _ *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
				require.Equal(t, pub.DbName, meta.DbName)
				require.Equal(t, "orders", name)
				calls++
				return nil, nil, test.failure
			}
			bound, err := bindTableQueryPublicationForRestore(compiler, resolve, pub, definition)
			require.Positive(t, calls)
			require.Nil(t, bound)
			if test.wantSkip {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, test.failure)
			}
		})
	}
}

func TestTableQueryPublicationRestoreCatalogPropagatesStorageFailures(t *testing.T) {
	ctrl := gomock.NewController(t)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	historicalTxn := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	back := &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
		txnHandler: &TxnHandler{storage: storage, txnOp: txn},
	}}}
	storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, txn).Return(nil, io.ErrUnexpectedEOF)
	current, err := readCurrentTableQueryPublications(t.Context(), back, 4, "src")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Nil(t, current)

	ts := timestamp.Timestamp{PhysicalTime: 10}
	txn.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 15}).Times(2)
	txn.EXPECT().CloneSnapshotOp(ts).Return(historicalTxn).Times(2)
	pub := &pubsub.PubInfo{PubAccountId: 4, DbName: "src", DbId: 51}
	storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, historicalTxn).Return(nil, io.ErrUnexpectedEOF)
	historical, err := readTableQueryPublicationAtRestoreTime(t.Context(), back, pub, ts.PhysicalTime)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Nil(t, historical)

	database := mock_frontend.NewMockDatabase(ctrl)
	relation := mock_frontend.NewMockRelation(ctrl)
	storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, historicalTxn).Return(database, nil)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(relation, nil)
	relation.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{Cols: []*plan.ColDef{{Name: "comment"}}})
	historical, err = readTableQueryPublicationAtRestoreTime(t.Context(), back, pub, ts.PhysicalTime)
	require.NoError(t, err)
	require.Nil(t, historical)
}

func TestTableQueryPublicationRestoreRecordsCloneOrPropagatesFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	back := &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
		txnHandler: &TxnHandler{storage: storage, txnOp: txn},
	}}}
	ctx := trackQueryPublicationRestore(t.Context())
	state := queryPublicationRestoreState(ctx)
	source := queryPublicationRestoreSource{account: 4, db: "db", table: "t"}
	target := queryPublicationRestoreTarget{source: 4, target: 4, db: "db", table: "t"}
	tbl := &tableInfo{dbName: source.db, tblName: source.table, relKind: catalog.SystemOrdinaryRel}
	require.NoError(t, recordQueryPublicationRestoreTable(ctx, back, 4, 4, tbl, nil))
	require.Empty(t, state.recreated)

	state.needed = map[queryPublicationRestoreSource]struct{}{source: {}}
	storage.EXPECT().Database(gomock.Any(), target.db, txn).Return(nil, io.ErrUnexpectedEOF)
	require.ErrorIs(t, recordQueryPublicationRestoreTable(ctx, back, 4, 4, tbl, nil), io.ErrUnexpectedEOF)
	require.Empty(t, state.recreated)
	require.Error(t, recordQueryPublicationRestoreTable(ctx, back, 4, 4, tbl, &cloneReceipt{}))
	require.Empty(t, state.recreated)
	require.NoError(t, recordQueryPublicationRestoreTable(ctx, back, 4, 4, tbl, &cloneReceipt{dstTableID: 84}))
	require.Equal(t, uint64(84), state.recreated[target])
}

func TestTableQueryPublicationRestoreUsesSharedPublisherLock(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 4)
	backend := &queryPublicationMetadataTestExec{t: t}
	backend.init()
	var calls int
	backend.read = func(lockCtx context.Context, sql string) (ExecResult, error) {
		calls++
		require.Equal(t, pubsub.QueryPublicationPublisherShareSQL(4), sql)
		require.True(t, defines.ExactCatalogRows(lockCtx))
		require.False(t, defines.QueryPublicationPublisherLocked(lockCtx, 4))
		return &MysqlResultSet{Columns: make([]Column, 1), Data: [][]any{{int32(4)}}}, nil
	}
	require.NoError(t, lockTableQueryPublicationRestorePublisher(ctx, backend, 4))
	require.False(t, defines.QueryPublicationPublisherLocked(ctx, 4))
	alreadyLocked := defines.WithQueryPublicationPublisherLocks(ctx, map[uint32]struct{}{4: {}})
	require.NoError(t, lockTableQueryPublicationRestorePublisher(alreadyLocked, backend, 4))
	require.Equal(t, 1, calls)
}

func TestTableQueryPublicationRestoreConsumesOnlyConfirmedDrop(t *testing.T) {
	ctx := trackQueryPublicationRestore(defines.AttachAccountId(t.Context(), 4))
	state := queryPublicationRestoreState(ctx)
	definition := tableQueryPublicationRestoreFixture()
	proof := defines.QueryPublicationRestoreClone{
		Account: 4, Database: "db", Table: "orders", SourceTableID: 10,
		Snapshot: 11, OriginTableID: 10,
	}
	state.table = &tableQueryPublicationRestore{
		target:     queryPublicationRestoreTarget{source: 4, target: 4, db: "db", table: "orders"},
		cloneProof: proof,
		publications: []tableQueryPublicationRestoreCandidate{
			{definition: definition, sourceIndex: 1},
		},
	}
	const sql = "drop table if exists db.orders"
	calls := 0
	bh := &queryPublicationMetadataTestExec{t: t}
	bh.init()
	bh.read = func(dropCtx context.Context, query string) (ExecResult, error) {
		calls++
		require.Equal(t, sql, query)
		require.Equal(t, uint64(22), defines.QueryPublicationRestoreDropID(dropCtx, "db", "orders"))
		require.Zero(t, defines.QueryPublicationRestoreDropID(dropCtx, "db", "orders_index"))
		require.Zero(t, defines.QueryPublicationRestoreDropID(defines.AttachAccountId(dropCtx, 5), "db", "orders"))
		switch calls {
		case 1:
			return nil, io.ErrUnexpectedEOF
		case 2:
			// DROP IF EXISTS can succeed without touching a relation.
			return nil, nil
		case 3:
			defines.QueryPublicationRestoreDropState(dropCtx).Deleted.Store(true)
			return nil, nil
		default:
			t.Fatalf("unexpected duplicate DROP: %s", query)
			return nil, nil
		}
	}
	require.ErrorIs(t, dropQueryPublicationRestoreTable(ctx, bh, "db", "orders", sql), io.ErrUnexpectedEOF)
	require.False(t, state.table.dropped)
	err := dropQueryPublicationRestoreTable(ctx, bh, "db", "orders", sql)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	require.ErrorContains(t, err, "Retry the entire restore")
	require.False(t, state.table.dropped)
	_, ok := defines.QueryPublicationRestoreCloneProof(tableQueryPublicationRestoreCloneContext(ctx, "db", "orders"), "db", "orders")
	require.False(t, ok)
	require.NoError(t, dropQueryPublicationRestoreTable(ctx, bh, "db", "orders", sql))
	require.True(t, state.table.dropped)
	cloneCtx := tableQueryPublicationRestoreCloneContext(ctx, "db", "orders")
	gotProof, ok := defines.QueryPublicationRestoreCloneProof(cloneCtx, "db", "orders")
	require.True(t, ok)
	require.Equal(t, proof, gotProof)
	_, ok = defines.QueryPublicationRestoreCloneProof(cloneCtx, "db", "orders_index")
	require.False(t, ok)
	_, ok = defines.QueryPublicationRestoreCloneProof(defines.AttachAccountId(cloneCtx, 5), "db", "orders")
	require.False(t, ok)
	require.NoError(t, dropQueryPublicationRestoreTable(ctx, bh, "db", "orders", sql))
	require.Equal(t, 3, calls)
}

func TestTableQueryPublicationRestoreRequiresDropAndRecreationTogether(t *testing.T) {
	for _, test := range []struct {
		name      string
		dropped   bool
		recreated uint64
		wantError string
	}{
		{name: "restore skipped before any change"},
		{name: "clone without confirmed drop", recreated: 55, wantError: "Retry the entire restore"},
		{name: "drop without clone", dropped: true, wantError: "could not recreate the dropped query publication source table"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := trackQueryPublicationRestore(t.Context())
			state := queryPublicationRestoreState(ctx)
			target := queryPublicationRestoreTarget{source: 4, target: 4, db: "src", table: "orders"}
			state.table = &tableQueryPublicationRestore{target: target, dropped: test.dropped}
			state.recreated[target] = test.recreated
			err := rebindTableQueryPublicationsAfterRestore(ctx, nil)
			if test.wantError == "" {
				require.NoError(t, err)
				return
			}
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
			require.ErrorContains(t, err, test.wantError)
		})
	}
}
