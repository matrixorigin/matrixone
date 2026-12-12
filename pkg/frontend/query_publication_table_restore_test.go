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
	"encoding/json"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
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

func TestTableQueryPublicationRestoreHistoryMatchesEquivalentEnumDomains(t *testing.T) {
	current := tableQueryPublicationRestoreFixture()
	column := &current.Sources[1].Columns[0]
	column.Type = plan.Type{Id: int32(types.T_enum), Enumvalues: "red,blue", EnumCollation: types.EnumCollationUTF8Bin}
	payload, encoding, err := types.EncodeEnumMembers([]string{"red", "blue"})
	require.NoError(t, err)

	actual := current.Sources[1]
	actual.Columns = slices.Clone(actual.Columns)
	actual.Columns[0].Type.Enumvalues, actual.Columns[0].Type.EnumEncoding = payload, encoding
	require.True(t, tableQueryPublicationHistoryMatches(current, 1, actual, nil))

	actual.Columns[0].Sequence++
	require.False(t, tableQueryPublicationHistoryMatches(current, 1, actual, nil))
	actual.Columns[0].Sequence--
	actual.Columns[0].Type.Enumvalues = "2#4:blue3:red"
	require.False(t, tableQueryPublicationHistoryMatches(current, 1, actual, nil))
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

func TestQueryPublicationRestoreKeepsMaximumSizeLegacyEnumDefinition(t *testing.T) {
	const oldJSON = `{"Version":1,"ID":"48284f4a-54d3-44a5-bcb8-844b63b8c878",` +
		`"SQL":"select label as label from t where label = 'padding'","SQLMode":"","DivPrecisionIncrement":4,"LowerCaseTableNames":1,` +
		`"Sources":[{"Name":"t","LogicalID":20,"PhysicalID":21,"Columns":[{"Name":"label","Sequence":11,` +
		`"Type":{"id":66,"enumvalues":"red,blue","enum_collation":2}}]}],` +
		`"Columns":[{"Name":"label","Sequence":0,"Type":{"id":61,"width":65535,"charset":3},` +
		`"DeclaredType":{"id":66,"enumvalues":"red,blue","enum_collation":2}}]}`
	const padding = "padding"
	old := strings.Replace(oldJSON, padding,
		strings.Repeat("x", pubsub.MaxNewQueryPublicationDefinitionBytes-len(oldJSON)+len(padding)), 1)
	require.Len(t, old, pubsub.MaxNewQueryPublicationDefinitionBytes)
	frozen, err := pubsub.DecodeQueryPublication(old)
	require.NoError(t, err)
	stmt, err := plan2.ParseQueryPublicationSelect(t.Context(), frozen)
	require.NoError(t, err)
	stmt.Free()

	// Binding the restored table now sees an explicitly binary display type.
	bound := *frozen
	bound.Sources = slices.Clone(frozen.Sources)
	bound.Sources[0].LogicalID, bound.Sources[0].PhysicalID = 300, 310
	bound.Sources[0].Columns = slices.Clone(frozen.Sources[0].Columns)
	bound.Sources[0].Columns[0].Sequence = 120
	payload, encoding, err := types.EncodeEnumMembers([]string{"red", "blue"})
	require.NoError(t, err)
	bound.Sources[0].Columns[0].Type.Enumvalues, bound.Sources[0].Columns[0].Type.EnumEncoding = payload, encoding
	bound.Columns = slices.Clone(frozen.Columns)
	bound.Columns[0].Charset = uint32(types.CharsetUTF8MB4Bin)
	bound.Columns[0].Type.EnumEncoding = uint32(types.CharsetUTF8MB4Bin)
	bound.Columns[0].Type.CollationCoercibility = 2
	bound.Columns[0].Type.CollationCoercibilitySet = true
	declared := *bound.Columns[0].DeclaredType
	declared.Enumvalues, declared.EnumEncoding = payload, encoding
	bound.Columns[0].DeclaredType = &declared

	for _, path := range []struct {
		name  string
		remap func() *pubsub.QueryPublicationDefinition
	}{
		{name: "table restore", remap: func() *pubsub.QueryPublicationDefinition {
			return remapRestoredTableQueryPublication(frozen, &bound, 0, 310)
		}},
		{name: "database replay", remap: func() *pubsub.QueryPublicationDefinition {
			return remapReplayedQueryPublication(frozen, &bound, func(name string, id uint64) bool {
				return name == "t" && id == 310
			})
		}},
	} {
		t.Run(path.name, func(t *testing.T) {
			restored := path.remap()
			require.NotNil(t, restored)
			raw, err := pubsub.EncodeQueryPublication(restored)
			require.NoError(t, err)
			require.Len(t, raw, pubsub.MaxNewQueryPublicationDefinitionBytes+3)
			require.NotContains(t, string(raw), "collation_coercibility")
			reloaded, err := pubsub.DecodeQueryPublication(string(raw))
			require.NoError(t, err)
			require.Equal(t, frozen.ID, reloaded.ID)
			require.Equal(t, frozen.SQL, reloaded.SQL)
			require.Equal(t, bound.Sources[0].LogicalID, reloaded.Sources[0].LogicalID)
			require.Equal(t, bound.Sources[0].PhysicalID, reloaded.Sources[0].PhysicalID)
			require.Equal(t, bound.Sources[0].Columns[0].Sequence, reloaded.Sources[0].Columns[0].Sequence)
			require.Equal(t, frozen.Sources[0].Columns[0].Type, reloaded.Sources[0].Columns[0].Type)
			require.Equal(t, frozen.Columns, reloaded.Columns)
			require.True(t, plan2.QueryPublicationContractMatches(reloaded, &bound, true))
		})
	}

	require.Nil(t, remapReplayedQueryPublication(frozen, &bound, func(_ string, _ uint64) bool { return false }))
	require.Equal(t, uint64(21), frozen.Sources[0].PhysicalID)
	require.Equal(t, uint32(11), frozen.Sources[0].Columns[0].Sequence)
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

func TestTableQueryPublicationRestoreMovesOnlyChangedSourceKey(t *testing.T) {
	pub := &pubsub.PubInfo{PubAccountId: 4, DbId: 51, PubName: "export"}
	const remove = "delete from mo_task.mo_query_publication_sources where account_id=4 and database_id=51 and logical_id=13 and pub_name='export'"
	const insert = "insert into mo_task.mo_query_publication_sources (account_id,database_id,logical_id,pub_name) values (4,51,19,'export')"
	for _, tc := range []struct {
		name        string
		other, next uint64
		expected    []string
	}{
		{name: "same logical source", other: 20, next: 13},
		{name: "move independently referenced source", other: 20, next: 19, expected: []string{remove, insert}},
		{name: "retain shared old key", other: 13, next: 19, expected: []string{insert}},
		{name: "reuse another source key", other: 19, next: 19, expected: []string{remove}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := &pubsub.QueryPublicationDefinition{Sources: []pubsub.QueryPublicationSource{
				{Name: "other", LogicalID: tc.other}, {Name: "restored", LogicalID: 13},
			}}
			restored := &pubsub.QueryPublicationDefinition{Sources: []pubsub.QueryPublicationSource{
				{Name: "other", LogicalID: tc.other}, {Name: "restored", LogicalID: tc.next},
			}}
			candidate := tableQueryPublicationRestoreCandidate{pub, current, 1}
			bh := &backgroundExecTest{}
			require.NoError(t, updateRestoredQueryPublicationSource(t.Context(), bh, candidate, restored))
			require.Equal(t, tc.expected, bh.executedSQLs)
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
	current, err := readCurrentTableQueryPublications(t.Context(), back, 4, "src", "orders")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Nil(t, current)

	ts := timestamp.Timestamp{PhysicalTime: 10}
	txn.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 15}).Times(2)
	txn.EXPECT().CloneSnapshotOp(ts).Return(historicalTxn).Times(2)
	pub := &pubsub.PubInfo{PubAccountId: 4, DbName: "src", DbId: 51}
	storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, historicalTxn).Return(nil, io.ErrUnexpectedEOF)
	definition := tableQueryPublicationRestoreFixture()
	previous := definition.Sources[1]
	previous.LogicalID++
	previous.PhysicalID--
	proven, err := proveTableQueryPublicationRestoreHistory(t.Context(), back, pub, definition, 1, previous, tableQueryPublicationSourceIdentity{}, tableQueryPublicationDifferentColumns, ts.PhysicalTime)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.False(t, proven)

	database := mock_frontend.NewMockDatabase(ctrl)
	relation := mock_frontend.NewMockRelation(ctrl)
	storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, historicalTxn).Return(database, nil)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(relation, nil)
	relation.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{Cols: []*plan.ColDef{{Name: "comment"}}})
	proven, err = proveTableQueryPublicationRestoreHistory(t.Context(), back, pub, definition, 1, previous, tableQueryPublicationSourceIdentity{}, tableQueryPublicationDifferentColumns, ts.PhysicalTime)
	require.NoError(t, err)
	require.False(t, proven)
}

func TestTableQueryPublicationRestoreWithoutCurrentSource(t *testing.T) {
	for _, tt := range []struct {
		name, catalog string
		dbErr, relErr error
		wantErr       error
	}{
		{name: "legacy catalog", catalog: "legacy"},
		{name: "incomplete catalog", catalog: "incomplete", wantErr: moerr.NewInvalidInput(context.Background(), "query publication catalog is incomplete")},
		{name: "missing database", dbErr: moerr.GetOkExpectedEOB()},
		{name: "missing table", relErr: moerr.NewNoSuchTableNoCtx("src", "orders")},
		{name: "unrelated relation error", relErr: moerr.NewNoSuchTableNoCtx("mo_catalog", "mo_tables"), wantErr: moerr.NewNoSuchTableNoCtx("mo_catalog", "mo_tables")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txn := mock_frontend.NewMockTxnOperator(ctrl)
			storage := mock_frontend.NewMockEngine(ctrl)
			back := &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
				txnHandler: &TxnHandler{storage: storage, txnOp: txn},
			}}}
			systemDB := mock_frontend.NewMockDatabase(ctrl)
			pubs := mock_frontend.NewMockRelation(ctrl)
			storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, txn).Return(systemDB, nil)
			systemDB.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(pubs, nil)
			var columns []*plan.ColDef
			if tt.catalog != "legacy" {
				columns = append(columns, &plan.ColDef{Name: "scope_kind"})
			}
			if tt.catalog == "" {
				columns = append(columns, &plan.ColDef{Name: "query_definition"})
				if tt.dbErr != nil {
					storage.EXPECT().Database(gomock.Any(), "src", txn).Return(nil, tt.dbErr)
				} else {
					userDB := mock_frontend.NewMockDatabase(ctrl)
					storage.EXPECT().Database(gomock.Any(), "src", txn).Return(userDB, nil)
					userDB.EXPECT().IsSubscription(gomock.Any()).Return(false)
					userDB.EXPECT().Relation(gomock.Any(), "orders", nil).Return(nil, tt.relErr)
				}
			}
			pubs.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{Cols: columns})

			got, err := readCurrentTableQueryPublications(t.Context(), back, 4, "src", "orders")
			require.Empty(t, got)
			if tt.wantErr != nil {
				require.EqualError(t, err, tt.wantErr.Error())
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestTableQueryPublicationRestoreReadsOnlyIndexedDefinitions(t *testing.T) {
	const (
		sourceSQL = "select pub_name from mo_task.mo_query_publication_sources where account_id=4 and database_id=51 and logical_id=2 order by pub_name"
		pubSQL    = "select account_id, account_name, pub_name, database_name, database_id, table_list, account_list, created_time, update_time, owner, creator, comment, all_table, scope_kind, query_definition from mo_catalog.mo_pubs where account_id = 4"
		joinSQL   = pubSQL + " and pub_name = 'joined' and database_id = 51 and scope_kind = 1"
		staleSQL  = pubSQL + " and pub_name = 'stale' and database_id = 51 and scope_kind = 1"
	)
	definition, err := pubsub.EncodeQueryPublication(tableQueryPublicationRestoreFixture())
	require.NoError(t, err)
	makeExec := func(names ...string) *backgroundExecTest {
		bh := &backgroundExecTest{}
		bh.init()
		var candidates [][]interface{}
		for _, name := range names {
			candidates = append(candidates, []interface{}{name})
		}
		bh.sql2result[sourceSQL] = newMrsForRestoreStringRows([]string{"pub_name"}, candidates)
		return bh
	}
	t.Run("unpublished table does not load any definitions", func(t *testing.T) {
		bh := makeExec()
		pubs, err := readTableQueryPublicationCandidates(t.Context(), bh, 4, 51, 2)
		require.NoError(t, err)
		require.Empty(t, pubs)
		require.Equal(t, []string{sourceSQL}, bh.executedSQLs)
	})
	t.Run("one JOIN plus a stale directory row", func(t *testing.T) {
		bh := makeExec("joined", "stale")
		row := []interface{}{
			int64(4), "publisher", "joined", "src", uint64(51), "", "reader", "", nil,
			uint64(2), uint64(0), "", int64(0), uint64(pubsub.PublicationScopeQuery), string(definition),
		}
		bh.sql2result[joinSQL] = newMrsForRestoreStringRows(make([]string, len(row)), [][]interface{}{row})
		bh.sql2result[staleSQL] = newMrsForRestoreStringRows(nil, nil)
		pubs, err := readTableQueryPublicationCandidates(t.Context(), bh, 4, 51, 2)
		require.NoError(t, err)
		require.Len(t, pubs, 1)
		require.False(t, pubs[0].InvalidScope)
		require.Equal(t, "joined", pubs[0].PubName)
		require.Equal(t, string(definition), pubs[0].QueryDefinition)
		require.Equal(t, []string{sourceSQL, joinSQL, staleSQL}, bh.executedSQLs)
	})
	for _, sql := range []string{sourceSQL, joinSQL} {
		t.Run(sql, func(t *testing.T) {
			bh := makeExec("joined")
			bh.sql2err[sql] = io.ErrUnexpectedEOF
			pubs, err := readTableQueryPublicationCandidates(t.Context(), bh, 4, 51, 2)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			require.Empty(t, pubs)
		})
	}
}

type tableQueryPublicationHistoryTestExec struct {
	*queryPublicationMetadataTestExec
	native *backExec
}

func (e *tableQueryPublicationHistoryTestExec) UnwrapBackgroundExec() BackgroundExec {
	return e.native
}

func TestTableQueryPublicationRestoreProofDistinguishesLegacyCatalog(t *testing.T) {
	const index = 1
	current := tableQueryPublicationRestoreFixture()
	source := current.Sources[index]
	older := source
	older.PhysicalID--
	unrelated := older
	unrelated.LogicalID++
	replacedColumn := source
	replacedColumn.Columns = slices.Clone(source.Columns)
	replacedColumn.Columns[0].Sequence++

	// The later verified restore assigned a fresh logical ID. COMMENT can
	// invalidate its physical schema proof while retaining the old logical ID.
	afterRestore := tableQueryPublicationRestoreFixture()
	afterRestore.Sources[index].PhysicalID = 33
	afterRestore.Sources[index].LogicalID = 33
	restoredIdentity := tableQueryPublicationSourceIdentity{
		version:                tableQueryPublicationVersion{PhysicalID: 33},
		origin:                 tableQueryPublicationVersion{PhysicalID: source.PhysicalID},
		restoreSourceLogicalID: source.LogicalID,
	}
	afterComment := restoredIdentity
	afterComment.version.SchemaVersion = 1
	afterComment.origin = afterComment.version

	// A same-name replacement with its own verified restore has an
	// unrelated logical ID even if the recorded schema root is another table.
	afterUnrelatedRestore := tableQueryPublicationRestoreFixture()
	afterUnrelatedRestore.Sources[index].PhysicalID = 44
	afterUnrelatedRestore.Sources[index].LogicalID = 44
	unrelatedIdentity := tableQueryPublicationSourceIdentity{
		version:                tableQueryPublicationVersion{PhysicalID: 44},
		origin:                 tableQueryPublicationVersion{PhysicalID: 33},
		restoreSourceLogicalID: unrelated.LogicalID,
	}

	earlier := tableQueryPublicationRestoreFixture()
	earlier.Sources[index] = older
	provenDefinition, err := json.Marshal(earlier)
	require.NoError(t, err)
	earlier.ID = "26e15e7e-5ec3-4353-aa87-6e5ea52cef40"
	retiredDefinition, err := json.Marshal(earlier)
	require.NoError(t, err)

	for _, tt := range []struct {
		name          string
		previous      pubsub.QueryPublicationSource
		current       *pubsub.QueryPublicationDefinition
		identity      tableQueryPublicationSourceIdentity
		copyHistory   tableQueryPublicationColumnHistory
		sameTable     bool
		queryCatalog  bool
		partial       bool
		rows          [][]any
		queryErr      error
		wantProof     bool
		wantLegacyErr bool
	}{
		{name: "legacy different physical table with the same logical ID", previous: older, wantLegacyErr: true},
		{name: "legacy unrelated table with the same name", previous: unrelated},
		{name: "legacy after a verified restore of a later snapshot", previous: older, current: afterRestore, identity: restoredIdentity, wantLegacyErr: true},
		{name: "legacy after a verified restore and comment change", previous: older, current: afterRestore, identity: afterComment, wantLegacyErr: true},
		{name: "legacy after a verified restore of an unrelated replacement", previous: older, current: afterUnrelatedRestore, identity: unrelatedIdentity},
		{name: "unchanged physical and column identities", previous: source, sameTable: true, wantProof: true},
		{name: "same physical table with a replacement column", previous: replacedColumn, sameTable: true},
		{name: "modern catalog with matching provenance", previous: older, queryCatalog: true, copyHistory: tableQueryPublicationInheritedColumns, wantProof: true},
		{name: "legacy catalog retains its guard", previous: older, copyHistory: tableQueryPublicationInheritedColumns, wantLegacyErr: true},
		{name: "modern catalog with unverifiable ancestry", previous: older, queryCatalog: true, copyHistory: tableQueryPublicationUnknownColumns, wantLegacyErr: true},
		{name: "modern catalog with unverifiable ancestry and matching historical publication", previous: older, queryCatalog: true, copyHistory: tableQueryPublicationUnknownColumns, rows: [][]any{{string(provenDefinition)}}, wantProof: true},
		{name: "modern catalog without historical publication", previous: older, queryCatalog: true},
		{name: "modern unproved restore after a verified restore", previous: older, current: afterRestore, identity: restoredIdentity, queryCatalog: true},
		{name: "modern missing definition", previous: older, queryCatalog: true, rows: [][]any{{nil}}},
		{name: "modern malformed definition", previous: older, queryCatalog: true, rows: [][]any{{"{"}}},
		{name: "modern same publication UUID and source", previous: older, queryCatalog: true, rows: [][]any{{string(provenDefinition)}}, wantProof: true},
		{name: "modern replaced publication with same name", previous: older, queryCatalog: true, rows: [][]any{{string(retiredDefinition)}}},
		{name: "modern query failure", previous: older, queryCatalog: true, queryErr: io.ErrUnexpectedEOF},
		{name: "incomplete catalog", previous: older, partial: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txn := mock_frontend.NewMockTxnOperator(ctrl)
			storage := mock_frontend.NewMockEngine(ctrl)
			ts := timestamp.Timestamp{PhysicalTime: 10}
			if !tt.sameTable {
				historicalTxn := mock_frontend.NewMockTxnOperator(ctrl)
				database := mock_frontend.NewMockDatabase(ctrl)
				relation := mock_frontend.NewMockRelation(ctrl)
				txn.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 15})
				txn.EXPECT().CloneSnapshotOp(ts).Return(historicalTxn)
				storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, historicalTxn).Return(database, nil)
				database.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(relation, nil)
				columns := []*plan.ColDef{{Name: "comment"}}
				if tt.queryCatalog || tt.partial {
					columns = append(columns, &plan.ColDef{Name: "scope_kind"})
				}
				if tt.queryCatalog {
					columns = append(columns, &plan.ColDef{Name: "query_definition"})
				}
				relation.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{Cols: columns})
			}
			back := &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
				txnHandler: &TxnHandler{storage: storage, txnOp: txn},
			}}}
			pub := &pubsub.PubInfo{PubAccountId: 4, PubName: "orders_pub", DbName: "src", DbId: 51}
			calls := 0
			exec := &queryPublicationMetadataTestExec{t: t, read: func(ctx context.Context, sql string) (ExecResult, error) {
				calls++
				require.True(t, tt.queryCatalog)
				require.Contains(t, sql, "from mo_catalog.mo_pubs {MO_TS = 10}")
				require.Contains(t, sql, "account_id = 4 and database_id = 51")
				require.Contains(t, sql, "pub_name = 'orders_pub'")
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, uint32(catalog.System_Account), account)
				return &MysqlResultSet{Columns: make([]Column, 1), Data: tt.rows}, tt.queryErr
			}}
			exec.init()
			bh := &tableQueryPublicationHistoryTestExec{queryPublicationMetadataTestExec: exec, native: back}
			definition := tt.current
			if definition == nil {
				definition = current
			}
			proven, err := proveTableQueryPublicationRestoreHistory(t.Context(), bh, pub, definition, index, tt.previous, tt.identity, tt.copyHistory, ts.PhysicalTime)
			require.Equal(t, tt.wantProof, proven)
			switch {
			case tt.wantLegacyErr:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
				require.ErrorContains(t, err, `"src"."orders" for query publication "orders_pub"`)
				require.ErrorContains(t, err, "Choose a restore point with verifiable source identity or explicitly drop the publication")
			case tt.queryErr != nil:
				require.ErrorIs(t, err, tt.queryErr)
			case tt.partial:
				require.ErrorContains(t, err, "query publication catalog is incomplete")
			default:
				require.NoError(t, err)
			}
			if tt.queryCatalog && tt.copyHistory != tableQueryPublicationInheritedColumns {
				require.Equal(t, 1, calls)
			} else {
				require.Zero(t, calls)
			}
		})
	}
}

func TestTableQueryPublicationRestoreCopyHistory(t *testing.T) {
	source := func(physical, logical uint64, sequence uint32) pubsub.QueryPublicationSource {
		return pubsub.QueryPublicationSource{PhysicalID: physical, LogicalID: logical,
			Columns: []pubsub.QueryPublicationColumn{{Name: "amount", Sequence: sequence}}}
	}
	identity := func(physical uint64, extra *api.SchemaExtra) tableQueryPublicationSourceIdentity {
		return tableQueryPublicationSourceIdentity{version: tableQueryPublicationVersion{PhysicalID: physical},
			extra: extra, restoreSourceLogicalID: extra.GetRestoreSourceLogicalId()}
	}
	proof := func(physical uint64, columns ...*api.CopyColumnOrigin) *api.SchemaExtra {
		return &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: physical, Columns: columns}}
	}
	historical := source(10, 10, 0)
	current := source(20, 10, 1)
	original := &api.CopyColumnOrigin{Sequence: 1, OriginalPhysicalId: 10, OriginalSequence: 0}
	inherited := proof(20, original)
	for _, tt := range []struct {
		name              string
		current, previous pubsub.QueryPublicationSource
		before, snapshot  *api.SchemaExtra
		want              tableQueryPublicationColumnHistory
	}{
		{name: "COPY shifts actual inherited sequence", current: current, previous: historical, before: inherited, want: tableQueryPublicationInheritedColumns},
		{name: "new COPY records a same-slot replacement", current: source(20, 10, 0), previous: historical, before: proof(20), want: tableQueryPublicationDifferentColumns},
		{name: "certified new slot differs from an opaque earlier COPY", current: source(20, 10, 0), previous: source(12, 10, 0),
			before: &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 20, BirthAfter: 101}}, want: tableQueryPublicationDifferentColumns},
		{name: "equal physical time does not prove order", current: source(20, 10, 0), previous: source(12, 10, 0),
			before: &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 20, BirthAfter: 100}}, want: tableQueryPublicationUnknownColumns},
		{name: "restore after the COPY lower bound may contain the column", current: source(20, 10, 0), previous: source(12, 10, 0),
			before: &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 20, BirthAfter: 99}}, want: tableQueryPublicationUnknownColumns},
		{name: "a slot inherited from another generation preserves its original bound", current: source(30, 10, 0), previous: source(12, 10, 0),
			before: proof(30, &api.CopyColumnOrigin{Sequence: 0, OriginalPhysicalId: 20, OriginalBirthAfter: 101}), want: tableQueryPublicationDifferentColumns},
		{name: "the same exact physical slot takes priority over time", current: source(30, 10, 0), previous: source(20, 10, 0),
			before: proof(30, &api.CopyColumnOrigin{Sequence: 0, OriginalPhysicalId: 20, OriginalBirthAfter: 101}), want: tableQueryPublicationInheritedColumns},
		{name: "an older slot without bound never uses the descendant COPY's bound", current: source(30, 10, 0), previous: source(12, 10, 0),
			before: &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 30, BirthAfter: 101, Columns: []*api.CopyColumnOrigin{{Sequence: 0, OriginalPhysicalId: 20}}}},
			want:   tableQueryPublicationUnknownColumns},
		{name: "old COPY does not prove an inherited slot", current: current, previous: historical, want: tableQueryPublicationUnknownColumns},
		{name: "binding to the wrong schema generation", current: current, previous: historical, before: proof(19, original), want: tableQueryPublicationUnknownColumns},
		{name: "new COPY retains incomplete ancestry", current: source(30, 10, 1), previous: historical,
			before: proof(30, &api.CopyColumnOrigin{Sequence: 1, OriginalPhysicalId: 20, OriginalSequence: 1, UnknownAncestor: true}), want: tableQueryPublicationUnknownColumns},
		{name: "an actual source slot still matches across older generations", current: source(30, 10, 1), previous: current,
			before: proof(30, &api.CopyColumnOrigin{Sequence: 1, OriginalPhysicalId: 20, OriginalSequence: 1, UnknownAncestor: true}), want: tableQueryPublicationInheritedColumns},
		{name: "an ordinary clone has an independent logical ID", current: source(20, 20, 1), previous: historical, want: tableQueryPublicationDifferentColumns},
		{name: "table restore adopts the verified source columns", current: source(20, 20, 1), previous: historical,
			before: &api.SchemaExtra{RestoreSourceLogicalId: 10, CopyColumnOrigins: inherited.CopyColumnOrigins}, want: tableQueryPublicationInheritedColumns},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, tableQueryPublicationCopyHistory(tt.current, tt.previous,
				identity(tt.current.PhysicalID, tt.before), identity(tt.previous.PhysicalID, tt.snapshot), 100))
		})
	}
	current.Columns, historical.Columns = nil, nil
	require.Equal(t, tableQueryPublicationInheritedColumns, tableQueryPublicationCopyHistory(current, historical, identity(20, nil), identity(10, nil), 100))
	historical.LogicalID++
	require.Equal(t, tableQueryPublicationDifferentColumns, tableQueryPublicationCopyHistory(current, historical, identity(20, nil), identity(10, nil), 100))
}

func TestTableQueryPublicationRestoreLegacyTruncateColumnProof(t *testing.T) {
	current := pubsub.QueryPublicationSource{PhysicalID: 30, LogicalID: 10,
		Columns: []pubsub.QueryPublicationColumn{{Name: "amount", Sequence: 1}}}
	historical := pubsub.QueryPublicationSource{PhysicalID: 10, LogicalID: 10,
		Columns: []pubsub.QueryPublicationColumn{{Name: "amount", Sequence: 4}}}
	historicalIdentity := tableQueryPublicationSourceIdentity{
		version: tableQueryPublicationVersion{PhysicalID: 10, SchemaVersion: 2},
		origin:  tableQueryPublicationVersion{PhysicalID: 10, SchemaVersion: 2},
	}
	for _, tt := range []struct {
		name            string
		originTable     uint64
		originVersion   uint32
		inheritedName   string
		unknownAncestor bool
		want            tableQueryPublicationColumnHistory
	}{
		{name: "verified same schema and source name despite compacted sequence", originTable: 10, originVersion: 2, inheritedName: "amount", unknownAncestor: true, want: tableQueryPublicationInheritedColumns},
		{name: "same name in a different physical schema", originTable: 11, originVersion: 2, inheritedName: "amount", unknownAncestor: true, want: tableQueryPublicationUnknownColumns},
		{name: "same name in a different version of the physical schema", originTable: 10, originVersion: 3, inheritedName: "amount", unknownAncestor: true, want: tableQueryPublicationUnknownColumns},
		{name: "column renamed into the original name", originTable: 10, originVersion: 2, inheritedName: "other", unknownAncestor: true, want: tableQueryPublicationUnknownColumns},
		{name: "schema bridge cannot override two different exact slots", originTable: 10, originVersion: 2, inheritedName: "amount", want: tableQueryPublicationDifferentColumns},
	} {
		t.Run(tt.name, func(t *testing.T) {
			currentIdentity := tableQueryPublicationSourceIdentity{
				version: tableQueryPublicationVersion{PhysicalID: 30},
				extra: &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 30, Columns: []*api.CopyColumnOrigin{{
					Sequence: 1, OriginalPhysicalId: 20, OriginalSequence: 0, UnknownAncestor: tt.unknownAncestor,
					TruncateOriginTableId: tt.originTable, TruncateOriginSchemaVersion: tt.originVersion, TruncateOriginColumn: tt.inheritedName,
				}}}},
			}
			require.Equal(t, tt.want, tableQueryPublicationCopyHistory(current, historical, currentIdentity, historicalIdentity, 100))
		})
	}
}

func TestTableQueryPublicationRestoreEarlierSchemaThenLegacyTruncate(t *testing.T) {
	published := pubsub.QueryPublicationSource{PhysicalID: 40, LogicalID: 40,
		Columns: []pubsub.QueryPublicationColumn{{Name: "amount", Sequence: 1}}}
	truncated := pubsub.QueryPublicationSource{PhysicalID: 20, LogicalID: 10,
		Columns: []pubsub.QueryPublicationColumn{{Name: "amount", Sequence: 0}}}
	// The restored table's whole-schema root has expired after later DDL.
	// The published column still carries the exact selected schema and name.
	currentIdentity := tableQueryPublicationSourceIdentity{
		version: tableQueryPublicationVersion{PhysicalID: 40, SchemaVersion: 1},
		origin:  tableQueryPublicationVersion{PhysicalID: 40, SchemaVersion: 1}, restoreSourceLogicalID: 10,
		extra: &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 40, Columns: []*api.CopyColumnOrigin{{
			Sequence: 1, OriginalPhysicalId: 10, OriginalSequence: 4,
			TruncateOriginTableId: 10, TruncateOriginSchemaVersion: 3, TruncateOriginColumn: "amount",
		}}}},
	}
	historicalIdentity := tableQueryPublicationSourceIdentity{
		version: tableQueryPublicationVersion{PhysicalID: 20},
		origin:  tableQueryPublicationVersion{PhysicalID: 10, SchemaVersion: 3},
	}
	require.Equal(t, tableQueryPublicationInheritedColumns, tableQueryPublicationCopyHistory(published, truncated, currentIdentity, historicalIdentity, 100))

	// An older writer may have retained the logical ID alone through COPY.
	// Restoring a valid schema does not make that unrelated physical slot part
	// of the restored column's history.
	opaque := historicalIdentity
	opaque.origin = opaque.version
	require.Equal(t, tableQueryPublicationUnknownColumns, tableQueryPublicationCopyHistory(published, truncated, currentIdentity, opaque, 100))

	replacement := historicalIdentity
	replacement.origin = replacement.version
	truncated.LogicalID = truncated.PhysicalID
	require.Equal(t, tableQueryPublicationDifferentColumns, tableQueryPublicationCopyHistory(published, truncated, currentIdentity, replacement, 100))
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
		Snapshot: 11, OriginTableID: 10, RestoreSourceLogicalID: 5,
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
	// Catalog UUID history can authorize reconstruction even when the
	// physical schema origin differs. The logical guard must still travel.
	state.table.cloneProof.OriginTableID = 0
	cloneCtx = tableQueryPublicationRestoreCloneContext(ctx, "db", "orders")
	gotProof, ok = defines.QueryPublicationRestoreCloneProof(cloneCtx, "db", "orders")
	require.True(t, ok)
	require.Equal(t, state.table.cloneProof, gotProof)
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
