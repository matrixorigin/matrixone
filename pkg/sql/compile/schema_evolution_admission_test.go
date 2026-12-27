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

package compile

import (
	"context"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

type fakeSchemaEvolutionCatalogReader struct {
	columnReads  int
	hasScopeKind bool
	hasQueryDef  bool
	pubs         []SchemaEvolutionPubRow
	views        []string
	ordinary     []SchemaEvolutionTableRow
	cdcTasks     []SchemaEvolutionCDCRow

	pubQueries      []string
	viewQueries     []string
	ordinaryQueries []string
	cdcQueries      []string
}

func (f *fakeSchemaEvolutionCatalogReader) QueryMoPubsColumns(ctx context.Context) (PublicationCatalogLayout, error) {
	f.columnReads++
	return ResolvePublicationCatalogLayout(ctx, f.hasScopeKind, f.hasQueryDef)
}

func (f *fakeSchemaEvolutionCatalogReader) QueryMoPubs(_ context.Context, sql string) ([]SchemaEvolutionPubRow, error) {
	f.pubQueries = append(f.pubQueries, sql)
	return f.pubs, nil
}

func (f *fakeSchemaEvolutionCatalogReader) QueryMoTablesViews(_ context.Context, sql string) ([]string, error) {
	f.viewQueries = append(f.viewQueries, sql)
	return f.views, nil
}

func (f *fakeSchemaEvolutionCatalogReader) QueryMoTablesOrdinary(_ context.Context, sql string) ([]SchemaEvolutionTableRow, error) {
	f.ordinaryQueries = append(f.ordinaryQueries, sql)
	return f.ordinary, nil
}

func (f *fakeSchemaEvolutionCatalogReader) QueryMoCDCTasks(_ context.Context, sql string) ([]SchemaEvolutionCDCRow, error) {
	f.cdcQueries = append(f.cdcQueries, sql)
	return f.cdcTasks, nil
}

func encodeQueryPubDef(t *testing.T, def *pubsub.QueryPublicationDefinition) string {
	t.Helper()
	if len(def.ID) != 36 {
		def.ID = "11111111-2222-3333-4444-555555555555"
	}
	if len(def.Columns) == 0 {
		def.Columns = []pubsub.QueryPublicationColumn{{
			Name: "a",
			Type: plan.Type{Id: int32(types.T_int32)},
		}}
	}
	raw, err := pubsub.MarshalQueryPublication(def)
	require.NoError(t, err)
	decoded, err := pubsub.DecodeQueryPublication(string(raw))
	require.NoError(t, err)
	require.NotNil(t, decoded)
	return string(raw)
}

func encodeCDCPatterns(t *testing.T, pts *cdc.PatternTuples) string {
	t.Helper()
	encoded, err := cdc.JsonEncode(pts)
	require.NoError(t, err)
	return encoded
}

func TestCheckSchemaEvolutionSourceCovered(t *testing.T) {
	ctx := context.Background()
	target := SchemaEvolutionTarget{
		AccountID:  7,
		DatabaseID: 42,
		Database:   "appdb",
		Table:      "orders",
		LogicalID:  1000,
		PhysicalID: 2000,
	}

	t.Run("rejects zero database id", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{hasScopeKind: true, hasQueryDef: true}
		_, _, err := CheckSchemaEvolutionSourceCovered(ctx, reader, SchemaEvolutionTarget{AccountID: 7, Database: "appdb", Table: "orders"}, 0)
		require.ErrorContains(t, err, "non-zero database id")
	})

	t.Run("database star covers every table in account", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{
			hasScopeKind: true,
			hasQueryDef:  true,
			pubs: []SchemaEvolutionPubRow{{
				PubName:      "pub_all",
				DatabaseName: pubsub.TableAll,
				TableList:    pubsub.TableAll,
				ScopeKind:    pubsub.PublicationScopeTables,
			}},
		}
		covered, reason, err := CheckSchemaEvolutionSourceCovered(ctx, reader, target, 0)
		require.NoError(t, err)
		require.True(t, covered)
		require.Contains(t, reason, "pub_all")
		require.Empty(t, reader.viewQueries)
		require.Empty(t, reader.ordinaryQueries)
	})

	t.Run("all tables in database covers target", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{
			hasScopeKind: true,
			hasQueryDef:  true,
			pubs: []SchemaEvolutionPubRow{{
				PubName:      "pub_db",
				DatabaseName: "appdb",
				TableList:    pubsub.TableAll,
				ScopeKind:    pubsub.PublicationScopeTables,
			}},
		}
		covered, reason, err := CheckSchemaEvolutionSourceCovered(ctx, reader, target, 0)
		require.NoError(t, err)
		require.True(t, covered)
		require.Contains(t, reason, "pub_db")
	})

	t.Run("explicit table list directly listing target covers target", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{
			hasScopeKind: true,
			hasQueryDef:  true,
			pubs: []SchemaEvolutionPubRow{{
				PubName:      "pub_tbl",
				DatabaseName: "appdb",
				TableList:    "users,Orders",
				ScopeKind:    pubsub.PublicationScopeTables,
			}},
		}
		// Mode 0: case sensitive -> does not directly match "orders", runs point check for listed members only.
		covered, _, err := CheckSchemaEvolutionSourceCovered(ctx, reader, target, 0)
		require.NoError(t, err)
		require.False(t, covered)
		require.Len(t, reader.viewQueries, 1)
		require.Contains(t, reader.viewQueries[0], "relkind = 'v'")
		require.Contains(t, reader.viewQueries[0], "relname in ('users','Orders')")
		require.Empty(t, reader.ordinaryQueries)

		// Mode 2: case insensitive -> directly matches "Orders".
		covered, reason, err := CheckSchemaEvolutionSourceCovered(ctx, reader, target, 2)
		require.NoError(t, err)
		require.True(t, covered)
		require.Contains(t, reason, "pub_tbl")
	})

	t.Run("explicit table list containing a view conservatively covers DB via point check only", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{
			hasScopeKind: true,
			hasQueryDef:  true,
			pubs: []SchemaEvolutionPubRow{{
				PubName:      "pub_view",
				DatabaseName: "appdb",
				TableList:    "other_tbl,v_summary",
				ScopeKind:    pubsub.PublicationScopeTables,
			}},
			views: []string{"v_summary"},
		}
		covered, reason, err := CheckSchemaEvolutionSourceCovered(ctx, reader, target, 0)
		require.NoError(t, err)
		require.True(t, covered)
		require.Contains(t, reason, "v_summary")
		require.Len(t, reader.viewQueries, 1)
		require.Contains(t, reader.viewQueries[0], "reldatabase_id = 42 and relkind = 'v' and relname in ('other_tbl','v_summary')")
		require.Empty(t, reader.ordinaryQueries, "must never scan ordinary tables under A-X")
	})

	t.Run("query publication matches by logical id, physical id, name, skips unavailable, fails closed on corrupt", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			rawDef      string
			wantCovered bool
		}{
			{
				name: "match by logical id",
				rawDef: encodeQueryPubDef(t, &pubsub.QueryPublicationDefinition{
					Version: pubsub.QueryPublicationVersion,
					ID:      "q1",
					SQL:     "select a from renamed_orders",
					Sources: []pubsub.QueryPublicationSource{{Name: "renamed_orders", LogicalID: 1000, PhysicalID: 9999}},
				}),
				wantCovered: true,
			},
			{
				name: "match by physical id",
				rawDef: encodeQueryPubDef(t, &pubsub.QueryPublicationDefinition{
					Version: pubsub.QueryPublicationVersion,
					ID:      "q2",
					SQL:     "select a from other",
					Sources: []pubsub.QueryPublicationSource{{Name: "other", LogicalID: 8888, PhysicalID: 2000}},
				}),
				wantCovered: true,
			},
			{
				name: "match by name under mode 2",
				rawDef: encodeQueryPubDef(t, &pubsub.QueryPublicationDefinition{
					Version:             pubsub.QueryPublicationVersion,
					ID:                  "q3",
					LowerCaseTableNames: 2,
					SQL:                 "select a from ORDERS",
					Sources:             []pubsub.QueryPublicationSource{{Name: "ORDERS", LogicalID: 8888, PhysicalID: 9999}},
				}),
				wantCovered: true,
			},
			{
				name: "different table uncovered",
				rawDef: encodeQueryPubDef(t, &pubsub.QueryPublicationDefinition{
					Version: pubsub.QueryPublicationVersion,
					ID:      "q4",
					SQL:     "select a from users",
					Sources: []pubsub.QueryPublicationSource{{Name: "users", LogicalID: 8888, PhysicalID: 9999}},
				}),
				wantCovered: false,
			},
			{
				name: "unavailable query pub uncovered",
				rawDef: encodeQueryPubDef(t, &pubsub.QueryPublicationDefinition{
					Version:     pubsub.QueryPublicationVersion,
					ID:          "q5",
					Unavailable: true,
					SQL:         "select a from orders",
					Sources:     []pubsub.QueryPublicationSource{{Name: "orders", LogicalID: 1000, PhysicalID: 2000}},
				}),
				wantCovered: false,
			},
			{
				name:        "corrupt query pub definition conservatively covered",
				rawDef:      hex.EncodeToString([]byte("not-valid-query-def")),
				wantCovered: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reader := &fakeSchemaEvolutionCatalogReader{
					hasScopeKind: true,
					hasQueryDef:  true,
					pubs: []SchemaEvolutionPubRow{{
						PubName:         "qp",
						DatabaseName:    "appdb",
						ScopeKind:       pubsub.PublicationScopeQuery,
						QueryDefinition: tc.rawDef,
					}},
				}
				covered, _, err := CheckSchemaEvolutionSourceCovered(ctx, reader, target, 0)
				require.NoError(t, err)
				require.Equal(t, tc.wantCovered, covered)
			})
		}
	})

	t.Run("cdc task patterns respect exclude and source case mode", func(t *testing.T) {
		pts := &cdc.PatternTuples{
			SourceCaseMode: 2,
			Pts: []*cdc.PatternTuple{{
				Source: cdc.PatternTable{Database: "AppDB", Table: cdc.CDCPitrGranularity_All},
			}},
		}
		reader := &fakeSchemaEvolutionCatalogReader{
			hasScopeKind: true,
			hasQueryDef:  true,
			cdcTasks: []SchemaEvolutionCDCRow{{
				TaskName: "cdc_db",
				Tables:   encodeCDCPatterns(t, pts),
				Filters:  `^appdb\.tmp_`,
			}},
		}

		covered, reason, err := CheckSchemaEvolutionSourceCovered(ctx, reader, target, 2)
		require.NoError(t, err)
		require.True(t, covered)
		require.Contains(t, reason, "cdc_db")

		excludedTarget := target
		excludedTarget.Table = "tmp_orders"
		covered, _, err = CheckSchemaEvolutionSourceCovered(ctx, reader, excludedTarget, 2)
		require.NoError(t, err)
		require.False(t, covered)
	})
}

func TestCheckCreateViewSchemaEvolution(t *testing.T) {
	ctx := context.Background()
	evolvedExtra := api.MustMarshalTblExtra(&api.SchemaExtra{FeatureFlag: features.SchemaEvolved})
	plainExtra := api.MustMarshalTblExtra(&api.SchemaExtra{})

	t.Run("unlisted view uses shared admission without ordinary scan", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{
			hasScopeKind: true,
			pubs: []SchemaEvolutionPubRow{{
				PubName:      "p1",
				DatabaseName: "db1",
				TableList:    "other_tbl",
				ScopeKind:    pubsub.PublicationScopeTables,
			}},
			ordinary: []SchemaEvolutionTableRow{{TableName: "t1", ExtraInfo: plainExtra}},
		}
		locked := false
		err := CheckCreateViewSchemaEvolution(ctx, reader, func() error {
			locked = true
			return nil
		}, 10, "db1", "v1", 0)
		require.NoError(t, err)
		require.True(t, locked)
		require.Empty(t, reader.ordinaryQueries)
	})

	t.Run("published ordinary database permits view under shared admission", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{hasScopeKind: true, pubs: []SchemaEvolutionPubRow{{PubName: "p", TableList: "v1"}}, ordinary: []SchemaEvolutionTableRow{{TableName: "t1", ExtraInfo: plainExtra}}}
		require.NoError(t, CheckCreateViewSchemaEvolution(ctx, reader, func() error { return nil }, 10, "db1", "v1", 0))
		require.Len(t, reader.ordinaryQueries, 1)
	})

	t.Run("slow path triggered by pub listing view catches concurrent evolution after barrier", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{
			hasScopeKind: true,
			pubs: []SchemaEvolutionPubRow{{
				PubName:      "p1",
				DatabaseName: "db1",
				TableList:    "v1",
				ScopeKind:    pubsub.PublicationScopeTables,
			}},
			ordinary: []SchemaEvolutionTableRow{{TableName: "t1", ExtraInfo: plainExtra}},
		}
		locked := false
		err := CheckCreateViewSchemaEvolution(ctx, reader, func() error {
			locked = true
			// Concurrent writer committed SchemaEvolved before we acquired A.
			reader.ordinary[0].ExtraInfo = evolvedExtra
			return nil
		}, 10, "db1", "v1", 0)
		require.True(t, locked)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
		require.ErrorContains(t, err, "cannot create view db1.v1")
	})

	t.Run("slow path triggered by evolved db catches concurrent publication after barrier", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{
			hasScopeKind: true,
			ordinary:     []SchemaEvolutionTableRow{{TableName: "t1", ExtraInfo: evolvedExtra}},
		}
		locked := false
		err := CheckCreateViewSchemaEvolution(ctx, reader, func() error {
			locked = true
			// Concurrent CREATE PUBLICATION committed before we acquired A.
			reader.pubs = []SchemaEvolutionPubRow{{
				PubName:      "p1",
				DatabaseName: "db1",
				TableList:    "v1",
				ScopeKind:    pubsub.PublicationScopeTables,
			}}
			return nil
		}, 10, "db1", "v1", 0)
		require.True(t, locked)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
	})

	t.Run("slow path succeeds when only one condition holds post-barrier", func(t *testing.T) {
		reader := &fakeSchemaEvolutionCatalogReader{
			hasScopeKind: true,
			ordinary:     []SchemaEvolutionTableRow{{TableName: "t1", ExtraInfo: evolvedExtra}},
		}
		locked := false
		err := CheckCreateViewSchemaEvolution(ctx, reader, func() error {
			locked = true
			return nil
		}, 10, "db1", "v_unlisted", 0)
		require.NoError(t, err)
		require.True(t, locked)
	})
}

func TestSchemaEvolutionAdmissionModeIsTransactionScoped(t *testing.T) {
	for _, mode := range []lock.LockMode{lock.LockMode_Shared, lock.LockMode_Exclusive} {
		ctrl := gomock.NewController(t)
		op := mock_frontend.NewMockTxnOperator(ctrl)
		op.EXPECT().Txn().Return(txn.TxnMeta{ID: []byte(t.Name())}).AnyTimes()
		var closeCallback client.TxnEventCallback
		op.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).Do(func(_ client.EventType, cb client.TxnEventCallback) { closeCallback = cb })
		other := lock.LockMode_Exclusive
		if mode == other {
			other = lock.LockMode_Shared
		}
		// Pre-lock check alone must not record a mode if the subsequent lock fails.
		require.NoError(t, checkSchemaEvolutionAdmissionMode(t.Context(), op, other))
		require.NoError(t, checkSchemaEvolutionAdmissionMode(t.Context(), op, mode))
		require.NoError(t, recordSchemaEvolutionAdmissionMode(t.Context(), op, mode))
		require.NoError(t, checkSchemaEvolutionAdmissionMode(t.Context(), op, mode))
		require.NoError(t, recordSchemaEvolutionAdmissionMode(t.Context(), op, mode))
		require.ErrorContains(t, checkSchemaEvolutionAdmissionMode(t.Context(), op, other), "cannot change lock mode")
		require.ErrorContains(t, recordSchemaEvolutionAdmissionMode(t.Context(), op, other), "cannot change lock mode")
		require.False(t, closeCallback.StatementScoped)
		require.NoError(t, closeCallback.Func(t.Context(), op, client.TxnEvent{}, nil))
	}
}

func TestDeferredViewSchemaEvolutionExclusiveNeverScansOrdinary(t *testing.T) {
	ctx, batch := WithSchemaEvolutionDeferredBatch(context.Background())
	batch.RecordCreatedDatabase(10)
	batch.RecordCreatedDatabase(20)
	batch.AddTable(SchemaEvolutionTarget{DatabaseID: 10, Database: "db1", Table: "evolved"})
	for _, tc := range []struct {
		dbID    uint64
		db      string
		wantErr bool
	}{
		{10, "db1", true}, {20, "db2", false}, {30, "existing", true},
	} {
		t.Run(tc.db, func(t *testing.T) {
			reader := &fakeSchemaEvolutionCatalogReader{hasScopeKind: true, pubs: []SchemaEvolutionPubRow{{PubName: "p", TableList: "v"}}, ordinary: []SchemaEvolutionTableRow{{TableName: "unexpected"}}}
			err := CheckDeferredViewSchemaEvolutionPostBarrier(ctx, reader, SchemaEvolutionDeferredView{DatabaseID: tc.dbID, Database: tc.db, View: "v"}, 0, batch)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Empty(t, reader.ordinaryQueries, "A-X must never query ordinary tables")
		})
	}
}

func TestSchemaEvolutionDeferredBatchAndUpsert(t *testing.T) {
	ctx, batch := WithSchemaEvolutionDeferredBatch(context.Background())
	require.Same(t, batch, SchemaEvolutionDeferredBatchFromContext(ctx))
	require.False(t, batch.HasChecks())
	require.False(t, batch.HasEvolvedTables())

	batch.AddView(SchemaEvolutionDeferredView{AccountID: 0, DatabaseID: 10, Database: "db", View: "v1"})
	require.True(t, batch.HasChecks())
	require.False(t, batch.HasEvolvedTables())

	batch.RecordCreatedDatabase(10)
	table, known := batch.DatabaseEvolution(10)
	require.True(t, known)
	require.Empty(t, table)

	batch.AddTable(SchemaEvolutionTarget{AccountID: 0, DatabaseID: 10, Database: "db", Table: "t1", PhysicalID: 99})
	require.True(t, batch.HasEvolvedTables())
	require.Len(t, batch.Tables(), 1)

	// Chained RENAME TABLE updates the same physical table's final name.
	var renamed []SchemaEvolutionTarget
	upsertRenamedEvolvedTarget(&renamed, SchemaEvolutionTarget{DatabaseID: 10, Database: "db", Table: "tmp_t", PhysicalID: 55})
	upsertRenamedEvolvedTarget(&renamed, SchemaEvolutionTarget{DatabaseID: 10, Database: "db", Table: "final_t", PhysicalID: 55})
	require.Len(t, renamed, 1)
	require.Equal(t, "final_t", renamed[0].Table)
}

func TestCheckClonedEvolvedTableSkipsNonEvolvedAndDefersBatch(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	proc.Ctx = ctx

	eng := newStubEngine()
	db := newStubDatabase("dst_db")
	db.rels["dst_t"] = &stubRelation{
		name:    "dst_t",
		tableID: 200,
		tableDef: &plan.TableDef{
			TblId:     200,
			LogicalId: 100,
		},
	}
	eng.dbs["dst_db"] = db
	c := &Compile{e: eng, proc: proc}

	lockCalled := false
	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&lockSchemaEvolutionAdmission, func(context.Context, engine.Engine, *process.Process, lock.LockMode) error {
		lockCalled = true
		return nil
	})

	// Non-evolved clone takes zero A lock.
	err := checkClonedEvolvedTable(c, &plan.CloneTable{
		DstDatabaseName: "dst_db",
		DstTableName:    "dst_t",
		SrcTableDef:     &plan.TableDef{Name: "src_t", FeatureFlag: 0},
	})
	require.NoError(t, err)
	require.False(t, lockCalled)

	// Evolved clone inside deferred batch records target and takes zero A lock mid-batch.
	batchCtx, batch := WithSchemaEvolutionDeferredBatch(ctx)
	proc.Ctx = batchCtx
	err = checkClonedEvolvedTable(c, &plan.CloneTable{
		DstDatabaseName: "dst_db",
		DstTableName:    "dst_t",
		SrcTableDef:     &plan.TableDef{Name: "src_t", FeatureFlag: features.SchemaEvolved},
	})
	require.NoError(t, err)
	require.False(t, lockCalled)
	require.True(t, batch.HasEvolvedTables())
	require.Len(t, batch.Tables(), 1)
	require.Equal(t, uint64(1), batch.Tables()[0].DatabaseID)
	require.Equal(t, "dst_t", batch.Tables()[0].Table)
	require.Equal(t, uint64(200), batch.Tables()[0].PhysicalID)
	require.Equal(t, uint64(100), batch.Tables()[0].LogicalID)

	// Query helper keeps O(|listed members|) shape.
	sql := BuildListedViewsPointQuerySQL(42, []string{"v1", "v2"}, 0)
	require.True(t, strings.Contains(sql, "relkind = 'v'"))
	require.True(t, strings.Contains(sql, "relname in ('v1','v2')"))
}

func TestPublicationCatalogLayout(t *testing.T) {
	injected := moerr.NewInternalErrorNoCtx("catalog read failed")
	for _, tc := range []struct {
		name          string
		dbErr, relErr error
		cols          []string
		want          PublicationCatalogLayout
	}{
		{name: "database error", dbErr: injected},
		{name: "relation error", relErr: injected},
		{name: "missing definition"},
		{name: "empty definition", cols: []string{}},
		{name: "legacy", cols: []string{"pub_name"}, want: PublicationCatalogLegacy},
		{name: "scope only", cols: []string{"scope_kind"}, want: PublicationCatalogScope},
		{name: "definition only", cols: []string{"query_definition"}},
		{name: "complete", cols: []string{"scope_kind", "query_definition"}, want: PublicationCatalogQuery},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			op := mock_frontend.NewMockTxnOperator(ctrl)
			proc.Base.TxnOperator = op
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			eng.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, op).Return(db, tc.dbErr)
			if tc.dbErr == nil {
				db.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(rel, tc.relErr)
				if tc.relErr == nil {
					var def *plan.TableDef
					if tc.cols != nil {
						def = &plan.TableDef{}
						for _, name := range tc.cols {
							def.Cols = append(def.Cols, &plan.ColDef{Name: name})
						}
					}
					rel.EXPECT().GetTableDef(gomock.Any()).Return(def)
				}
			}
			reader := compileSchemaEvolutionCatalogReader{c: &Compile{e: eng, proc: proc}}
			layout, err := reader.QueryMoPubsColumns(defines.AttachAccountId(t.Context(), 9))
			require.Equal(t, tc.want, layout)
			switch {
			case tc.dbErr != nil || tc.relErr != nil:
				require.ErrorIs(t, err, injected)
			case tc.want == 0:
				require.Error(t, err)
			default:
				require.NoError(t, err)
			}
		})
	}
}

func TestDeferredSchemaEvolutionCoverage(t *testing.T) {
	ctx := t.Context()
	target := SchemaEvolutionTarget{AccountID: 7, DatabaseID: 42, Database: "app", Table: "first"}
	second := target
	second.Table = "second"
	second.PhysicalID = 2000
	second.LogicalID = 1000
	pair := []SchemaEvolutionTarget{target, second}
	check := func(t *testing.T, r *fakeSchemaEvolutionCatalogReader, targets []SchemaEvolutionTarget) error {
		t.Helper()
		op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
		op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 1}).AnyTimes()
		return CheckDeferredSchemaEvolutionTables(ctx, r, op, targets, 2)
	}
	t.Run("group boundaries include account zero", func(t *testing.T) {
		r := &fakeSchemaEvolutionCatalogReader{}
		other := target
		other.DatabaseID, other.Database = 43, "next"
		sys := other
		sys.AccountID = 0
		require.NoError(t, check(t, r, []SchemaEvolutionTarget{target, second, other, sys, sys, target}))
		require.Equal(t, 1, r.columnReads)
		require.Len(t, r.pubQueries, 4)
		require.Len(t, r.cdcQueries, 3)
		require.Contains(t, r.pubQueries[1], "database_id = 43")
		require.Contains(t, r.pubQueries[2], "account_id = 0")
		require.Contains(t, r.cdcQueries[1], "account_id = 0")
	})
	t.Run("snapshot advance invalidates all reads", func(t *testing.T) {
		r := &fakeSchemaEvolutionCatalogReader{}
		op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
		gomock.InOrder(
			op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 1}),
			op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 2}),
		)
		require.NoError(t, CheckDeferredSchemaEvolutionTables(ctx, r, op, pair, 2))
		require.Equal(t, 2, r.columnReads)
		require.Len(t, r.pubQueries, 2)
		require.Len(t, r.cdcQueries, 2)
	})
	t.Run("query publication matches second physical identity", func(t *testing.T) {
		raw := encodeQueryPubDef(t, &pubsub.QueryPublicationDefinition{
			Version: pubsub.QueryPublicationVersion, SQL: "select a from old",
			Sources: []pubsub.QueryPublicationSource{{Name: "old", LogicalID: 7, PhysicalID: 2000}},
		})
		r := &fakeSchemaEvolutionCatalogReader{hasScopeKind: true, hasQueryDef: true,
			pubs: []SchemaEvolutionPubRow{{PubName: "query", ScopeKind: pubsub.PublicationScopeQuery, QueryDefinition: raw}}}
		require.ErrorContains(t, check(t, r, pair), "query publication 'query' covers table app.second")
		require.Len(t, r.pubQueries, 1)
		require.Len(t, r.cdcQueries, 1)
	})
	t.Run("exclusion applied to each target", func(t *testing.T) {
		encoded := encodeCDCPatterns(t, &cdc.PatternTuples{Pts: []*cdc.PatternTuple{{Source: cdc.PatternTable{Database: "app", Table: "*"}}}})
		r := &fakeSchemaEvolutionCatalogReader{cdcTasks: []SchemaEvolutionCDCRow{{TaskName: "app_changes", Tables: encoded, Filters: "^app[.]first$"}}}
		require.ErrorContains(t, check(t, r, pair), "CDC task 'app_changes' covers table app.second")
		require.Len(t, r.cdcQueries, 1)
	})
	t.Run("publication blocks before malformed CDC", func(t *testing.T) {
		r := &fakeSchemaEvolutionCatalogReader{pubs: []SchemaEvolutionPubRow{{PubName: "p", TableList: "FIRST"}}, cdcTasks: []SchemaEvolutionCDCRow{{Tables: "bad"}}}
		require.ErrorContains(t, check(t, r, pair), "publication 'p' lists table app.first")
		require.Empty(t, r.cdcQueries)
	})
	t.Run("other database advances snapshot before CDC", func(t *testing.T) {
		r := &fakeSchemaEvolutionCatalogReader{}
		op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
		gomock.InOrder(
			op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 1}).Times(2),
			op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 2}),
		)
		other := second
		other.DatabaseID, other.Database = 43, "next"
		require.NoError(t, CheckDeferredSchemaEvolutionTables(ctx, r, op, []SchemaEvolutionTarget{target, other}, 2))
		require.Len(t, r.cdcQueries, 2)
	})
	t.Run("one view point query and a later explicit match", func(t *testing.T) {
		r := &fakeSchemaEvolutionCatalogReader{pubs: []SchemaEvolutionPubRow{{PubName: "p", TableList: "other,SECOND"}}}
		targets := []SchemaEvolutionTarget{target, target, second}
		require.ErrorContains(t, check(t, r, targets), "publication 'p' lists table app.second")
		require.Len(t, r.viewQueries, 1)
		require.Len(t, r.cdcQueries, 1)
	})
	t.Run("without an operator retain no reads", func(t *testing.T) {
		r := &fakeSchemaEvolutionCatalogReader{}
		require.NoError(t, CheckDeferredSchemaEvolutionTables(ctx, r, nil, pair, 2))
		require.Equal(t, 2, r.columnReads)
		require.Len(t, r.pubQueries, 2)
		require.Len(t, r.cdcQueries, 2)
	})
	t.Run("cancel before catalog read", func(t *testing.T) {
		r := &fakeSchemaEvolutionCatalogReader{}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, CheckDeferredSchemaEvolutionTables(canceled, r, nil, pair, 2), context.Canceled)
		require.Zero(t, r.columnReads)
	})
}
