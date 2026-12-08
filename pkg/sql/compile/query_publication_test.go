// Copyright 2021 Matrix Origin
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
	"encoding/json"
	"errors"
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
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	executor_test "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationCopyColumnOriginsUsesRetainedColumns(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_varchar), Width: 10}
	amount := &plan.ColDef{Name: "amount", ColId: 10, Seqnum: 0, Typ: typ}
	retained := &plan.ColDef{Name: "retained", ColId: 11, Seqnum: 2, Typ: typ}
	changed := &plan.ColDef{Name: "changed", ColId: 12, Seqnum: 3, Typ: typ}
	wider := *changed
	wider.Typ.Width = 20
	hidden := &plan.ColDef{Name: "hidden", ColId: 13, Seqnum: 4, Typ: typ, Hidden: true}
	old := &plan.TableDef{TblId: 20, LogicalId: 10, Cols: []*plan.ColDef{amount, retained, changed, hidden}}
	replacement := &plan.TableDef{Cols: []*plan.ColDef{amount, retained, &wider, hidden}}
	mapping := map[uint64]*plan.ColDef{retained.ColId: retained, changed.ColId: &wider, hidden.ColId: hidden}
	oldExtra := &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{
		PhysicalId: 20, Columns: []*api.CopyColumnOrigin{{Sequence: retained.Seqnum, OriginalPhysicalId: 10, OriginalSequence: 5, OriginalBirthAfter: 123}},
	}}
	want := map[string]api.CopyColumnIdentity{"retained": {PhysicalID: 10, Sequence: 5, BirthAfter: 123}}
	require.Equal(t, want, queryPublicationCopyColumnOrigins(old, replacement, oldExtra, mapping))
	require.Equal(t, want["retained"], queryPublicationRecreatedColumnOrigins(old, old, oldExtra)["retained"])
	require.Equal(t, map[string]api.CopyColumnIdentity{}, queryPublicationCopyColumnOrigins(old, replacement, oldExtra, nil))
}

func TestQueryPublicationCopyColumnOriginsUsesDDLNullability(t *testing.T) {
	catalogColumn := &plan.ColDef{Name: "k", ColId: 12, Seqnum: 2,
		Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}, Default: &plan.Default{NullAbility: false}}
	old := &plan.TableDef{TblId: 20, LogicalId: 20, Cols: []*plan.ColDef{catalogColumn}}
	for _, tt := range []struct {
		name       string
		defaultDef *plan.Default
		notNull    bool
		typeFlag   bool
		inherited  bool
	}{
		{name: "explicit NOT NULL in COPY plan", defaultDef: &plan.Default{NullAbility: false}, inherited: true},
		{name: "NOT NULL on column definition", notNull: true, inherited: true},
		{name: "primary key with derived type nullability", typeFlag: true, inherited: true},
		{name: "real change to nullable", defaultDef: &plan.Default{NullAbility: true}},
		{name: "nullable DDL constraint overrides an inherited type flag", defaultDef: &plan.Default{NullAbility: true}, typeFlag: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			planned := &plan.ColDef{Name: "k", NotNull: tt.notNull, Default: tt.defaultDef,
				Typ: plan.Type{Id: int32(types.T_int32), NotNullable: tt.typeFlag}}
			replacement := &plan.TableDef{Cols: []*plan.ColDef{planned}}
			mapping := map[uint64]*plan.ColDef{catalogColumn.ColId: planned}
			origins := queryPublicationCopyColumnOrigins(old, replacement, nil, mapping)
			if tt.inherited {
				require.Equal(t, map[string]api.CopyColumnIdentity{"k": {PhysicalID: 20, Sequence: 2}}, origins)
			} else {
				require.Empty(t, origins)
			}
			require.Equal(t, tt.typeFlag, planned.Typ.NotNullable)
		})
	}
}

func TestQueryPublicationCopyColumnOriginsPreservesLegacyTruncateProof(t *testing.T) {
	column := &plan.ColDef{Name: "amount", ColId: 12, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int32)}}
	source := &plan.TableDef{TblId: 20, LogicalId: 10, Cols: []*plan.ColDef{column}}
	legacy := &api.SchemaExtra{TruncateOriginTableId: 10, TruncateOriginSchemaVersion: 3, TruncateOriginLogicalId: 10}
	renamed := *column
	renamed.Name = "renamed"
	copyTable := &plan.TableDef{TblId: 30, LogicalId: 10, Cols: []*plan.ColDef{&renamed}}
	mapping := map[uint64]*plan.ColDef{column.ColId: &renamed}
	want := api.CopyColumnIdentity{PhysicalID: 20, Sequence: 1, UnknownAncestor: true,
		TruncateOrigin: api.TruncateColumnIdentity{PhysicalID: 10, SchemaVersion: 3, Name: "amount"}}
	require.Equal(t, map[string]api.CopyColumnIdentity{"renamed": want}, queryPublicationCopyColumnOrigins(source, copyTable, legacy, mapping))

	source.Version++
	incomplete := want
	incomplete.TruncateOrigin = api.TruncateColumnIdentity{}
	require.Equal(t, map[string]api.CopyColumnIdentity{"renamed": incomplete}, queryPublicationCopyColumnOrigins(source, copyTable, legacy, mapping))

	extra := &api.SchemaExtra{CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 30, Columns: []*api.CopyColumnOrigin{{
		Sequence: renamed.Seqnum, OriginalPhysicalId: want.PhysicalID, OriginalSequence: want.Sequence, UnknownAncestor: true,
		TruncateOriginTableId: want.TruncateOrigin.PhysicalID, TruncateOriginSchemaVersion: want.TruncateOrigin.SchemaVersion, TruncateOriginColumn: want.TruncateOrigin.Name,
	}}}}
	require.Equal(t, map[string]api.CopyColumnIdentity{"renamed": want}, queryPublicationRecreatedColumnOrigins(copyTable, copyTable, extra))
}

func TestRemapQueryPublicationCopyUsesColumnMapping(t *testing.T) {
	tp := plan.Type{Id: int32(types.T_int32), Width: 32, Scale: -1}
	originalColumn := &plan.ColDef{Name: "used", ColId: 10, Seqnum: 1, Typ: tp}
	newColumn := &plan.ColDef{Name: "used", ColId: 20, Seqnum: 0, Typ: tp}
	old := &plan.TableDef{TblId: 2, LogicalId: 1, Cols: []*plan.ColDef{originalColumn}}
	newTable := &plan.TableDef{TblId: 3, LogicalId: 1, Cols: []*plan.ColDef{newColumn}}
	definition := func() *pubsub.QueryPublicationDefinition {
		return &pubsub.QueryPublicationDefinition{Sources: []pubsub.QueryPublicationSource{{
			Name: "source", LogicalID: 1, PhysicalID: 2, Columns: []pubsub.QueryPublicationColumn{{Name: "used", Type: tp, Sequence: 1}},
		}}}
	}

	preserved := definition()
	require.True(t, remapQueryPublicationSource(preserved, "source", old, newTable, map[uint64]*plan.ColDef{10: newColumn}, false))
	require.Equal(t, uint32(0), preserved.Sources[0].Columns[0].Sequence)
	require.Equal(t, uint64(3), preserved.Sources[0].PhysicalID)

	replaced := definition()
	samePosition := *newColumn
	samePosition.Seqnum = 1
	newTable.Cols[0] = &samePosition
	require.True(t, remapQueryPublicationSource(replaced, "source", old, newTable, nil, false))
	require.Equal(t, pubsub.InvalidQueryPublicationColumn, replaced.Sources[0].Columns[0].Sequence)

	later := &plan.TableDef{TblId: 4, LogicalId: 1, Cols: []*plan.ColDef{originalColumn}}
	require.True(t, remapQueryPublicationSource(replaced, "source", newTable, later, map[uint64]*plan.ColDef{20: originalColumn}, false))
	require.Equal(t, pubsub.InvalidQueryPublicationColumn, replaced.Sources[0].Columns[0].Sequence)

	inPlace := definition()
	changed := *originalColumn
	changed.Typ.NotNullable = true
	require.True(t, remapQueryPublicationSource(inPlace, "source", old, &plan.TableDef{TblId: 2, LogicalId: 1, Cols: []*plan.ColDef{&changed}}, nil, false))
	require.Equal(t, pubsub.InvalidQueryPublicationColumn, inPlace.Sources[0].Columns[0].Sequence)

	constant := definition()
	constant.Sources[0].Columns = nil
	require.True(t, remapQueryPublicationSource(constant, "source", old, nil, nil, true))
	require.Equal(t, pubsub.InvalidQueryPublicationTable, constant.Sources[0].LogicalID)
}

func TestQueryPublicationDependencyUpdateSkipsSystemUpgradeTables(t *testing.T) {
	def := &plan.TableDef{TblId: 40000, DbId: 30000, TableType: catalog.SystemOrdinaryRel}
	for _, table := range []struct{ db, name string }{
		{"system", "statement_info"},
		{"system_metrics", "metric"},
		{"mo_task", "sys_async_task"},
		{"mo_catalog", "mo_pubs"},
		{"information_schema", "table_constraints"},
		{"mysql", "user"},
	} {
		t.Run(table.db, func(t *testing.T) {
			// No process or catalog exists. A lookup here would require the
			// new columns before these historical upgrades install them.
			var c Compile
			require.False(t, queryPublicationDependencySource(table.db, table.name, def))
			require.NoError(t, c.updateQueryPublicationDependencies(table.db, table.name, def, nil, nil, true))
		})
	}
}

func TestDropDatabaseChecksCurrentQueryPublicationIdentity(t *testing.T) {
	const probe = "select 1 from mo_catalog.mo_pubs where account_id=4 and database_id=18 and scope_kind=1 limit 1"
	t.Run("registration became visible", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{}}
		c := newAlterCopyPrecheckCompile(t, ctrl, backend)
		backend.results[probe] = newAlterCopyFixedResult(t, c.proc.Mp(), types.T_int64.ToType(), []int64{1})
		require.ErrorContains(t, c.checkQueryPublicationBeforeDropDatabase(4, 18, "source"),
			"can not drop database 'source' which is publishing")
		require.Equal(t, []string{probe}, backend.executedSQLs)
	})
	t.Run("empty set or probe error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := &alterCopyInsertSpyExecutor{errs: map[string]error{}}
		c := newAlterCopyPrecheckCompile(t, ctrl, backend)
		require.NoError(t, c.checkQueryPublicationBeforeDropDatabase(4, 18, "source"))
		failure := errors.New("catalog read failed")
		backend.errs[probe] = failure
		require.ErrorIs(t, c.checkQueryPublicationBeforeDropDatabase(4, 18, "source"), failure)
	})
}

func TestQueryPublicationDDLPublisherLockUsesOneExactRow(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := executor_test.NewMockSQLExecutor(ctrl)
	c := newAlterCopyPrecheckCompile(t, ctrl, backend)
	original := c.proc.Ctx
	for _, tc := range []struct {
		account uint32
		query   string
		rows    uint64
	}{
		{30, "update mo_catalog.mo_account set comments=comments where account_id=30", 1},
		{32, "update mo_catalog.mo_account set comments=comments where account_id=32", 0},
	} {
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Optimistic, Isolation: txn.TxnIsolation_SI})
		c.proc.Base.TxnOperator = txnOp
		backend.EXPECT().Exec(gomock.Any(), tc.query, gomock.Any()).
			DoAndReturn(func(ctx context.Context, _ string, options executor.Options) (executor.Result, error) {
				require.True(t, defines.ExactCatalogRows(ctx))
				_, marked := defines.QueryPublicationSourcePublisher(ctx)
				require.False(t, marked)
				require.Equal(t, uint32(catalog.System_Account), options.AccountID())
				require.Equal(t, c.proc.GetTxnOperator(), options.Txn())
				return executor.Result{AffectedRows: tc.rows}, nil
			})
		err := c.lockQueryPublicationPublisher(tc.account)
		if tc.rows == 0 {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, original, c.proc.Ctx)
	}
}

func TestQueryPublicationDDLPublisherSharesExactRowInPessimisticTransactions(t *testing.T) {
	const sql = "select account_id from mo_catalog.mo_account where account_id=30 for share"
	conflict := moerr.NewTxnWWConflict(t.Context(), 42, "publisher changed")
	for _, tc := range []struct {
		name      string
		isolation txn.TxnIsolation
		batch     [][]int32
		err       error
	}{
		{name: "RC publisher", isolation: txn.TxnIsolation_RC, batch: [][]int32{{30}}},
		{name: "SI publisher", isolation: txn.TxnIsolation_SI, batch: [][]int32{{30}}},
		{name: "SI publisher changed", isolation: txn.TxnIsolation_SI, err: conflict},
		{name: "missing publisher", isolation: txn.TxnIsolation_SI},
		{name: "different publisher", isolation: txn.TxnIsolation_RC, batch: [][]int32{{31}}},
		{name: "more than one result", isolation: txn.TxnIsolation_RC, batch: [][]int32{{30}, {30}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := executor_test.NewMockSQLExecutor(ctrl)
			c := newAlterCopyPrecheckCompile(t, ctrl, backend)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: tc.isolation})
			c.proc.Base.TxnOperator = txnOp
			original := c.proc.Ctx
			backend.EXPECT().Exec(gomock.Any(), sql, gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ string, options executor.Options) (executor.Result, error) {
					require.True(t, defines.ExactCatalogRows(ctx))
					account, marked := defines.QueryPublicationSourcePublisher(ctx)
					require.Equal(t, tc.isolation == txn.TxnIsolation_SI, marked)
					if marked {
						require.Equal(t, uint32(30), account)
					}
					require.Equal(t, uint32(catalog.System_Account), options.AccountID())
					require.Same(t, txnOp, options.Txn())
					if tc.err != nil {
						return executor.Result{}, tc.err
					}
					rows := executor.NewMemResult([]types.Type{types.T_int32.ToType()}, c.proc.Mp())
					for _, values := range tc.batch {
						rows.NewBatchWithRowCount(len(values))
						require.NoError(t, executor.AppendFixedRows(rows, 0, values))
					}
					return rows.GetResult(), nil
				})
			err := c.lockQueryPublicationPublisher(30)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			} else if len(tc.batch) == 1 && tc.batch[0][0] == 30 {
				require.NoError(t, err)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
			}
			require.Equal(t, original, c.proc.Ctx)
		})
	}
}

func TestCompileQueryPublicationPublisherLockStaysOnCoordinator(t *testing.T) {
	c := NewMockCompile(t)
	c.addr = "coordinator:6001"
	c.execType = plan2.ExecTypeTP
	c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
	}}}
	c.lockTables = make(map[uint64]*plan.LockTarget)
	c.anal = &AnalyzeModule{qry: &plan.Query{}}
	c.proc.Ctx = defines.WithQueryPublicationSourcePublisher(c.proc.Ctx, 42)
	txnOp := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_SI})
	c.proc.Base.TxnOperator = txnOp

	source := &Scope{
		Magic:    Remote,
		NodeInfo: engine.Node{Addr: "worker:6001", Mcpu: 1},
		Proc:     c.proc.NewNoContextChildProc(0),
	}
	target := &plan.LockTarget{
		TableId:          73,
		PrimaryColTyp:    plan.Type{Id: int32(types.T_int32)},
		Mode:             lock.LockMode_Shared,
		RequireExactRows: true,
	}
	got, err := c.compileLock(&plan.Node{LockTargets: []*plan.LockTarget{target}}, []*Scope{source})
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, c.addr, got[0].NodeInfo.Addr)
	require.Equal(t, []*Scope{source}, got[0].PreScopes)
	require.IsType(t, &lockop.LockOp{}, got[0].RootOp)
	_, remoteHasLock := source.RootOp.(*lockop.LockOp)
	require.False(t, remoteHasLock)
}

func TestQueryPublicationDependencyUpdateLocksOnlyMatchingPublication(t *testing.T) {
	const candidates = "select pub_name from mo_task.mo_query_publication_sources where account_id=0 and database_id=18 and logical_id=10 order by pub_name"
	const point = "account_id=0 and pub_name='matching' and database_id=18 and scope_kind=1"
	const lock = "select query_definition from mo_catalog.mo_pubs where " + point + " for update"
	old := &plan.TableDef{TblId: 99999, LogicalId: 10, DbId: 18, TableType: catalog.SystemOrdinaryRel}
	replacement := &plan.TableDef{TblId: 100000, LogicalId: 10}
	source := pubsub.QueryPublicationSource{Name: "source", LogicalID: 10, PhysicalID: old.TblId}
	other := pubsub.QueryPublicationSource{Name: "other", LogicalID: 20, PhysicalID: 40001}
	selectSQL := "select 1 where '' is not null"
	definition := func(sources ...pubsub.QueryPublicationSource) string {
		result, err := json.Marshal(&pubsub.QueryPublicationDefinition{
			Version: pubsub.QueryPublicationVersion, ID: "01234567-89ab-cdef-0123-456789abcdef", SQL: selectSQL,
			Sources: sources,
			Columns: []pubsub.QueryPublicationColumn{{Name: "constant", Type: plan.Type{Id: int32(types.T_int32)}}},
		})
		require.NoError(t, err)
		return string(result)
	}
	padding := pubsub.MaxNewQueryPublicationDefinitionBytes - len(definition(source, other))
	selectSQL = strings.Replace(selectSQL, "''", "'"+strings.Repeat("x", padding)+"'", 1)
	before := definition(source, other)
	require.Len(t, before, pubsub.MaxNewQueryPublicationDefinitionBytes)
	other.PhysicalID = 40011
	current := definition(source, other)
	source.PhysicalID = replacement.TblId
	mapped := definition(source, other)
	require.Len(t, mapped, pubsub.MaxNewQueryPublicationDefinitionBytes+1)
	source.LogicalID = pubsub.InvalidQueryPublicationTable
	source.PhysicalID = old.TblId
	invalidated := definition(source, other)
	update := func(definition string) string {
		return "update mo_catalog.mo_pubs set query_definition=unhex('" + hex.EncodeToString([]byte(definition)) + "') where " + point
	}
	for _, tc := range []struct {
		name    string
		current string
		updated string
		renamed bool
		lockErr error
	}{
		{name: "merge with the other source update", current: current, updated: mapped},
		{name: "rename removes only the invalidated source key", current: current, updated: invalidated, renamed: true},
		{name: "stale edge points to a different physical source", current: mapped},
		{name: "stale edge points to another logical source", current: definition(other)},
		{name: "malformed definition fails closed", current: "{"},
		{name: "dropped publication"},
		{name: "retry after lock wait", lockErr: moerr.NewTxnNeedRetry(t.Context())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := executor_test.NewMockSQLExecutor(ctrl)
			c := newAlterCopyPrecheckCompile(t, ctrl, backend)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC})
			c.proc.Base.TxnOperator = txnOp
			textType := types.T_varchar.ToType()
			readCandidates := backend.EXPECT().Exec(gomock.Any(), candidates, gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ string, _ executor.Options) (executor.Result, error) {
					require.True(t, defines.ExactCatalogRows(ctx))
					rows := executor.NewMemResult([]types.Type{textType}, c.proc.Mp())
					rows.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendStringRows(rows, 0, []string{"matching"}))
					return rows.GetResult(), nil
				})
			lockCurrent := backend.EXPECT().Exec(gomock.Any(), lock, gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ string, _ executor.Options) (executor.Result, error) {
					require.True(t, defines.ExactCatalogRows(ctx))
					if tc.current == "" {
						return executor.Result{}, tc.lockErr
					}
					rows := executor.NewMemResult([]types.Type{textType}, c.proc.Mp())
					rows.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendStringRows(rows, 0, []string{tc.current}))
					return rows.GetResult(), nil
				}).After(readCandidates)
			if tc.updated != "" {
				write := backend.EXPECT().Exec(gomock.Any(), update(tc.updated), gomock.Any()).
					DoAndReturn(func(ctx context.Context, _ string, _ executor.Options) (executor.Result, error) {
						require.True(t, defines.ExactCatalogRows(ctx))
						return executor.Result{AffectedRows: 1}, nil
					}).After(lockCurrent)
				if tc.renamed {
					backend.EXPECT().Exec(gomock.Any(),
						"delete from mo_task.mo_query_publication_sources where account_id=0 and database_id=18 and logical_id=10 and pub_name='matching'",
						gomock.Any()).After(write).Return(executor.Result{AffectedRows: 1}, nil)
				}
			}
			err := c.updateQueryPublicationDependencies("source_db", "source", old, replacement, nil, tc.renamed)
			require.ErrorIs(t, err, tc.lockErr)
		})
	}
}

func TestQueryPublicationDependencyUpdateStopsOnEmptySourcePrefix(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := executor_test.NewMockSQLExecutor(ctrl)
	c := newAlterCopyPrecheckCompile(t, ctrl, backend)
	backend.EXPECT().Exec(gomock.Any(),
		"select pub_name from mo_task.mo_query_publication_sources where account_id=0 and database_id=18 and logical_id=99999 order by pub_name",
		gomock.Any()).Return(executor.Result{}, nil)
	old := &plan.TableDef{TblId: 99999, DbId: 18, TableType: catalog.SystemOrdinaryRel}
	require.NoError(t, c.updateQueryPublicationDependencies("source_db", "source", old, nil, nil, false))
}

func TestQueryPublicationRestoreDDLReusesPublisherWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := executor_test.NewMockSQLExecutor(ctrl)
	c := newAlterCopyPrecheckCompile(t, ctrl, backend)
	c.proc.Ctx = defines.WithQueryPublicationPublisherLocks(c.proc.Ctx, map[uint32]struct{}{10: {}})
	require.NoError(t, c.lockQueryPublicationPublisher(10))
	query := pubsub.QueryPublicationPublisherLockSQL(11)
	backend.EXPECT().Exec(gomock.Any(), query, gomock.Any()).Return(executor.Result{AffectedRows: 1}, nil)
	require.NoError(t, c.lockQueryPublicationPublisher(11))
}

func TestQueryPublicationSourceFenceModeAndLegacyFallback(t *testing.T) {
	for _, mode := range []txn.TxnMode{txn.TxnMode_Pessimistic, txn.TxnMode_Optimistic} {
		for _, isolation := range []txn.TxnIsolation{txn.TxnIsolation_RC, txn.TxnIsolation_SI} {
			meta := txn.TxnMeta{Mode: mode, Isolation: isolation}
			require.Equal(t, mode == txn.TxnMode_Optimistic && isolation == txn.TxnIsolation_SI,
				queryPublicationUsesSourceFence(meta), "%s %s", mode, isolation)
		}
	}
	for _, isolation := range []txn.TxnIsolation{txn.TxnIsolation_RC, txn.TxnIsolation_SI} {
		t.Run(isolation.String(), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := executor_test.NewMockSQLExecutor(ctrl)
			meta := txn.TxnMeta{Mode: txn.TxnMode_Optimistic, Isolation: isolation}
			c := newAlterCopyPrecheckCompile(t, ctrl, backend)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(meta).AnyTimes()
			txnOp.EXPECT().GetWorkspace().Return(nil).AnyTimes()
			c.proc.Base.TxnOperator = txnOp
			c.proc.Ctx = defines.AttachAccountId(c.proc.Ctx, 11)
			backend.EXPECT().Exec(gomock.Any(), pubsub.QueryPublicationPublisherLockSQL(11), gomock.Any()).Return(executor.Result{AffectedRows: 1}, nil)
			require.NoError(t, c.lockQueryPublicationSource(nil, &plan.TableDef{TblId: 40001}))
		})
	}
}

func TestQueryPublicationInplaceIdentityIgnoresEmptyActions(t *testing.T) {
	empty := []*plan.AlterTable_Action{nil, {}}
	require.False(t, changesQueryPublicationSourceIdentity(empty))
	require.False(t, changesQueryPublicationSourceIdentity(append(empty,
		&plan.AlterTable_Action{Action: &plan.AlterTable_Action_AlterComment{AlterComment: &plan.AlterTableComment{}}})))
	for _, identityChange := range []*plan.AlterTable_Action{
		{Action: &plan.AlterTable_Action_AlterReplaceDef{AlterReplaceDef: &plan.AlterReplaceDef{}}},
		{Action: &plan.AlterTable_Action_AlterRenameColumn{AlterRenameColumn: &plan.AlterRenameColumn{}}},
		{Action: &plan.AlterTable_Action_AlterName{AlterName: &plan.AlterTableName{}}},
	} {
		require.True(t, changesQueryPublicationSourceIdentity(append(empty, identityChange)))
	}
}
