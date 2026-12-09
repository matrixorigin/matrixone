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

package plan

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func encodeTestViewData(t *testing.T, stmt string, defaultDB *string, lower *int64, sqlMode *string) string {
	t.Helper()
	payload := map[string]any{
		"Stmt": stmt,
	}
	if defaultDB != nil {
		payload["DefaultDatabase"] = *defaultDB
	}
	if lower != nil {
		payload["lower_case_table_names"] = *lower
	}
	if sqlMode != nil {
		payload["sql_mode"] = *sqlMode
	}
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	return string(raw)
}

func TestValidateViewDefinitionForDerivedMode(t *testing.T) {
	ctx := t.Context()
	db := "app"
	lower := int64(1)
	sqlMode := "ONLY_FULL_GROUP_BY"

	valid := encodeTestViewData(t, "CREATE VIEW app.v1 AS SELECT a, b FROM app.t", &db, &lower, &sqlMode)
	require.NoError(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v1", valid))

	// Explicit column aliases with no star also pass.
	validExplicit := encodeTestViewData(t, "CREATE VIEW app.v2 (x, y) AS SELECT a + 1, b FROM app.t", &db, &lower, nil)
	require.NoError(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v2", validExplicit))

	// Unfrozen SELECT * fails.
	star := encodeTestViewData(t, "CREATE VIEW app.v_star AS SELECT * FROM app.t", &db, &lower, nil)
	require.ErrorContains(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v_star", star), "ALTER VIEW repair")

	// Missing DefaultDatabase fails.
	noDB := encodeTestViewData(t, "CREATE VIEW app.v_nodb AS SELECT 1", nil, &lower, nil)
	require.ErrorContains(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v_nodb", noDB), "ALTER VIEW repair")

	// Missing lower_case_table_names fails.
	noLower := encodeTestViewData(t, "CREATE VIEW app.v_nolower AS SELECT 1", &db, nil, nil)
	require.ErrorContains(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v_nolower", noLower), "ALTER VIEW repair")

	// Invalid JSON / corrupt definition fails.
	require.ErrorContains(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v_badjson", "{not-json"), "ALTER VIEW repair")

	// Invalid SQL / non-CREATE VIEW / multi-stmt fails.
	badSQL := encodeTestViewData(t, "SELECT ??? FROM", &db, &lower, nil)
	require.ErrorContains(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v_badsql", badSQL), "ALTER VIEW repair")

	notView := encodeTestViewData(t, "SELECT 1", &db, &lower, nil)
	require.ErrorContains(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v_notview", notView), "ALTER VIEW repair")

	multiStmt := encodeTestViewData(t, "CREATE VIEW app.v3 AS SELECT 1; CREATE VIEW app.v4 AS SELECT 2", &db, &lower, nil)
	require.ErrorContains(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v_multi", multiStmt), "ALTER VIEW repair")

	// Exceeding viewSchemaInputLimit returns ErrViewSchemaLimit.
	oversized := strings.Repeat("a", viewSchemaInputLimit+1)
	require.ErrorIs(t, ValidateViewDefinitionForDerivedMode(ctx, "app", "v_big", oversized), ErrViewSchemaLimit)
}

type stubViewSchemaPlanningProvider struct {
	openErr error
	proc    *process.Process
}

func (p *stubViewSchemaPlanningProvider) OpenViewSchemaBinding(ctx context.Context) (*ViewSchemaBinding, error) {
	if p.openErr != nil {
		return nil, p.openErr
	}
	gen, err := p.proc.GetExecutionResourceBudget()
	if err != nil {
		return nil, err
	}
	return &ViewSchemaBinding{
		Compiler:   NewEmptyCompilerContext(p.proc),
		Generation: gen,
		Check:      func() error { return nil },
		Authorize: func(context.Context, string, string, *Snapshot) error {
			return nil
		},
		Close: func() {},
	}, nil
}

func TestViewSchemaModeProbeAndRequestStatementKinds(t *testing.T) {
	ctx := t.Context()
	require.Nil(t, viewSchemaModeProbe(ctx))

	probeCtx := WithViewSchemaModeProbe(ctx, func(context.Context) (bool, error) {
		return true, nil
	})
	probe := viewSchemaModeProbe(probeCtx)
	require.NotNil(t, probe)
	derived, err := probe(probeCtx)
	require.NoError(t, err)
	require.True(t, derived)

	// ViewMetadataRequest.ResetForRetry preserves request validity and clears memo safely.
	proc := testutil.NewProc(t)
	metaReq := NewViewMetadataRequest(ctx, &stubViewSchemaPlanningProvider{proc: proc})
	defer metaReq.Close()
	ResetViewMetadataRequestForRetry(metaReq.Context())
	require.True(t, HasViewMetadataRequest(metaReq.Context()))

	// ViewSchemaRequest statement whitelist rejects non-CTAS CreateTable and DropTable,
	// while admitting DML/DDL/EXPLAIN/PrepareStmt/PrepareString up to open().
	req := NewViewSchemaRequest(ctx, &stubViewSchemaPlanningProvider{openErr: errors.New("stop-after-whitelist"), proc: proc})
	defer req.Close()

	_, err = req.BuildPlan(&tree.CreateTable{IsAsSelect: false}, false)
	require.ErrorContains(t, err, "view schema planning requires SELECT or CTAS")

	_, err = req.BuildPlan(&tree.DropTable{}, false)
	require.ErrorContains(t, err, "view schema planning requires SELECT or CTAS")

	_, err = req.BuildPlan(&tree.PrepareString{Sql: strings.Repeat("x", viewSchemaInputLimit+1)}, false)
	require.ErrorIs(t, err, ErrViewSchemaLimit)

	for _, sql := range []string{
		"select 1",
		"values row(1)",
		"insert into t values (1)",
		"replace into t values (1)",
		"update t set a = 1",
		"delete from t",
		"create view v as select 1",
		"alter view v as select 1",
		"explain select 1",
		"explain analyze select 1",
		"explain phyplan select 1",
		"create table t2 as select 1",
	} {
		stmts, parseErr := parsers.Parse(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, parseErr, sql)
		_, buildErr := req.BuildPlanWithInput(stmts[0], false, nil)
		require.ErrorContains(t, buildErr, "stop-after-whitelist", sql)
	}

	// Full successful BuildPlanWithInput path using MockCompilerContext (covers open -> build -> dependency capture -> return).
	fullReq := NewViewSchemaRequest(ctx, &stubViewSchemaPlanningProvider{proc: proc})
	defer fullReq.Close()
	selStmts, err := parsers.Parse(ctx, dialect.MYSQL, "select 1", 1)
	require.NoError(t, err)
	defer selStmts[0].Free()
	built, err := fullReq.BuildPlanWithInput(selStmts[0], false, nil)
	require.NoError(t, err)
	require.NotNil(t, built)
}

func TestBuildViewColumnsModeProbeSwitch(t *testing.T) {
	ctx := t.Context()
	proc := testutil.NewProc(t)
	mock := NewMockCompilerContext(true, proc)
	builder := NewQueryBuilder(planpb.Query_SELECT, mock, false, true)
	builder.persistedViewTarget = "information_schema.columns"

	stmts, err := parsers.Parse(ctx, dialect.MYSQL, "select * from mo_view_columns(1)", 1)
	require.NoError(t, err)
	sel := stmts[0].(*tree.Select)
	tblExpr := sel.Select.(*tree.SelectClause).From.Tables[0]
	for {
		if j, ok := tblExpr.(*tree.JoinTableExpr); ok {
			tblExpr = j.Left
			continue
		}
		break
	}
	if a, ok := tblExpr.(*tree.AliasedTableExpr); ok {
		tblExpr = a.Expr
	}
	tblFn := tblExpr.(*tree.TableFunction)

	bindCtx := NewBindContext(builder, nil)
	bindCtx.viewPath = []*planpb.ViewStep{{DatabaseName: INFORMATION_SCHEMA, ViewName: "columns"}}

	// Probe returns true -> ErrViewMetadataSwitchToDerived
	mock.SetContext(WithViewSchemaModeProbe(ctx, func(context.Context) (bool, error) { return true, nil }))
	_, err = builder.buildViewColumns(tblFn, bindCtx, []*Expr{{}}, nil)
	require.ErrorIs(t, err, ErrViewMetadataSwitchToDerived)

	// Probe returns error -> propagated
	mock.SetContext(WithViewSchemaModeProbe(ctx, func(context.Context) (bool, error) { return false, moerr.NewInternalErrorNoCtx("probe err") }))
	_, err = builder.buildViewColumns(tblFn, bindCtx, []*Expr{{}}, nil)
	require.ErrorContains(t, err, "probe err")
}
