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

package plan

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	icebergapi "github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestIcebergDeleteBuildsDMLWriteIntent(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "delete from gold_orders where id = 1", 1)
	if err != nil {
		t.Fatalf("parse delete: %v", err)
	}
	p, err := BuildPlan(newIcebergTestCompilerContext(t, nil), stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg delete plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil || query.StmtType != planpb.Query_DELETE {
		t.Fatalf("expected DELETE query, got %+v", query)
	}
	var dmlSink *planpb.Node
	var scan *planpb.Node
	for _, node := range query.Nodes {
		if node.GetExtraOptions() == icebergapi.DMLDeletePlanExtraOptions {
			dmlSink = node
		}
		if node.GetExternScan() != nil && node.GetExternScan().GetType() == int32(planpb.ExternType_ICEBERG_TB) {
			scan = node
		}
	}
	if dmlSink == nil {
		t.Fatalf("expected Iceberg DELETE DML sink node")
	}
	if dmlSink.NodeType != planpb.Node_INSERT || dmlSink.GetInsertCtx() == nil {
		t.Fatalf("expected INSERT-shaped Iceberg DML sink, got %+v", dmlSink)
	}
	if !tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLDataFilePathColumnName) ||
		!tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLRowOrdinalColumnName) {
		t.Fatalf("DML sink table def is missing metadata columns: %+v", dmlSink.GetTableDef())
	}
	if scan == nil {
		t.Fatalf("expected Iceberg external scan")
	}
	if scan.GetExtraOptions() != icebergapi.DMLTargetScanPlanExtraOptions {
		t.Fatalf("Iceberg DELETE target scan marker = %q", scan.GetExtraOptions())
	}
	if !tableDefHasCol(scan.GetTableDef(), icebergapi.DMLDataFilePathColumnName) ||
		!tableDefHasCol(scan.GetTableDef(), icebergapi.DMLRowOrdinalColumnName) {
		t.Fatalf("scan table def is missing DML metadata columns: %+v", scan.GetTableDef())
	}
	if _, ok := scan.GetExternScan().GetTbColToDataCol()[icebergapi.DMLDataFilePathColumnName]; !ok {
		t.Fatalf("scan TbColToDataCol missing data-file metadata column: %+v", scan.GetExternScan().GetTbColToDataCol())
	}
	if _, ok := scan.GetExternScan().GetTbColToDataCol()[icebergapi.DMLRowOrdinalColumnName]; !ok {
		t.Fatalf("scan TbColToDataCol missing row-ordinal metadata column: %+v", scan.GetExternScan().GetTbColToDataCol())
	}
	pathInputPos := tableDefColIndex(scan.GetTableDef(), icebergapi.DMLDataFilePathColumnName)
	rowInputPos := tableDefColIndex(scan.GetTableDef(), icebergapi.DMLRowOrdinalColumnName)
	if pathInputPos < 0 || rowInputPos < 0 {
		t.Fatalf("scan table def missing metadata input positions: %+v", scan.GetTableDef())
	}
	if got := projectColPosByName(scan.GetProjectList(), icebergapi.DMLDataFilePathColumnName); got != pathInputPos {
		t.Fatalf("data-file metadata projection colpos = %d, want scan input colpos %d", got, pathInputPos)
	}
	if got := projectColPosByName(scan.GetProjectList(), icebergapi.DMLRowOrdinalColumnName); got != rowInputPos {
		t.Fatalf("row-ordinal metadata projection colpos = %d, want scan input colpos %d", got, rowInputPos)
	}
}

// Review #6018431168: the specialized Iceberg DELETE builder must record the
// statement's own DML write provenance so an explicit radix CAST inside a
// WHERE predicate rides the write conversion policy when the plan executes:
// a loose session clips at the cast's own declared bound with exactly one
// 1264, while a strict statement keeps the typed 20301 rejection.
func TestIcebergDeleteRadixCastWritePolicy(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	ctx.tables["gold_orders"].Cols = append(ctx.tables["gold_orders"].Cols,
		&planpb.ColDef{
			Name:    "d",
			Typ:     planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2, Table: "gold_orders"},
			Default: &planpb.Default{NullAbility: true},
		},
	)
	proc := ctx.GetProcess()
	require.NotNil(t, proc, "the Iceberg fixture must bind with a real process")
	stmt, err := mysql.ParseOne(context.Background(),
		"delete from gold_orders where d = cast(0x1000 as decimal(4,1))", 1)
	require.NoError(t, err, "parse the specialized Iceberg DELETE")
	p, err := buildIcebergDeletePlan(stmt.(*tree.Delete), ctx, false)
	require.NoError(t, err, "the specialized Iceberg DELETE must plan")
	query := p.GetQuery()
	// Locate the whole equality predicate (the filter expr that owns the
	// radix literal), the cast chain itself, and the column position it
	// references, so the typed predicate can be executed over row values.
	var predicateExpr, radixCast *Expr
	var capPos int32
	var search func(bucket, e *Expr) bool
	search = func(bucket, e *Expr) bool {
		if e == nil {
			return false
		}
		if lit := e.GetLit(); lit != nil && lit.GetSval() == "4096" {
			predicateExpr = bucket
			return true
		}
		if f := e.GetF(); f != nil {
			if bucket == nil {
				bucket = e
			}
			for _, arg := range f.Args {
				if search(bucket, arg) {
					return true
				}
			}
		}
		return false
	}
	for _, node := range query.GetNodes() {
		for _, predicate := range append(append([]*Expr{}, node.GetFilterList()...), node.GetProjectList()...) {
			if search(nil, predicate) {
				break
			}
		}
		if predicateExpr != nil {
			break
		}
	}
	require.NotNil(t, predicateExpr, "the delete predicate must stay a whole filter expression")
	require.NotNil(t, predicateExpr.GetF(), "the predicate must stay an executable comparison")
	// The literal sits at the innermost cast of the assignment chain
	// (eq -> outer cast_ignore -> inner cast_ignore -> operand), so locate the
	// cast node by full recursion rather than one level of args.
	var locate func(e *Expr) *Expr
	locate = func(e *Expr) *Expr {
		if e == nil {
			return nil
		}
		if f := e.GetF(); f != nil {
			for _, subArg := range f.Args {
				if subArg.GetLit() != nil && subArg.GetLit().GetSval() == "4096" {
					return e
				}
				if found := locate(subArg); found != nil {
					return found
				}
			}
		}
		return nil
	}
	for _, arg := range predicateExpr.GetF().Args {
		if col := arg.GetCol(); col != nil {
			capPos = col.ColPos
		}
		if found := locate(arg); found != nil {
			radixCast = found
		}
	}
	require.NotNil(t, radixCast, "the delete predicate must keep the bound radix cast")
	require.NotNil(t, radixCast.GetF(), "the cast must stay an executable write-policy cast")
	require.GreaterOrEqual(t, capPos, int32(0), "the predicate must reference the d column")
	// executePredicate evaluates the typed whole predicate over decimal rows:
	// the loose clip keeps the cap-matching row selectable while the
	// nonmatching rows stay untouched; the strict mode rejects instead.
	executePredicate := func(mode string, values []types.Decimal64, want []bool) {
		executor, err := colexec.NewExpressionExecutor(proc, predicateExpr)
		require.NoError(t, err, "must construct the whole-predicate executor")
		defer executor.Free()
		sink := &loadAssignmentWarningSink{}
		proc.WarningSink = sink
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return mode, nil })
		input := batch.NewWithSize(int(capPos) + 1)
		for i := range input.Vecs {
			if int32(i) == capPos {
				input.Vecs[i] = vector.NewVec(types.T_decimal64.ToTypeWithScale(2), proc.Mp())
			} else {
				input.Vecs[i] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			}
		}
		for _, v := range values {
			require.NoError(t, vector.AppendFixed[types.Decimal64](input.Vecs[capPos], v, false, proc.Mp()))
			for i := range input.Vecs {
				if int32(i) != capPos {
					require.NoError(t, vector.AppendFixed[int64](input.Vecs[i], 1, false, proc.Mp()))
				}
			}
		}
		input.SetRowCount(len(values))
		defer func() {
			for _, vec := range input.Vecs {
				vec.Free(proc.Mp())
			}
		}()
		result, evalErr := executor.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, evalErr, "the whole predicate must execute")
		require.Equal(t, len(want), result.Length(), "one selection per row")
		require.Equal(t, want, vector.MustFixedColWithTypeCheck[bool](result),
			"the typed predicate selects exactly the cap-matching rows")
	}
	// The loose row-selection oracle: the cap-matching row stays deletable
	// while the in-range and nonmatching rows are not selected.
	executePredicate("", []types.Decimal64{99990, 100, 4060}, []bool{true, false, false})

	execute := func(mode string, check func(*vector.Vector, []uint16, error)) {
		executor, cerr := colexec.NewExpressionExecutor(proc, radixCast)
		require.NoError(t, cerr, "must construct the predicate cast executor")
		defer executor.Free()
		sink := &loadAssignmentWarningSink{}
		proc.WarningSink = sink
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return mode, nil })
		input := batch.NewWithSize(1)
		input.Vecs[0] = vector.NewVec(types.T_decimal64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed[types.Decimal64](input.Vecs[0], types.Decimal64(0), false, proc.Mp()))
		input.SetRowCount(1)
		defer input.Clean(proc.Mp())
		result, evalErr := executor.Eval(proc, []*batch.Batch{input}, nil)
		check(result, sink.codes, evalErr)
	}

	execute("", func(result *vector.Vector, codes []uint16, err error) {
		require.NoError(t, err, "the loose predicate cast must execute")
		require.NotNil(t, result)
		require.Equal(t, int32(1), result.GetType().Scale, "the cast keeps its own declared scale")
		require.Equal(t, int32(4), result.GetType().Width, "the cast keeps its own declared width")
		require.Equal(t, types.Decimal64(9999),
			vector.GetFixedAtWithTypeCheck[types.Decimal64](result, 0),
			"the loose predicate clips at the cast's own bound 999.9")
		require.Equal(t, []uint16{moerr.ER_WARN_DATA_OUT_OF_RANGE}, codes,
			"the clipped predicate cast reports exactly one 1264")
	})
	execute("STRICT_TRANS_TABLES", func(result *vector.Vector, codes []uint16, err error) {
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput),
			"the strict predicate keeps the typed 20301 rejection, got %v", err)
		require.Nil(t, result, "a rejected predicate cast produces no value")
		require.Empty(t, codes, "a typed rejection emits no warning")
	})
}

// TestIcebergUpdateRadixCastWritePolicy evaluates the replacement expression
// built by the specialized Iceberg UPDATE planner. It verifies that the inner
// DECIMAL cast uses the statement's IGNORE or strict write policy.
func TestIcebergUpdateRadixCastWritePolicy(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	ctx.tables["gold_orders"].Cols = append(ctx.tables["gold_orders"].Cols,
		&planpb.ColDef{
			Name:    "d",
			Typ:     planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2, Table: "gold_orders"},
			Default: &planpb.Default{NullAbility: true},
		},
	)
	proc := ctx.GetProcess()
	require.NotNil(t, proc, "the Iceberg fixture must bind with a real process")

	build := func(sql string) *Expr {
		p, err := buildIcebergTestPlan(t, ctx, sql)
		require.NoError(t, err, "BuildPlan must accept the specialized Iceberg UPDATE")
		query := p.GetQuery()
		require.Equal(t, planpb.Query_UPDATE, query.GetStmtType())
		var sink *planpb.Node
		for _, node := range query.GetNodes() {
			if node.GetExtraOptions() == icebergapi.DMLUpdatePlanExtraOptions {
				sink = node
			}
		}
		require.NotNil(t, sink, "expected the Iceberg UPDATE DML sink")
		replacement := icebergDMLSinkChildProject(t, query, sink)
		idx := -1
		for i, col := range sink.GetTableDef().GetCols() {
			if col.GetName() == "d" {
				idx = i
			}
		}
		require.GreaterOrEqual(t, idx, 0, "the d column must exist on the sink table def")
		require.Greater(t, len(replacement.GetProjectList()), idx,
			"the replacement project must carry the d assignment")
		assignment := replacement.GetProjectList()[idx]
		require.Equal(t, int32(10), assignment.GetTyp().Width,
			"the planned assignment targets the column's declared width")
		require.Equal(t, int32(2), assignment.GetTyp().Scale,
			"the planned assignment targets the column's declared scale")
		return assignment
	}
	// The planned replacement expression evaluates through the real expression
	// executor under the named-load assignment reference lifecycle: the
	// statement's IGNORE policy clips at the CAST's own declared bound and
	// reports exactly one MySQL 1264, while the strict statement keeps the
	// typed 20301 rejection with no value. In-range radix and numeric
	// controls evaluate their exact values without any warning.
	execute := func(expr *Expr, mode string, check func(*vector.Vector, []uint16, error)) {
		executor, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err, "must construct the replacement expression executor")
		defer executor.Free()
		sink := &loadAssignmentWarningSink{}
		proc.WarningSink = sink
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return mode, nil })
		// Evaluate against one deterministic replacement-row input: the
		// executor and the row stay alive through the caller's assertions.
		input := batch.NewWithSize(1)
		input.Vecs[0] = vector.NewVec(types.T_decimal64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed[types.Decimal64](input.Vecs[0], types.Decimal64(0), false, proc.Mp()))
		input.SetRowCount(1)
		defer input.Clean(proc.Mp())
		result, evalErr := executor.Eval(proc, []*batch.Batch{input}, nil)
		check(result, sink.codes, evalErr)
	}
	requireOneDecimalRow := func(result *vector.Vector, want types.Decimal64, message string) {
		require.NotNil(t, result, "%s: the evaluation must return a value", message)
		require.Equal(t, types.T_decimal64, result.GetType().Oid, "%s: one DECIMAL64 row", message)
		require.Equal(t, int32(2), result.GetType().Scale, "%s: the column's declared scale", message)
		require.Equal(t, 1, result.Length(), "%s: exactly one replacement row", message)
		require.False(t, result.IsNull(0), "%s: the replacement row must be non-null", message)
		require.Equal(t, want, vector.GetFixedAtWithTypeCheck[types.Decimal64](result, 0),
			"%s: the evaluated row value", message)
	}

	// IGNORE: even under a strict session the statement policy clips the
	// inner Decimal(4,1) to 999.9 and the column assignment evaluates 999.90,
	// reporting exactly one 1264.
	proc.GetSessionInfo().SqlMode = "STRICT_TRANS_TABLES"
	ignoreExpr := build("update ignore gold_orders set d = cast(0x1000 as decimal(4,1)) where id = 1")
	execute(ignoreExpr, "STRICT_TRANS_TABLES", func(result *vector.Vector, codes []uint16, err error) {
		require.NoError(t, err, "the IGNORE replacement expression must evaluate")
		requireOneDecimalRow(result, types.Decimal64(99990),
			"the clipped IGNORE assignment evaluates 999.90")
		require.Equal(t, []uint16{moerr.ER_WARN_DATA_OUT_OF_RANGE}, codes,
			"the clipped assignment reports exactly one 1264")
	})

	// Strict statement: the same chain rejects at the cast's own bound with
	// the typed error and produces no row.
	strictExpr := build("update gold_orders set d = cast(0x1000 as decimal(4,1)) where id = 1")
	execute(strictExpr, "STRICT_TRANS_TABLES", func(result *vector.Vector, codes []uint16, err error) {
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput),
			"the strict statement keeps the typed 20301 rejection at the cast's own bound, got %v", err)
		require.Nil(t, result, "a rejected strict replacement produces no value")
		require.Empty(t, codes, "a typed rejection emits no warning")
	})

	// In-range radix control: the magnitude 4096 reaches the column exactly as
	// 4096.00 with no warning.
	inRangeExpr := build("update gold_orders set d = cast(0x1000 as decimal(10,2)) where id = 1")
	execute(inRangeExpr, "STRICT_TRANS_TABLES", func(result *vector.Vector, codes []uint16, err error) {
		require.NoError(t, err)
		requireOneDecimalRow(result, types.Decimal64(409600),
			"an in-range radix magnitude evaluates its exact value")
		require.Empty(t, codes, "an in-range radix assignment reports no warning")
	})

	// In-range numeric control: 4096 fits Decimal(5,1) exactly and reaches the
	// column as 4096.00 with no warning.
	numericExpr := build("update gold_orders set d = cast(4096 as decimal(5,1)) where id = 1")
	execute(numericExpr, "STRICT_TRANS_TABLES", func(result *vector.Vector, codes []uint16, err error) {
		require.NoError(t, err)
		requireOneDecimalRow(result, types.Decimal64(409600),
			"an ordinary in-range numeric control evaluates its exact value")
		require.Empty(t, codes, "an in-range numeric assignment reports no warning")
	})
}

func TestIcebergUpdateBuildsDMLWriteIntent(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	ctx.tables["gold_orders"].Cols = append(ctx.tables["gold_orders"].Cols,
		&planpb.ColDef{
			Name:    "balance",
			Typ:     planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders"},
			Default: &planpb.Default{NullAbility: true},
		},
		&planpb.ColDef{
			Name:    "region",
			Typ:     planpb.Type{Id: int32(types.T_varchar), Width: 32, Table: "gold_orders"},
			Default: &planpb.Default{NullAbility: true},
		},
	)

	stmt, err := mysql.ParseOne(context.Background(), "update gold_orders set balance = balance + 1, region = 'ksa' where balance = 10", 1)
	if err != nil {
		t.Fatalf("parse update: %v", err)
	}
	p, err := BuildPlan(ctx, stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg update plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil || query.StmtType != planpb.Query_UPDATE {
		t.Fatalf("expected UPDATE query, got %+v", query)
	}
	var dmlSink *planpb.Node
	var scan *planpb.Node
	for _, node := range query.Nodes {
		if node.GetExtraOptions() == icebergapi.DMLUpdatePlanExtraOptions {
			dmlSink = node
		}
		if node.GetExternScan() != nil && node.GetExternScan().GetType() == int32(planpb.ExternType_ICEBERG_TB) {
			scan = node
		}
	}
	if dmlSink == nil {
		t.Fatalf("expected Iceberg UPDATE DML sink node")
	}
	if dmlSink.NodeType != planpb.Node_INSERT || dmlSink.GetInsertCtx() == nil {
		t.Fatalf("expected INSERT-shaped Iceberg UPDATE DML sink, got %+v", dmlSink)
	}
	if !tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLDataFilePathColumnName) ||
		!tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLRowOrdinalColumnName) {
		t.Fatalf("UPDATE DML sink table def is missing metadata columns: %+v", dmlSink.GetTableDef())
	}
	updateProject := icebergDMLSinkChildProject(t, query, dmlSink)
	if len(updateProject.GetProjectList()) != len(dmlSink.GetTableDef().GetCols()) {
		t.Fatalf("UPDATE child project/table shape mismatch: projects=%d cols=%d", len(updateProject.GetProjectList()), len(dmlSink.GetTableDef().GetCols()))
	}
	if len(updateProject.GetChildren()) != 1 || updateProject.GetChildren()[0] < 0 || int(updateProject.GetChildren()[0]) >= len(query.GetNodes()) {
		t.Fatalf("UPDATE replacement project should have one valid input child: %+v", updateProject.GetChildren())
	}
	inputProject := query.GetNodes()[updateProject.GetChildren()[0]]
	if inputProject == nil || inputProject.GetNodeType() != planpb.Node_PROJECT {
		t.Fatalf("UPDATE replacement input should be the old-row project, got %+v", inputProject)
	}
	if len(inputProject.GetProjectList()) != len(dmlSink.GetTableDef().GetCols()) {
		t.Fatalf("UPDATE old-row input project must preserve every replacement column plus metadata: projects=%d cols=%d output=%v",
			len(inputProject.GetProjectList()), len(dmlSink.GetTableDef().GetCols()), inputProject.GetProjectList())
	}
	balanceIdx := tableDefColIndex(dmlSink.GetTableDef(), "balance")
	if balanceIdx < 0 {
		t.Fatalf("UPDATE DML sink table def is missing assigned column balance: %+v", dmlSink.GetTableDef())
	}
	if got := inputProject.GetProjectList()[balanceIdx]; got.GetCol() == nil || got.GetF() != nil {
		t.Fatalf("UPDATE old-row input project must keep assigned column balance as a passthrough for filter/binder stability, got %+v", got)
	}
	if got := updateProject.GetProjectList()[balanceIdx]; got.GetF() == nil {
		t.Fatalf("assigned balance column should retain its bound expression, got %+v", got)
	} else if !icebergDMLExprContainsColumn(got, "balance") {
		t.Fatalf("assigned balance expression should reference the input balance column, got %+v", got)
	}
	regionIdx := tableDefColIndex(dmlSink.GetTableDef(), "region")
	if regionIdx < 0 {
		t.Fatalf("UPDATE DML sink table def is missing assigned column region: %+v", dmlSink.GetTableDef())
	}
	if got := inputProject.GetProjectList()[regionIdx]; got.GetCol() == nil || got.GetLit() != nil {
		t.Fatalf("UPDATE old-row input project must keep assigned column region as a passthrough, got %+v", got)
	}
	if got := updateProject.GetProjectList()[regionIdx]; !icebergDMLExprContainsStringLiteral(got, "ksa") {
		t.Fatalf("assigned region column should retain literal replacement value, got %+v", got)
	}
	if scan == nil {
		t.Fatalf("expected Iceberg external scan")
	}
	if scan.GetExtraOptions() != icebergapi.DMLTargetScanPlanExtraOptions {
		t.Fatalf("Iceberg UPDATE target scan marker = %q", scan.GetExtraOptions())
	}
	if !tableDefHasCol(scan.GetTableDef(), icebergapi.DMLDataFilePathColumnName) ||
		!tableDefHasCol(scan.GetTableDef(), icebergapi.DMLRowOrdinalColumnName) {
		t.Fatalf("scan table def is missing DML metadata columns: %+v", scan.GetTableDef())
	}
	for _, name := range []string{"id", "balance", "region"} {
		if !tableDefHasCol(scan.GetTableDef(), name) {
			t.Fatalf("UPDATE scan table def must retain target column %s: %+v", name, scan.GetTableDef())
		}
		if _, ok := scan.GetExternScan().GetTbColToDataCol()[name]; !ok {
			t.Fatalf("UPDATE scan TbColToDataCol must retain target column %s: %+v", name, scan.GetExternScan().GetTbColToDataCol())
		}
	}
	if len(scan.GetProjectList()) < 5 {
		t.Fatalf("UPDATE scan project list must include target columns and metadata, got %d projects", len(scan.GetProjectList()))
	}
	balanceFilterPos := filterColPosByName(scan.GetFilterList(), "balance")
	if balanceFilterPos != balanceIdx {
		t.Fatalf("UPDATE non-leading filter column balance uses colpos %d, want %d; filters=%+v scan cols=%+v",
			balanceFilterPos, balanceIdx, scan.GetFilterList(), scan.GetTableDef().GetCols())
	}
}

func TestIcebergUpdateMissingValueColumnUsesBadFieldDiagnostic(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	stmt, err := mysql.ParseOne(ctx.GetContext(), "UPDATE gold_orders SET id = missing_col", 1)
	require.NoError(t, err)
	defer stmt.Free()

	_, err = BuildPlan(ctx, stmt, false, nil)
	require.Error(t, err)
	moErr, ok := err.(*moerr.Error)
	require.True(t, ok, "unexpected error type %T: %v", err, err)
	require.Equal(t, moerr.ErrBadFieldError, moErr.ErrorCode())
	require.Equal(t, uint16(moerr.ER_BAD_FIELD_ERROR), moErr.MySQLCode())
	require.Equal(t, "42S22", moErr.SqlState())
	require.Equal(t, "invalid input: column 'missing_col' does not exist", moErr.Error())
}

func TestIcebergUpdateIgnoreUsesIgnoreAssignmentCast(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	ctx.tables["gold_orders"].Cols = append(ctx.tables["gold_orders"].Cols,
		&planpb.ColDef{
			Name:    "region",
			Typ:     planpb.Type{Id: int32(types.T_varchar), Width: 1, Table: "gold_orders"},
			Default: &planpb.Default{NullAbility: true},
		},
	)

	stmt, err := mysql.ParseOne(
		context.Background(),
		"update ignore gold_orders set region = 'XX'",
		1,
	)
	if err != nil {
		t.Fatalf("parse update ignore: %v", err)
	}
	p, err := BuildPlan(ctx, stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg update ignore plan: %v", err)
	}

	var dmlSink *planpb.Node
	for _, node := range p.GetQuery().GetNodes() {
		if node.GetExtraOptions() == icebergapi.DMLUpdatePlanExtraOptions {
			dmlSink = node
			break
		}
	}
	if dmlSink == nil {
		t.Fatal("expected Iceberg UPDATE IGNORE DML sink node")
	}
	updateProject := icebergDMLSinkChildProject(t, p.GetQuery(), dmlSink)
	regionIdx := tableDefColIndex(dmlSink.GetTableDef(), "region")
	if regionIdx < 0 {
		t.Fatalf("UPDATE IGNORE DML sink is missing region: %+v", dmlSink.GetTableDef())
	}
	expr := updateProject.GetProjectList()[regionIdx]
	if expr.GetF().GetFunc().GetObjName() != "cast_ignore" {
		t.Fatalf("Iceberg UPDATE IGNORE region cast = %q, want cast_ignore: %+v",
			expr.GetF().GetFunc().GetObjName(), expr)
	}
}

func TestIcebergUpdateRewritesDMLScanFilterColumnPositions(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	ctx.tables["gold_orders"].Cols = []*planpb.ColDef{
		{Name: "vendor_id", Typ: planpb.Type{Id: int32(types.T_int32), Width: 32, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "tpep_pickup_datetime", Typ: planpb.Type{Id: int32(types.T_timestamp), Width: 6, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "tpep_dropoff_datetime", Typ: planpb.Type{Id: int32(types.T_timestamp), Width: 6, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "passenger_count", Typ: planpb.Type{Id: int32(types.T_int32), Width: 32, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "trip_distance", Typ: planpb.Type{Id: int32(types.T_float64), Width: 64, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "rate_code_id", Typ: planpb.Type{Id: int32(types.T_int32), Width: 32, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "store_and_fwd_flag", Typ: planpb.Type{Id: int32(types.T_text), Width: types.MaxVarcharLen, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "pu_location_id", Typ: planpb.Type{Id: int32(types.T_int32), Width: 32, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "do_location_id", Typ: planpb.Type{Id: int32(types.T_int32), Width: 32, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "payment_type", Typ: planpb.Type{Id: int32(types.T_int32), Width: 32, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "fare_amount", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "extra", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "mta_tax", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "tip_amount", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "tolls_amount", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "improvement_surcharge", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "total_amount", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "congestion_surcharge", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "airport_fee", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 2, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
	}

	stmt, err := mysql.ParseOne(context.Background(), "update gold_orders set store_and_fwd_flag = 'R' where payment_type = 3", 1)
	if err != nil {
		t.Fatalf("parse update: %v", err)
	}
	p, err := BuildPlan(ctx, stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg update plan: %v", err)
	}
	query := p.GetQuery()
	var scan *planpb.Node
	for _, node := range query.GetNodes() {
		if node.GetExternScan() != nil && node.GetExternScan().GetType() == int32(planpb.ExternType_ICEBERG_TB) {
			scan = node
			break
		}
	}
	if scan == nil {
		t.Fatalf("expected Iceberg external scan")
	}
	paymentTypeIdx := tableDefColIndex(scan.GetTableDef(), "payment_type")
	if paymentTypeIdx < 0 {
		t.Fatalf("scan table def missing payment_type: %+v", scan.GetTableDef())
	}
	if got := filterColPosByName(scan.GetFilterList(), "payment_type"); got != paymentTypeIdx {
		t.Fatalf("payment_type filter colpos = %d, want %d; filters=%+v scan cols=%+v",
			got, paymentTypeIdx, scan.GetFilterList(), scan.GetTableDef().GetCols())
	}
}

func TestIcebergMergeRadixCastWritePolicy(t *testing.T) {
	// A fresh fixture per discriminating statement: the MERGE metadata
	// rewrite annotates the target's table definition during BuildPlan, so
	// each action type builds on its own compiler context.
	newCtx := func() CompilerContext {
		ctx := newIcebergTestCompilerContext(t, nil)
		ctx.tables["gold_orders"].Cols = append(ctx.tables["gold_orders"].Cols,
			&planpb.ColDef{
				Name:    "d",
				Typ:     planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2, Table: "gold_orders"},
				Default: &planpb.Default{NullAbility: true},
			})
		return ctx
	}
	// The MERGE rewrite routes the action expressions through the query's
	// projection chain including the write-policy assignment casts: the
	// matched UPDATE's SET and the not-matched INSERT's value each carry the
	// radix cast through the statement's write conversion, so a loose session
	// clips at the cast's own bound with exactly one 1264 while a strict
	// session keeps the typed rejection.
	runCase := func(sql, name string, perScale map[int32]types.Decimal64, inRange bool) {
		ctx := newCtx()
		proc := ctx.GetProcess()
		require.NotNil(t, proc, "the Iceberg fixture must bind with a real process")
		p, err := buildIcebergTestPlan(t, ctx, sql)
		require.NoError(t, err, "BuildPlan must accept the specialized Iceberg MERGE for the %s action", name)
		query := p.GetQuery()
		require.Equal(t, planpb.Query_MERGE, query.GetStmtType())
		var sink *planpb.Node
		for _, node := range query.GetNodes() {
			if node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
				sink = node
			}
		}
		require.NotNil(t, sink, "expected the Iceberg MERGE DML sink")
		require.NotEmpty(t, sink.GetChildren(), "the MERGE sink must have a rewritten child")
		var found *Expr
		if inRange {
			// An in-range radix cast inside a MERGE action folds to the
			// non-null constant the write conversion produces, so locate the
			// folded Decimal(10,2) literal carrying 4096.00.
			isFoldedInRange := func(e *Expr) bool {
				if e == nil {
					return false
				}
				lit := e.GetLit()
				return lit != nil &&
					e.Typ.Id == int32(types.T_decimal64) &&
					e.Typ.Width == 10 &&
					e.Typ.Scale == 2 &&
					lit.GetDecimal64Val().GetA() == int64(409600)
			}
			// The row-select rework guards each action payload as
			// if(winner = k, chain, NULL), so the folded literal sits inside
			// the guard's argument tree. Walk every expression tree to expose
			// the actual winning writer edge while still failing when the
			// cast's folded value is missing entirely.
			var findFolded func(e *Expr) *Expr
			findFolded = func(e *Expr) *Expr {
				if e == nil {
					return nil
				}
				if isFoldedInRange(e) {
					return e
				}
				if f := e.GetF(); f != nil {
					for _, arg := range f.Args {
						if got := findFolded(arg); got != nil {
							return got
						}
					}
				}
				return nil
			}
		outerFold:
			for _, node := range query.GetNodes() {
				for _, expr := range node.GetProjectList() {
					if got := findFolded(expr); got != nil {
						found = got
						break outerFold
					}
				}
				for _, expr := range node.GetFilterList() {
					if got := findFolded(expr); got != nil {
						found = got
						break outerFold
					}
				}
			}
		} else {
			var collect func(e *Expr) *Expr
			collect = func(e *Expr) *Expr {
				if e == nil {
					return nil
				}
				if f := e.GetF(); f != nil {
					for _, arg := range f.Args {
						if lit := arg.GetLit(); lit != nil && lit.GetSval() == "4096" {
							return e
						}
					}
					for _, arg := range f.Args {
						if got := collect(arg); got != nil {
							return got
						}
					}
				}
				return nil
			}
		outer:
			for _, node := range query.GetNodes() {
				for _, expr := range node.GetProjectList() {
					if got := collect(expr); got != nil {
						found = got
						break outer
					}
				}
				for _, expr := range node.GetFilterList() {
					if got := collect(expr); got != nil {
						found = got
						break outer
					}
				}
			}
		}
		require.NotNil(t, found, "the discriminating MERGE %s action must carry the radix cast", name)
		execute := func(mode string, check func(*vector.Vector, []uint16, error)) {
			executor, err := colexec.NewExpressionExecutor(proc, found)
			require.NoError(t, err, "must construct the MERGE %s action executor", name)
			defer executor.Free()
			sink := &loadAssignmentWarningSink{}
			proc.WarningSink = sink
			proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return mode, nil })
			input := batch.NewWithSize(1)
			input.Vecs[0] = vector.NewVec(types.T_decimal64.ToType(), proc.Mp())
			require.NoError(t, vector.AppendFixed[types.Decimal64](input.Vecs[0], types.Decimal64(0), false, proc.Mp()))
			input.SetRowCount(1)
			defer input.Clean(proc.Mp())
			result, evalErr := executor.Eval(proc, []*batch.Batch{input}, nil)
			check(result, sink.codes, evalErr)
		}
		checkRow := func(result *vector.Vector, message string) {
			require.NotNil(t, result, "%s: the evaluation must return a value", message)
			require.Equal(t, types.T_decimal64, result.GetType().Oid, "%s: one DECIMAL64 row", message)
			require.Equal(t, 1, result.Length(), "%s: exactly one action row", message)
			require.False(t, result.IsNull(0), "%s: the action row must be non-null", message)
			scale := result.GetType().Scale
			want, ok := perScale[scale]
			require.True(t, ok, "%s: unexpected action result scale %d", message, scale)
			require.Equal(t, want, vector.GetFixedAtWithTypeCheck[types.Decimal64](result, 0),
				"%s: the evaluated action row value at scale %d", message, scale)
		}
		execute("", func(result *vector.Vector, codes []uint16, err error) {
			require.NoError(t, err, "the loose %s action must evaluate", name)
			checkRow(result, "the loose "+name+" action value")
			if inRange {
				require.Empty(t, codes, "an in-range %s action reports no warning", name)
			} else {
				require.Equal(t, []uint16{moerr.ER_WARN_DATA_OUT_OF_RANGE}, codes,
					"the loose %s action reports exactly one 1264", name)
			}
		})
		execute("STRICT_TRANS_TABLES", func(result *vector.Vector, codes []uint16, err error) {
			if inRange {
				require.NoError(t, err, "the strict in-range %s action must evaluate", name)
				checkRow(result, "the strict in-range "+name+" action value")
				require.Empty(t, codes, "an in-range strict %s action reports no warning", name)
				return
			}
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput),
				"the strict %s action keeps the typed 20301 rejection at the cast's own bound, got %v", name, err)
			require.Nil(t, result, "a rejected strict %s action produces no value", name)
			require.Empty(t, codes, "a typed rejection emits no warning")
		})
		execute("", func(result *vector.Vector, codes []uint16, err error) {
			require.NoError(t, err, "the loose %s action must evaluate again", name)
			checkRow(result, "the loose "+name+" action value after the strict control")
		})
	}
	clipScale := map[int32]types.Decimal64{1: 9999, 2: 99990}
	inRangeScale := map[int32]types.Decimal64{1: 40960, 2: 409600}
	looseStmts := []struct {
		name, sql string
	}{
		{"matched update set", "merge into gold_orders as t using dim_orders as s on t.id = s.id " +
			"when matched then update set d = cast(0x1000 as decimal(4,1)) " +
			"when not matched then insert (id) values (s.id)"},
		{"not matched insert value", "merge into gold_orders as t using dim_orders as s on t.id = s.id " +
			"when matched then update set id = s.id " +
			"when not matched then insert (id, d) values (s.id, cast(0x1000 as decimal(4,1)))"},
	}
	for _, stmtCase := range looseStmts {
		runCase(stmtCase.sql, stmtCase.name, clipScale, false)
	}
	inRangeStmts := []struct {
		name, sql string
	}{
		{"matched update set in-range", "merge into gold_orders as t using dim_orders as s on t.id = s.id " +
			"when matched then update set d = cast(0x1000 as decimal(10,2)) " +
			"when not matched then insert (id) values (s.id)"},
		{"not matched insert value in-range", "merge into gold_orders as t using dim_orders as s on t.id = s.id " +
			"when matched then update set id = s.id " +
			"when not matched then insert (id, d) values (s.id, cast(0x1000 as decimal(10,2)))"},
	}
	for _, stmtCase := range inRangeStmts {
		runCase(stmtCase.sql, stmtCase.name, inRangeScale, true)
	}
}

func TestIcebergMergeMatchedUpdateBuildsDMLWriteIntent(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when matched then update set id = s.id", 1)
	if err != nil {
		t.Fatalf("parse merge: %v", err)
	}
	p, err := BuildPlan(newIcebergTestCompilerContext(t, nil), stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg merge plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil || query.StmtType != planpb.Query_MERGE {
		t.Fatalf("expected MERGE query, got %+v", query)
	}
	var dmlSink *planpb.Node
	var scan *planpb.Node
	for _, node := range query.Nodes {
		if node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
			dmlSink = node
		}
		if node.GetExternScan() != nil && node.GetExternScan().GetType() == int32(planpb.ExternType_ICEBERG_TB) {
			scan = node
		}
	}
	if dmlSink == nil {
		t.Fatalf("expected Iceberg MERGE DML sink node")
	}
	if dmlSink.NodeType != planpb.Node_INSERT || dmlSink.GetInsertCtx() == nil {
		t.Fatalf("expected INSERT-shaped Iceberg MERGE sink, got %+v", dmlSink)
	}
	if !tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLDataFilePathColumnName) ||
		!tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLRowOrdinalColumnName) ||
		!tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLMergeActionColumnName) {
		t.Fatalf("MERGE DML sink table def is missing metadata/action columns: %+v", dmlSink.GetTableDef())
	}
	if scan == nil {
		t.Fatalf("expected Iceberg external scan")
	}
	if scan.GetExtraOptions() != icebergapi.DMLTargetScanPlanExtraOptions {
		t.Fatalf("Iceberg MERGE target scan marker = %q", scan.GetExtraOptions())
	}
	if !tableDefHasCol(scan.GetTableDef(), icebergapi.DMLDataFilePathColumnName) ||
		!tableDefHasCol(scan.GetTableDef(), icebergapi.DMLRowOrdinalColumnName) {
		t.Fatalf("scan table def is missing DML metadata columns: %+v", scan.GetTableDef())
	}
	if tableDefHasCol(scan.GetTableDef(), icebergapi.DMLMergeActionColumnName) {
		t.Fatalf("merge action column should be sink-local, scan table def: %+v", scan.GetTableDef())
	}
}

func TestIcebergMergeMatchedDeleteBuildsDMLWriteIntent(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when matched then delete", 1)
	if err != nil {
		t.Fatalf("parse merge delete: %v", err)
	}
	p, err := BuildPlan(newIcebergTestCompilerContext(t, nil), stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg merge delete plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil || query.StmtType != planpb.Query_MERGE {
		t.Fatalf("expected MERGE query, got %+v", query)
	}
	found := false
	for _, node := range query.Nodes {
		if node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
			found = true
			if !tableDefHasCol(node.GetTableDef(), icebergapi.DMLMergeActionColumnName) {
				t.Fatalf("MERGE DELETE sink table def is missing action column: %+v", node.GetTableDef())
			}
		}
	}
	if !found {
		t.Fatalf("expected Iceberg MERGE DELETE DML sink")
	}
}

func TestIcebergMergeMatchedUpdateAndNotMatchedInsertBuildsDMLWriteIntent(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when matched then update set id = s.id when not matched then insert (id) values (s.id)", 1)
	if err != nil {
		t.Fatalf("parse merge: %v", err)
	}
	p, err := BuildPlan(newIcebergTestCompilerContext(t, nil), stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg merge with insert plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil || query.StmtType != planpb.Query_MERGE {
		t.Fatalf("expected MERGE query, got %+v", query)
	}
	var dmlSink *planpb.Node
	var sourceDrivenJoin *planpb.Node
	joinSummary := ""
	for _, node := range query.Nodes {
		if node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
			dmlSink = node
		}
		if node.GetNodeType() == planpb.Node_JOIN {
			joinSummary += node.GetJoinType().String() + " "
		}
		if node.GetNodeType() == planpb.Node_JOIN && (node.GetJoinType() == planpb.Node_LEFT || node.GetJoinType() == planpb.Node_RIGHT) {
			sourceDrivenJoin = node
		}
	}
	if dmlSink == nil {
		t.Fatalf("expected Iceberg MERGE DML sink node")
	}
	if sourceDrivenJoin == nil {
		t.Fatalf("expected source-driven outer join for matched/not-matched MERGE, joins=%s", joinSummary)
	}
	if !tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLDataFilePathColumnName) ||
		!tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLRowOrdinalColumnName) ||
		!tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLMergeActionColumnName) {
		t.Fatalf("MERGE DML sink table def is missing metadata/action columns: %+v", dmlSink.GetTableDef())
	}
	if len(dmlSink.GetProjectList()) != len(dmlSink.GetTableDef().GetCols()) {
		t.Fatalf("MERGE sink project/table shape mismatch: projects=%d cols=%d", len(dmlSink.GetProjectList()), len(dmlSink.GetTableDef().GetCols()))
	}
	project := icebergDMLSinkChildProject(t, query, dmlSink)
	if len(project.GetProjectList()) != len(dmlSink.GetProjectList()) {
		t.Fatalf("MERGE sink child project shape mismatch: child projects=%d sink projects=%d", len(project.GetProjectList()), len(dmlSink.GetProjectList()))
	}
	preProject := icebergDMLSinkChildProject(t, query, project)
	metadataStart := len(project.GetProjectList()) - 3
	// The winner rework forwards the selected clause ordinal as ONE trailing
	// pre-project slot, so the data-file/row-ordinal metadata keep their
	// positions immediately below that tail.
	winnerPos := len(preProject.GetProjectList()) - 1
	preMetadataStart := len(preProject.GetProjectList()) - 3
	if got := colRefPositions(project.GetProjectList()[metadataStart]); len(got) != 1 || got[0] != int32(preMetadataStart) {
		t.Fatalf("MERGE data-file metadata should reference pre-project tail column %d, got %v", preMetadataStart, got)
	}
	if got := colRefPositions(project.GetProjectList()[metadataStart+1]); len(got) != 1 || got[0] != int32(preMetadataStart+1) {
		t.Fatalf("MERGE row-ordinal metadata should reference pre-project tail column %d, got %v", preMetadataStart+1, got)
	}
	// Discriminator: the pre-project's real tail must carry the winner's
	// EXACT identity, not merely be some int64 column reference. The
	// winner step is the pre-project input producer's single-child
	// PROJECT: it passes the join row through positionally (every such
	// slot is a plain column reference) and appends the computed
	// clause-arbitration ordinal as its ONE trailing output; the guarded
	// producer forwards that appended ordinal as its own single trailing
	// output; and the pre-project tail must read that producer slot
	// positionally. A row-ordinal or any other int64 column breaks one
	// link of this chain, and slid metadata breaks the file/ordinal
	// reference checks above, so a dropped or misaligned winner
	// forwarding slot cannot pass here.
	if len(preProject.GetChildren()) != 1 {
		t.Fatalf("MERGE pre-project must read one input producer, got %+v", preProject.GetChildren())
	}
	producer := query.Nodes[preProject.GetChildren()[0]]
	if len(producer.GetChildren()) != 1 || len(producer.GetProjectList()) == 0 {
		t.Fatalf("MERGE producer must read one winner step, got children %+v project width %d", producer.GetChildren(), len(producer.GetProjectList()))
	}
	winnerStep := query.Nodes[producer.GetChildren()[0]]
	if len(winnerStep.GetProjectList()) == 0 {
		t.Fatalf("MERGE winner step must publish the clause ordinal, got empty project list")
	}
	winnerStepOrdinalPos := int32(len(winnerStep.GetProjectList()) - 1)
	winnerOrdinal := winnerStep.GetProjectList()[winnerStepOrdinalPos]
	if f := winnerOrdinal.GetF(); f == nil || winnerOrdinal.Typ.Id != int32(types.T_int64) {
		t.Fatalf("MERGE winner step tail column %d must compute the int64 clause ordinal, got %+v", winnerStepOrdinalPos, winnerOrdinal)
	}
	producerOrdinalPos := int32(len(producer.GetProjectList()) - 1)
	producerOrdinal := producer.GetProjectList()[producerOrdinalPos]
	if col := producerOrdinal.GetCol(); col == nil || producerOrdinal.Typ.Id != int32(types.T_int64) ||
		col.GetRelPos() != 0 || col.GetColPos() != winnerStepOrdinalPos {
		t.Fatalf("MERGE producer tail column %d must forward the winner step ordinal at column %d, got %+v", producerOrdinalPos, winnerStepOrdinalPos, producerOrdinal)
	}
	winnerSlot := preProject.GetProjectList()[winnerPos]
	if col := winnerSlot.GetCol(); col == nil || winnerSlot.Typ.Id != int32(types.T_int64) ||
		col.GetRelPos() != 0 || col.GetColPos() != producerOrdinalPos {
		t.Fatalf("MERGE pre-project tail column %d must forward the producer's appended winner-ordinal output at column %d, got %+v", winnerPos, producerOrdinalPos, winnerSlot)
	}
}

func TestIcebergMergeDefaultValuesAreExpanded(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	ctx.tables["gold_orders"].Cols[0].Default = &planpb.Default{
		Expr: &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders"},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{
				Value: &planpb.Literal_I64Val{I64Val: 99},
			}},
		},
	}
	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when matched then update set id = default", 1)
	if err != nil {
		t.Fatalf("parse merge default: %v", err)
	}
	p, err := BuildPlan(ctx, stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg merge default plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil {
		t.Fatalf("expected MERGE query")
	}
	foundDefaultValue := false
	reachable := reachablePlanNodes(query)
	for nodeIdx, node := range query.GetNodes() {
		if !reachable[int32(nodeIdx)] {
			continue
		}
		for _, expr := range node.GetProjectList() {
			if icebergDMLExprContainsDefaultValue(expr) {
				t.Fatalf("MERGE DEFAULT must be expanded before DML projection rewrite: steps=%v node=%d type=%s children=%v expr=%+v", query.GetSteps(), nodeIdx, node.GetNodeType(), node.GetChildren(), expr)
			}
			if icebergDMLExprContainsI64Literal(expr, 99) {
				foundDefaultValue = true
			}
		}
	}
	if !foundDefaultValue {
		t.Fatalf("expected expanded column default literal in MERGE projection")
	}
}

func TestIcebergMergeEmbeddedFourColumnProjectionShape(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	ctx.tables["gold_orders"].Cols = []*planpb.ColDef{
		{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "hidden_key", Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "bucket", Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "amount", Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders"}, Default: &planpb.Default{NullAbility: true}},
	}
	ctx.tables["dim_orders"].Cols = []*planpb.ColDef{
		{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "dim_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "hidden_key", Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "dim_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "bucket", Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "dim_orders"}, Default: &planpb.Default{NullAbility: true}},
		{Name: "amount", Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "dim_orders"}, Default: &planpb.Default{NullAbility: true}},
	}
	ctx.tables["gold_orders"].Createsql = sqliceberg.BuildCreateSQLEnvelope(model.TableMapping{
		Namespace:  "sales",
		TableName:  "orders",
		DefaultRef: model.DefaultRefMain,
		ReadMode:   model.ReadModeMergeOnRead,
		WriteMode:  model.WriteModeMergeOnRead,
	}, "ksa_gold")

	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when matched then update set hidden_key = s.hidden_key, bucket = s.bucket, amount = s.amount when not matched then insert (id, hidden_key, bucket, amount) values (s.id, s.hidden_key, s.bucket, s.amount)", 1)
	if err != nil {
		t.Fatalf("parse merge: %v", err)
	}
	p, err := BuildPlan(ctx, stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg merge plan: %v", err)
	}
	query := p.GetQuery()
	var dmlSink *planpb.Node
	for _, node := range query.GetNodes() {
		if node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
			dmlSink = node
			break
		}
	}
	if dmlSink == nil {
		t.Fatalf("expected Iceberg MERGE DML sink")
	}
	assertLocalProjectRefsWithinChildShape(t, query, dmlSink.GetChildren()[0])
}

func TestIcebergMergeWithIcebergSourceAnnotatesOnlyTargetScan(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	ctx.tables["dim_orders"].TableType = catalog.SystemExternalRel
	ctx.tables["dim_orders"].Createsql = sqliceberg.BuildCreateSQLEnvelope(model.TableMapping{
		Namespace:  "sales",
		TableName:  "dim_orders",
		DefaultRef: model.DefaultRefMain,
		ReadMode:   model.ReadModeAppendOnly,
		WriteMode:  model.WriteModeReadOnly,
	}, "ksa_gold")

	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when matched then update set id = s.id when not matched then insert (id) values (s.id)", 1)
	if err != nil {
		t.Fatalf("parse merge: %v", err)
	}
	p, err := BuildPlan(ctx, stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg merge with Iceberg source plan: %v", err)
	}
	query := p.GetQuery()
	var targetAnnotated, sourceAnnotated bool
	for _, node := range query.GetNodes() {
		if node.GetExternScan() == nil || node.GetExternScan().GetType() != int32(planpb.ExternType_ICEBERG_TB) {
			continue
		}
		if node.GetObjRef().GetObjName() == "gold_orders" {
			targetAnnotated = tableDefHasCol(node.GetTableDef(), icebergapi.DMLDataFilePathColumnName) &&
				tableDefHasCol(node.GetTableDef(), icebergapi.DMLRowOrdinalColumnName)
		}
		if node.GetObjRef().GetObjName() == "dim_orders" {
			sourceAnnotated = tableDefHasCol(node.GetTableDef(), icebergapi.DMLDataFilePathColumnName) ||
				tableDefHasCol(node.GetTableDef(), icebergapi.DMLRowOrdinalColumnName)
		}
	}
	if !targetAnnotated {
		t.Fatalf("expected MERGE target Iceberg scan to carry DML metadata columns")
	}
	if sourceAnnotated {
		t.Fatalf("source Iceberg scan must not carry target DML metadata columns")
	}
}

func TestIcebergMergeInsertColumnListMarksMissingColumnsAsDefault(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	target := icebergDeleteTarget{
		tableName: "accounts",
		tableDef: &planpb.TableDef{
			Cols: []*planpb.ColDef{
				{Name: "account_id", Typ: planpb.Type{NotNullable: true}},
				{Name: "balance", Typ: planpb.Type{NotNullable: true}},
				{Name: "region"},
				{Name: "quota", Typ: planpb.Type{NotNullable: true}},
			},
		},
	}
	values, err := icebergMergeInsertExprMap(ctx, target, target.tableDef.Cols, &tree.MergeClause{
		Action:        tree.MergeActionInsert,
		InsertColumns: tree.IdentifierList{"account_id", "balance"},
		InsertValues: tree.Exprs{
			tree.NewNumVal("1", "1", false, tree.P_int64),
			tree.NewNumVal("220", "220", false, tree.P_int64),
		},
	})
	if err != nil {
		t.Fatalf("merge insert map: %v", err)
	}
	if len(values) != 4 {
		t.Fatalf("expected all target columns after default fill, got %+v", values)
	}
	for _, col := range []string{"region", "quota"} {
		if _, ok := values[col].(*tree.DefaultVal); !ok {
			t.Fatalf("expected missing column %s to use DEFAULT sentinel, got %T %s", col, values[col], tree.String(values[col], dialect.MYSQL))
		}
	}
}

func TestIcebergMergeInsertColumnListExpandsOmittedColumnDefaults(t *testing.T) {
	ctx := newIcebergTestCompilerContext(t, nil)
	ctx.tables["gold_orders"].Cols = []*planpb.ColDef{
		{
			Name: "id",
			Typ:  planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders", NotNullable: true},
			Default: &planpb.Default{
				NullAbility: false,
			},
		},
		{
			Name: "region",
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 32, Table: "gold_orders"},
			Default: &planpb.Default{
				Expr:         makeStringConstExpr(planpb.Type{Id: int32(types.T_varchar), Width: 32, Table: "gold_orders"}, "me-central"),
				OriginString: "me-central",
				NullAbility:  true,
			},
		},
		{
			Name: "quota",
			Typ:  planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders", NotNullable: true},
			Default: &planpb.Default{
				Expr: &planpb.Expr{
					Typ: planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders", NotNullable: true},
					Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{
						Value: &planpb.Literal_I64Val{I64Val: 7},
					}},
				},
				OriginString: "7",
				NullAbility:  false,
			},
		},
		{
			Name:    "comment",
			Typ:     planpb.Type{Id: int32(types.T_varchar), Width: 64, Table: "gold_orders"},
			Default: &planpb.Default{NullAbility: true},
		},
	}

	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when not matched then insert (id) values (s.id)", 1)
	if err != nil {
		t.Fatalf("parse merge insert defaults: %v", err)
	}
	p, err := BuildPlan(ctx, stmt, false, nil)
	if err != nil {
		t.Fatalf("build Iceberg merge insert defaults plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil {
		t.Fatalf("expected MERGE query")
	}
	foundNullableDefault := false
	foundNotNullDefault := false
	foundNullableNull := false
	reachable := reachablePlanNodes(query)
	for nodeIdx, node := range query.GetNodes() {
		if !reachable[int32(nodeIdx)] {
			continue
		}
		for _, expr := range node.GetProjectList() {
			if icebergDMLExprContainsDefaultValue(expr) {
				t.Fatalf("MERGE omitted INSERT column DEFAULT must be expanded before DML projection rewrite: node=%d expr=%+v", nodeIdx, expr)
			}
			if icebergDMLExprContainsStringLiteral(expr, "me-central") {
				foundNullableDefault = true
			}
			if icebergDMLExprContainsI64Literal(expr, 7) {
				foundNotNullDefault = true
			}
			if icebergDMLExprContainsNullLiteral(expr) {
				foundNullableNull = true
			}
		}
	}
	if !foundNullableDefault || !foundNotNullDefault || !foundNullableNull {
		t.Fatalf("expected nullable default, NOT NULL default, and nullable NULL expansion, got nullableDefault=%v notNullDefault=%v nullableNull=%v", foundNullableDefault, foundNotNullDefault, foundNullableNull)
	}
}

func TestIcebergMergeMatchedAndNotMatchedConditionsBuildNoopGuard(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when matched and s.id > 10 then update set id = s.id when not matched and s.id > 20 then insert (id) values (s.id)", 1)
	if err != nil {
		t.Fatalf("parse merge: %v", err)
	}
	p, err := BuildPlan(newIcebergTestCompilerContext(t, nil), stmt, false, nil)
	if err != nil {
		t.Fatalf("build conditional Iceberg merge plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil || query.StmtType != planpb.Query_MERGE {
		t.Fatalf("expected MERGE query, got %+v", query)
	}
	var dmlSink *planpb.Node
	for _, node := range query.Nodes {
		if node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
			dmlSink = node
			break
		}
	}
	if dmlSink == nil {
		t.Fatalf("expected Iceberg MERGE DML sink node")
	}
	if !tableDefHasCol(dmlSink.GetTableDef(), icebergapi.DMLMergeActionColumnName) {
		t.Fatalf("MERGE DML sink table def is missing action column: %+v", dmlSink.GetTableDef())
	}
	if len(dmlSink.GetProjectList()) != len(dmlSink.GetTableDef().GetCols()) {
		t.Fatalf("MERGE sink project/table shape mismatch: projects=%d cols=%d", len(dmlSink.GetProjectList()), len(dmlSink.GetTableDef().GetCols()))
	}
	project := icebergDMLSinkChildProject(t, query, dmlSink)
	if len(project.GetProjectList()) != len(dmlSink.GetProjectList()) {
		t.Fatalf("MERGE sink child project shape mismatch: child projects=%d sink projects=%d", len(project.GetProjectList()), len(dmlSink.GetProjectList()))
	}
	actionExpr := dmlSink.GetProjectList()[len(dmlSink.GetProjectList())-1]
	if !icebergDMLExprContainsStringLiteral(actionExpr, icebergapi.DMLMergeActionNoop) {
		t.Fatalf("conditional MERGE action expression should include noop guard: %+v", actionExpr)
	}
}

func TestIcebergMergeNotMatchedOnlyBuildsInsertWithNoopGuard(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when not matched then insert (id) values (s.id)", 1)
	if err != nil {
		t.Fatalf("parse merge: %v", err)
	}
	p, err := BuildPlan(newIcebergTestCompilerContext(t, nil), stmt, false, nil)
	if err != nil {
		t.Fatalf("build not-matched Iceberg merge plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil || query.StmtType != planpb.Query_MERGE {
		t.Fatalf("expected MERGE query, got %+v", query)
	}
	var dmlSink *planpb.Node
	for _, node := range query.Nodes {
		if node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
			dmlSink = node
			break
		}
	}
	if dmlSink == nil {
		t.Fatalf("expected Iceberg MERGE DML sink node")
	}
	actionExpr := dmlSink.GetProjectList()[len(dmlSink.GetProjectList())-1]
	if !icebergDMLExprContainsStringLiteral(actionExpr, icebergapi.DMLMergeActionNoop) {
		t.Fatalf("not-matched MERGE action expression should include noop guard: %+v", actionExpr)
	}
}

func TestIcebergMergeMultipleActionClausesBuildFirstMatchChain(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "merge into gold_orders as t using dim_orders as s on t.id = s.id when matched and s.id < 0 then delete when matched and s.id > 10 then update set id = s.id when not matched and s.id > 20 then insert (id) values (s.id) when not matched and s.id < -10 then insert (id) values (s.id)", 1)
	if err != nil {
		t.Fatalf("parse merge: %v", err)
	}
	p, err := BuildPlan(newIcebergTestCompilerContext(t, nil), stmt, false, nil)
	if err != nil {
		t.Fatalf("build multi-clause Iceberg merge plan: %v", err)
	}
	query := p.GetQuery()
	if query == nil || query.StmtType != planpb.Query_MERGE {
		t.Fatalf("expected MERGE query, got %+v", query)
	}
	var dmlSink *planpb.Node
	for _, node := range query.Nodes {
		if node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
			dmlSink = node
			break
		}
	}
	if dmlSink == nil {
		t.Fatalf("expected Iceberg MERGE DML sink node")
	}
	if len(dmlSink.GetProjectList()) != len(dmlSink.GetTableDef().GetCols()) {
		t.Fatalf("MERGE sink project/table shape mismatch: projects=%d cols=%d", len(dmlSink.GetProjectList()), len(dmlSink.GetTableDef().GetCols()))
	}
	actionExpr := dmlSink.GetProjectList()[len(dmlSink.GetProjectList())-1]
	for _, want := range []string{
		icebergapi.DMLMergeActionDelete,
		icebergapi.DMLMergeActionUpdate,
		icebergapi.DMLMergeActionInsert,
		icebergapi.DMLMergeActionNoop,
	} {
		if !icebergDMLExprContainsStringLiteral(actionExpr, want) {
			t.Fatalf("multi-clause MERGE action expression should include %q: %+v", want, actionExpr)
		}
	}
}

func TestIcebergReplaceStillFailsBeforeNativeFallback(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "replace into gold_orders values (1)", 1)
	if err != nil {
		t.Fatalf("parse replace: %v", err)
	}
	_, err = BuildPlan(newIcebergTestCompilerContext(t, nil), stmt, false, nil)
	if err == nil || !strings.Contains(err.Error(), "Iceberg row-level DML is not implemented") {
		t.Fatalf("expected Iceberg row-level DML error, got %v", err)
	}
	if strings.Contains(err.Error(), "cannot insert/update/delete from external table") {
		t.Fatalf("Iceberg DML should not fall back to generic external table error: %v", err)
	}
}

func tableDefHasCol(tableDef *planpb.TableDef, name string) bool {
	if tableDef == nil {
		return false
	}
	for _, col := range tableDef.Cols {
		if col != nil && strings.EqualFold(col.Name, name) {
			return true
		}
	}
	return false
}

func tableDefColIndex(tableDef *planpb.TableDef, name string) int32 {
	if tableDef == nil {
		return -1
	}
	for idx, col := range tableDef.GetCols() {
		if col != nil && strings.EqualFold(col.Name, name) {
			return int32(idx)
		}
	}
	return -1
}

func projectColPosByName(projectList []*planpb.Expr, name string) int32 {
	for _, expr := range projectList {
		if expr.GetCol() == nil || !strings.EqualFold(expr.GetCol().Name, name) {
			continue
		}
		return expr.GetCol().ColPos
	}
	return -1
}

func filterColPosByName(filters []*planpb.Expr, name string) int32 {
	for _, filter := range filters {
		for _, pos := range colRefPositionsByName(filter, name) {
			return pos
		}
	}
	return -1
}

func icebergDMLSinkChildProject(t *testing.T, query *planpb.Query, sink *planpb.Node) *planpb.Node {
	t.Helper()
	if query == nil || sink == nil || len(sink.GetChildren()) != 1 {
		t.Fatalf("expected MERGE DML sink to have one child, sink=%+v", sink)
	}
	childID := sink.GetChildren()[0]
	if childID < 0 || int(childID) >= len(query.GetNodes()) {
		t.Fatalf("MERGE DML sink child id is invalid: %d", childID)
	}
	project := query.GetNodes()[childID]
	if project.GetNodeType() != planpb.Node_PROJECT {
		t.Fatalf("MERGE DML sink child must materialize rewritten projection, got %s", project.GetNodeType())
	}
	return project
}

func assertLocalProjectRefsWithinChildShape(t *testing.T, query *planpb.Query, nodeID int32) {
	t.Helper()
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.GetNodes()) {
		t.Fatalf("invalid node id %d", nodeID)
	}
	node := query.GetNodes()[nodeID]
	for _, childID := range node.GetChildren() {
		assertLocalProjectRefsWithinChildShape(t, query, childID)
	}
	if node.GetNodeType() != planpb.Node_PROJECT || len(node.GetChildren()) != 1 {
		return
	}
	childCols := planNodeOutputColumnCount(query, node.GetChildren()[0])
	for idx, expr := range node.GetProjectList() {
		for _, pos := range colRefPositions(expr) {
			if int(pos) >= childCols {
				t.Fatalf("project node %d expr %d references child column %d, but child %d outputs %d columns: expr=%+v",
					nodeID, idx, pos, node.GetChildren()[0], childCols, expr)
			}
		}
	}
}

func planNodeOutputColumnCount(query *planpb.Query, nodeID int32) int {
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.GetNodes()) {
		return 0
	}
	node := query.GetNodes()[nodeID]
	if len(node.GetProjectList()) > 0 {
		return len(node.GetProjectList())
	}
	if node.GetTableDef() != nil {
		return len(node.GetTableDef().GetCols())
	}
	return 0
}

func reachablePlanNodes(query *planpb.Query) map[int32]bool {
	reachable := make(map[int32]bool)
	if query == nil {
		return reachable
	}
	var visit func(int32)
	visit = func(nodeID int32) {
		if nodeID < 0 || int(nodeID) >= len(query.GetNodes()) || reachable[nodeID] {
			return
		}
		reachable[nodeID] = true
		for _, childID := range query.GetNodes()[nodeID].GetChildren() {
			visit(childID)
		}
	}
	for _, stepID := range query.GetSteps() {
		visit(stepID)
	}
	return reachable
}

func colRefPositions(expr *planpb.Expr) []int32 {
	if expr == nil {
		return nil
	}
	if col := expr.GetCol(); col != nil {
		return []int32{col.GetColPos()}
	}
	var out []int32
	if f := expr.GetF(); f != nil {
		for _, arg := range f.GetArgs() {
			out = append(out, colRefPositions(arg)...)
		}
	}
	return out
}

func colRefPositionsByName(expr *planpb.Expr, name string) []int32 {
	if expr == nil {
		return nil
	}
	if col := expr.GetCol(); col != nil {
		if strings.EqualFold(col.GetName(), name) ||
			strings.EqualFold(icebergDMLUnqualifiedColumnName(col.GetName()), name) {
			return []int32{col.GetColPos()}
		}
		return nil
	}
	var out []int32
	if f := expr.GetF(); f != nil {
		for _, arg := range f.GetArgs() {
			out = append(out, colRefPositionsByName(arg, name)...)
		}
	}
	return out
}

func icebergDMLExprContainsStringLiteral(expr *planpb.Expr, value string) bool {
	if expr == nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil && lit.GetSval() == value {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if icebergDMLExprContainsStringLiteral(arg, value) {
				return true
			}
		}
	}
	return false
}

func icebergDMLExprContainsI64Literal(expr *planpb.Expr, value int64) bool {
	if expr == nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil && lit.GetI64Val() == value {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if icebergDMLExprContainsI64Literal(arg, value) {
				return true
			}
		}
	}
	return false
}

func icebergDMLExprContainsNullLiteral(expr *planpb.Expr) bool {
	if expr == nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil && lit.Isnull {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if icebergDMLExprContainsNullLiteral(arg) {
				return true
			}
		}
	}
	return false
}

func icebergDMLExprContainsDefaultValue(expr *planpb.Expr) bool {
	if expr == nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil {
		_, ok := lit.GetValue().(*planpb.Literal_Defaultval)
		return ok
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if icebergDMLExprContainsDefaultValue(arg) {
				return true
			}
		}
	}
	return false
}

func icebergDMLExprContainsColumn(expr *planpb.Expr, name string) bool {
	if expr == nil {
		return false
	}
	if col := expr.GetCol(); col != nil && strings.EqualFold(col.GetName(), name) {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if icebergDMLExprContainsColumn(arg, name) {
				return true
			}
		}
	}
	return false
}

func TestIcebergUpdateTargetSchemaScope(t *testing.T) {
	for _, tc := range []struct {
		sql    string
		reject bool
	}{
		{"update gold_orders set wrong.gold_orders.id=7", true},
		{"update gold_orders set id=7", false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			ctx := newIcebergTestCompilerContext(t, nil)
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildPlan(ctx, stmt, false, nil)
			if tc.reject {
				require.ErrorContains(t, err, "unknown UPDATE target")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
