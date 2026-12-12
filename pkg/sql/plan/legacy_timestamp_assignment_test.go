// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestLegacyTimestampRuntimeNullAssignment(t *testing.T) {
	for _, policy := range []struct {
		name     string
		legacy   bool
		nullable bool
	}{
		{name: "legacy NOT NULL", legacy: true},
		{name: "legacy nullable", legacy: true, nullable: true},
		{name: "explicit defaults enabled"},
	} {
		t.Run(policy.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.ResolveVariableFunc = func(name string, _, _ bool) (interface{}, error) {
				if name == "explicit_defaults_for_timestamp" {
					return !policy.legacy, nil
				}
				return "", nil
			}
			proc := mock.ctxt.GetProcess()
			proc.GetSessionInfo().TimeZone = time.UTC
			proc.Base.UnixTime = time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC).UnixNano()
			frozen := types.UnixNanoToTimestamp(proc.Base.UnixTime)
			literal, err := types.ParseTimestamp(time.UTC, "2000-01-01 00:00:00", 6)
			require.NoError(t, err)
			col := &planpb.ColDef{Typ: planpb.Type{Id: int32(types.T_timestamp), Scale: 6},
				Default: &planpb.Default{NullAbility: policy.nullable, Expr: makePlan2TimestampConstExprWithType(int64(literal))}}
			builder := NewQueryBuilder(planpb.Query_UPDATE, &mock.ctxt, false, false)
			source := &planpb.Expr{Typ: col.Typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}}
			expr, err := builder.wrapLegacyTimestampAssignment(col, source)
			require.NoError(t, err)
			executor, err := colexec.NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer executor.Free()
			// Reuse one executor across NULL -> value -> NULL, as cached
			// prepared executions do; no wall-clock sleep or RNG oracle.
			for _, null := range []bool{true, false, true} {
				b := batch.NewWithSize(1)
				b.Vecs[0] = vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
				require.NoError(t, vector.AppendFixed(b.Vecs[0], literal, null, proc.Mp()))
				b.SetRowCount(1)
				executor.ResetForNextQuery()
				out, err := executor.Eval(proc, []*batch.Batch{b}, nil)
				require.NoError(t, err)
				adjust := policy.legacy && !policy.nullable
				require.Equal(t, null && !adjust, out.IsNull(0))
				if !out.IsNull(0) {
					want := literal
					if null {
						want = frozen
					}
					require.Equal(t, want, vector.GetFixedAtWithTypeCheck[types.Timestamp](out, 0), "NULL uses statement time, never the literal DEFAULT")
				}
				b.Clean(proc.Mp())
			}
			nullAssignment, err := buildLegacyTimestampNullAssignment(&mock.ctxt, col)
			require.NoError(t, err)
			require.Equal(t, policy.legacy && !policy.nullable, nullAssignment != nil)
		})
	}
}

func TestLegacyTimestampVolatileWrapperSharesMemoOwner(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	mock.ctxt.ResolveVariableFunc = func(string, bool, bool) (interface{}, error) { return int8(0), nil }
	builder := NewQueryBuilder(planpb.Query_UPDATE, &mock.ctxt, false, false)
	col := &planpb.ColDef{Typ: planpb.Type{Id: int32(types.T_timestamp)}, Default: &planpb.Default{}}
	rand := expressionDefaultRand(t)
	expr, err := builder.wrapLegacyTimestampAssignment(col, rand)
	require.NoError(t, err)
	var ids []int32
	require.NoError(t, planpb.VisitExprTree(expr, func(e *planpb.Expr) error {
		if f := e.GetF(); f != nil && f.Func.GetObjName() == "rand" {
			ids = append(ids, e.AuxId)
		}
		return nil
	}))
	require.Len(t, ids, 2)
	require.Negative(t, ids[0], "both execution positions must share an expression-local memo")
	require.Equal(t, ids[0], ids[1])
	require.Zero(t, rand.AuxId, "do not mutate the caller's expression")
}

func TestLegacyFirstTimestampDefinitionPolicy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		definition string
		legacy     bool
		implicit   bool
		onUpdate   bool
		nullable   bool
	}{
		{"implicit first", "first_ts TIMESTAMP(6)", true, true, true, false},
		{"explicit nullable consumes first", "first_ts TIMESTAMP(6) NULL", true, false, false, true},
		{"explicit default consumes first", "first_ts TIMESTAMP(6) DEFAULT '2000-01-01 00:00:00'", true, false, false, false},
		{"explicit on update consumes first", "first_ts TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)", true, false, true, false},
		{"explicit defaults enabled", "first_ts TIMESTAMP(6)", false, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.ResolveVariableFunc = func(name string, _, _ bool) (interface{}, error) {
				if name == "explicit_defaults_for_timestamp" {
					return !tc.legacy, nil
				}
				return "", nil
			}
			stmts, err := mysql.Parse(mock.ctxt.GetContext(), "CREATE TABLE timestamp_policy (id INT, "+tc.definition+", later_ts TIMESTAMP(6))", 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			p, err := BuildPlan(&mock.ctxt, stmts[0], false, nil)
			require.NoError(t, err)
			cols := p.GetDdl().GetCreateTable().GetTableDef().Cols
			require.Equal(t, tc.nullable, cols[1].Default.NullAbility)
			require.Equal(t, !tc.legacy, cols[2].Default.NullAbility, "implicit NOT NULL applies to later legacy columns too")
			if tc.legacy {
				proc := mock.ctxt.GetProcess()
				proc.GetSessionInfo().TimeZone = time.UTC
				executor, err := colexec.NewExpressionExecutor(proc, cols[2].Default.Expr)
				require.NoError(t, err)
				defer executor.Free()
				out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
				require.NoError(t, err)
				require.False(t, out.IsNull(0))
				require.Equal(t, types.ZeroTimestamp, vector.GetFixedAtWithTypeCheck[types.Timestamp](out, 0))
			}
			require.Equal(t, tc.implicit, exprContainsFunc(cols[1].Default.Expr, "current_timestamp"))
			require.Equal(t, tc.onUpdate, cols[1].OnUpdate != nil)
			require.Nil(t, cols[2].OnUpdate, "the exception belongs to the first definition, not the first eligible synthesis")
			if tc.implicit {
				proc := mock.ctxt.GetProcess()
				proc.Base.UnixTime = time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC).UnixNano()
				executor, err := colexec.NewExpressionExecutor(proc, cols[1].Default.Expr)
				require.NoError(t, err)
				defer executor.Free()
				out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
				require.NoError(t, err)
				require.Equal(t, types.UnixNanoToTimestamp(proc.Base.UnixTime), vector.GetFixedAtWithTypeCheck[types.Timestamp](out, 0))
			}
		})
	}
}

func TestLegacyImplicitTimestampCreateTableSQLReplay(t *testing.T) {
	for scale := 0; scale <= 6; scale++ {
		t.Run(fmt.Sprint(scale), func(t *testing.T) {
			proc := newPlanTestProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			mock := NewMockOptimizer(false, proc)
			mock.ctxt.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				if name == "explicit_defaults_for_timestamp" {
					return false, nil
				}
				return "", nil
			}
			stmt, err := mysql.ParseOne(t.Context(), fmt.Sprintf(
				"create table default_timestamp (id int primary key, v timestamp(%d), payload int)", scale), 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(&mock.ctxt, stmt, false, nil)
			require.NoError(t, err)
			source := built.GetDdl().GetCreateTable().TableDef
			// Round-trip the catalog representation before rendering it in a
			// session where the legacy synthesis policy is disabled.
			data, err := proto.Marshal(source)
			require.NoError(t, err)
			var stored planpb.TableDef
			require.NoError(t, proto.Unmarshal(data, &stored))
			mock.ctxt.ResolveVariableFunc = nil

			showSQL, showStmt, _, _, err := ConstructCreateTableSQLWithDependencies(&mock.ctxt, &stored, nil)
			require.NoError(t, err)
			defer showStmt.Free()
			// CDC uses the context-free renderer and qualifies the target.
			cdcSQL, _, err := ConstructCreateTableSQL(nil, &stored, nil, true, nil)
			require.NoError(t, err)

			at := time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC)
			proc.Base.UnixTime = at.UnixNano()
			want := types.UnixNanoToTimestamp(at.Round(time.Second / time.Duration(math.Pow10(scale))).UnixNano())
			for _, ddl := range []string{showSQL, cdcSQL} {
				replay, err := mysql.ParseOne(t.Context(), ddl, 1)
				require.NoError(t, err)
				defer replay.Free()
				built, err := BuildPlan(&mock.ctxt, replay, false, nil)
				require.NoError(t, err, ddl)
				col := built.GetDdl().GetCreateTable().TableDef.Cols[1]
				require.Equal(t, int32(scale), col.Typ.Scale)
				require.False(t, col.Default.NullAbility)
				require.NotNil(t, col.OnUpdate)
				for _, expr := range []*planpb.Expr{col.Default.Expr, col.OnUpdate.Expr} {
					executor, err := colexec.NewExpressionExecutor(proc, expr)
					require.NoError(t, err)
					defer executor.Free()
					out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
					require.NoError(t, err)
					require.Equal(t, want, vector.GetFixedAtWithTypeCheck[types.Timestamp](out, 0))
				}
			}
			require.True(t, proto.Equal(source, &stored), "rendering must preserve catalog origins and bindings")
		})
	}
}

func TestLegacyExplicitTemporalDefaultCreateTableSQLReplay(t *testing.T) {
	for _, tc := range []struct {
		colType string
		origin  string
		wrap    bool
	}{
		{"timestamp(3)", "CURRENT_TIMESTAMP(6)", true},
		{"timestamp(6)", "LOCALTIME(3)", true},
		{"timestamp(3)", "CURRENT_TIMESTAMP", true},
		{"timestamp", "LOCALTIMESTAMP(3)", true},
		{"datetime(3)", "NOW(6)", true},
		{"datetime(6)", "LOCALTIMESTAMP(3)", true},
		{"datetime(3)", "LOCALTIME()", true},
		{"datetime(3)", "NOW(3)", false},
		{"timestamp(3)", "(CURRENT_TIMESTAMP(6))", false},
		{"timestamp(3)", "(CAST(CURRENT_TIMESTAMP(6) AS DATETIME(3)))", false},
	} {
		t.Run(tc.colType+"/"+tc.origin, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			mock := NewMockOptimizer(false, proc)
			build := func(ddl string) (*planpb.TableDef, error) {
				stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
				require.NoError(t, err)
				defer stmt.Free()
				p, err := BuildPlan(&mock.ctxt, stmt, false, nil)
				if err != nil {
					return nil, err
				}
				return p.GetDdl().GetCreateTable().TableDef, nil
			}
			ddl := fmt.Sprintf("CREATE TABLE legacy_default (id INT PRIMARY KEY, v %s DEFAULT %s)", tc.colType, tc.origin)
			ctx := mock.ctxt.GetContext()
			mock.ctxt.SetContext(WithTableDumpSchemaReplay(ctx, nil))
			source, err := build(ddl)
			require.NoError(t, err)
			mock.ctxt.SetContext(ctx)

			stored := source.Cols[1].Default
			wantOrigin := stored.OriginString
			if tc.wrap {
				_, err := build(ddl)
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault), "got %v", err)
				wantOrigin = "(" + wantOrigin + ")"
			}
			showSQL, stmt, _, _, err := ConstructCreateTableSQLWithDependencies(&mock.ctxt, source, nil)
			require.NoError(t, err)
			defer stmt.Free()
			cdcSQL, _, err := ConstructCreateTableSQL(nil, source, nil, true, nil)
			require.NoError(t, err)

			for _, sql := range []string{showSQL, cdcSQL} {
				replayed, err := build(sql)
				require.NoError(t, err, sql)
				got := replayed.Cols[1]
				require.Equal(t, source.Cols[1].Typ, got.Typ)
				require.Equal(t, wantOrigin, got.Default.OriginString)
				require.True(t, proto.Equal(stored.Expr, got.Default.Expr), "changed bound default for %s", sql)
			}
		})
	}
}

func TestReleasedTimestampNoArgDefaultReplay(t *testing.T) {
	// mo_catalog.mo_columns att_default and attr_update from official v4.2.9
	// (6c05e42) for TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP() ON UPDATE CURRENT_TIMESTAMP().
	const catalogOnUpdate = "0a580a0808351001200628063a4c0a142080808080d043420b636173745f73747269637412260a060835100128063a1c0a1a" +
		"2080808080900b421163757272656e745f74696d657374616d70120c0a0808351001200628065a00121363757272656e745f74696d657374616d702829"
	updateData, err := hex.DecodeString(catalogOnUpdate)
	require.NoError(t, err)
	defaultData, err := hex.DecodeString(catalogOnUpdate + "1801")
	require.NoError(t, err)
	var stored planpb.Default
	require.NoError(t, proto.Unmarshal(defaultData, &stored))
	var storedUpdate planpb.OnUpdate
	require.NoError(t, proto.Unmarshal(updateData, &storedUpdate))

	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	at := time.Date(2024, 1, 10, 12, 0, 0, 123456000, time.UTC)
	proc.Base.UnixTime = at.UnixNano()
	mock := NewMockOptimizer(false, proc)
	build := func(sql string) (*planpb.TableDef, error) {
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(&mock.ctxt, stmt, false, nil)
		if err != nil {
			return nil, err
		}
		return p.GetDdl().GetCreateTable().TableDef, nil
	}
	assertTimestamp := func(expr *planpb.Expr, want time.Time) {
		t.Helper()
		executor, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()
		out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
		require.False(t, out.IsNull(0))
		require.Equal(t, types.UnixNanoToTimestamp(want.UnixNano()), vector.GetFixedAtWithTypeCheck[types.Timestamp](out, 0))
	}

	assertDefault := func(col *planpb.ColDef, want time.Time) {
		t.Helper()
		expr, err := getDefaultExprForAssignment(t.Context(), col, "", proc, false)
		require.NoError(t, err)
		assertTimestamp(expr, want)
	}
	builder := NewQueryBuilder(planpb.Query_UPDATE, &mock.ctxt, false, false)
	assertOnUpdate := func(col *planpb.ColDef) {
		t.Helper()
		expr, err := builder.bindUpdateAutomaticValue(col, false)
		require.NoError(t, err)
		assertTimestamp(expr, at)
	}

	source, err := build("CREATE TABLE official_default (id INT PRIMARY KEY, v TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6))")
	require.NoError(t, err)
	source.Cols[1].Default = &stored
	source.Cols[1].OnUpdate = &storedUpdate
	assertDefault(source.Cols[1], at)
	assertOnUpdate(source.Cols[1])

	show, stmt, _, _, err := ConstructCreateTableSQLWithDependencies(&mock.ctxt, source, nil)
	require.NoError(t, err)
	defer stmt.Free()
	cdc, _, err := ConstructCreateTableSQL(nil, source, nil, true, nil)
	require.NoError(t, err)
	for _, sql := range []string{show, cdc} {
		require.Contains(t, sql, "DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)")
		replayed, err := build(sql)
		require.NoError(t, err)
		assertDefault(replayed.Cols[1], at)
		assertOnUpdate(replayed.Cols[1])
	}

	_, err = build("CREATE TABLE rejected (v TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP())")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault), "got %v", err)
	for _, definition := range []string{
		"v TIMESTAMP DEFAULT CURRENT_TIMESTAMP()",
		"v TIMESTAMP(6) DEFAULT (CURRENT_TIMESTAMP())",
	} {
		current, err := build("CREATE TABLE current_default (" + definition + ")")
		require.NoError(t, err)
		assertDefault(current.Cols[0], at.Truncate(time.Second))
	}
	unchanged, err := proto.Marshal(&stored)
	require.NoError(t, err)
	require.Equal(t, defaultData, unchanged, "the persisted default must stay unchanged")
	unchanged, err = proto.Marshal(&storedUpdate)
	require.NoError(t, err)
	require.Equal(t, updateData, unchanged, "the persisted ON UPDATE must stay unchanged")
}

func TestLegacyTimestampZeroAdmissionAndReplay(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	legacy, mode := true, "STRICT_TRANS_TABLES,NO_ZERO_DATE"
	resolve := func(name string, _, _ bool) (interface{}, error) {
		if name == "explicit_defaults_for_timestamp" {
			return !legacy, nil
		}
		if name == "sql_mode" {
			return mode, nil
		}
		return "", nil
	}
	mock.ctxt.ResolveVariableFunc = resolve
	mock.ctxt.GetProcess().SetResolveVariableFunc(resolve)
	build := func(definition string) (*planpb.Plan, error) {
		stmts, err := mysql.Parse(mock.ctxt.GetContext(), "CREATE TABLE timestamp_policy ("+definition+")", 1)
		require.NoError(t, err)
		defer stmts[0].Free()
		return BuildPlan(&mock.ctxt, stmts[0], false, nil)
	}
	for _, definition := range []string{
		"ts TIMESTAMP DEFAULT '0000-00-00 00:00:00'",
		"ts TIMESTAMP ON UPDATE CURRENT_TIMESTAMP",
		"first_ts TIMESTAMP, later_ts TIMESTAMP",
		"ts TIMESTAMP NOT NULL DEFAULT NULL",
	} {
		_, err := build(definition)
		require.Error(t, err, definition)
	}
	for _, definition := range []string{"ts TIMESTAMP", "ts TIMESTAMP NULL"} {
		_, err := build(definition)
		require.NoError(t, err, definition)
	}
	mode = "NO_ZERO_DATE" // strictness and zero-date membership are both required
	_, err := build("ts TIMESTAMP ON UPDATE CURRENT_TIMESTAMP")
	require.NoError(t, err)

	// An unchanged persisted absence of a default is a contract too. Replaying
	// a modern NOT NULL declaration under legacy mode must not synthesize one.
	legacy, mode = false, ""
	originalPlan, err := build("ts TIMESTAMP(6) NOT NULL")
	require.NoError(t, err)
	original := originalPlan.GetDdl().GetCreateTable().GetTableDef()
	require.Nil(t, original.Cols[0].Default.Expr)
	legacy = true
	mock.ctxt.SetContext(WithPersistedDDLReplay(mock.ctxt.GetContext(), original, original))
	replayedPlan, err := build("ts TIMESTAMP(6) NOT NULL")
	require.NoError(t, err)
	replayed := replayedPlan.GetDdl().GetCreateTable().GetTableDef().Cols[0]
	require.Nil(t, replayed.Default.Expr)
	require.Nil(t, replayed.OnUpdate)
	require.False(t, replayed.Default.NullAbility)
}

// The expression bytes were read from mo_columns on the official Linux
// v4.2.9 binary (6c05e42). The nullable column must not depend on the
// historical implicit NOT NULL TIMESTAMP policy.
func TestReleasedTimestampDefaultBindings(t *testing.T) {
	for _, tc := range []struct{ name, sql, encoded string }{
		{"ts_nullable", "current_timestamp()",
			"0a580a0808351001200628063a4c0a142080808080d043420b636173745f73747269637412260a060835100128063a1c0a1a2080808080900b421163757272656e745f74696d657374616d70120c0a0808351001200628065a00121363757272656e745f74696d657374616d7028291801"},
		{"ts_nested", "(cast(current_timestamp() as datetime(6)))",
			"0a83010a0808351001200628063a770a142080808080d043420b636173745f73747269637412510a0808341001200628063a450a0d2080808080d00242046361737412260a060835100128063a1c0a1a2080808080900b421163757272656e745f74696d657374616d70120c0a0808341001200628065a00120c0a0808351001200628065a00122a28636173742863757272656e745f74696d657374616d702829206173206461746574696d6528362929291801"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			at := time.Date(2024, 1, 10, 12, 0, 0, 123456000, time.UTC)
			proc.Base.UnixTime = at.UnixNano()
			mock := NewMockOptimizer(false, proc)
			mock.ctxt.SetContext(WithTableDumpSchemaReplay(mock.ctxt.GetContext(), nil))
			stmt, err := mysql.ParseOne(t.Context(), "create table t (id int primary key, v timestamp(6) null default "+tc.sql+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(&mock.ctxt, stmt, false, nil)
			require.NoError(t, err)
			current := built.GetDdl().GetCreateTable().GetTableDef()
			catalog := proto.Clone(current).(*planpb.TableDef)
			wire, err := hex.DecodeString(tc.encoded)
			require.NoError(t, err)
			catalog.Cols[1].Default = &planpb.Default{}
			require.NoError(t, proto.Unmarshal(wire, catalog.Cols[1].Default))
			require.True(t, catalog.Cols[1].Default.NullAbility)
			for name, def := range map[string]*planpb.TableDef{"current": current, "catalog": catalog} {
				expr, err := getDefaultExprForAssignment(t.Context(), def.Cols[1], "", proc, false)
				require.NoError(t, err)
				exec, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				out, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
				require.NoError(t, err)
				want := at
				if name == "current" {
					want = want.Truncate(time.Second)
				}
				require.Equal(t, types.UnixNanoToTimestamp(want.UnixNano()), vector.GetFixedAtWithTypeCheck[types.Timestamp](out, 0))
				exec.Free()
			}
			sensitive, err := AnalyzeTableDumpBindings(&mock.ctxt, catalog, catalog)
			require.NoError(t, err)
			require.True(t, sensitive, "new archives must keep the legacy binding")
			showSQL, _, err := ConstructCreateTableSQL(nil, catalog, nil, true, nil)
			require.NoError(t, err)
			if tc.name == "ts_nested" {
				require.Contains(t, strings.ToLower(showSQL), "cast(current_timestamp(6) as datetime(6))")
			}
			replayed, err := mysql.ParseOne(t.Context(), showSQL, 1)
			require.NoError(t, err)
			defer replayed.Free()
			replayPlan, err := BuildPlan(&mock.ctxt, replayed, false, nil)
			require.NoError(t, err)
			replayColumn := replayPlan.GetDdl().GetCreateTable().GetTableDef().Cols[1]
			replayedExpr, err := getDefaultExprForAssignment(t.Context(), replayColumn, "", proc, false)
			require.NoError(t, err)
			replayExec, err := colexec.NewExpressionExecutor(proc, replayedExpr)
			require.NoError(t, err)
			defer replayExec.Free()
			replayValue, err := replayExec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, types.UnixNanoToTimestamp(at.UnixNano()), vector.GetFixedAtWithTypeCheck[types.Timestamp](replayValue, 0))
			recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(&mock.ctxt, current)
			require.NoError(t, err)
			require.NotNil(t, recovered)
			expr, err := getDefaultExprForAssignment(t.Context(), recovered.Cols[1], "", proc, false)
			require.NoError(t, err)
			exec, err := colexec.NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer exec.Free()
			out, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, types.UnixNanoToTimestamp(at.UnixNano()), vector.GetFixedAtWithTypeCheck[types.Timestamp](out, 0))
		})
	}
}

func TestLegacyNestedClockDefaultReplayOnBigInt(t *testing.T) {
	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.Base.UnixTime = time.Date(2024, 1, 10, 12, 0, 0, 123456000, time.UTC).UnixNano()
	mock := NewMockOptimizer(false, proc)
	ctx := mock.ctxt.GetContext()
	build := func(t *testing.T, sql string) *planpb.TableDef {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(&mock.ctxt, stmt, false, nil)
		require.NoError(t, err, sql)
		return p.GetDdl().GetCreateTable().GetTableDef()
	}
	assertDefault := func(t *testing.T, def *planpb.TableDef, want int64) {
		t.Helper()
		expr, err := getDefaultExprForAssignment(t.Context(), def.Cols[1], "", proc, false)
		require.NoError(t, err)
		exec, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer exec.Free()
		out, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
		require.False(t, out.IsNull(0))
		require.Equal(t, want, vector.GetFixedAtWithTypeCheck[int64](out, 0))
	}

	for _, clock := range []string{"current_timestamp", "now", "localtime", "localtimestamp"} {
		for _, tc := range []struct {
			name   string
			fsp    string
			legacy bool
			bare   bool
			want   int64
		}{
			{"legacy", "", true, false, 123456},
			{"legacy bare", "", true, true, 123456},
			{"current", "", false, false, 0},
			{"explicit", "3", false, false, 123000},
		} {
			t.Run(clock+"/"+tc.name, func(t *testing.T) {
				// Use the released binding mode to produce a stored six-digit
				// clock node and round-trip its protobuf catalog representation.
				if tc.legacy {
					mock.ctxt.SetContext(context.WithValue(ctx, tableDumpLegacyClockKey{}, true))
				}
				origin := fmt.Sprintf("MICROSECOND(%s(%s))", clock, tc.fsp)
				if !tc.bare {
					origin = "(" + origin + ")"
				}
				def := build(t, "CREATE TABLE clock_default (id INT PRIMARY KEY, v BIGINT DEFAULT "+origin+")")
				mock.ctxt.SetContext(ctx)
				before, err := proto.Marshal(def.Cols[1].Default)
				require.NoError(t, err)
				def.Cols[1].Default = &planpb.Default{}
				require.NoError(t, proto.Unmarshal(before, def.Cols[1].Default))
				assertDefault(t, def, tc.want)

				show, stmt, _, _, err := ConstructCreateTableSQLWithDependencies(&mock.ctxt, def, nil)
				require.NoError(t, err)
				defer stmt.Free()
				cdc, _, err := ConstructCreateTableSQL(nil, def, nil, true, nil)
				require.NoError(t, err)
				for _, ddl := range []string{show, cdc} {
					assertDefault(t, build(t, ddl), tc.want)
				}
				after, err := proto.Marshal(def.Cols[1].Default)
				require.NoError(t, err)
				require.Equal(t, before, after)
			})
		}
	}
}

func TestLegacyExpandedClockDefaultReplay(t *testing.T) {
	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	at := time.Date(2024, 1, 10, 12, 0, 0, 123456000, time.UTC)
	mock := NewMockOptimizer(false, proc)
	ctx := mock.ctxt.GetContext()
	build := func(sql string) *planpb.TableDef {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(&mock.ctxt, stmt, false, nil)
		require.NoError(t, err, sql)
		return p.GetDdl().GetCreateTable().TableDef
	}
	for _, definition := range []struct {
		name              string
		expr              string
		result            int64
		nullAtWholeSecond bool
	}{
		{"nullif", "NULLIF(MICROSECOND(CURRENT_TIMESTAMP()), 0)", 123456, true},
		{"ifnull", "IFNULL(NULLIF(MICROSECOND(NOW()), 0), MICROSECOND(LOCALTIME(3)))", 123456, false},
		{"simple_case", "CASE MICROSECOND(LOCALTIMESTAMP()) WHEN 0 THEN NULL WHEN 123456 THEN 7 ELSE 8 END", 7, true},
		{"not_between", "CASE WHEN MICROSECOND(CURRENT_TIMESTAMP()) NOT BETWEEN 0 AND 120000 THEN 9 ELSE 0 END", 9, false},
	} {
		t.Run(definition.name, func(t *testing.T) {
			mock.ctxt.SetContext(context.WithValue(ctx, tableDumpLegacyClockKey{}, true))
			source := build("CREATE TABLE clock_replay (id INT PRIMARY KEY, v BIGINT DEFAULT (" +
				definition.expr + "))")
			mock.ctxt.SetContext(ctx)
			show, stmt, _, _, err := ConstructCreateTableSQLWithDependencies(&mock.ctxt, source, nil)
			require.NoError(t, err)
			defer stmt.Free()
			cdc, _, err := ConstructCreateTableSQL(nil, source, nil, true, nil)
			require.NoError(t, err)
			eval := func(expr *planpb.Expr, check func(*vector.Vector)) {
				t.Helper()
				exec, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer exec.Free()
				out, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
				require.NoError(t, err)
				check(out)
			}
			for _, table := range []*planpb.TableDef{source, build(show), build(cdc)} {
				for _, clock := range []time.Time{at, at.Truncate(time.Second)} {
					proc.Base.UnixTime = clock.UnixNano()
					expr, err := getDefaultExprForAssignment(t.Context(), table.Cols[1], "", proc, false)
					require.NoError(t, err)
					eval(expr, func(out *vector.Vector) {
						if clock.Equal(at) {
							require.False(t, out.IsNull(0))
							require.Equal(t, definition.result, vector.GetFixedAtWithTypeCheck[int64](out, 0))
						} else {
							require.Equal(t, definition.nullAtWholeSecond, out.IsNull(0))
							if !definition.nullAtWholeSecond {
								require.Zero(t, vector.GetFixedAtWithTypeCheck[int64](out, 0))
							}
						}
					})
				}
			}
		})
	}
}

func TestStringClockAssignmentReplay(t *testing.T) {
	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.Base.UnixTime = time.Date(2024, 1, 10, 12, 0, 0, 123456000, time.UTC).UnixNano()
	mock := NewMockOptimizer(false, proc)
	ctx := proc.Ctx
	build := func(sql string) *planpb.TableDef {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(&mock.ctxt, stmt, false, nil)
		require.NoError(t, err, sql)
		return p.GetDdl().GetCreateTable().TableDef
	}
	for _, tc := range []struct {
		name, clock, fraction string
		legacy                bool
	}{
		{"legacy", "CURRENT_TIMESTAMP()", ".123456", true},
		{"current", "CURRENT_TIMESTAMP()", "", false},
		{"explicit", "LOCALTIME(3)", ".123", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.legacy {
				proc.Ctx = context.WithValue(ctx, tableDumpLegacyClockKey{}, true)
				mock.ctxt.SetContext(proc.Ctx)
			}
			source := build("CREATE TABLE clock_update (id INT PRIMARY KEY, payload INT, " +
				"v VARCHAR(32) ON UPDATE " + tc.clock + ", c CHAR(32) ON UPDATE " + tc.clock +
				", d VARCHAR(32) DEFAULT (CAST(" + tc.clock + " AS VARCHAR(32))))")
			proc.Ctx = ctx
			mock.ctxt.SetContext(ctx)
			for _, col := range source.Cols[2:4] {
				require.Equal(t, tc.legacy, legacyNoArgCurrentTimestamp(temporalDefaultSource(col.OnUpdate.Expr)) != nil)
			}
			show, stmt, _, _, err := ConstructCreateTableSQLWithDependencies(&mock.ctxt, source, nil)
			require.NoError(t, err)
			defer stmt.Free()
			cdc, _, err := ConstructCreateTableSQL(nil, source, nil, true, nil)
			require.NoError(t, err)
			builder := NewQueryBuilder(planpb.Query_UPDATE, &mock.ctxt, false, false)
			for i, table := range []*planpb.TableDef{source, build(show), build(cdc)} {
				assertString := func(expr *planpb.Expr, col *planpb.ColDef) {
					t.Helper()
					exec, err := colexec.NewExpressionExecutor(proc, expr)
					require.NoError(t, err)
					defer exec.Free()
					out, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
					require.NoError(t, err)
					require.False(t, out.IsNull(0))
					require.Equal(t, "2024-01-10 12:00:00"+tc.fraction, out.GetStringAt(0), "table %d, column %s", i, col.Name)
				}
				for _, col := range table.Cols[2:4] {
					// UPDATE and ON DUPLICATE KEY UPDATE both use this assignment binder.
					expr, err := builder.bindUpdateAutomaticValue(col, false)
					require.NoError(t, err)
					assertString(expr, col)
				}
				col := table.Cols[4]
				expr, err := getDefaultExprForAssignment(t.Context(), col, "", proc, false)
				require.NoError(t, err)
				assertString(expr, col)
			}
		})
	}
}
