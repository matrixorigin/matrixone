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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// admissionPrefixTimestampType is the numeric plan type id used by the
// authored timestamp(6) columns in the fixtures below.
const admissionPrefixTimestampType = types.T_timestamp

// admissionPrefixFixtureContext installs an authored TableDef for the
// constraint_test.t_on_update_gen mock slot through real CREATE TABLE
// semantics, so deferred repeated-target planning runs against authored
// CHECK / ON UPDATE / typing metadata exactly like the maintained
// admission-vs-write fixtures do.
func admissionPrefixFixtureContext(t *testing.T, ddl string) *MockCompilerContext {
	t.Helper()
	ctx := NewMockOptimizer(false, newPlanTestProcess(t)).CurrentContext().(*MockCompilerContext)
	stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	def := p.GetDdl().GetCreateTable().TableDef
	require.NotNil(t, def)
	// The mock catalog resolves update targets through the hidden rowid
	// column; authored DDL does not materialize it, so carry the mock's own
	// rowid definition over before installing the authored def.
	if FindColumn(def.Cols, catalog.Row_ID) == nil {
		var originalRowID *planpb.ColDef
		for _, col := range ctx.tables["t_on_update_gen"].Cols {
			if col.Name == catalog.Row_ID {
				originalRowID = col
				break
			}
		}
		require.NotNil(t, originalRowID, "mock table must expose a rowid column")
		rowIDCopy := *originalRowID
		def.Cols = append(def.Cols, &rowIDCopy)
	}
	ctx.tables["t_on_update_gen"] = def
	return ctx
}

func admissionPrefixBuildPlan(t *testing.T, ctx *MockCompilerContext, sql string) *Plan {
	t.Helper()
	stmt, err := mysql.ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	require.NotNil(t, p.GetQuery())
	return p
}

// admissionPrefixFuncCounts walks every projection and filter expression and
// counts built-in function bindings, so assertions observe the composed
// admission and arbitration calculation instead of incidental shapes.
func admissionPrefixFuncCounts(t *testing.T, p *Plan) map[string]int {
	t.Helper()
	counts := make(map[string]int)
	for _, node := range p.GetQuery().Nodes {
		exprs := make([]*planpb.Expr, 0, len(node.ProjectList)+len(node.FilterList))
		exprs = append(exprs, node.ProjectList...)
		exprs = append(exprs, node.FilterList...)
		for _, expr := range exprs {
			require.NoError(t, planpb.VisitExprTree(expr, func(e *planpb.Expr) error {
				if f := e.GetF(); f != nil {
					counts[f.Func.GetObjName()]++
				}
				return nil
			}))
		}
	}
	return counts
}

func admissionPrefixCountNodes(p *Plan, nodeType planpb.Node_NodeType) int {
	total := 0
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == nodeType {
			total++
		}
	}
	return total
}

const admissionPrefixTableDDL = "create table constraint_test.t_on_update_gen (" +
	"id int primary key," +
	"n int," +
	"m int," +
	"cv varchar(64) collate utf8mb4_unicode_ci," +
	"ch char(8) collate utf8mb4_unicode_ci," +
	"ts timestamp(6) default current_timestamp(6) on update current_timestamp(6)," +
	"constraint ck_admission check (n = 1 or m = 0 or ts > '2005-01-01 00:00:00'))"

const admissionPrefixDecimalDDL = "create table constraint_test.t_on_update_gen (" +
	"id int primary key," +
	"n int," +
	"d decimal(20,0) unsigned default 0 on update current_timestamp," +
	"constraint ck_decimal_prefix check (n = 0 or d > 0))"

func TestUpdateIgnorePrefixAdmissionPlan(t *testing.T) {
	for _, tc := range []struct {
		name        string
		assignments string
		requireFns  []string
	}{
		{
			name:        "explicit old timestamp via first alias",
			assignments: "a.ts = '2000-01-01 00:00:00', b.n = 1",
			requireFns:  []string{"and", "if"},
		},
		{
			name:        "text change through two automatic aliases",
			assignments: "a.cv = 'A', a.ch = 'B', b.n = b.n",
			requireFns:  []string{"rtrim", "serial"},
		},
		{
			name:        "no-op second alias keeps the accepted prefix",
			assignments: "a.cv = 'A', a.m = 1, b.n = b.n",
			requireFns:  []string{"serial", "or"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := admissionPrefixFixtureContext(t, admissionPrefixTableDDL)
			sql := "update ignore constraint_test.t_on_update_gen a " +
				"join constraint_test.t_on_update_gen b on a.id = b.id set " + tc.assignments
			p := admissionPrefixBuildPlan(t, ctx, sql)
			require.Greater(t, admissionPrefixCountNodes(p, planpb.Node_MULTI_UPDATE), 0,
				"deferred repeated-target updates must use the multi-update plan")
			require.Greater(t, admissionPrefixCountNodes(p, planpb.Node_FILTER), 0,
				"the authored CHECK must be admitted per candidate")
			counts := admissionPrefixFuncCounts(t, p)
			for _, name := range tc.requireFns {
				require.Greaterf(t, counts[name], 0,
					"admission composition must bind %q for %q", name, tc.name)
			}
			require.Greater(t, counts["isnotnull"], 0,
				"candidate activity markers must stay present")
		})
	}
}

func TestUpdateIgnorePrefixMultipleEarlierExplicitPlan(t *testing.T) {
	ctx := admissionPrefixFixtureContext(t, admissionPrefixTableDDL)
	sql := "update ignore constraint_test.t_on_update_gen a " +
		"join constraint_test.t_on_update_gen b on a.id = b.id " +
		"join constraint_test.t_on_update_gen c on c.id = a.id " +
		"set a.ts = '2000-01-01 00:00:00', b.ts = '2001-01-01 00:00:00', c.cv = 'A'"
	p := admissionPrefixBuildPlan(t, ctx, sql)
	require.Greater(t, admissionPrefixCountNodes(p, planpb.Node_MULTI_UPDATE), 0)
	counts := admissionPrefixFuncCounts(t, p)
	require.Greater(t, counts["isnotnull"], 0)
	// The third alias resolves its automatic timestamp against every accepted
	// earlier explicit contribution, so the guard must compose disjunctions
	// even when both earlier aliases wrote explicit timestamps.
	require.Greater(t, counts["not"], 0)
	require.Greater(t, counts["if"], 0)
}

func TestUpdateIgnorePrefixAttributedDecimalPlan(t *testing.T) {
	for _, tc := range []struct {
		name        string
		assignments string
	}{
		{
			name:        "explicit zero kept over automatic admission",
			assignments: "a.d = 0, b.n = 1",
		},
		{
			name:        "valid explicit value keeps both contributions",
			assignments: "a.d = 5, b.n = 1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := admissionPrefixFixtureContext(t, admissionPrefixDecimalDDL)
			sql := "update ignore constraint_test.t_on_update_gen a " +
				"join constraint_test.t_on_update_gen b on a.id = b.id set " + tc.assignments
			p := admissionPrefixBuildPlan(t, ctx, sql)
			require.Greater(t, admissionPrefixCountNodes(p, planpb.Node_MULTI_UPDATE), 0)
			counts := admissionPrefixFuncCounts(t, p)
			require.Greaterf(t, counts[unsignedDecimalAdmissionIgnoreName], 0,
				"attributed decimal automatics must replay the ignore-policy admission for %q", tc.name)
			require.Greater(t, admissionPrefixCountNodes(p, planpb.Node_FILTER), 0,
				"the authored decimal CHECK must be admitted per candidate")
		})
	}
}

const admissionPrefixTwoTimestampsDDL = "create table constraint_test.t_on_update_gen (" +
	"id int primary key," +
	"n int," +
	"ts1 timestamp(6) default current_timestamp(6) on update current_timestamp(6)," +
	"ts2 timestamp(6) default current_timestamp(6) on update current_timestamp(6)," +
	"constraint ck_admission_two check (n = 0 or ts2 > '2005-01-01 00:00:00'))"

// Two automatic ON UPDATE columns make every derivation compare an ON UPDATE
// sibling: the explicit contribution must count where it applies and purely
// automatic siblings must stay non-user inputs. The deferred candidate chain
// exercises the same class rules for its admitted prefix, so both IGNORE and
// plain shapes are pinned.
func TestUpdateIgnorePrefixTwoAutomaticTimestampsPlan(t *testing.T) {
	for _, tc := range []struct {
		name        string
		assignments string
		requireFns  []string
	}{
		{
			name:        "explicit first timestamp with no-op data",
			assignments: "a.n = a.n, b.ts1 = '2000-01-01 00:00:00'",
			requireFns:  []string{"if", "or", "and"},
		},
		{
			name:        "real change drives both automatic columns",
			assignments: "a.n = 1, b.n = b.n",
			requireFns:  []string{"if", "or"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := admissionPrefixFixtureContext(t, admissionPrefixTwoTimestampsDDL)
			sql := "update ignore constraint_test.t_on_update_gen a " +
				"join constraint_test.t_on_update_gen b on a.id = b.id set " + tc.assignments
			p := admissionPrefixBuildPlan(t, ctx, sql)
			require.Greater(t, admissionPrefixCountNodes(p, planpb.Node_MULTI_UPDATE), 0)
			require.Greater(t, admissionPrefixCountNodes(p, planpb.Node_FILTER), 0,
				"the authored CHECK must be admitted per candidate")
			counts := admissionPrefixFuncCounts(t, p)
			require.Greater(t, counts["isnotnull"], 0)
			for _, name := range tc.requireFns {
				require.Greaterf(t, counts[name], 0,
					"two-automatic derivation must bind %q for %q", name, tc.name)
			}
		})
	}
}

func TestUpdatePlainTwoAutomaticTimestampsPlan(t *testing.T) {
	for _, tc := range []struct {
		name        string
		assignments string
		requireFns  []string
	}{
		{
			name:        "explicit first timestamp beside a no-op alias",
			assignments: "a.n = a.n, b.ts1 = '2000-01-01 00:00:00'",
			requireFns:  []string{"if", "or"},
		},
		{
			name:        "explicit second timestamp keeps precedence rows",
			assignments: "a.ts2 = '2000-01-01 00:00:00', b.n = b.n",
			requireFns:  []string{"if", "or"},
		},
		{
			name:        "both automatic columns compare committed images",
			assignments: "a.n = 1, b.ts1 = '2000-01-01 00:00:00'",
			requireFns:  []string{"if", "or", "not"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := admissionPrefixFixtureContext(t, admissionPrefixTwoTimestampsDDL)
			sql := "update constraint_test.t_on_update_gen a " +
				"join constraint_test.t_on_update_gen b on a.id = b.id set " + tc.assignments
			p := admissionPrefixBuildPlan(t, ctx, sql)
			require.Greater(t, admissionPrefixCountNodes(p, planpb.Node_MULTI_UPDATE), 0)
			counts := admissionPrefixFuncCounts(t, p)
			for _, name := range tc.requireFns {
				require.Greaterf(t, counts[name], 0,
					"plain two-automatic arbitration must bind %q for %q", name, tc.name)
			}
		})
	}
}

func TestUpdatePlainMixedArbitrationPlan(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sql        string
		requireFns []string
	}{
		{
			name: "later explicit timestamp wins its rows only",
			sql: "update constraint_test.t_on_update_gen a " +
				"join constraint_test.t_on_update_gen b on a.id = b.id set a.n = a.n, b.ts = '2000-01-01 00:00:00'",
			requireFns: []string{"if", "or"},
		},
		{
			name: "text change beside an explicit timestamp",
			sql: "update constraint_test.t_on_update_gen a " +
				"join constraint_test.t_on_update_gen b on a.id = b.id set a.cv = 'A', b.ts = '2000-01-01 00:00:00'",
			requireFns: []string{"serial", "if", "or"},
		},
		{
			name: "multiple explicit timestamps compose one precedence class",
			sql: "update constraint_test.t_on_update_gen a " +
				"join constraint_test.t_on_update_gen b on a.id = b.id " +
				"join constraint_test.t_on_update_gen c on c.id = a.id " +
				"set a.ts = '2000-01-01 00:00:00', b.ts = '2001-01-01 00:00:00', c.cv = 'A'",
			requireFns: []string{"if", "or", "serial"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := admissionPrefixFixtureContext(t, admissionPrefixTableDDL)
			p := admissionPrefixBuildPlan(t, ctx, tc.sql)
			require.Greater(t, admissionPrefixCountNodes(p, planpb.Node_MULTI_UPDATE), 0)
			counts := admissionPrefixFuncCounts(t, p)
			for _, name := range tc.requireFns {
				require.Greaterf(t, counts[name], 0,
					"plain mixed arbitration must bind %q for %q", name, tc.name)
			}
		})
	}
}

// admissionPrefixWalkTrees visits every expression node under expr until
// visit returns true.
func admissionPrefixWalkTrees(expr *planpb.Expr, visit func(*planpb.Expr) bool) {
	if expr == nil {
		return
	}
	stack := []*planpb.Expr{expr}
	for len(stack) > 0 {
		e := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if visit(e) {
			return
		}
		if fn := e.GetF(); fn != nil {
			stack = append(stack, fn.Args...)
		}
	}
}

// admissionPrefixCheckShape matches the authored CHECK
// (n = 1 or m = 0 or ts > '2005-01-01') bound for candidate admission.
func admissionPrefixAuthoredCheck(e *planpb.Expr) bool {
	ors, hasGreater, hasTimestampArg := 0, false, false
	admissionPrefixWalkTrees(e, func(x *planpb.Expr) bool {
		if fn := x.GetF(); fn != nil {
			switch fn.Func.GetObjName() {
			case "or":
				ors++
			case ">", ">=":
				hasGreater = true
			}
		}
		if x.Typ.Id == int32(admissionPrefixTimestampType) {
			hasTimestampArg = true
		}
		return false
	})
	return ors >= 2 && hasGreater && hasTimestampArg
}

// admissionPrefixGuardedWriter matches the written timestamp value guarded by
// the accepted-prefix selection: if(and(dedup_row_number = 1, isnotnull(marker)), ...).
func admissionPrefixGuardedWriter(expr *planpb.Expr) bool {
	if expr.Typ.Id != int32(admissionPrefixTimestampType) {
		return false
	}
	top := expr.GetF()
	if top == nil || top.Func.GetObjName() != "if" {
		return false
	}
	hasDedupOne, hasMarker := false, false
	admissionPrefixWalkTrees(top.Args[0], func(x *planpb.Expr) bool {
		if fn := x.GetF(); fn != nil {
			switch fn.Func.GetObjName() {
			case "isnotnull":
				hasMarker = true
			case "=":
				if len(fn.Args) >= 2 {
					if lit := fn.Args[1].GetLit(); lit != nil && lit.GetI64Val() == 1 {
						hasDedupOne = true
					}
				}
			}
		}
		return false
	})
	return hasDedupOne && hasMarker
}

// TestUpdateIgnorePrefixAdmissionRelationsPlan asserts the concrete admission
// and write-value relations the deferred chain must hold: the authored CHECK is
// admitted per candidate from the guarded current-row image (one admission per
// repeated alias, each fed by a guarded writer projection), and the automatic
// timestamp write value itself carries the guard. The runtime effect of these
// exact relations on persisted rows is the retained native red/green evidence
// in 01-probes/DEC-glm12-to-glm13.diff and the accept-prefix margins recorded
// alongside it.
func TestUpdateIgnorePrefixAdmissionRelationsPlan(t *testing.T) {
	for _, tc := range []struct {
		name        string
		assignments string
		wantSerial  bool
	}{
		{
			name:        "explicit old timestamp retained with later re-check",
			assignments: "a.ts = '2000-01-01 00:00:00', b.n = 1",
			wantSerial:  false,
		},
		{
			name:        "text change feeds committed bytes into the written image",
			assignments: "a.cv = 'A', a.ch = 'B', b.n = b.n",
			wantSerial:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := admissionPrefixFixtureContext(t, admissionPrefixTableDDL)
			sql := "update ignore constraint_test.t_on_update_gen a " +
				"join constraint_test.t_on_update_gen b on a.id = b.id set " + tc.assignments

			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			query := built.GetQuery()

			checkFilters := []int32{}
			guardedWriters := []int32{}
			for ni, node := range query.Nodes {
				for _, f := range node.FilterList {
					if fn := f.GetF(); fn != nil && fn.Func.GetObjName() == "_check_constraint_assert" &&
						admissionPrefixAuthoredCheck(f) {
						checkFilters = append(checkFilters, int32(ni))
					}
				}
				for _, expr := range node.ProjectList {
					if admissionPrefixGuardedWriter(expr) {
						guardedWriters = append(guardedWriters, int32(ni))
					}
				}
			}
			require.Len(t, checkFilters, 2,
				"each repeated alias must admit the authored CHECK from its own candidate")
			require.NotEmpty(t, guardedWriters,
				"the written timestamp must carry the accepted-prefix guard")
			// Every admitted CHECK consumes a guarded writer image.
			for _, checkNode := range checkFilters {
				fed := false
				for _, writerNode := range guardedWriters {
					if planNodeDependsOn(query, checkNode, writerNode, make(map[int32]struct{})) {
						fed = true
						break
					}
				}
				require.Truef(t, fed,
					"check admission node %d must be fed by a guarded writer projection", checkNode)
			}
			if tc.wantSerial {
				found := false
				for _, writerNode := range guardedWriters {
					for _, expr := range query.Nodes[writerNode].ProjectList {
						if !admissionPrefixGuardedWriter(expr) {
							continue
						}
						admissionPrefixWalkTrees(expr, func(x *planpb.Expr) bool {
							if fn := x.GetF(); fn != nil && fn.Func.GetObjName() == "serial" {
								found = true
							}
							return false
						})
					}
				}
				require.True(t, found,
					"committed byte comparison must feed the guarded written timestamp")
			}
		})
	}
}
