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

package frontend

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"sync"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// Issue #34559: every session resolver hands planner-owned TableDefs to DML
// planning, so each must repair persisted operator coercions written before
// integer -> DECIMAL casts enforced their width.
func TestResolversNormalizePersistedDecimalCoercions(t *testing.T) {
	data, err := os.ReadFile("../sql/plan/testdata/legacy_decimal_catalog_bf93e48cd3.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	for _, name := range []string{"signed_compare", "virtual_compare"} {
		t.Run(name, func(t *testing.T) {
			catalogDef := new(pbplan.TableDef)
			require.NoError(t, catalogDef.Unmarshal(fixtures[name]))
			wire, err := catalogDef.Marshal()
			require.NoError(t, err)

			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			requestCtx := proc.GetTopContext()
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			storage := mock_frontend.NewMockEngine(ctrl)
			relation := mock_frontend.NewMockRelation(ctrl)
			database := mock_frontend.NewMockDatabase(ctrl)
			storage.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(42)).Return("mo_catalog", "legacy_cmp", relation, nil)
			storage.EXPECT().Database(gomock.Any(), "mo_catalog", txnOp).Return(database, nil).Times(2)
			database.EXPECT().Relation(gomock.Any(), "legacy_cmp", nil).Return(relation, nil).Times(2)
			relation.EXPECT().GetTableDef(gomock.Any()).Return(catalogDef).Times(3)
			relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).Times(2)
			ses, _ := newObservedProtocolSession()
			ses.txnHandler = InitTxnHandler("", storage, requestCtx, txnOp)
			tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: requestCtx, ses: ses, proc: proc}}

			resolvers := map[string]func() (*pbplan.TableDef, error){
				"ResolveById": func() (*pbplan.TableDef, error) {
					_, def, err := tcc.ResolveById(42, nil)
					return def, err
				},
				"Resolve": func() (*pbplan.TableDef, error) {
					_, def, err := tcc.Resolve("mo_catalog", "legacy_cmp", nil)
					return def, err
				},
				"ResolveIndexTableByRef": func() (*pbplan.TableDef, error) {
					_, def, err := tcc.ResolveIndexTableByRef(&pbplan.ObjectRef{SchemaName: "mo_catalog"}, "legacy_cmp", nil)
					return def, err
				},
			}
			for resolver, resolve := range resolvers {
				resolved, err := resolve()
				require.NoError(t, err, resolver)
				var expr *pbplan.Expr
				if name == "signed_compare" {
					require.NotSame(t, catalogDef.Checks[0], resolved.Checks[0], resolver)
					expr = resolved.Checks[0].Check
				} else {
					require.NotSame(t, catalogDef.Cols[2], resolved.Cols[2], resolver)
					expr = resolved.Cols[2].GeneratedCol.Expr
				}
				integer := expr.GetF().Args[0]
				require.Equal(t, int32(types.T_decimal128), integer.Typ.Id, resolver)
				require.GreaterOrEqual(t, integer.Typ.Width-integer.Typ.Scale, int32(19), resolver)
			}
			after, err := catalogDef.Marshal()
			require.NoError(t, err)
			require.Equal(t, wire, after, "catalog TableDef must stay unchanged")
		})
	}
}

// Issue #34559: ALTER ... COPY re-creates a table from its SQL, so the altered
// endpoint stores a fresh head binding, while a branch that was not rewritten
// keeps the base binding. DATA BRANCH compares the planner's definitions, so
// the two equivalent endpoints do not differ.
func TestDataBranchSchemaNormalizesPersistedDecimalCoercions(t *testing.T) {
	data, err := os.ReadFile("../sql/plan/testdata/legacy_decimal_catalog_bf93e48cd3.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	ctx := t.Context()

	newRelation := func(ctrl *gomock.Controller, def *pbplan.TableDef, id uint64) *mock_frontend.MockRelation {
		rel := mock_frontend.NewMockRelation(ctrl)
		rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
		rel.EXPECT().GetTableID(gomock.Any()).Return(id).AnyTimes()
		return rel
	}
	// The base binding of these fixtures needs no repair.
	rawEqualFixtures := map[string]bool{"literal_decimal_sum": true, "literal_fits": true, "between_scale0": true}
	for _, fixture := range []struct {
		name, sql string
		colNames  []string
		visible   []int
	}{
		{"stored_sum", "create table legacy_cmp(i bigint, tm time(0), g decimal(38,0) generated always as (i + tm) stored)",
			[]string{"i", "tm", "g", catalog.FakePrimaryKeyColName}, []int{0, 1, 2}},
		{"old_greatest", "create table old_greatest(id int primary key, b bit(8), d decimal(4,2), g decimal(22,2) generated always as (greatest(b, d)) stored)",
			[]string{"id", "b", "d", "g"}, []int{0, 1, 2, 3}},
		// A repaired operand below an enclosing function's implicit cast.
		{"nested_coalesce", "create table nested_coalesce(id int primary key, b bit(64), a decimal(16,0), d decimal(18,2), g decimal(38,2) generated always as (coalesce(greatest(b, a), d)) stored)",
			[]string{"id", "b", "a", "d", "g"}, []int{0, 1, 2, 3, 4}},
		{"nested_case", "create table nested_case(id int primary key, b bit(64), a decimal(16,0), d decimal(18,2), g decimal(38,2) generated always as (case when b > 0 then greatest(b, a) else d end) stored)",
			[]string{"id", "b", "a", "d", "g"}, []int{0, 1, 2, 3, 4}},
		// A bare NULL typed by the repaired domain, and an explicit NULL CAST.
		{"greatest_null", "create table greatest_null(id int primary key, b bit(8), d decimal(4,2), g decimal(38,2) generated always as (greatest(b, d, null)) stored)",
			[]string{"id", "b", "d", "g"}, []int{0, 1, 2, 3}},
		{"greatest_cast_null", "create table greatest_cast_null(id int primary key, b bit(8), d decimal(4,2), g decimal(38,2) generated always as (greatest(b, d, cast(null as decimal(4,2)))) stored)",
			[]string{"id", "b", "d", "g"}, []int{0, 1, 2, 3}},
		{"greatest_sum_wide", "create table legacy_cmp(i bigint, tm time(0), wide decimal(30,2), g decimal(38,2) generated always as (greatest(i + tm, wide)) stored)",
			[]string{"i", "tm", "wide", "g", catalog.FakePrimaryKeyColName}, []int{0, 1, 2, 3}},
		{"coalesce_sum_wide", "create table legacy_cmp(i bigint, tm time(0), wide decimal(30,2), g decimal(38,2) generated always as (coalesce(i + tm, wide)) stored)",
			[]string{"i", "tm", "wide", "g", catalog.FakePrimaryKeyColName}, []int{0, 1, 2, 3}},
		{"wide_bit", "create table wide_bit(id int primary key, b bit(64), d decimal(65,60), g decimal(65,60) generated always as (least(b, d)) stored)",
			[]string{"id", "b", "d", "g"}, []int{0, 1, 2, 3}},
		{"wide_bit_reversed", "create table wide_bit_reversed(id int primary key, b bit(64), d decimal(65,60), g decimal(65,60) generated always as (least(d, b)) stored)",
			[]string{"id", "b", "d", "g"}, []int{0, 1, 2, 3}},
		// The user's overload-0 CAST below the binder's conversion, or kept
		// as GREATEST's YEAR operand, and an explicit DECIMAL NULL.
		{"explicit_null_int", "create table explicit_null_int(id int primary key, b bit(64), a decimal(16,0), g decimal(38,2) generated always as (greatest(b, a, cast(null as int))) stored)",
			[]string{"id", "b", "a", "g"}, []int{0, 1, 2, 3}},
		{"explicit_null_bigint", "create table explicit_null_bigint(id int primary key, b bit(64), a decimal(16,0), g decimal(38,2) generated always as (greatest(b, a, cast(null as bigint))) stored)",
			[]string{"id", "b", "a", "g"}, []int{0, 1, 2, 3}},
		{"explicit_null_year", "create table explicit_null_year(id int primary key, b bit(64), a decimal(16,0), g decimal(38,2) generated always as (greatest(b, a, cast(null as year))) stored)",
			[]string{"id", "b", "a", "g"}, []int{0, 1, 2, 3}},
		{"explicit_identity_year", "create table explicit_identity_year(id int primary key, b bit(64), a decimal(16,0), y year, g decimal(38,2) generated always as (greatest(b, a, cast(y as year))) stored)",
			[]string{"id", "b", "a", "y", "g"}, []int{0, 1, 2, 3, 4}},
		{"explicit_null_decimal", "create table explicit_null_decimal(id int primary key, b bit(64), a decimal(16,0), g decimal(38,2) generated always as (greatest(b, a, cast(null as decimal(4,2)))) stored)",
			[]string{"id", "b", "a", "g"}, []int{0, 1, 2, 3}},
		{"explicit_null_time", "create table explicit_null_time(id int primary key, i bigint, g decimal(38,2) generated always as (i + cast(null as time)) stored)",
			[]string{"id", "i", "g"}, []int{0, 1, 2}},
		// Integer literals are sized by their type; the column-vs-constant
		// rewrite of a comparison is value-based.
		{"literal_sum", "create table literal_sum(id int primary key, tm time(0), g decimal(38,2) generated always as (5 + tm) stored)",
			[]string{"id", "tm", "g"}, []int{0, 1, 2}},
		{"literal_sum_reversed", "create table literal_sum_reversed(id int primary key, tm time(0), g decimal(38,2) generated always as (tm + 5) stored)",
			[]string{"id", "tm", "g"}, []int{0, 1, 2}},
		{"literal_time_compare", "create table literal_time_compare(id int primary key, tm time(0), g bool generated always as (tm > 5) stored)",
			[]string{"id", "tm", "g"}, []int{0, 1, 2}},
		{"literal_decimal_sum", "create table literal_decimal_sum(id int primary key, d decimal(4,2), g decimal(38,2) generated always as (d + 5) stored)",
			[]string{"id", "d", "g"}, []int{0, 1, 2}},
		{"literal_fits", "create table literal_fits(id int primary key, d decimal(4,2), constraint ck check(d > 5))",
			[]string{"id", "d"}, []int{0, 1}},
		{"literal_compare", "create table literal_compare(id int primary key, d decimal(4,2), constraint ck check(d < 500))",
			[]string{"id", "d"}, []int{0, 1}},
		// IN and NOT IN lists holding a literal the column type cannot hold
		// are expanded like a fresh binding, including a non-column left
		// operand and a typed IN list kept for the items that fit.
		{"in_literal", "create table in_literal(id int primary key, d decimal(4,2), constraint ck check(d in (5, 500)))",
			[]string{"id", "d"}, []int{0, 1}},
		{"in_literal_generated", "create table in_literal_generated(id int primary key, d decimal(4,2), g bool generated always as (d in (5, 500)) stored)",
			[]string{"id", "d", "g"}, []int{0, 1, 2}},
		{"in_literal_mixed", "create table in_literal_mixed(id int primary key, d decimal(4,2), constraint ck check(d in (5, 500, 7)))",
			[]string{"id", "d"}, []int{0, 1}},
		{"in_literal_expr", "create table in_literal_expr(id int primary key, d decimal(4,2), constraint ck check(abs(d) in (5, 500)))",
			[]string{"id", "d"}, []int{0, 1}},
		{"not_in_literal", "create table not_in_literal(id int primary key, d decimal(4,2), constraint ck check(d not in (5, 500)))",
			[]string{"id", "d"}, []int{0, 1}},
		{"not_in_literal_generated", "create table not_in_literal_generated(id int primary key, d decimal(4,2), g bool generated always as (d not in (5, 500)) stored)",
			[]string{"id", "d", "g"}, []int{0, 1, 2}},
		// The user's identity CAST above a repaired operand is kept; the
		// assignment CAST to a type the repaired operand already has is
		// dropped; an explicit DECIMAL CAST to the repaired type is kept.
		{"nested_identity_cast", "create table nested_identity_cast(id int primary key, tm time(0), g bigint generated always as (cast(cast(5 + tm as bigint) as bigint)) stored)",
			[]string{"id", "tm", "g"}, []int{0, 1, 2}},
		{"assign_identity", "create table assign_identity(id int primary key, b bit(64), a decimal(16,0), g decimal(20,0) generated always as (greatest(b, a)) stored)",
			[]string{"id", "b", "a", "g"}, []int{0, 1, 2, 3}},
		{"nested_explicit_cast", "create table nested_explicit_cast(id int primary key, b bit(64), a decimal(16,0), d decimal(18,2), g decimal(38,2) generated always as (coalesce(cast(greatest(b, a) as decimal(20,0)), d)) stored)",
			[]string{"id", "b", "a", "d", "g"}, []int{0, 1, 2, 3, 4}},
		// BETWEEN keeps bounds its first operand's type holds and rebinds
		// the others.
		{"between_scale0", "create table between_scale0(id int primary key, d decimal(4,0), constraint ck check(d between 0 and 5))",
			[]string{"id", "d"}, []int{0, 1}},
		{"between_out_of_range", "create table between_out_of_range(id int primary key, d decimal(4,0), constraint ck check(d between 0 and 50000))",
			[]string{"id", "d"}, []int{0, 1}},
		{"between_time", "create table between_time(id int primary key, tm time(0), constraint ck check(tm between 0 and 5))",
			[]string{"id", "tm"}, []int{0, 1}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			legacy := new(pbplan.TableDef)
			require.NoError(t, legacy.Unmarshal(fixtures[fixture.name]))
			legacyWire, err := legacy.Marshal()
			require.NoError(t, err)
			stmts, err := mysql.Parse(ctx, fixture.sql, 1)
			require.NoError(t, err)
			p, err := plan2.BuildPlan(plan2.NewMockOptimizer(false).CurrentContext(), stmts[0], false)
			require.NoError(t, err)
			altered := p.GetDdl().GetCreateTable().GetTableDef()
			alteredWire, err := altered.Marshal()
			require.NoError(t, err)
			// The base and the head store the same tree only where the base
			// binding needs no repair.
			rawEqual := sameDecimalCompatEndpointExprs(legacy, altered)
			require.Equal(t, rawEqualFixtures[fixture.name], rawEqual)
			if !rawEqual && altered.Cols[fixture.visible[len(fixture.visible)-1]].GeneratedCol != nil {
				// The raw engine definitions compare unequal: the reported 20101.
				_, _, _, err = checkSchemaCompatibility(altered, legacy)
				require.ErrorContains(t, err, "column 'g' has different generated definitions")
			}
			// The planner copies of both endpoints hold the same CHECK and
			// generated trees.
			alteredPlanner, err := dataBranchPlannerTableDef(ctx, altered)
			require.NoError(t, err)
			legacyPlanner, err := dataBranchPlannerTableDef(ctx, legacy)
			require.NoError(t, err)
			require.True(t, sameDecimalCompatEndpointExprs(alteredPlanner, legacyPlanner))

			for _, tc := range []struct {
				name      string
				tar, base *pbplan.TableDef
			}{
				{"altered target", altered, legacy},
				{"altered base", legacy, altered},
				{"untouched endpoints", legacy, legacy},
				{"altered endpoints", altered, altered},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctrl := gomock.NewController(t)
					tables := &tableStuff{tarRel: newRelation(ctrl, tc.tar, 101), baseRel: newRelation(ctrl, tc.base, 102)}
					tables.def.colNames = fixture.colNames
					require.NoError(t, reconcileDataBranchEndpointSchema(ctx, nil, nil, tables, &branchMetaInfo{}))
					require.Equal(t, fixture.visible, tables.def.commonVisibleIdxes)
					require.Empty(t, tables.def.tarOnlyIdxes)
				})
			}

			t.Run("lineage endpoints", func(t *testing.T) {
				// With an LCA, the endpoint of each schema path is the planner copy.
				tarDef, err := dataBranchPlannerTableDef(ctx, altered)
				require.NoError(t, err)
				baseDef, err := dataBranchPlannerTableDef(ctx, legacy)
				require.NoError(t, err)
				tarDefs, _, err := dataBranchPathTableDefs(ctx, nil, nil, nil, tarDef, types.TS{}, []uint64{101}, []types.TS{{}})
				require.NoError(t, err)
				baseDefs, _, err := dataBranchPathTableDefs(ctx, nil, nil, nil, baseDef, types.TS{}, []uint64{102}, []types.TS{{}})
				require.NoError(t, err)
				require.Same(t, tarDef, tarDefs[0])
				require.Same(t, baseDef, baseDefs[0])
				endpointColumns, err := dataBranchLineageEndpointColumns(tarDefs, []bool{false}, baseDefs, []bool{false})
				require.NoError(t, err)
				_, visible, _, err := checkSchemaCompatibilityWithResolver(tarDef, baseDef, func(col *pbplan.ColDef) *pbplan.ColDef {
					return endpointColumns[col.Name]
				})
				require.NoError(t, err)
				require.Equal(t, fixture.visible, visible)
			})

			for def, wire := range map[*pbplan.TableDef][]byte{legacy: legacyWire, altered: alteredWire} {
				after, err := def.Marshal()
				require.NoError(t, err)
				require.Equal(t, wire, after, "engine TableDef must stay unchanged")
			}
		})
	}
}

func TestConcurrentGeneratedDecimalResolution(t *testing.T) {
	data, err := os.ReadFile("../sql/plan/testdata/legacy_decimal_catalog_bf93e48cd3.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	raw := new(pbplan.TableDef)
	require.NoError(t, raw.Unmarshal(fixtures["old_greatest"]))
	wire, err := raw.Marshal()
	require.NoError(t, err)

	start := make(chan struct{})
	var readers sync.WaitGroup
	var shells [2]*pbplan.TableDef
	var resolveErrors [2]error
	for i := range shells {
		readers.Go(func() {
			<-start
			shells[i], resolveErrors[i] = dataBranchPlannerTableDef(t.Context(), raw)
		})
	}
	var concurrentWire []byte
	var readErr error
	readers.Go(func() {
		<-start
		for range 32 {
			concurrentWire, readErr = raw.Marshal()
			if readErr != nil || !bytes.Equal(concurrentWire, wire) {
				return
			}
		}
	})
	close(start)
	readers.Wait()
	require.NoError(t, readErr)
	require.Equal(t, wire, concurrentWire)
	require.NotSame(t, shells[0], shells[1])
	for i, shell := range shells {
		require.NoError(t, resolveErrors[i])
		require.NotSame(t, raw.Cols[3].GeneratedCol, shell.Cols[3].GeneratedCol)
		normalized := shell.Cols[3].GeneratedCol
		require.NoError(t, plan2.MigrateLegacyCatalogTableDef(t.Context(), shell))
		require.Same(t, normalized, shell.Cols[3].GeneratedCol)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	discarded, err := dataBranchPlannerTableDef(ctx, raw)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, discarded)
	after, err := raw.Marshal()
	require.NoError(t, err)
	require.Equal(t, wire, after)
}

func TestDataBranchGeneratedDecimalMembership(t *testing.T) {
	build := func(expr string) *pbplan.TableDef {
		t.Helper()
		sql := "create table t(id int primary key, d decimal(4,2), e decimal(4,2), g bool generated always as (" + expr + ") stored)"
		stmts, err := mysql.Parse(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmts[0].Free()
		p, err := plan2.BuildPlan(plan2.NewMockOptimizer(false).CurrentContext(), stmts[0], false)
		require.NoError(t, err)
		return p.GetDdl().GetCreateTable().GetTableDef()
	}
	for _, tc := range []struct{ fresh, split, different string }{
		{"d in (5, 2147483648, 500, NULL)", "d in (5, NULL) or d = 500 or d = 2147483648", "d in (5, NULL) or e = 500 or d = 2147483648"},
		{"d not in (5, 2147483648, 500, NULL)", "d not in (5, NULL) and d <> 500 and d <> 2147483648", "d not in (5, NULL) and d <> 501 and d <> 2147483648"},
		{"abs(d) in (5,2147483648,500,5,NULL)", "abs(d) in (5,5,NULL) or abs(d)=500 or abs(d)=2147483648", "abs(d) in (5,5,NULL) or abs(e)=500 or abs(d)=2147483648"},
		{"abs(d) not in (5,2147483648,500,5,NULL)", "abs(d) not in (5,5,NULL) and abs(d)<>500 and abs(d)<>2147483648", "abs(d) not in (5,5,NULL) and abs(d)<>500 or abs(d)<>2147483648"},
		{"abs(d) in (5,2147483648,500)", "abs(d) in (5,500) or abs(d)=2147483648", "abs(d) in (5,500) or cast(abs(d) as decimal(3,2))=2147483648"},
	} {
		fresh, split, different := build(tc.fresh), build(tc.split), build(tc.different)
		for _, endpoints := range [][2]*pbplan.TableDef{{fresh, split}, {split, fresh}} {
			_, _, _, err := checkSchemaCompatibility(endpoints[0], endpoints[1])
			require.NoError(t, err)
		}
		_, _, _, err := checkSchemaCompatibility(fresh, different)
		require.ErrorContains(t, err, "different generated definitions")
	}
}

// sameDecimalCompatEndpointExprs reports whether two TableDefs hold equal
// CHECK and generated-column expressions.
func sameDecimalCompatEndpointExprs(left, right *pbplan.TableDef) bool {
	exprs := func(def *pbplan.TableDef) []*pbplan.Expr {
		var exprs []*pbplan.Expr
		for _, check := range def.Checks {
			exprs = append(exprs, check.Check)
		}
		for _, col := range def.Cols {
			if col.GeneratedCol != nil {
				exprs = append(exprs, col.GeneratedCol.Expr)
			}
		}
		return exprs
	}
	l, r := exprs(left), exprs(right)
	if len(l) == 0 || len(l) != len(r) {
		return false
	}
	for i := range l {
		if !proto.Equal(l[i], r[i]) {
			return false
		}
	}
	return true
}
