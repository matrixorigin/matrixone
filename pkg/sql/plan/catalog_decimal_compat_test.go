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
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// These TableDefs were bound and protobuf-serialized by the real CREATE TABLE
// planner at base 63a964a82f, not made by injecting obsolete casts into a new plan.
func legacyDecimalCatalogFixtures(t *testing.T) map[string][]byte {
	t.Helper()
	data, err := os.ReadFile("testdata/legacy_decimal_catalog_63a964a82f.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 10)
	return fixtures
}

func legacyDecimalPredicate(def *pb.TableDef) *pb.Expr {
	if len(def.Checks) > 0 {
		return def.Checks[0].Check
	}
	return def.Cols[2].GeneratedCol.Expr
}

func executeLegacyDecimalExpression(t *testing.T, def *pb.TableDef, expression *pb.Expr, value uint64) (*vector.Vector, error) {
	t.Helper()
	proc := testutil.NewPlanProcess(t)
	input := batch.NewWithSize(2)
	input.Vecs[0] = vector.NewVec(makeTypeByPlan2Type(def.Cols[0].Typ), proc.Mp())
	input.Vecs[1] = vector.NewVec(makeTypeByPlan2Type(def.Cols[1].Typ), proc.Mp())
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	if makeTypeByPlan2Type(def.Cols[0].Typ).IsInt() {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(value), false, proc.Mp()))
	} else {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], value, false, proc.Mp()))
	}
	require.NoError(t, vector.AppendFixed(input.Vecs[1], types.Time(0), false, proc.Mp()))
	input.SetRowCount(1)
	exec := mustNewExecutor(t, proc, expression)
	t.Cleanup(exec.Free)
	result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
	if err != nil {
		return nil, err
	}
	require.False(t, result.IsNull(0))
	return result, nil
}

func executeLegacyDecimalPredicate(t *testing.T, def *pb.TableDef, value uint64) (bool, error) {
	t.Helper()
	result, err := executeLegacyDecimalExpression(t, def, legacyDecimalPredicate(def), value)
	if err != nil {
		return false, err
	}
	return vector.GetFixedAtWithTypeCheck[bool](result, 0), nil
}

func TestPersistedDecimalCoercionsSurviveCatalogUpgrade(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	for _, name := range []string{"signed_compare", "unsigned_compare", "bit_compare", "arithmetic", "fractional_arithmetic", "generated_compare", "ranged_compare"} {
		t.Run(name, func(t *testing.T) {
			stored := new(pb.TableDef)
			require.NoError(t, stored.Unmarshal(fixtures[name]))
			wire, err := stored.Marshal()
			require.NoError(t, err)
			// Lower control works before normalization; the old cast at 10^18
			// demonstrates why fresh-schema-only testing misses the regression.
			lower := uint64(999999999999999999)
			if name == "fractional_arithmetic" {
				lower = 1
			}
			got, err := executeLegacyDecimalPredicate(t, stored, lower)
			require.NoError(t, err)
			require.True(t, got)
			_, err = executeLegacyDecimalPredicate(t, stored, 1000000000000000000)
			require.Error(t, err)
			owned := CloneTableDefForPlan(stored, true)
			proc := testutil.NewPlanProcess(t)
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.GetTopContext(), proc, owned))
			for _, value := range []uint64{999999999999999999, 1000000000000000000, math.MaxInt64} {
				got, err = executeLegacyDecimalPredicate(t, owned, value)
				require.NoError(t, err, "value=%d", value)
				require.True(t, got)
			}
			if name == "unsigned_compare" || name == "bit_compare" {
				got, err = executeLegacyDecimalPredicate(t, owned, math.MaxUint64)
				require.NoError(t, err)
				require.True(t, got)
			}
			first, err := owned.Marshal()
			require.NoError(t, err)
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.GetTopContext(), proc, owned))
			second, err := owned.Marshal()
			require.NoError(t, err)
			require.Equal(t, first, second, "normalization must be idempotent")
			after, err := stored.Marshal()
			require.NoError(t, err)
			require.Equal(t, wire, after, "catalog bytes must stay unchanged")
		})
	}
}

func TestPersistedDecimalNormalizationPreservesDeclaredAssignment(t *testing.T) {
	stored := new(pb.TableDef)
	require.NoError(t, stored.Unmarshal(legacyDecimalCatalogFixtures(t)["declared_assignment"]))
	owned := CloneTableDefForPlan(stored, true)
	require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), testutil.NewPlanProcess(t), owned))
	require.Same(t, stored.Cols[2], owned.Cols[2], "a declared assignment is not an operator coercion")
	result, err := executeLegacyDecimalExpression(t, owned, legacyDecimalPredicate(owned), 999999999999999999)
	require.NoError(t, err)
	require.Equal(t, "999999999999999999", formatDecimalResult(result))
	_, err = executeLegacyDecimalExpression(t, owned, legacyDecimalPredicate(owned), 1000000000000000000)
	require.Error(t, err, "actual DECIMAL(18,0) assignment must remain checked")
}

func TestPersistedDecimalNormalizationMatchesFreshBinding(t *testing.T) {
	stored := new(pb.TableDef)
	require.NoError(t, stored.Unmarshal(legacyDecimalCatalogFixtures(t)["signed_compare"]))
	proc := testutil.NewPlanProcess(t)
	owned := CloneTableDefForPlan(stored, true)
	require.NoError(t, MigrateLegacyCatalogTableDef(proc.GetTopContext(), proc, owned))
	stmt := mustParseStmt(t, proc.Ctx, "create table legacy_cmp(i bigint, tm time(0), constraint ck check(i > tm))")
	t.Cleanup(stmt.Free)
	fresh := mustBuildPlan(t, NewMockCompilerContext(false, proc), stmt)
	def := fresh.GetDdl().GetCreateTable().GetTableDef()
	require.Equal(t, legacyDecimalPredicate(def), legacyDecimalPredicate(owned))
	before := def.Checks[0]
	require.NoError(t, MigrateLegacyCatalogTableDef(proc.GetTopContext(), proc, def))
	require.Same(t, before, def.Checks[0], "fresh plans must be a no-op")
	for _, value := range []int64{math.MinInt64, -1000000000000000000, -1, 0, 1, 999999999999999999, 1000000000000000000, math.MaxInt64} {
		oldResult, err := executeLegacyDecimalPredicate(t, owned, uint64(value))
		require.NoError(t, err)
		newResult, err := executeLegacyDecimalPredicate(t, def, uint64(value))
		require.NoError(t, err)
		require.Equal(t, value > 0, oldResult)
		require.Equal(t, newResult, oldResult)
	}
}

func TestPersistedDecimalBetweenSurvivesCatalogUpgrade(t *testing.T) {
	data, err := os.ReadFile("testdata/legacy_decimal_between_63a964a82f.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 2)
	for _, name := range []string{"generated_between", "explicit_between"} {
		t.Run(name, func(t *testing.T) {
			stored := new(pb.TableDef)
			require.NoError(t, stored.Unmarshal(fixtures[name]))
			predicate := legacyDecimalPredicate(stored)
			require.Equal(t, "between", predicate.GetF().Func.ObjName)
			require.Len(t, predicate.GetF().Args, 3, "must exercise genuine BETWEEN, not lowered NOT BETWEEN")
			lower, err := executeLegacyDecimalPredicate(t, stored, 999999999999999999)
			require.NoError(t, err)
			require.False(t, lower)
			upper, err := executeLegacyDecimalPredicate(t, stored, 1000000000000000000)
			if name == "generated_between" {
				require.Error(t, err, "the unnormalized legacy implicit cast is too narrow")
			} else {
				require.NoError(t, err)
				require.False(t, upper)
			}
			owned := CloneTableDefForPlan(stored, true)
			proc := testutil.NewPlanProcess(t)
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.GetTopContext(), proc, owned))
			if name == "explicit_between" {
				require.Same(t, stored.Cols[2], owned.Cols[2], "explicit CAST remains unchanged")
				got, err := executeLegacyDecimalPredicate(t, owned, 1000000000000000000)
				require.NoError(t, err)
				require.Equal(t, upper, got)
				return
			}
			stmt := mustParseStmt(t, proc.Ctx, "create table legacy_cmp(i bigint, tm time(0), g bool generated always as (i between cast('00:00:00' as time(0)) and cast('00:00:01' as time(0))) stored)")
			defer stmt.Free()
			fresh := mustBuildPlan(t, NewMockCompilerContext(false, proc), stmt)
			freshDef := fresh.GetDdl().GetCreateTable().GetTableDef()
			require.Equal(t, legacyDecimalPredicate(freshDef), legacyDecimalPredicate(owned))
			for _, value := range []int64{math.MinInt64, -1000000000000000000, -1, 0, 1, 2, 999999999999999999, 1000000000000000000, math.MaxInt64} {
				got, err := executeLegacyDecimalPredicate(t, owned, uint64(value))
				require.NoError(t, err, "value=%d", value)
				want, err := executeLegacyDecimalPredicate(t, freshDef, uint64(value))
				require.NoError(t, err)
				require.Equal(t, value >= 0 && value <= 1, got)
				require.Equal(t, want, got)
			}
			first, err := owned.Marshal()
			require.NoError(t, err)
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.GetTopContext(), proc, owned))
			second, err := owned.Marshal()
			require.NoError(t, err)
			require.Equal(t, first, second)
			after, err := stored.Marshal()
			require.NoError(t, err)
			require.Equal(t, fixtures[name], after, "stored catalog must remain immutable")
		})
	}
}

func TestPersistedDecimalInRangeSurvivesCatalogUpgrade(t *testing.T) {
	data, err := os.ReadFile("testdata/legacy_decimal_in_range_63a964a82f.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 5)
	for mode := range 5 {
		name, input, flag := fmt.Sprintf("generated_in_range_%d", mode), "i", mode
		if mode == 4 {
			name, input, flag = "explicit_in_range", "cast(i as decimal(18,0))", 0
		}
		t.Run(name, func(t *testing.T) {
			stored := new(pb.TableDef)
			require.NoError(t, stored.Unmarshal(fixtures[name]))
			predicate := legacyDecimalPredicate(stored)
			require.Equal(t, "in_range", predicate.GetF().Func.ObjName)
			require.Len(t, predicate.GetF().Args, 4)
			if mode < 4 {
				require.Equal(t, int32(types.T_decimal64), predicate.GetF().Args[0].Typ.Id)
				require.Equal(t, int32(18), predicate.GetF().Args[0].Typ.Width)
			}
			lower, err := executeLegacyDecimalPredicate(t, stored, 999999999999999999)
			require.NoError(t, err)
			require.False(t, lower)
			upper, err := executeLegacyDecimalPredicate(t, stored, 1000000000000000000)
			if mode < 4 {
				require.Error(t, err, "the legacy implicit cast loses valid BIGINT values")
			} else {
				require.NoError(t, err)
				require.False(t, upper, "explicit CAST keeps its original clamping semantics")
			}
			proc := testutil.NewPlanProcess(t)
			stmt := mustParseStmt(t, proc.Ctx, fmt.Sprintf("create table legacy_cmp(i bigint, tm time(0), g bool generated always as (in_range(%s,cast('00:00:00' as time(0)),cast('00:00:01' as time(0)),%d)) stored)", input, flag))
			defer stmt.Free()
			fresh := mustBuildPlan(t, NewMockCompilerContext(false, proc), stmt)
			freshDef := fresh.GetDdl().GetCreateTable().GetTableDef()
			freshUpper, err := executeLegacyDecimalPredicate(t, freshDef, 1000000000000000000)
			require.NoError(t, err, "fresh binding is the working control")
			require.False(t, freshUpper)

			owned := CloneTableDefForPlan(stored, true)
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.GetTopContext(), proc, owned))
			migrated := legacyDecimalPredicate(owned)
			require.Equal(t, predicate.GetF().Args[3], migrated.GetF().Args[3], "endpoint mode is not a numeric operand")
			if mode == 4 {
				require.Same(t, stored.Cols[2], owned.Cols[2], "explicit CAST must remain untouched")
			} else {
				require.NotSame(t, stored.Cols[2], owned.Cols[2])
				require.Equal(t, int32(types.T_decimal128), migrated.GetF().Args[0].Typ.Id)
				require.Equal(t, int32(19), migrated.GetF().Args[0].Typ.Width)
			}
			require.Equal(t, legacyDecimalPredicate(freshDef), migrated)
			for _, value := range []int64{math.MinInt64, -1000000000000000000, -1, 0, 1, 2, 999999999999999999, 1000000000000000000, math.MaxInt64} {
				t.Run(fmt.Sprint(value), func(t *testing.T) {
					got, err := executeLegacyDecimalPredicate(t, owned, uint64(value))
					require.NoError(t, err)
					want, err := executeLegacyDecimalPredicate(t, freshDef, uint64(value))
					require.NoError(t, err)
					require.Equal(t, (value > 0 || value == 0 && flag&1 == 0) && (value < 1 || value == 1 && flag&2 == 0), got)
					require.Equal(t, want, got)
				})
			}
			t.Run("null", func(t *testing.T) {
				proc := testutil.NewPlanProcess(t)
				input := batch.NewWithSize(2)
				t.Cleanup(func() { input.Clean(proc.Mp()) })
				input.Vecs[0] = vector.NewConstNull(types.T_int64.ToType(), 1, proc.Mp())
				input.Vecs[1] = vector.NewConstNull(types.T_time.ToType(), 1, proc.Mp())
				input.SetRowCount(1)
				exec := mustNewExecutor(t, proc, migrated)
				t.Cleanup(exec.Free)
				result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				require.True(t, result.IsNull(0))
			})
			first, err := owned.Marshal()
			require.NoError(t, err)
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.GetTopContext(), proc, owned))
			second, err := owned.Marshal()
			require.NoError(t, err)
			require.Equal(t, first, second, "normalization must be idempotent")
			after, err := stored.Marshal()
			require.NoError(t, err)
			require.Equal(t, fixtures[name], after, "shared catalog bytes must remain immutable")
		})
	}
}

func TestPersistedDecimalNormalizationOwnsOnlyChangedWrappers(t *testing.T) {
	stored := new(pb.TableDef)
	require.NoError(t, stored.Unmarshal(legacyDecimalCatalogFixtures(t)["signed_compare"]))
	expr := stored.Checks[0].Check
	// Reuse a genuine old bound expression to exercise all resolver wrapper
	// ownership paths; these wrappers are an aliasing test, not extra DDL fixtures.
	stored.Cols[0].Default = &pb.Default{Expr: expr, OriginString: "preserve default text", NullAbility: true}
	stored.Cols[0].OnUpdate = &pb.OnUpdate{Expr: expr, OriginString: "preserve update text"}
	stored.Cols[0].GeneratedCol = &pb.GeneratedCol{Expr: expr, OriginString: "preserve generated text", IsStored: true}
	before, err := stored.Marshal()
	require.NoError(t, err)
	for i := range 8 {
		t.Run(fmt.Sprintf("reader_%d", i), func(t *testing.T) {
			t.Parallel()
			owned := CloneTableDefForPlan(stored, true)
			require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), testutil.NewPlanProcess(t), owned))
			require.NotSame(t, stored.Checks[0], owned.Checks[0])
			require.NotSame(t, stored.Cols[0], owned.Cols[0])
			require.Same(t, stored.Cols[1], owned.Cols[1])
			require.NotSame(t, stored.Cols[0].Default, owned.Cols[0].Default)
			require.NotSame(t, stored.Cols[0].OnUpdate, owned.Cols[0].OnUpdate)
			require.NotSame(t, stored.Cols[0].GeneratedCol, owned.Cols[0].GeneratedCol)
			// Once expression pointers are restored, every metadata byte agrees.
			owned.Checks[0].Check = expr
			owned.Cols[0].Default.Expr = expr
			owned.Cols[0].OnUpdate.Expr = expr
			owned.Cols[0].GeneratedCol.Expr = expr
			after, err := owned.Marshal()
			require.NoError(t, err)
			require.Equal(t, before, after)
			after, err = stored.Marshal()
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func unchangedDecimalCatalog(withNullDefaults bool) *pb.TableDef {
	stored := &pb.TableDef{Cols: make([]*pb.ColDef, 100)}
	for i := range stored.Cols {
		col := &pb.ColDef{Name: fmt.Sprintf("c%d", i), Typ: pb.Type{Id: int32(types.T_int64)}}
		if withNullDefaults {
			col.Default = &pb.Default{Expr: &pb.Expr{Typ: col.Typ, Expr: &pb.Expr_Lit{Lit: &pb.Literal{Isnull: true}}}}
		}
		stored.Cols[i] = col
	}
	return stored
}

func TestPersistedDecimalNormalizationUnchangedAllocations(t *testing.T) {
	for _, withDefaults := range []bool{false, true} {
		t.Run(fmt.Sprintf("null_defaults_%v", withDefaults), func(t *testing.T) {
			stored := unchangedDecimalCatalog(withDefaults)
			proc := testutil.NewPlanProcess(t)
			var resolved *pb.TableDef
			var err error
			baseline := testing.AllocsPerRun(10, func() {
				resolved = CloneTableDefForPlan(stored, true)
				err = MigrateLegacyHexTableDef(proc, resolved)
			})
			require.NoError(t, err)
			actual := testing.AllocsPerRun(10, func() {
				resolved = CloneTableDefForPlan(stored, true)
				err = MigrateLegacyCatalogTableDef(t.Context(), proc, resolved)
			})
			require.NoError(t, err)
			require.Equal(t, baseline, actual, "unchanged columns must not allocate additional copies")
			for i := range stored.Cols {
				require.Same(t, stored.Cols[i], resolved.Cols[i])
			}
		})
	}
}

func BenchmarkCatalogDecimalNormalization(b *testing.B) {
	for _, withDefaults := range []bool{false, true} {
		for _, migrate := range []bool{false, true} {
			b.Run(fmt.Sprintf("null_defaults_%v/catalog_%v", withDefaults, migrate), func(b *testing.B) {
				stored := unchangedDecimalCatalog(withDefaults)
				proc := testutil.NewProcess(b)
				b.Cleanup(proc.Free)
				ctx := b.Context()
				var resolved *pb.TableDef
				b.ReportAllocs()
				for b.Loop() {
					resolved = CloneTableDefForPlan(stored, true)
					var err error
					if migrate {
						err = MigrateLegacyCatalogTableDef(ctx, proc, resolved)
					} else {
						err = MigrateLegacyHexTableDef(proc, resolved)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				require.NotNil(b, resolved)
			})
		}
	}
}

func TestPersistedDecimalNormalizationCancellation(t *testing.T) {
	stored := new(pb.TableDef)
	require.NoError(t, stored.Unmarshal(legacyDecimalCatalogFixtures(t)["signed_compare"]))
	before, err := stored.Marshal()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, changed, err := normalizeCatalogExpr(ctx, stored.Checks[0].Check)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, changed)
	err = MigrateLegacyCatalogTableDef(ctx, testutil.NewPlanProcess(t), CloneTableDefForPlan(stored, true))
	require.ErrorIs(t, err, context.Canceled, "current request cancellation must still propagate")
	after, err := stored.Marshal()
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, MigrateLegacyCatalogTableDef(nil, nil, nil))
}

func TestPersistedDecimalNormalizationPreservesExplicitCasts(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	for _, name := range []string{"explicit_decimal", "nested_explicit"} {
		t.Run(name, func(t *testing.T) {
			stored := new(pb.TableDef)
			require.NoError(t, stored.Unmarshal(fixtures[name]))
			owned := CloneTableDefForPlan(stored, true)
			require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), testutil.NewPlanProcess(t), owned))
			got, err := executeLegacyDecimalPredicate(t, owned, 999999999999999999)
			require.NoError(t, err)
			require.True(t, got)
			// Explicit CAST has its own clipping/warning policy; migration must
			// retain its target and overload, not turn it into an implicit widen.
			var findExplicit func(*pb.Expr) *pb.Expr
			findExplicit = func(expr *pb.Expr) *pb.Expr {
				if fn := expr.GetF(); fn != nil {
					if isCastOverload(expr, 1) && expr.Typ.Width == 18 {
						return expr
					}
					for _, arg := range fn.Args {
						if found := findExplicit(arg); found != nil {
							return found
						}
					}
				}
				return nil
			}
			before, after := findExplicit(legacyDecimalPredicate(stored)), findExplicit(legacyDecimalPredicate(owned))
			require.NotNil(t, before)
			require.NotNil(t, after)
			require.Equal(t, before.Typ, after.Typ)
			require.Equal(t, before.GetF().Func, after.GetF().Func)
			result, err := executeLegacyDecimalExpression(t, owned, after, 1000000000000000000)
			require.NoError(t, err)
			require.Equal(t, "999999999999999999", formatDecimalResult(result))
		})
	}
}

// v4.2.9 (6c05e42f9f) produced the TableDef and materialized rows below.
// Build the DDL with that release's BuildPlan, marshal the TableDef, and
// evaluate each stored expression with colexec.NewExpressionExecutor.
const jsonPricesColumns = "j json, a decimal(18,2) generated always as (cast(j as decimal(18,2))) stored, " +
	"b decimal(30,2) generated always as (cast(j as decimal(30,2))) stored, c decimal(18,2) generated always as (j) stored"
const jsonPricesDDL = "create table json_prices(" + jsonPricesColumns + ")"

type jsonPricesFixture struct {
	Table  []byte
	Inputs []string
	Rows   map[string][]string
}

func readJSONPrices(t *testing.T) jsonPricesFixture {
	t.Helper()
	data, err := os.ReadFile("testdata/json_decimal_v429.json")
	require.NoError(t, err)
	var fixture jsonPricesFixture
	require.NoError(t, json.Unmarshal(data, &fixture))
	return fixture
}

func jsonDecimalInput(t *testing.T, proc *process.Process, docs ...string) *batch.Batch {
	t.Helper()
	input := batch.NewWithSize(1)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	input.Vecs[0] = vector.NewVec(types.T_json.ToType(), proc.Mp())
	for _, doc := range docs {
		j, err := types.ParseStringToByteJson(doc)
		require.NoError(t, err)
		raw, err := j.Marshal()
		require.NoError(t, err)
		require.NoError(t, vector.AppendBytes(input.Vecs[0], raw, false, proc.Mp()))
	}
	input.SetRowCount(len(docs))
	return input
}

func TestStoredJSONDecimalV429(t *testing.T) {
	fixture := readJSONPrices(t)
	proc := testutil.NewPlanProcess(t)
	stmt := mustParseStmt(t, proc.Ctx, jsonPricesDDL)
	defer stmt.Free()
	fresh := mustBuildPlan(t, NewMockCompilerContext(false, proc), stmt).GetDdl().GetCreateTable().GetTableDef()
	wire, err := fresh.Marshal()
	require.NoError(t, err)
	recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(NewMockCompilerContext(false, proc), fresh)
	require.NoError(t, err)
	require.NotNil(t, recovered)
	verified, err := recovered.Marshal()
	require.NoError(t, err)

	input := jsonDecimalInput(t, proc, fixture.Inputs...)
	builder := newSelectBuilder(t)
	for _, tc := range []struct {
		name  string
		table []byte
		want  []string
	}{
		{"unqualified agreement", fixture.Table, nil},
		{"verified release", verified, nil},
		{"fresh", wire, []string{"1000000000000000.01", "1000000000000000.02", "2.50", "-1.01"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := len(fixture.Inputs)
			if tc.name == "unqualified agreement" {
				// The last input (-1.005) is the divergent case tested below.
				rows--
			}
			input.SetRowCount(rows)
			stored := new(pb.TableDef)
			require.NoError(t, stored.Unmarshal(tc.table))
			owned := CloneTableDefForPlan(stored, true)
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.GetTopContext(), proc, owned))
			for _, col := range owned.Cols[1:4] {
				t.Run(col.Name, func(t *testing.T) {
					require.True(t, col.GeneratedCol.IsStored)
					expr, err := builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(col.GeneratedCol.Expr), false)
					require.NoError(t, err)
					exec := mustNewExecutor(t, proc, expr)
					defer exec.Free()
					out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
					require.NoError(t, err)
					want := tc.want
					if want == nil {
						want = fixture.Rows[col.Name][:rows]
					}
					require.Len(t, want, input.RowCount())
					for row, expected := range want {
						require.False(t, out.IsNull(uint64(row)))
						if out.GetType().Oid == types.T_decimal128 {
							require.Equal(t, expected, vector.GetFixedAtWithTypeCheck[types.Decimal128](out, row).Format(2))
						} else {
							require.Equal(t, expected, vector.GetFixedAtWithTypeCheck[types.Decimal64](out, row).Format(2))
						}
					}
				})
			}
		})
	}
}

func TestJSONDecimalDumpV429(t *testing.T) {
	compiler := newTestCompiler(t, false)
	fresh := mustPlanWithContext(t, t.Context(), compiler, jsonPricesDDL).GetDdl().GetCreateTable().TableDef
	old := new(pb.TableDef)
	require.NoError(t, old.Unmarshal(readJSONPrices(t).Table))
	for _, pair := range []struct {
		name             string
		target, supplied *pb.TableDef
	}{
		{"old dump", old, old}, {"old load", fresh, old}, {"new dump", fresh, fresh}, {"new target", fresh, nil},
	} {
		t.Run(pair.name, func(t *testing.T) {
			require.True(t, mustAnalyzeDumpBindings(t, compiler, pair.target, pair.supplied))
		})
	}
	_, _, err := RecoverTableDumpV1Bindings(compiler, fresh)
	require.ErrorContains(t, err, "cannot verify persisted expression bindings")
	recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, fresh)
	require.NoError(t, err)
	require.NotNil(t, recovered)
	for i := 1; i <= 3; i++ {
		require.True(t, isCastOverload(recovered.Cols[i].GeneratedCol.Expr, function.ReleasedJSONDecimalCastOverload))
		require.False(t, isCastOverload(old.Cols[i].GeneratedCol.Expr, function.ReleasedJSONDecimalCastOverload))
	}
	require.True(t, mustAnalyzeDumpBindings(t, compiler, fresh, recovered))
	old.Cols[2].GeneratedCol.Expr.Typ.Scale++
	_, err = AnalyzeTableDumpBindings(compiler, fresh, old)
	require.ErrorContains(t, err, "cannot verify bound generated expression b")
}

func TestJSONDecimalAlterV429(t *testing.T) {
	old := new(pb.TableDef)
	require.NoError(t, old.Unmarshal(readJSONPrices(t).Table))
	for _, tc := range []struct {
		name, clause, column, original string
		changed                        bool
	}{
		{"comment", "modify b decimal(30,2) as (cast(j as decimal(30,2))) stored comment 'doc'", "b", "b", false},
		{"rename and reorder", "change a price decimal(18,2) as (cast(j as decimal(18,2))) stored after b", "price", "a", false},
		{"implicit", "modify c decimal(18,2) as (j) stored after j", "c", "c", false},
		{"new expression", "modify b decimal(30,2) as (cast(k as decimal(30,2))) stored", "b", "b", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table json_prices("+jsonPricesColumns+", k json, unique key (b))")
			source := mock.ctxt.tables["json_prices"]
			source.Name2ColIndex = make(map[string]int32)
			original := FindColumn(source.Cols, tc.original)
			fresh := original.GeneratedCol
			for i, col := range source.Cols {
				col.ColId = uint64(i + 1)
				source.Name2ColIndex[col.Name] = int32(i)
				if col.GeneratedCol != nil {
					col.GeneratedCol = FindColumn(old.Cols, col.Name).GeneratedCol
				}
			}
			require.True(t, alterCopyGeneratedDefinitionMayChangeValues(original.GeneratedCol, fresh))
			want := original.GeneratedCol.Expr.GetF().Func.Obj
			if tc.changed {
				want = fresh.Expr.GetF().Func.Obj
			}
			alter := mustPlan(t, mock, "alter table json_prices algorithm=copy, "+tc.clause).GetDdl().GetAlterTable()
			target := alter.CopyTableDef
			if tc.changed {
				require.Len(t, target.Indexes, 1)
				require.False(t, alter.Options.SkipIndexesCopy[target.Indexes[0].IndexName])
			}
			affected, err := AlterCopyAffectedForeignKeyColumns(t.Context(), alter.TableDef, target, alter.ChangeTblColIdMap)
			require.NoError(t, err)
			_, keyAffected := affected[original.ColId]
			require.Equal(t, tc.changed, keyAffected)
			require.Equal(t, want, FindColumn(target.Cols, tc.column).GeneratedCol.Expr.GetF().Func.Obj)
			parent, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, target)
			require.NoError(t, err)
			mock.ctxt.SetContext(parent)
			rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
			expr := FindColumn(rebuilt.Cols, tc.column).GeneratedCol.Expr
			require.Equal(t, want, expr.GetF().Func.Obj)
			operand := "j"
			if tc.changed {
				operand = "k"
			}
			require.Equal(t, operand, rebuilt.Cols[expr.GetF().Args[0].GetCol().ColPos].Name)
		})
	}
}

func TestJSONDecimalDumpNested(t *testing.T) {
	compiler := newTestCompiler(t, false)
	fresh := mustPlanWithContext(t, t.Context(), compiler, `create table amounts (
 j json, p decimal(30,2) as (j) stored,
 n decimal(30,2) as (abs(cast(j as decimal(30,2)))) stored,
 constraint positive check (cast(j as decimal(18,2)) >= 0))`).GetDdl().GetCreateTable().TableDef
	require.True(t, mustAnalyzeDumpBindings(t, compiler, fresh, fresh))
	recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, fresh)
	require.NoError(t, err)
	require.NotNil(t, recovered)
	for _, item := range tableDumpExpressions(recovered) {
		require.True(t, hasLegacyJSONDecimalCast(item.expr), item.name)
		_ = pb.VisitExprTree(item.expr, func(node *pb.Expr) error {
			if isJSONDecimalConversion(node) {
				require.True(t, isCastOverload(node, function.ReleasedJSONDecimalCastOverload))
			}
			return nil
		})
	}
	require.True(t, mustAnalyzeDumpBindings(t, compiler, fresh, recovered))
	require.True(t, mustAnalyzeDumpBindings(t, compiler, recovered, recovered))
	for _, item := range tableDumpExpressions(fresh) {
		stmt, ast, _, err := parseTableDumpExpression(t.Context(), item.origin, "")
		require.NoError(t, err)
		defer stmt.Free()
		raw, err := bindTableDumpExpression(compiler, fresh, item, ast, 0, tableDumpBindingLegacyJSONDecimal, &tableDumpDefaultSession{})
		require.NoError(t, err)
		checkHistoricalJSONDecimal(t, raw, `"1.005"`)
	}
}

func TestJSONDecimal64FoldedDefault(t *testing.T) {
	compiler := newTestCompiler(t, false)
	for origin, sign := range map[string]int64{
		`cast(cast('"-1.005"' as json) as decimal(16,2))`:                  -1,
		`json_extract('{"p":"-1.005"}', '$.p')`:                            -1,
		`abs(cast(json_extract('{"p":"1.005"}', '$.p') as decimal(16,2)))`: 1,
	} {
		ddl := "create table prc(a decimal(16,2) default (" + origin + "))"
		fresh := mustPlanWithContext(t, t.Context(), compiler, ddl).GetDdl().GetCreateTable().TableDef
		require.Equal(t, sign*101, fresh.Cols[0].Default.Expr.GetLit().GetDecimal64Val().GetA())
		_, _, err := RecoverTableDumpV1Bindings(compiler, fresh)
		require.ErrorContains(t, err, "cannot verify persisted expression bindings")
		old, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, fresh)
		require.NoError(t, err)
		require.NotNil(t, old)
		require.Equal(t, sign*100, old.Cols[0].Default.Expr.GetLit().GetDecimal64Val().GetA())
		require.True(t, mustAnalyzeDumpBindings(t, compiler, fresh, old))
		require.True(t, mustAnalyzeDumpBindings(t, compiler, old, old))
		old.Cols[0].Default.Expr.GetLit().GetDecimal64Val().A += 10
		_, err = AnalyzeTableDumpBindings(compiler, fresh, old)
		require.ErrorContains(t, err, "cannot verify bound default")
	}
}

// The original CREATE plans at 9f5b647537 and v4.2.9 have indistinguishable
// CAST IDs. Re-evaluate their actual saved trees at the DML boundary.
func TestStoredJSONDecimalUnknownProducer(t *testing.T) {
	data, err := os.ReadFile("testdata/json_decimal_generated_main.json")
	require.NoError(t, err)
	var fixtures []struct {
		SQL, Input string
		Table      []byte
	}
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 4)
	release := readJSONPrices(t)
	for _, fixture := range fixtures {
		t.Run(fixture.SQL, func(t *testing.T) {
			compiler := newTestCompiler(t, false)
			fresh := mustPlanWithContext(t, t.Context(), compiler, fixture.SQL).GetDdl().GetCreateTable().TableDef
			stored := new(pb.TableDef)
			require.NoError(t, stored.Unmarshal(fixture.Table))
			require.True(t, mustAnalyzeDumpBindings(t, compiler, fresh, stored))
			require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), compiler.GetProcess(), stored))
			for _, col := range stored.Cols[1:3] {
				checkHistoricalJSONDecimal(t, col.GeneratedCol.Expr, fixture.Input)
			}
		})
	}
	old := new(pb.TableDef)
	require.NoError(t, old.Unmarshal(release.Table))
	for _, col := range old.Cols[1:4] {
		checkHistoricalJSONDecimal(t, col.GeneratedCol.Expr, `"-1.005"`)
		// Only v4.2 accepts a second pair of quotes.
		checkHistoricalJSONDecimal(t, col.GeneratedCol.Expr, `"\"2.50\""`)
	}
}

func checkHistoricalJSONDecimal(t *testing.T, expr *pb.Expr, divergent string) {
	t.Helper()
	proc := testutil.NewPlanProcess(t)
	expr, err := newSelectBuilder(t).applyGeneratedColumnAssignmentCast(DeepCopyExpr(expr), false)
	require.NoError(t, err)
	exec := mustNewExecutor(t, proc, expr)
	defer exec.Free()
	for _, doc := range []string{`"2.00"`, "null", divergent} {
		input := jsonDecimalInput(t, proc, doc)
		out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
		if doc == divergent {
			require.ErrorContains(t, err, "ambiguous historical JSON to DECIMAL")
			continue
		}
		require.NoError(t, err)
		require.Equal(t, doc == "null", out.IsNull(0))
		if doc != "null" {
			if out.GetType().Oid == types.T_bool {
				require.True(t, vector.GetFixedAtWithTypeCheck[bool](out, 0))
			} else {
				require.Equal(t, map[int32]string{0: "2", 2: "2.00"}[out.GetType().Scale], formatDecimalResult(out))
			}
		}
	}
}

func TestStoredJSONDecimalWritePlans(t *testing.T) {
	fixture := readJSONPrices(t)
	old := new(pb.TableDef)
	require.NoError(t, old.Unmarshal(fixture.Table))
	freshWant := []string{"1000000000000000.01", "1000000000000000.02", "2.50", "-1.01"}
	for _, legacy := range []bool{true, false} {
		mode := "fresh"
		if legacy {
			mode = "v429"
		}
		t.Run(mode, func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table json_prices("+jsonPricesColumns+", k json, id int primary key)")
			source := mock.ctxt.tables["json_prices"]
			// The engine supplies both fields. Without the ordinary relation kind,
			// INSERT takes the internal index-table path.
			source.TableType = catalog.SystemOrdinaryRel
			source.Cols = append(source.Cols, MakeRowIdColDef())
			source.Name2ColIndex = make(map[string]int32)
			for i, col := range source.Cols {
				col.ColId = uint64(i + 1)
				source.Name2ColIndex[col.Name] = int32(i)
				if legacy && col.GeneratedCol != nil {
					col.GeneratedCol = FindColumn(old.Cols, col.Name).GeneratedCol
				}
			}
			for _, sql := range []string{
				"insert into json_prices(j,id) select k,id+1 from json_prices",
				"update json_prices set j=k",
			} {
				t.Run(sql, func(t *testing.T) {
					query := mustPlan(t, mock, sql).GetQuery()
					var implicit, explicit bool
					var conversions []*pb.Expr
					for _, node := range query.Nodes {
						for _, expr := range node.ProjectList {
							require.NoError(t, pb.VisitExprTree(expr, func(e *pb.Expr) error {
								if isJSONDecimalConversion(e) {
									conversions = append(conversions, e)
									if legacy {
										implicit = implicit || isCastOverload(e, 0)
										explicit = explicit || isCastOverload(e, 1)
										require.True(t, isCastOverload(e, 0) || isCastOverload(e, 1))
									} else {
										require.False(t, isCastOverload(e, 0) || isCastOverload(e, 1))
									}
								}
								return nil
							}))
						}
					}
					require.NotEmpty(t, conversions)
					require.Zero(t, len(conversions)%3)
					if legacy {
						require.True(t, implicit)
						require.True(t, explicit)
					}
					// Evaluate each planned write-side conversion against the v4.2.9
					// fixture inputs and compare against existing v4.2.9 rows vs fresh control.
					proc := testutil.NewPlanProcess(t)
					rows := len(fixture.Inputs)
					if legacy {
						// Last input (-1.005) diverges between v4.2.9 and pre-exact main.
						rows--
					}
					rawInput := jsonDecimalInput(t, proc, fixture.Inputs[:rows]...)
					colNames := []string{"a", "b", "c"}
					for idx, conv := range conversions {
						colName := colNames[idx%3]
						expr := DeepCopyExpr(conv)
						// Bind the conversion's ColRef directly to the single JSON vector.
						require.NoError(t, pb.VisitExprTree(expr, func(e *pb.Expr) error {
							if col := e.GetCol(); col != nil {
								col.RelPos, col.ColPos = 0, 0
							}
							return nil
						}))
						exec := mustNewExecutor(t, proc, expr)
						out, err := exec.Eval(proc, []*batch.Batch{rawInput}, nil)
						require.NoError(t, err)
						want := freshWant[:rows]
						if legacy {
							want = fixture.Rows[colName][:rows]
						}
						require.Len(t, want, rows)
						for row, expected := range want {
							require.False(t, out.IsNull(uint64(row)))
							if out.GetType().Oid == types.T_decimal128 {
								require.Equal(t, expected, vector.GetFixedAtWithTypeCheck[types.Decimal128](out, row).Format(2))
							} else {
								require.Equal(t, expected, vector.GetFixedAtWithTypeCheck[types.Decimal64](out, row).Format(2))
							}
						}
						exec.Free()
					}
				})
			}
		})
	}
}

// The serialized main (c7205d7eea) column has a CAST 1 inside a sum with
// DEFAULT(k). COPY must refresh the constant without changing the conversion.
func TestJSONDecimalAlterDefault(t *testing.T) {
	data, err := os.ReadFile("testdata/json_decimal_replay.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	for _, tc := range []struct {
		clause, name, want string
		released           bool
	}{
		{"rename column a to price", "price", "2.24", false},
		{"rename column a to price, add column id int primary key auto_increment", "price", "2.24", false},
		{"change a price decimal(16,2) as (cast(j as decimal(16,2)) + default(k)) stored, alter column k set default 2", "price", "3.24", false},
		{"alter column k set default 2", "a", "3.24", false},
		{"modify k int default 2", "a", "3.24", true},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			source := new(pb.TableDef)
			require.NoError(t, source.Unmarshal(fixtures["generated"]))
			mock := newCheckAlterOptimizer(t, source.Createsql)
			mock.ctxt.tables[source.Name] = source
			if tc.released {
				pinReleasedJSONDecimal(source.Cols[2].GeneratedCol.Expr)
			}
			alter := mustPlan(t, mock, "alter table prc algorithm=copy, "+tc.clause).GetDdl().GetAlterTable()
			ctx, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, alter.CopyTableDef)
			require.NoError(t, err)
			mock.ctxt.SetContext(ctx)
			rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
			if tc.want == "3.24" {
				require.Len(t, alter.CopyTableDef.Indexes, 1)
				require.False(t, alter.Options.SkipIndexesCopy[alter.CopyTableDef.Indexes[0].IndexName])
			}
			proc := testutil.NewPlanProcess(t)
			for _, table := range []*pb.TableDef{alter.CopyTableDef, rebuilt} {
				expr := FindColumn(table.Cols, tc.name).GeneratedCol.Expr
				exec := mustNewExecutor(t, proc, DeepCopyExpr(expr))
				defer exec.Free()
				for _, doc := range []string{`"1.234999999999999999"`, `"-1.005"`} {
					input := jsonDecimalInput(t, proc, doc)
					out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
					if doc == `"-1.005"` && !tc.released {
						require.ErrorContains(t, err, "ambiguous historical JSON to DECIMAL")
						continue
					}
					require.NoError(t, err)
					want := tc.want
					if doc == `"-1.005"` {
						want = "1.00"
					}
					require.Equal(t, want, formatDecimalResult(out))
				}
			}
		})
	}
}

// TableDefs serialized by main f2985ad0f6 before exact JSON decimal binding.
func TestJSONDecimalRetainedClauses(t *testing.T) {
	data, err := os.ReadFile("testdata/json_decimal_replay.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	for _, tc := range []struct{ fixture, clause, want string }{
		{"dependent", "modify k bigint", "2.24"},
		{"dependent", "change k n bigint", "default expression of column 'a' depends on it"},
		{"check", "modify k bigint", "true"},
		{"check", "change k n bigint", "true"},
		{"default", "modify a decimal(16,2) default (cast(j as decimal(16,2))) comment 'price'", "1.24"},
		{"default", "change a price decimal(22,2) default (cast(j as decimal(16,2)))", "1.24"},
		{"default", "modify a decimal(16,2) default (cast(j as decimal(16,2)) + 1)", "2.23"},
		{"check", "modify k bigint, drop check ck, add constraint ck check (cast(j as decimal(16,2)) = 1.23 and k > 0)", "true"},
	} {
		t.Run(tc.fixture+"/"+tc.clause, func(t *testing.T) {
			source := new(pb.TableDef)
			require.NoError(t, source.Unmarshal(fixtures[tc.fixture]))
			mock := newCheckAlterOptimizer(t, source.Createsql)
			mock.ctxt.tables[source.Name] = source
			sql := "alter table prc algorithm=copy, " + tc.clause
			if tc.fixture == "dependent" && tc.clause == "change k n bigint" {
				_, err := runOneStmt(mock, t, sql)
				require.ErrorContains(t, err, tc.want)
				return
			}
			alter := mustPlan(t, mock, sql).GetDdl().GetAlterTable()
			ctx, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, alter.CopyTableDef)
			require.NoError(t, err)
			mock.ctxt.SetContext(ctx)
			rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
			proc := testutil.NewPlanProcess(t)
			input := jsonDecimalInput(t, proc, `"1.234999999999999999"`)
			if tc.fixture != "default" {
				require.Equal(t, int32(types.T_int64), rebuilt.Cols[1].Typ.Id)
				k := vector.NewVec(types.T_int64.ToType(), proc.Mp())
				input.Vecs = append(input.Vecs, k)
				require.NoError(t, vector.AppendFixed(k, int64(1), false, proc.Mp()))
			}
			var expr *pb.Expr
			if tc.fixture == "check" {
				expr = rebuilt.Checks[0].Check
			} else {
				expr = rebuilt.Cols[2].Default.Expr
			}
			exec := mustNewExecutor(t, proc, DeepCopyExpr(expr))
			defer exec.Free()
			out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			if tc.fixture == "check" {
				require.Equal(t, tc.want, fmt.Sprint(vector.GetFixedAtWithTypeCheck[bool](out, 0)))
			} else {
				require.Equal(t, tc.want, formatDecimalResult(out))
			}
		})
	}
}

type foldedJSONDecimalFixture struct {
	label string
	decl  string
	table []byte
}

func loadFoldedJSONDecimalFixtures(t *testing.T) []foldedJSONDecimalFixture {
	t.Helper()
	var cases []foldedJSONDecimalFixture
	{
		data, err := os.ReadFile("testdata/json_decimal_pre_exact.json")
		require.NoError(t, err)
		var items []struct {
			SQL  string
			Base []byte
		}
		require.NoError(t, json.Unmarshal(data, &items))
		for i, item := range items {
			decl := strings.TrimSuffix(strings.SplitN(item.SQL, "prc(a ", 2)[1], ")")
			cases = append(cases, foldedJSONDecimalFixture{
				label: fmt.Sprintf("pre_exactBase%d", i),
				decl:  decl,
				table: item.Base,
			})
		}
	}
	{
		data, err := os.ReadFile("testdata/json_decimal_defaults.json")
		require.NoError(t, err)
		var items []struct {
			SQL, Name     string
			Release, Base []byte
		}
		require.NoError(t, json.Unmarshal(data, &items))
		for i, item := range items {
			decl := strings.TrimSuffix(strings.SplitN(item.SQL, "prc(a ", 2)[1], ")")
			cases = append(cases,
				foldedJSONDecimalFixture{label: fmt.Sprintf("defaultsRelease%d", i), decl: decl, table: item.Release},
				foldedJSONDecimalFixture{label: fmt.Sprintf("defaultsBase%d", i), decl: decl, table: item.Base},
			)
		}
	}
	{
		data, err := os.ReadFile("testdata/json_decimal_replay.json")
		require.NoError(t, err)
		var items map[string][]byte
		require.NoError(t, json.Unmarshal(data, &items))
		for _, item := range []struct{ label, decl string }{
			{"explicit", `decimal(24,0) default (cast(cast('"1e24"' as json) as decimal(24,0)))`},
			{"implicit", `decimal(24,0) default (json_extract('{"p":"1e24"}', '$.p'))`},
			{"nested", `decimal(24,0) default (abs(cast(cast('"-1e24"' as json) as decimal(24,0))))`},
		} {
			cases = append(cases, foldedJSONDecimalFixture{
				label: item.label,
				decl:  item.decl,
				table: items[item.label],
			})
		}
	}
	require.Len(t, cases, 14)
	return cases
}

func formatDefaultEvalResult(out *vector.Vector) string {
	switch out.GetType().Oid {
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return formatDecimalResult(out)
	case types.T_float64:
		return strconv.FormatFloat(vector.GetFixedAtWithTypeCheck[float64](out, 0), 'g', -1, 64)
	case types.T_float32:
		return strconv.FormatFloat(float64(vector.GetFixedAtWithTypeCheck[float32](out, 0)), 'g', -1, 32)
	default:
		return out.GetStringAt(0)
	}
}

func evalDefaultAssignmentValue(t *testing.T, col *pb.ColDef, proc *process.Process) string {
	t.Helper()
	expr, err := getDefaultExprForAssignment(t.Context(), col, "tpch", proc, false)
	require.NoError(t, err)
	exec := mustNewExecutor(t, proc, DeepCopyExpr(expr))
	defer exec.Free()
	out, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.False(t, out.IsNull(0))
	return formatDefaultEvalResult(out)
}

func prepareSerializedFoldedTable(t *testing.T, raw []byte, decl string) (*MockOptimizer, *pb.TableDef) {
	t.Helper()
	mock := newCheckAlterOptimizer(t, "create table prc(a decimal(16,2))")
	proc := mock.ctxt.GetProcess()
	def := new(pb.TableDef)
	require.NoError(t, def.Unmarshal(raw))
	def.TblId = 25387
	def.TableType = catalog.SystemOrdinaryRel
	def.Createsql = "create table prc(a " + decl + ")"
	def.Name2ColIndex = make(map[string]int32)
	for i, col := range def.Cols {
		col.ColId = uint64(i + 1)
		def.Name2ColIndex[col.Name] = int32(i)
	}
	require.NoError(t, MigrateLegacyFloatStringTableDef(&mock.ctxt, def))
	require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), proc, def))
	mock.ctxt.tables[def.Name] = def
	return mock, def
}

// Verify all 14 authentic serialized folded historical defaults (pre-exact main,
// v4.2.9 release, and 1e24 overflow fixtures) preserve their stored literal
// across COPY/INPLACE MODIFY, CHANGE, rename, comment, and unrelated ALTER,
// while fresh replacement defaults bind under exact decimal semantics.
func TestJSONDecimalFoldedDefaultAlter(t *testing.T) {
	cases := loadFoldedJSONDecimalFixtures(t)
	for _, f := range cases {
		for _, op := range []string{"copy", "rename", "inplace_modify", "inplace_change", "control", "replace"} {
			t.Run(f.label+"/"+op, func(t *testing.T) {
				mock, def := prepareSerializedFoldedTable(t, f.table, f.decl)
				proc := mock.ctxt.GetProcess()
				lit := def.Cols[0].Default.Expr.GetLit()
				require.NotNil(t, lit, "fixture must exercise a folded literal default")
				require.Nil(t, lit.GetSrc(), "folded decimal literal carries no Src")
				before := evalDefaultAssignmentValue(t, def.Cols[0], proc)

				colTypeDecl := strings.SplitN(f.decl, " default", 2)[0]
				var action string
				switch op {
				case "copy":
					action = "algorithm=copy, modify a " + f.decl + " comment 'price'"
				case "rename":
					action = "algorithm=copy, change a price " + f.decl
				case "inplace_modify":
					action = "algorithm=inplace, modify a " + f.decl + " comment 'price'"
				case "inplace_change":
					action = "algorithm=inplace, change a a " + f.decl + " comment 'price'"
				case "control":
					action = "algorithm=copy, add column k int"
				case "replace":
					action = "algorithm=copy, modify a " + colTypeDecl + ` default (cast(cast('"2.004999999999999999"' as json) as decimal(16,2)))`
				}
				alter := mustPlan(t, mock, "alter table prc "+action).GetDdl().GetAlterTable()
				require.NotNil(t, alter.CopyTableDef)

				tables := []*pb.TableDef{alter.CopyTableDef}
				if op != "inplace_modify" && op != "inplace_change" {
					ctx, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), def, alter.CopyTableDef)
					require.NoError(t, err)
					mock.ctxt.SetContext(ctx)
					rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
					tables = append(tables, rebuilt)
				}
				colName := "a"
				if op == "rename" {
					colName = "price"
				}
				for _, tbl := range tables {
					col := FindColumn(tbl.Cols, colName)
					require.NotNil(t, col)
					got := evalDefaultAssignmentValue(t, col, proc)
					if op == "replace" {
						want := "2.00"
						if col.Typ.Scale == 0 {
							want = "2"
						}
						require.Equal(t, want, got)
					} else {
						require.Equal(t, before, got)
					}
				}
			})
		}
	}
}

// Verify type-change retargeting and range/domain validation when repeating an
// unchanged folded historical JSON decimal default in MODIFY or CHANGE.
func TestJSONDecimalFoldedDefaultRetarget(t *testing.T) {
	cases := loadFoldedJSONDecimalFixtures(t)
	byLabel := make(map[string]foldedJSONDecimalFixture, len(cases))
	for _, c := range cases {
		byLabel[c.label] = c
	}

	type retargetCase struct {
		name      string
		fixture   string
		clause    string
		colName   string
		want      string
		wantScale int32
		wantErr   string
		notNull   bool
	}
	pre0 := byLabel["pre_exactBase0"]
	pre3 := byLabel["pre_exactBase3"]
	exp := byLabel["explicit"]
	imp := byLabel["implicit"]
	nes := byLabel["nested"]

	tests := []retargetCase{
		{
			name:      "widen_decimal64_to_decimal128",
			fixture:   "pre_exactBase0",
			clause:    "algorithm=copy, modify a decimal(22,2) " + strings.SplitN(pre0.decl, " ", 2)[1],
			colName:   "a",
			want:      "1.01",
			wantScale: 2,
		},
		{
			name:      "rename_and_widen_precision_same_scale",
			fixture:   "pre_exactBase0",
			clause:    "algorithm=copy, change a price decimal(22,2) " + strings.SplitN(pre0.decl, " ", 2)[1],
			colName:   "price",
			want:      "1.01",
			wantScale: 2,
		},
		{
			name:      "rename_and_widen_scale_rebinds_fresh",
			fixture:   "pre_exactBase0",
			clause:    "algorithm=copy, change a price decimal(22,4) " + strings.SplitN(pre0.decl, " ", 2)[1],
			colName:   "price",
			want:      "1.0000",
			wantScale: 4,
		},
		{
			name:      "not_null_preserves_literal",
			fixture:   "pre_exactBase0",
			clause:    "algorithm=copy, modify a decimal(16,2) not null " + strings.SplitN(pre0.decl, " ", 2)[1],
			colName:   "a",
			want:      "1.01",
			wantScale: 2,
			notNull:   true,
		},
		{
			name:      "unsigned_positive_preserved",
			fixture:   "pre_exactBase0",
			clause:    "algorithm=copy, modify a decimal(16,2) unsigned " + strings.SplitN(pre0.decl, " ", 2)[1],
			colName:   "a",
			want:      "1.01",
			wantScale: 2,
		},
		{
			name:    "unsigned_negative_rejected",
			fixture: "pre_exactBase3",
			clause:  "algorithm=copy, modify a decimal(16,2) unsigned " + strings.SplitN(pre3.decl, " ", 2)[1],
			wantErr: "Invalid default value",
		},
		{
			name:    "explicit_cast_to_varchar_rebinds_fresh",
			fixture: "pre_exactBase0",
			clause:  "algorithm=copy, modify a varchar(16) " + strings.SplitN(pre0.decl, " ", 2)[1],
			colName: "a",
			want:    "1.00",
		},
		{
			name:    "explicit_cast_to_narrow_varchar_rejected",
			fixture: "pre_exactBase0",
			clause:  "algorithm=copy, modify a varchar(2) " + strings.SplitN(pre0.decl, " ", 2)[1],
			wantErr: "Invalid default value",
		},
		{
			name:      "widen_explicit_overflow_preserved",
			fixture:   "explicit",
			clause:    "algorithm=copy, modify a decimal(30,0) " + strings.SplitN(exp.decl, " ", 2)[1],
			colName:   "a",
			want:      "999999999999999983222784",
			wantScale: 0,
		},
		{
			name:      "widen_implicit_overflow_preserved",
			fixture:   "implicit",
			clause:    "algorithm=copy, modify a decimal(30,0) " + strings.SplitN(imp.decl, " ", 2)[1],
			colName:   "a",
			want:      "999999999999999983222784",
			wantScale: 0,
		},
		{
			name:      "widen_nested_overflow_preserved",
			fixture:   "nested",
			clause:    "algorithm=copy, modify a decimal(30,0) " + strings.SplitN(nes.decl, " ", 2)[1],
			colName:   "a",
			want:      "999999999999999983222784",
			wantScale: 0,
		},
		{
			name:    "narrow_explicit_same_scale_overflow_rejected",
			fixture: "explicit",
			clause:  "algorithm=copy, modify a decimal(16,0) " + strings.SplitN(exp.decl, " ", 2)[1],
			wantErr: "beyond the range",
		},
		{
			name:    "narrow_explicit_scale_change_overflow_rejected",
			fixture: "explicit",
			clause:  "algorithm=copy, modify a decimal(16,2) " + strings.SplitN(exp.decl, " ", 2)[1],
			wantErr: "DECIMAL128",
		},
		{
			name:    "narrow_implicit_same_scale_overflow_rejected",
			fixture: "implicit",
			clause:  "algorithm=copy, modify a decimal(16,0) " + strings.SplitN(imp.decl, " ", 2)[1],
			wantErr: "beyond the range",
		},
		{
			name:    "narrow_implicit_overflow_rejected",
			fixture: "implicit",
			clause:  "algorithm=copy, modify a decimal(16,2) " + strings.SplitN(imp.decl, " ", 2)[1],
			wantErr: "Decimal64",
		},
		{
			name:    "narrow_nested_same_scale_overflow_rejected",
			fixture: "nested",
			clause:  "algorithm=copy, modify a decimal(16,0) " + strings.SplitN(nes.decl, " ", 2)[1],
			wantErr: "beyond the range",
		},
		{
			name:    "narrow_nested_scale_change_overflow_rejected",
			fixture: "nested",
			clause:  "algorithm=copy, modify a decimal(16,2) " + strings.SplitN(nes.decl, " ", 2)[1],
			wantErr: "DECIMAL128",
		},
		{
			name:    "implicit_to_varchar_rebinds_json_as_text",
			fixture: "implicit",
			clause:  "algorithm=copy, modify a varchar(32) " + strings.SplitN(imp.decl, " ", 2)[1],
			colName: "a",
			want:    `1e24`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := byLabel[tc.fixture]
			mock, def := prepareSerializedFoldedTable(t, f.table, f.decl)
			proc := mock.ctxt.GetProcess()
			sql := "alter table prc " + tc.clause
			if tc.wantErr != "" {
				_, err := runOneStmt(mock, t, sql)
				require.Error(t, err)
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			alter := mustPlan(t, mock, sql).GetDdl().GetAlterTable()
			require.NotNil(t, alter.CopyTableDef)
			ctx, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), def, alter.CopyTableDef)
			require.NoError(t, err)
			mock.ctxt.SetContext(ctx)
			rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
			for _, tbl := range []*pb.TableDef{alter.CopyTableDef, rebuilt} {
				col := FindColumn(tbl.Cols, tc.colName)
				require.NotNil(t, col)
				if tc.notNull {
					require.False(t, col.Default.NullAbility)
				}
				if col.Typ.Id == int32(types.T_decimal64) || col.Typ.Id == int32(types.T_decimal128) {
					require.Equal(t, tc.wantScale, col.Typ.Scale)
				}
				require.Equal(t, tc.want, evalDefaultAssignmentValue(t, col, proc))
			}
		})
	}
}

// Verify that folded and non-folded explicit or nested JSON-to-DECIMAL defaults
// never reuse a post-assignment value rounded to the old column's scale when
// ALTER changes the column scale or type family (widen, narrow double-rounding,
// VARCHAR/CHAR/TEXT/DOUBLE, or signed-to-UNSIGNED sign loss), while keeping
// lossless same-type and same-scale DECIMAL preservation intact.
func TestJSONDecimalDefaultScaleAndTypeRetarget(t *testing.T) {
	t.Run("folded", func(t *testing.T) {
		type foldedCase struct {
			name    string
			create  string
			alter   string
			fresh   string
			col     string
			wantErr string
			inplace bool
		}
		cases := []foldedCase{
			{
				name:   "explicit_widen_scale",
				create: `create table prc(a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				alter:  `alter table prc algorithm=copy, modify a decimal(20,5) default (cast(cast('"1.23456"' as json) as decimal(20,5)))`,
				fresh:  `create table prc2(a decimal(20,5) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				col:    "a",
			},
			{
				name:   "explicit_rename_widen_scale",
				create: `create table prc(a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				alter:  `alter table prc algorithm=copy, change a price decimal(20,5) default (cast(cast('"1.23456"' as json) as decimal(20,5)))`,
				fresh:  `create table prc2(price decimal(20,5) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				col:    "price",
			},
			{
				name:    "explicit_same_type_comment_inplace",
				create:  `create table prc(a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				alter:   `alter table prc algorithm=inplace, modify a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5))) comment 'price'`,
				fresh:   `create table prc2(a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				col:     "a",
				inplace: true,
			},
			{
				name:   "nested_abs_widen_scale",
				create: `create table prc(a decimal(16,2) default (abs(cast(cast('"1.23456"' as json) as decimal(20,5)))))`,
				alter:  `alter table prc algorithm=copy, modify a decimal(20,5) default (abs(cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				fresh:  `create table prc2(a decimal(20,5) default (abs(cast(cast('"1.23456"' as json) as decimal(20,5)))))`,
				col:    "a",
			},
			{
				name:   "explicit_narrow_scale_no_double_round",
				create: `create table prc(a decimal(16,2) default (cast(cast('"1.2456"' as json) as decimal(20,4))))`,
				alter:  `alter table prc algorithm=copy, modify a decimal(16,1) default (cast(cast('"1.2456"' as json) as decimal(20,4)))`,
				fresh:  `create table prc2(a decimal(16,1) default (cast(cast('"1.2456"' as json) as decimal(20,4))))`,
				col:    "a",
			},
			{
				name:   "explicit_to_varchar",
				create: `create table prc(a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				alter:  `alter table prc algorithm=copy, modify a varchar(20) default (cast(cast('"1.23456"' as json) as decimal(20,5)))`,
				fresh:  `create table prc2(a varchar(20) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				col:    "a",
			},
			{
				name:   "explicit_to_char",
				create: `create table prc(a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				alter:  `alter table prc algorithm=copy, modify a char(20) default (cast(cast('"1.23456"' as json) as decimal(20,5)))`,
				fresh:  `create table prc2(a char(20) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				col:    "a",
			},
			{
				name:   "explicit_to_text",
				create: `create table prc(a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				alter:  `alter table prc algorithm=copy, modify a text default (cast(cast('"1.23456"' as json) as decimal(20,5)))`,
				fresh:  `create table prc2(a text default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				col:    "a",
			},
			{
				name:   "explicit_to_double",
				create: `create table prc(a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				alter:  `alter table prc algorithm=copy, modify a double default (cast(cast('"1.23456"' as json) as decimal(20,5)))`,
				fresh:  `create table prc2(a double default (cast(cast('"1.23456"' as json) as decimal(20,5))))`,
				col:    "a",
			},
			{
				name:    "explicit_negative_subcent_to_unsigned_rejected",
				create:  `create table prc(a decimal(16,2) default (cast(cast('"-0.001"' as json) as decimal(20,5))))`,
				alter:   `alter table prc algorithm=copy, modify a decimal(16,2) unsigned default (cast(cast('"-0.001"' as json) as decimal(20,5)))`,
				wantErr: "Invalid default value",
			},
			{
				name:    "implicit_negative_subcent_to_unsigned_rejected",
				create:  `create table prc(a decimal(16,2) default (cast('"-0.001"' as json)))`,
				alter:   `alter table prc algorithm=copy, modify a decimal(16,2) unsigned default (cast('"-0.001"' as json))`,
				wantErr: "Invalid default value",
			},
			{
				name:   "lower_expr_scale_to_varchar_no_trailing_zeros",
				create: `create table prc(a decimal(16,4) default (cast(cast('"1.23"' as json) as decimal(16,2))))`,
				alter:  `alter table prc algorithm=copy, modify a varchar(20) default (cast(cast('"1.23"' as json) as decimal(16,2)))`,
				fresh:  `create table prc2(a varchar(20) default (cast(cast('"1.23"' as json) as decimal(16,2))))`,
				col:    "a",
			},
			{
				name:   "lower_expr_scale_same_col_scale_widen_precision",
				create: `create table prc(a decimal(16,4) default (cast(cast('"1.23"' as json) as decimal(16,2))))`,
				alter:  `alter table prc algorithm=copy, modify a decimal(20,4) default (cast(cast('"1.23"' as json) as decimal(16,2)))`,
				fresh:  `create table prc2(a decimal(20,4) default (cast(cast('"1.23"' as json) as decimal(16,2))))`,
				col:    "a",
			},
			{
				name:   "float_outer_expr_widen_scale",
				create: `create table prc(a decimal(16,2) default (cast(cast('"1.23456"' as json) as decimal(20,5)) + 0e0))`,
				alter:  `alter table prc algorithm=copy, modify a decimal(20,5) default (cast(cast('"1.23456"' as json) as decimal(20,5)) + 0e0)`,
				fresh:  `create table prc2(a decimal(20,5) default (cast(cast('"1.23456"' as json) as decimal(20,5)) + 0e0))`,
				col:    "a",
			},
			{
				name:   "default_bind_type_sensitive_to_unsigned",
				create: `create table prc(a decimal(16,2) default (cast(cast('"1.00"' as json) as decimal(16,2)) + 0.004 + 0.004))`,
				alter:  `alter table prc algorithm=copy, modify a decimal(16,2) unsigned default (cast(cast('"1.00"' as json) as decimal(16,2)) + 0.004 + 0.004)`,
				fresh:  `create table prc2(a decimal(16,2) unsigned default (cast(cast('"1.00"' as json) as decimal(16,2)) + 0.004 + 0.004))`,
				col:    "a",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mock := newCheckAlterOptimizer(t, tc.create)
				proc := mock.ctxt.GetProcess()
				def := mock.ctxt.tables["prc"]
				def.Name2ColIndex = make(map[string]int32)
				for i, col := range def.Cols {
					col.ColId = uint64(i + 1)
					def.Name2ColIndex[col.Name] = int32(i)
				}
				if tc.wantErr != "" {
					_, err := runOneStmt(mock, t, tc.alter)
					require.Error(t, err)
					require.ErrorContains(t, err, tc.wantErr)
					return
				}
				freshDef := mustPlan(t, mock, tc.fresh).GetDdl().GetCreateTable().TableDef
				want := evalDefaultAssignmentValue(t, FindColumn(freshDef.Cols, tc.col), proc)

				alter := mustPlan(t, mock, tc.alter).GetDdl().GetAlterTable()
				require.NotNil(t, alter.CopyTableDef)
				tables := []*pb.TableDef{alter.CopyTableDef}
				if !tc.inplace {
					ctx, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), def, alter.CopyTableDef)
					require.NoError(t, err)
					mock.ctxt.SetContext(ctx)
					rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
					tables = append(tables, rebuilt)
				}
				for _, tbl := range tables {
					col := FindColumn(tbl.Cols, tc.col)
					require.NotNil(t, col)
					require.Equal(t, want, evalDefaultAssignmentValue(t, col, proc))
				}
			})
		}
	})

	t.Run("non_folded", func(t *testing.T) {
		pinLegacyOverload := func(expr *pb.Expr, overload int32) {
			_ = pb.VisitExprTree(expr, func(node *pb.Expr) error {
				if isJSONDecimalConversion(node) {
					node.GetF().Func.Obj = function.EncodeOverloadID(function.CAST, overload)
				}
				return nil
			})
		}
		evalRowDefault := func(t *testing.T, tbl *pb.TableDef, colName, doc string, kVal *int64) string {
			t.Helper()
			proc := testutil.NewPlanProcess(t)
			col := FindColumn(tbl.Cols, colName)
			require.NotNil(t, col)
			input := batch.NewWithSize(len(tbl.Cols))
			input.SetRowCount(1)
			defer input.Clean(proc.Mp())
			for i, c := range tbl.Cols {
				switch c.Name {
				case "j":
					jb, err := types.ParseStringToByteJson(doc)
					require.NoError(t, err)
					raw, err := jb.Marshal()
					require.NoError(t, err)
					v := vector.NewVec(types.T_json.ToType(), proc.Mp())
					require.NoError(t, vector.AppendBytes(v, raw, false, proc.Mp()))
					input.Vecs[i] = v
				case "k":
					v := vector.NewVec(types.T_int32.ToType(), proc.Mp())
					kv := int32(0)
					if kVal != nil {
						kv = int32(*kVal)
					}
					require.NoError(t, vector.AppendFixed(v, kv, false, proc.Mp()))
					input.Vecs[i] = v
				default:
					v := vector.NewConstNull(types.T(c.Typ.Id).ToType(), 1, proc.Mp())
					input.Vecs[i] = v
				}
			}
			exec := mustNewExecutor(t, proc, DeepCopyExpr(col.Default.Expr))
			defer exec.Free()
			out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.False(t, out.IsNull(0))
			return formatDefaultEvalResult(out)
		}

		type nonFoldedCase struct {
			name       string
			create     string
			alter      string
			col        string
			overload   int32
			doc        string
			kVal       *int64
			want       string
			wantLegacy bool
			inplace    bool
		}
		one := int64(1)
		cases := []nonFoldedCase{
			{
				name:       "explicit_wider_same_type_preserves_legacy",
				create:     `create table prc(j json, a decimal(16,2) default (cast(j as decimal(20,5))))`,
				alter:      `alter table prc algorithm=inplace, modify a decimal(16,2) default (cast(j as decimal(20,5))) comment 'price'`,
				col:        "a",
				overload:   1,
				doc:        `"1.23456"`,
				want:       "1.23",
				wantLegacy: true,
				inplace:    true,
			},
			{
				name:       "explicit_widen_scale_rebinds_losslessly",
				create:     `create table prc(j json, a decimal(16,2) default (cast(j as decimal(20,5))))`,
				alter:      `alter table prc algorithm=copy, modify a decimal(20,5) default (cast(j as decimal(20,5)))`,
				col:        "a",
				overload:   1,
				doc:        `"1.23456"`,
				want:       "1.23456",
				wantLegacy: false,
			},
			{
				name:       "explicit_narrow_scale_no_double_round",
				create:     `create table prc(j json, a decimal(16,2) default (cast(j as decimal(20,4))))`,
				alter:      `alter table prc algorithm=copy, modify a decimal(16,1) default (cast(j as decimal(20,4)))`,
				col:        "a",
				overload:   1,
				doc:        `"1.2456"`,
				want:       "1.2",
				wantLegacy: false,
			},
			{
				name:       "explicit_to_varchar_rebinds_losslessly",
				create:     `create table prc(j json, a decimal(16,2) default (cast(j as decimal(20,5))))`,
				alter:      `alter table prc algorithm=copy, modify a varchar(20) default (cast(j as decimal(20,5)))`,
				col:        "a",
				overload:   1,
				doc:        `"1.23456"`,
				want:       "1.23456",
				wantLegacy: false,
			},
			{
				name:       "explicit_to_double_rebinds_losslessly",
				create:     `create table prc(j json, a decimal(16,2) default (cast(j as decimal(20,5))))`,
				alter:      `alter table prc algorithm=copy, modify a double default (cast(j as decimal(20,5)))`,
				col:        "a",
				overload:   1,
				doc:        `"1.23456"`,
				want:       "1.23456",
				wantLegacy: false,
			},
			{
				name:       "dependent_same_scale_widen_preserves_legacy_without_replay_error",
				create:     `create table prc(j json, k int, a decimal(16,2) default (cast(j as decimal(16,2)) + k))`,
				alter:      `alter table prc algorithm=copy, modify a decimal(22,2) default (cast(j as decimal(16,2)) + k)`,
				col:        "a",
				overload:   1,
				doc:        `"1.234999999999999999"`,
				kVal:       &one,
				want:       "2.24",
				wantLegacy: true,
			},
			{
				name:       "dependent_scale_change_rebinds_without_replay_error",
				create:     `create table prc(j json, k int, a decimal(16,2) default (cast(j as decimal(16,2)) + k))`,
				alter:      `alter table prc algorithm=copy, modify a decimal(20,5) default (cast(j as decimal(16,2)) + k)`,
				col:        "a",
				overload:   1,
				doc:        `"1.234999999999999999"`,
				kVal:       &one,
				want:       "2.23000",
				wantLegacy: false,
			},
			{
				name:       "implicit_same_type_preserves_legacy",
				create:     `create table prc(j json, a decimal(16,2) default (j))`,
				alter:      `alter table prc algorithm=copy, modify a decimal(16,2) default (j) comment 'price'`,
				col:        "a",
				overload:   0,
				doc:        `"1.234999999999999999"`,
				want:       "1.24",
				wantLegacy: true,
			},
			{
				name:       "implicit_widen_precision_rebinds_without_old_overflow_wrapper",
				create:     `create table prc(j json, a decimal(16,2) default (j))`,
				alter:      `alter table prc algorithm=copy, modify a decimal(22,2) default (j)`,
				col:        "a",
				overload:   0,
				doc:        `"100000000000000.01"`,
				want:       "100000000000000.01",
				wantLegacy: false,
			},
			{
				name:       "implicit_widen_scale_rebinds",
				create:     `create table prc(j json, a decimal(16,2) default (j))`,
				alter:      `alter table prc algorithm=copy, modify a decimal(20,5) default (j)`,
				col:        "a",
				overload:   0,
				doc:        `"1.23456"`,
				want:       "1.23456",
				wantLegacy: false,
			},
			{
				name:       "add_column_first_remaps_colpos_and_preserves_legacy",
				create:     `create table prc(j json, a decimal(16,2) default (cast(j as decimal(16,2))))`,
				alter:      `alter table prc algorithm=copy, add column x int first, modify a decimal(16,2) default (cast(j as decimal(16,2)))`,
				col:        "a",
				overload:   1,
				doc:        `"1.234999999999999999"`,
				want:       "1.24",
				wantLegacy: true,
			},
			{
				name:       "explicit_wider_same_scale_precision_change_rebinds_without_old_wrapper",
				create:     `create table prc(j json, a decimal(16,2) default (cast(j as decimal(20,5))))`,
				alter:      `alter table prc algorithm=copy, modify a decimal(22,2) default (cast(j as decimal(20,5)))`,
				col:        "a",
				overload:   1,
				doc:        `"1.23456"`,
				want:       "1.23",
				wantLegacy: false,
			},
			{
				name:       "explicit_to_unsigned_same_scale_preserves_legacy",
				create:     `create table prc(j json, a decimal(16,2) default (cast(j as decimal(16,2))))`,
				alter:      `alter table prc algorithm=copy, modify a decimal(16,2) unsigned default (cast(j as decimal(16,2)))`,
				col:        "a",
				overload:   1,
				doc:        `"1.234999999999999999"`,
				want:       "1.24",
				wantLegacy: true,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mock := newCheckAlterOptimizer(t, tc.create)
				def := mock.ctxt.tables["prc"]
				def.Name2ColIndex = make(map[string]int32)
				for i, col := range def.Cols {
					col.ColId = uint64(i + 1)
					def.Name2ColIndex[col.Name] = int32(i)
				}
				pinLegacyOverload(FindColumn(def.Cols, "a").Default.Expr, tc.overload)
				require.True(t, hasLegacyJSONDecimalCast(FindColumn(def.Cols, "a").Default.Expr))

				alter := mustPlan(t, mock, tc.alter).GetDdl().GetAlterTable()
				require.NotNil(t, alter.CopyTableDef)
				tables := []*pb.TableDef{alter.CopyTableDef}
				if !tc.inplace {
					ctx, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), def, alter.CopyTableDef)
					require.NoError(t, err)
					mock.ctxt.SetContext(ctx)
					rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
					tables = append(tables, rebuilt)
				}
				for _, tbl := range tables {
					col := FindColumn(tbl.Cols, tc.col)
					require.NotNil(t, col)
					require.Equal(t, tc.wantLegacy, hasLegacyJSONDecimalCast(col.Default.Expr))
					require.Equal(t, tc.want, evalRowDefault(t, tbl, tc.col, tc.doc, tc.kVal))
				}
			})
		}
	})
}

func TestStoredViewJSONDecimalV429(t *testing.T) {
	data, err := os.ReadFile("testdata/json_decimal_view_v429.json")
	require.NoError(t, err)
	var fixture struct {
		Commit       string
		TableSQL     string
		ViewSQL      string
		ViewDef      string
		ViewTableDef []byte
		Inputs       []string
		Rows         map[string][]string
	}
	require.NoError(t, json.Unmarshal(data, &fixture))
	require.Equal(t, "6c05e42f9f660a207077b050b8ec285ccf3f8103", fixture.Commit)
	require.NotContains(t, fixture.ViewDef, "exact_json_decimal")

	releasedTableDef := new(pb.TableDef)
	require.NoError(t, releasedTableDef.Unmarshal(fixture.ViewTableDef))
	require.Equal(t, fixture.ViewDef, releasedTableDef.GetViewSql().GetView())

	compiler := newTestCompiler(t, false)
	compiler.GetAccountIdFunc = func() (uint32, error) { return 42, nil }
	baseTable := mustPlanWithContext(t, t.Context(), compiler, fixture.TableSQL).GetDdl().GetCreateTable().GetTableDef()
	baseTable.Name = "json_prices"
	baseTable.TableType = catalog.SystemOrdinaryRel
	baseTable.TblId = 9001
	compiler.tables["json_prices"] = baseTable
	compiler.objects["json_prices"] = &ObjectRef{SchemaName: "tpch", ObjName: "json_prices", Obj: int64(baseTable.TblId)}

	registerView := func(name string, def *pb.TableDef) {
		t.Helper()
		cloned := DeepCopyTableDef(def, true)
		cloned.Name = name
		cloned.TableType = catalog.SystemViewRel
		cloned.TblId = uint64(9100 + len(compiler.tables))
		compiler.tables[name] = cloned
		compiler.objects[name] = &ObjectRef{SchemaName: "tpch", ObjName: name, Obj: int64(cloned.TblId)}
	}
	buildViewWithRootSQL := func(ctx context.Context, sql string) *Plan {
		t.Helper()
		prevCtx := compiler.GetContext()
		compiler.SetContext(ctx)
		defer compiler.SetContext(prevCtx)
		carrier := &rootSQLCompilerContext{MockCompilerContext: compiler, rootSQL: sql}
		stmt := mustParseStmt(t, ctx, sql)
		defer stmt.Free()
		return mustBuildPlan(t, carrier, stmt)
	}

	// 1. Register the authentic v4.2.9 view verbatim.
	registerView("v_released", releasedTableDef)

	// 2. Author a fresh exact-definition view control (CREATE VIEW).
	const freshViewSQL = "create view v_fresh as select cast(j as decimal(18,2)) as a, cast(j as decimal(30,2)) as b from json_prices"
	freshTableDef := buildViewWithRootSQL(t.Context(), freshViewSQL).GetDdl().GetCreateView().GetTableDef()
	require.Contains(t, freshTableDef.GetViewSql().GetView(), `"exact_json_decimal":true`)
	registerView("v_fresh", freshTableDef)

	// 3. Verify ALTER VIEW and CREATE OR REPLACE VIEW stamp exact_json_decimal.
	const alterViewSQL = "alter view v_released as select cast(j as decimal(18,2)) as a, cast(j as decimal(30,2)) as b from json_prices"
	alteredTableDef := buildViewWithRootSQL(t.Context(), alterViewSQL).GetDdl().GetAlterView().GetTableDef()
	require.Contains(t, alteredTableDef.GetViewSql().GetView(), `"exact_json_decimal":true`)
	const replaceViewSQL = "create or replace view v_released as select cast(j as decimal(18,2)) as a, cast(j as decimal(30,2)) as b from json_prices"
	replacedTableDef := buildViewWithRootSQL(t.Context(), replaceViewSQL).GetDdl().GetCreateView().GetTableDef()
	require.Contains(t, replacedTableDef.GetViewSql().GetView(), `"exact_json_decimal":true`)

	// 4. Verify RegenerateViewDefinition carries the distinction for both views.
	regenReleased, err := RegenerateViewDefinition(compiler, releasedTableDef.GetViewSql().GetView())
	require.NoError(t, err)
	require.NotContains(t, regenReleased.TableDef.GetViewSql().GetView(), "exact_json_decimal")
	registerView("v_released_regen", regenReleased.TableDef)

	regenFresh, err := RegenerateViewDefinition(compiler, freshTableDef.GetViewSql().GetView())
	require.NoError(t, err)
	require.Contains(t, regenFresh.TableDef.GetViewSql().GetView(), `"exact_json_decimal":true`)
	registerView("v_fresh_regen", regenFresh.TableDef)

	// 5. Verify restore/replay (WithRestoredViewDefinition) carries the distinction for both views.
	const replayReleasedSQL = "create view v_released_replay as select cast(j as decimal(18,2)) as a, cast(j as decimal(30,2)) as b from json_prices"
	restoreReleasedCtx := WithRestoredViewDefinition(t.Context(), "tpch", "v_released_replay", releasedTableDef.GetViewSql().GetView(), replayReleasedSQL)
	restoredReleased := buildViewWithRootSQL(restoreReleasedCtx, replayReleasedSQL).GetDdl().GetCreateView().GetTableDef()
	require.NotContains(t, restoredReleased.GetViewSql().GetView(), "exact_json_decimal")
	registerView("v_released_replay", restoredReleased)

	const replayFreshSQL = "create view v_fresh_replay as select cast(j as decimal(18,2)) as a, cast(j as decimal(30,2)) as b from json_prices"
	restoreFreshCtx := WithRestoredViewDefinition(t.Context(), "tpch", "v_fresh_replay", freshTableDef.GetViewSql().GetView(), replayFreshSQL)
	restoredFresh := buildViewWithRootSQL(restoreFreshCtx, replayFreshSQL).GetDdl().GetCreateView().GetTableDef()
	require.Contains(t, restoredFresh.GetViewSql().GetView(), `"exact_json_decimal":true`)
	registerView("v_fresh_replay", restoredFresh)

	// 6. Verify DescribeViewColumns succeeds for both and restores caller context.
	callerCtx := t.Context()
	compiler.SetContext(callerCtx)
	for _, viewDef := range []string{releasedTableDef.GetViewSql().GetView(), freshTableDef.GetViewSql().GetView()} {
		cols, descErr := DescribeViewColumns(compiler, viewDef)
		require.NoError(t, descErr)
		require.Len(t, cols, 2)
		require.Same(t, callerCtx, compiler.GetContext())
	}

	// 7. Verify SHOW CREATE VIEW emits original SQL for both released and fresh views.
	for name, wantStmt := range map[string]string{
		"v_released": fixture.ViewSQL,
		"v_fresh":    freshViewSQL,
	} {
		showPlan := mustPlanWithContext(t, t.Context(), compiler, "show create view "+name)
		var foundStmt bool
		for _, node := range showPlan.GetQuery().GetNodes() {
			for _, expr := range node.ProjectList {
				if expr.GetLit().GetSval() == wantStmt {
					foundStmt = true
				}
			}
		}
		require.True(t, foundStmt, "SHOW CREATE VIEW %s must emit original SQL", name)
	}

	// Helper to collect JSON->DECIMAL cast expressions from reachable plan nodes
	// starting at q.Steps[0], plus resolve a column ref through child projections.
	reachableNodes := func(q *pb.Query) []*pb.Node {
		if q == nil || len(q.Steps) == 0 {
			return nil
		}
		var out []*pb.Node
		visited := map[int32]bool{}
		var walk func(id int32)
		walk = func(id int32) {
			if visited[id] || id < 0 || int(id) >= len(q.Nodes) {
				return
			}
			visited[id] = true
			node := q.Nodes[id]
			out = append(out, node)
			for _, child := range node.Children {
				walk(child)
			}
		}
		walk(q.Steps[0])
		return out
	}
	collectJSONDecimalCasts := func(q *pb.Query) []*pb.Expr {
		var casts []*pb.Expr
		for _, node := range reachableNodes(q) {
			for _, expr := range node.ProjectList {
				_ = pb.VisitExprTree(expr, func(e *pb.Expr) error {
					if isJSONDecimalConversion(e) {
						casts = append(casts, e)
					}
					return nil
				})
			}
		}
		return casts
	}
	resolveExprToCast := func(q *pb.Query, node *pb.Node, expr *pb.Expr) *pb.Expr {
		curNode, curExpr := node, expr
		for curExpr != nil {
			if isJSONDecimalConversion(curExpr) {
				return curExpr
			}
			col := curExpr.GetCol()
			if col == nil || len(curNode.Children) == 0 {
				return nil
			}
			child := q.Nodes[curNode.Children[0]]
			if int(col.ColPos) >= len(child.ProjectList) {
				return nil
			}
			curNode, curExpr = child, child.ProjectList[col.ColPos]
		}
		return nil
	}

	// Helper to evaluate a JSON->DECIMAL cast expression over a JSON batch.
	evalCastOverInputs := func(t *testing.T, proc *process.Process, castExpr *pb.Expr, docs []string) []string {
		t.Helper()
		expr := DeepCopyExpr(castExpr)
		require.NoError(t, pb.VisitExprTree(expr, func(e *pb.Expr) error {
			if col := e.GetCol(); col != nil {
				col.RelPos, col.ColPos = 0, 0
			}
			return nil
		}))
		in := jsonDecimalInput(t, proc, docs...)
		exec := mustNewExecutor(t, proc, expr)
		defer exec.Free()
		out, evalErr := exec.Eval(proc, []*batch.Batch{in}, nil)
		require.NoError(t, evalErr)
		got := make([]string, len(docs))
		for row := range docs {
			require.False(t, out.IsNull(uint64(row)))
			if out.GetType().Oid == types.T_decimal128 {
				got[row] = vector.GetFixedAtWithTypeCheck[types.Decimal128](out, row).Format(2)
			} else {
				got[row] = vector.GetFixedAtWithTypeCheck[types.Decimal64](out, row).Format(2)
			}
		}
		return got
	}

	// 8. Verify actual projected values and downstream grouping for released (original,
	// regenerated, restored) vs fresh (original, regenerated, restored) views.
	proc := testutil.NewPlanProcess(t)
	freshRows := []string{"1000000000000000.01", "1000000000000000.02", "2.50", "-1.01"}
	groupInputs := fixture.Inputs[:3] // "1000000000000000.01", "1000000000000000.02", "2.50"

	for _, tc := range []struct {
		view       string
		wantLegacy bool
		wantRows   []string
		wantGroups map[string]int
	}{
		{
			view:       "v_released",
			wantLegacy: true,
			wantRows:   fixture.Rows["a"],
			wantGroups: map[string]int{"1000000000000000.00": 2, "2.50": 1},
		},
		{
			view:       "v_released_regen",
			wantLegacy: true,
			wantRows:   fixture.Rows["a"],
			wantGroups: map[string]int{"1000000000000000.00": 2, "2.50": 1},
		},
		{
			view:       "v_released_replay",
			wantLegacy: true,
			wantRows:   fixture.Rows["a"],
			wantGroups: map[string]int{"1000000000000000.00": 2, "2.50": 1},
		},
		{
			view:       "v_fresh",
			wantLegacy: false,
			wantRows:   freshRows,
			wantGroups: map[string]int{"1000000000000000.01": 1, "1000000000000000.02": 1, "2.50": 1},
		},
		{
			view:       "v_fresh_regen",
			wantLegacy: false,
			wantRows:   freshRows,
			wantGroups: map[string]int{"1000000000000000.01": 1, "1000000000000000.02": 1, "2.50": 1},
		},
		{
			view:       "v_fresh_replay",
			wantLegacy: false,
			wantRows:   freshRows,
			wantGroups: map[string]int{"1000000000000000.01": 1, "1000000000000000.02": 1, "2.50": 1},
		},
	} {
		t.Run(tc.view, func(t *testing.T) {
			// Projection check: SELECT a, b FROM <view>
			selQuery := mustPlanWithContext(t, t.Context(), compiler, "select a, b from "+tc.view).GetQuery()
			casts := collectJSONDecimalCasts(selQuery)
			require.Len(t, casts, 2)
			for _, c := range casts {
				if tc.wantLegacy {
					require.True(t, isCastOverload(c, function.ReleasedJSONDecimalCastOverload))
				} else {
					require.False(t, hasLegacyJSONDecimalCast(c))
				}
				require.Equal(t, tc.wantRows, evalCastOverInputs(t, proc, c, fixture.Inputs))
			}

			// Downstream grouping check: SELECT a, COUNT(*) FROM <view> GROUP BY a
			grpQuery := mustPlanWithContext(t, t.Context(), compiler, "select a, count(*) from "+tc.view+" group by a").GetQuery()
			var aggNode *pb.Node
			for _, node := range reachableNodes(grpQuery) {
				if node.NodeType == pb.Node_AGG {
					aggNode = node
					break
				}
			}
			require.NotNil(t, aggNode)
			require.Len(t, aggNode.GroupBy, 1)

			// Resolve the exact JSON->DECIMAL cast feeding aggNode.GroupBy[0].
			keyCast := resolveExprToCast(grpQuery, aggNode, aggNode.GroupBy[0])
			require.NotNil(t, keyCast)
			if tc.wantLegacy {
				require.True(t, isCastOverload(keyCast, function.ReleasedJSONDecimalCastOverload))
			} else {
				require.False(t, hasLegacyJSONDecimalCast(keyCast))
			}
			keys := evalCastOverInputs(t, proc, keyCast, groupInputs)
			gotGroups := map[string]int{}
			for _, k := range keys {
				gotGroups[k]++
			}
			require.Equal(t, tc.wantGroups, gotGroups)
		})
	}

	// 9. Verify nested view isolation in BOTH directions (outer legacy -> inner fresh,
	// and outer fresh -> inner legacy) plus outer query mixing legacy view and fresh CAST.
	const innerFreshWithJSQL = "create view v_inner_fresh as select j, cast(j as decimal(18,2)) as d_inner from json_prices"
	innerFreshWithJ := buildViewWithRootSQL(t.Context(), innerFreshWithJSQL).GetDdl().GetCreateView().GetTableDef()
	registerView("v_inner_fresh", innerFreshWithJ)

	const outerLegacySQL = "create view v_outer_legacy as select d_inner, cast(j as decimal(18,2)) as d_outer from v_inner_fresh"
	outerLegacyDef := buildViewWithRootSQL(t.Context(), outerLegacySQL).GetDdl().GetCreateView().GetTableDef()
	outerLegacyJSON, err := json.Marshal(ViewData{
		Stmt:            outerLegacySQL,
		DefaultDatabase: "tpch",
		SecurityType:    "DEFINER",
	})
	require.NoError(t, err)
	outerLegacyDef.ViewSql.View = string(outerLegacyJSON)
	registerView("v_outer_legacy", outerLegacyDef)

	nestedLegacyToFresh := mustPlanWithContext(t, t.Context(), compiler, "select d_inner, d_outer from v_outer_legacy").GetQuery()
	rootLegacyToFresh := nestedLegacyToFresh.Nodes[nestedLegacyToFresh.Steps[0]]
	require.Len(t, rootLegacyToFresh.ProjectList, 2)
	innerCast := resolveExprToCast(nestedLegacyToFresh, rootLegacyToFresh, rootLegacyToFresh.ProjectList[0])
	outerCast := resolveExprToCast(nestedLegacyToFresh, rootLegacyToFresh, rootLegacyToFresh.ProjectList[1])
	require.NotNil(t, innerCast)
	require.NotNil(t, outerCast)
	require.False(t, hasLegacyJSONDecimalCast(innerCast), "inner fresh view must override enclosing legacy scope")
	require.True(t, isCastOverload(outerCast, function.ReleasedJSONDecimalCastOverload), "outer legacy view must retain released conversion")
	require.Equal(t, freshRows, evalCastOverInputs(t, proc, innerCast, fixture.Inputs))
	require.Equal(t, fixture.Rows["a"], evalCastOverInputs(t, proc, outerCast, fixture.Inputs))

	const innerLegacyWithJSQL = "create view v_inner_legacy as select j, cast(j as decimal(18,2)) as d_inner from json_prices"
	innerLegacyDef := buildViewWithRootSQL(t.Context(), innerLegacyWithJSQL).GetDdl().GetCreateView().GetTableDef()
	innerLegacyJSON, err := json.Marshal(ViewData{
		Stmt:            innerLegacyWithJSQL,
		DefaultDatabase: "tpch",
		SecurityType:    "DEFINER",
	})
	require.NoError(t, err)
	innerLegacyDef.ViewSql.View = string(innerLegacyJSON)
	registerView("v_inner_legacy", innerLegacyDef)

	const outerFreshSQL = "create view v_outer_fresh as select d_inner, cast(j as decimal(18,2)) as d_outer from v_inner_legacy"
	outerFreshDef := buildViewWithRootSQL(t.Context(), outerFreshSQL).GetDdl().GetCreateView().GetTableDef()
	registerView("v_outer_fresh", outerFreshDef)

	for _, qSQL := range []string{
		"select d_inner, d_outer from v_outer_fresh",
		"select d_inner, cast(j as decimal(18,2)) as d_outer from v_inner_legacy",
	} {
		q := mustPlanWithContext(t, t.Context(), compiler, qSQL).GetQuery()
		root := q.Nodes[q.Steps[0]]
		require.Len(t, root.ProjectList, 2, qSQL)
		inC := resolveExprToCast(q, root, root.ProjectList[0])
		outC := resolveExprToCast(q, root, root.ProjectList[1])
		require.NotNil(t, inC, qSQL)
		require.NotNil(t, outC, qSQL)
		require.True(t, isCastOverload(inC, function.ReleasedJSONDecimalCastOverload), qSQL)
		require.False(t, hasLegacyJSONDecimalCast(outC), qSQL)
		require.Equal(t, fixture.Rows["a"], evalCastOverInputs(t, proc, inC, fixture.Inputs), qSQL)
		require.Equal(t, freshRows, evalCastOverInputs(t, proc, outC, fixture.Inputs), qSQL)
	}

	// 10. Verify rebindExplicitPreparedCast preserves CAST 15 on a released-view cast
	// and upgrades a provisional CAST 1 to exact CAST 14 when runtime arg becomes JSON.
	jsonExpr := &pb.Expr{
		Typ:  pb.Type{Id: int32(types.T_json)},
		Expr: &pb.Expr_Col{Col: &pb.ColRef{}},
	}
	decTarget := &pb.Expr{
		Typ:  pb.Type{Id: int32(types.T_decimal64), Width: 18, Scale: 2},
		Expr: &pb.Expr_T{T: &pb.TargetType{}},
	}
	releasedCast := &pb.Expr{
		Typ: decTarget.Typ,
		Expr: &pb.Expr_F{F: &pb.Function{
			Func:               &pb.ObjectRef{Obj: function.EncodeOverloadID(function.CAST, function.ReleasedJSONDecimalCastOverload), ObjName: "cast"},
			Args:               []*pb.Expr{jsonExpr, decTarget},
			SyntaxExplicitCast: true,
		}},
	}
	reboundReleased, err := rebindExplicitPreparedCast(t.Context(), releasedCast, []*pb.Expr{jsonExpr, decTarget})
	require.NoError(t, err)
	require.True(t, isCastOverload(reboundReleased, function.ReleasedJSONDecimalCastOverload))

	provisionalCast := &pb.Expr{
		Typ: decTarget.Typ,
		Expr: &pb.Expr_F{F: &pb.Function{
			Func:               &pb.ObjectRef{Obj: function.EncodeOverloadID(function.CAST, 1), ObjName: "cast"},
			Args:               []*pb.Expr{{Typ: pb.Type{Id: int32(types.T_varchar)}}, decTarget},
			SyntaxExplicitCast: true,
		}},
	}
	reboundExact, err := rebindExplicitPreparedCast(t.Context(), provisionalCast, []*pb.Expr{jsonExpr, decTarget})
	require.NoError(t, err)
	require.False(t, hasLegacyJSONDecimalCast(reboundExact))
	require.Equal(t, []string{"1000000000000000.01", "1000000000000000.02", "2.50", "-1.01"},
		evalCastOverInputs(t, proc, reboundExact, fixture.Inputs))
}

func TestStoredSQLRoutinesJSONDecimalV429(t *testing.T) {
	data, err := os.ReadFile("testdata/json_decimal_routines_v429.json")
	require.NoError(t, err)
	var fixture struct {
		Commit    string
		TableSQL  string
		SQLMode   string
		ScalarUdf struct {
			Name, Args, RetType, Language, Body string
		}
		ScalarQueryUdf struct {
			Name, Args, RetType, Language, Body string
		}
		TableUdf struct {
			Name, CreateSQL, Body string
		}
		ImplicitTableUdf struct {
			Name, CreateSQL, Body string
		}
		Inputs       []string
		ReleasedRows []string
		FreshRows    []string
	}
	require.NoError(t, json.Unmarshal(data, &fixture))
	require.Equal(t, "6c05e42f9f660a207077b050b8ec285ccf3f8103", fixture.Commit)

	viewDataBytes, err := os.ReadFile("testdata/json_decimal_view_v429.json")
	require.NoError(t, err)
	var viewFixture struct {
		ViewDef      string
		ViewTableDef []byte
	}
	require.NoError(t, json.Unmarshal(viewDataBytes, &viewFixture))
	releasedViewDef := new(pb.TableDef)
	require.NoError(t, releasedViewDef.Unmarshal(viewFixture.ViewTableDef))

	baseCompiler := newTestCompiler(t, false)
	baseCompiler.GetAccountIdFunc = func() (uint32, error) { return 42, nil }
	baseTable := mustPlanWithContext(t, t.Context(), baseCompiler, fixture.TableSQL).GetDdl().GetCreateTable().GetTableDef()
	baseTable.Name = "json_prices"
	baseTable.TableType = catalog.SystemOrdinaryRel
	baseTable.TblId = 9501
	baseCompiler.tables["json_prices"] = baseTable
	baseCompiler.objects["json_prices"] = &ObjectRef{SchemaName: "tpch", ObjName: "json_prices", Obj: int64(baseTable.TblId)}

	compiler := &tableUdfMockCompilerContext{
		MockCompilerContext: baseCompiler,
		udfs:                map[string]*function.Udf{},
	}

	sqlMode := fixture.SQLMode
	makeScalarUdf := func(rawBody, retType string, argsJSON string) *function.Udf {
		t.Helper()
		var args []*function.Arg
		require.NoError(t, json.Unmarshal([]byte(argsJSON), &args))
		u := &function.Udf{
			Language: "sql",
			RetType:  retType,
			Db:       "tpch",
			SQLMode:  &sqlMode,
			Args:     args,
			ArgsType: []types.Type{types.T_json.ToType()},
		}
		require.NoError(t, u.SetCatalogBody(rawBody))
		return u
	}
	makeTableUdf := func(createSQL string, exact bool) *function.Udf {
		t.Helper()
		_, u := tableUdf(t, createSQL)
		u.SQLMode = &sqlMode
		rawBody := u.Body
		if exact {
			rawBody = function.EncodeSQLJSONDecimalBody(rawBody, true)
		}
		require.NoError(t, u.SetCatalogBody(rawBody))
		return u
	}

	// Register released (unmarked v4.2.9) and fresh (marked) scalar + table SQL UDFs.
	compiler.udfs["f_released"] = makeScalarUdf(fixture.ScalarUdf.Body, fixture.ScalarUdf.RetType, fixture.ScalarUdf.Args)
	require.False(t, compiler.udfs["f_released"].ExactJSONDecimal)
	compiler.udfs["f_fresh"] = makeScalarUdf(function.EncodeSQLJSONDecimalBody(fixture.ScalarUdf.Body, true), fixture.ScalarUdf.RetType, fixture.ScalarUdf.Args)
	require.True(t, compiler.udfs["f_fresh"].ExactJSONDecimal)

	compiler.udfs["fq_released"] = makeScalarUdf(fixture.ScalarQueryUdf.Body, fixture.ScalarQueryUdf.RetType, fixture.ScalarQueryUdf.Args)
	require.False(t, compiler.udfs["fq_released"].ExactJSONDecimal)
	compiler.udfs["fq_fresh"] = makeScalarUdf(function.EncodeSQLJSONDecimalBody(fixture.ScalarQueryUdf.Body, true), fixture.ScalarQueryUdf.RetType, fixture.ScalarQueryUdf.Args)
	require.True(t, compiler.udfs["fq_fresh"].ExactJSONDecimal)

	compiler.udfs["tf_released"] = makeTableUdf(fixture.TableUdf.CreateSQL, false)
	require.False(t, compiler.udfs["tf_released"].ExactJSONDecimal)
	compiler.udfs["tf_fresh"] = makeTableUdf(fixture.TableUdf.CreateSQL, true)
	require.True(t, compiler.udfs["tf_fresh"].ExactJSONDecimal)

	compiler.udfs["tf_imp_released"] = makeTableUdf(fixture.ImplicitTableUdf.CreateSQL, false)
	require.False(t, compiler.udfs["tf_imp_released"].ExactJSONDecimal)
	compiler.udfs["tf_imp_fresh"] = makeTableUdf(fixture.ImplicitTableUdf.CreateSQL, true)
	require.True(t, compiler.udfs["tf_imp_fresh"].ExactJSONDecimal)

	registerView := func(name string, def *pb.TableDef) {
		t.Helper()
		cloned := DeepCopyTableDef(def, true)
		cloned.Name = name
		cloned.TableType = catalog.SystemViewRel
		cloned.TblId = uint64(9600 + len(baseCompiler.tables))
		baseCompiler.tables[name] = cloned
		baseCompiler.objects[name] = &ObjectRef{SchemaName: "tpch", ObjName: name, Obj: int64(cloned.TblId)}
	}
	registerRawView := func(name, viewSQL string, exact bool) {
		t.Helper()
		vd := ViewData{
			Stmt:             viewSQL,
			DefaultDatabase:  "tpch",
			SQLMode:          &sqlMode,
			SecurityType:     "DEFINER",
			ExactJSONDecimal: exact,
		}
		raw, marshalErr := json.Marshal(vd)
		require.NoError(t, marshalErr)
		registerView(name, &pb.TableDef{
			Name:      name,
			TableType: catalog.SystemViewRel,
			ViewSql:   &pb.ViewDef{View: string(raw)},
		})
	}

	registerView("v_released", releasedViewDef)
	registerRawView("v_fresh", "create view v_fresh as select cast(j as decimal(18,2)) as a, cast(j as decimal(30,2)) as b from json_prices", true)

	// Nested view <-> routine combinations in both directions.
	registerRawView("v_released_calls_fresh_udf", "create view v_released_calls_fresh_udf as select f_fresh(j) as from_udf, cast(j as decimal(18,2)) as from_view from json_prices", false)
	registerRawView("v_fresh_calls_released_udf", "create view v_fresh_calls_released_udf as select f_released(j) as from_udf, cast(j as decimal(18,2)) as from_view from json_prices", true)
	registerRawView("v_released_calls_released_udf", "create view v_released_calls_released_udf as select f_released(j) as from_udf, cast(j as decimal(18,2)) as from_view from json_prices", false)
	registerRawView("v_released_calls_fresh_tvf", "create view v_released_calls_fresh_tvf as select a from tf_fresh()", false)
	registerRawView("v_fresh_calls_released_tvf", "create view v_fresh_calls_released_tvf as select a from tf_released()", true)

	compiler.udfs["tf_released_reads_fresh_view"] = makeTableUdf(
		"create function tf_released_reads_fresh_view() returns table(a decimal(18,2)) language sql as 'select a from v_fresh'", false)
	compiler.udfs["tf_fresh_reads_released_view"] = makeTableUdf(
		"create function tf_fresh_reads_released_view() returns table(a decimal(18,2)) language sql as 'select a from v_released'", true)

	evalCastOverInputs := func(t *testing.T, proc *process.Process, castExpr *pb.Expr, docs []string) []string {
		t.Helper()
		expr := DeepCopyExpr(castExpr)
		require.NoError(t, pb.VisitExprTree(expr, func(e *pb.Expr) error {
			if col := e.GetCol(); col != nil {
				col.RelPos, col.ColPos = 0, 0
			}
			return nil
		}))
		in := jsonDecimalInput(t, proc, docs...)
		exec := mustNewExecutor(t, proc, expr)
		defer exec.Free()
		out, evalErr := exec.Eval(proc, []*batch.Batch{in}, nil)
		require.NoError(t, evalErr)
		got := make([]string, len(docs))
		for row := range docs {
			require.False(t, out.IsNull(uint64(row)))
			if out.GetType().Oid == types.T_decimal128 {
				got[row] = vector.GetFixedAtWithTypeCheck[types.Decimal128](out, row).Format(2)
			} else {
				got[row] = vector.GetFixedAtWithTypeCheck[types.Decimal64](out, row).Format(2)
			}
		}
		return got
	}
	resolveExprToCast := func(q *pb.Query, node *pb.Node, expr *pb.Expr) *pb.Expr {
		curNode, curExpr := node, expr
		for curExpr != nil {
			if isJSONDecimalConversion(curExpr) {
				return curExpr
			}
			col := curExpr.GetCol()
			if col == nil || len(curNode.Children) == 0 {
				return nil
			}
			child := q.Nodes[curNode.Children[0]]
			if int(col.ColPos) >= len(child.ProjectList) {
				return nil
			}
			curNode, curExpr = child, child.ProjectList[col.ColPos]
		}
		return nil
	}
	firstCastInQuery := func(q *pb.Query) *pb.Expr {
		for _, node := range q.Nodes {
			for _, expr := range node.ProjectList {
				var found *pb.Expr
				_ = pb.VisitExprTree(expr, func(e *pb.Expr) error {
					if found == nil && isJSONDecimalConversion(e) {
						found = e
					}
					return nil
				})
				if found != nil {
					return found
				}
			}
		}
		return nil
	}

	proc := testutil.NewPlanProcess(t)
	groupInputs := fixture.Inputs[:3]
	releasedGroups := map[string]int{"1000000000000000.00": 2, "2.50": 1}
	freshGroups := map[string]int{"1000000000000000.01": 1, "1000000000000000.02": 1, "2.50": 1}

	for _, tc := range []struct {
		name       string
		sql        string
		wantLegacy bool
		wantRows   []string
		wantGroups map[string]int
	}{
		{"scalar_released", "select f_released(j) as d from json_prices", true, fixture.ReleasedRows, releasedGroups},
		{"scalar_fresh", "select f_fresh(j) as d from json_prices", false, fixture.FreshRows, freshGroups},
		{"scalar_query_released", "select fq_released(j) as d from json_prices", true, fixture.ReleasedRows, releasedGroups},
		{"scalar_query_fresh", "select fq_fresh(j) as d from json_prices", false, fixture.FreshRows, freshGroups},
		{"table_udf_released", "select a from tf_released()", true, fixture.ReleasedRows, releasedGroups},
		{"table_udf_fresh", "select a from tf_fresh()", false, fixture.FreshRows, freshGroups},
		{"table_udf_implicit_released", "select a from tf_imp_released()", true, fixture.ReleasedRows, releasedGroups},
		{"table_udf_implicit_fresh", "select a from tf_imp_fresh()", false, fixture.FreshRows, freshGroups},
		{"released_view_calls_fresh_tvf", "select a from v_released_calls_fresh_tvf", false, fixture.FreshRows, freshGroups},
		{"fresh_view_calls_released_tvf", "select a from v_fresh_calls_released_tvf", true, fixture.ReleasedRows, releasedGroups},
		{"released_tvf_reads_fresh_view", "select a from tf_released_reads_fresh_view()", false, fixture.FreshRows, freshGroups},
		{"fresh_tvf_reads_released_view", "select a from tf_fresh_reads_released_view()", true, fixture.ReleasedRows, releasedGroups},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := mustPlanWithContext(t, t.Context(), compiler, tc.sql).GetQuery()
			castExpr := firstCastInQuery(q)
			require.NotNil(t, castExpr, tc.sql)
			if tc.wantLegacy {
				require.True(t, isCastOverload(castExpr, function.ReleasedJSONDecimalCastOverload), tc.sql)
			} else {
				require.False(t, hasLegacyJSONDecimalCast(castExpr), tc.sql)
			}
			require.Equal(t, tc.wantRows, evalCastOverInputs(t, proc, castExpr, fixture.Inputs))
			keys := evalCastOverInputs(t, proc, castExpr, groupInputs)
			gotGroups := map[string]int{}
			for _, k := range keys {
				gotGroups[k]++
			}
			require.Equal(t, tc.wantGroups, gotGroups)
		})
	}

	// Verify mixed two-column view/scalar-UDF isolation in all three combinations.
	for _, tc := range []struct {
		view           string
		udfWantLegacy  bool
		viewWantLegacy bool
	}{
		{"v_released_calls_fresh_udf", false, true},
		{"v_fresh_calls_released_udf", true, false},
		{"v_released_calls_released_udf", true, true},
	} {
		t.Run(tc.view, func(t *testing.T) {
			q := mustPlanWithContext(t, t.Context(), compiler, "select from_udf, from_view from "+tc.view).GetQuery()
			root := q.Nodes[q.Steps[0]]
			require.Len(t, root.ProjectList, 2)
			udfCast := resolveExprToCast(q, root, root.ProjectList[0])
			viewCast := resolveExprToCast(q, root, root.ProjectList[1])
			require.NotNil(t, udfCast)
			require.NotNil(t, viewCast)
			if tc.udfWantLegacy {
				require.True(t, isCastOverload(udfCast, function.ReleasedJSONDecimalCastOverload))
				require.Equal(t, fixture.ReleasedRows, evalCastOverInputs(t, proc, udfCast, fixture.Inputs))
			} else {
				require.False(t, hasLegacyJSONDecimalCast(udfCast))
				require.Equal(t, fixture.FreshRows, evalCastOverInputs(t, proc, udfCast, fixture.Inputs))
			}
			if tc.viewWantLegacy {
				require.True(t, isCastOverload(viewCast, function.ReleasedJSONDecimalCastOverload))
				require.Equal(t, fixture.ReleasedRows, evalCastOverInputs(t, proc, viewCast, fixture.Inputs))
			} else {
				require.False(t, hasLegacyJSONDecimalCast(viewCast))
				require.Equal(t, fixture.FreshRows, evalCastOverInputs(t, proc, viewCast, fixture.Inputs))
			}
		})
	}
}

func TestRecoverLegacyChecksJSONDecimalV429(t *testing.T) {
	const checkDDL = "create table legacy_json_chk (j json, constraint chk_price check (cast(j as decimal(18,2)) = 1000000000000000.00))"
	compiler := newTestCompiler(t, false)
	compiler.GetAccountIdFunc = func() (uint32, error) { return 42, nil }

	// Build fresh control table with structured CHECK metadata (must bind exact CAST 14).
	freshTable := mustPlanWithContext(t, t.Context(), compiler, checkDDL).GetDdl().GetCreateTable().GetTableDef()
	require.Len(t, freshTable.Checks, 1)

	// Build pre-structured-CHECK legacy table: Checks is empty, only Createsql carries CHECK.
	legacyTable := DeepCopyTableDef(freshTable, true)
	legacyTable.Checks = nil
	legacyTable.Createsql = checkDDL
	require.NoError(t, recoverLegacyChecks(compiler, legacyTable))
	require.Len(t, legacyTable.Checks, 1)

	findCast := func(expr *pb.Expr) *pb.Expr {
		var found *pb.Expr
		_ = pb.VisitExprTree(expr, func(e *pb.Expr) error {
			if found == nil && isJSONDecimalConversion(e) {
				found = e
			}
			return nil
		})
		return found
	}

	legacyCast := findCast(legacyTable.Checks[0].Check)
	freshCast := findCast(freshTable.Checks[0].Check)
	require.NotNil(t, legacyCast)
	require.NotNil(t, freshCast)
	require.True(t, isCastOverload(legacyCast, function.ReleasedJSONDecimalCastOverload),
		"recoverLegacyChecks must bind historical CHECK JSON->DECIMAL casts to CAST 15")
	require.False(t, hasLegacyJSONDecimalCast(freshCast),
		"fresh CREATE TABLE CHECK must bind exact CAST 14")

	// Evaluate the full CHECK predicate on divergent inputs plus 2.50 control.
	proc := testutil.NewPlanProcess(t)
	docs := []string{`"1000000000000000.01"`, `"1000000000000000.02"`, `"2.50"`, `"-1.005"`}
	evalCheck := func(checkExpr *pb.Expr) []bool {
		t.Helper()
		expr := DeepCopyExpr(checkExpr)
		require.NoError(t, pb.VisitExprTree(expr, func(e *pb.Expr) error {
			if col := e.GetCol(); col != nil {
				col.RelPos, col.ColPos = 0, 0
			}
			return nil
		}))
		in := jsonDecimalInput(t, proc, docs...)
		exec := mustNewExecutor(t, proc, expr)
		defer exec.Free()
		out, evalErr := exec.Eval(proc, []*batch.Batch{in}, nil)
		require.NoError(t, evalErr)
		got := make([]bool, len(docs))
		for i := range docs {
			require.False(t, out.IsNull(uint64(i)))
			got[i] = vector.GetFixedAtWithTypeCheck[bool](out, i)
		}
		return got
	}
	// Under recovered v4.2.9 CAST 15, .01 and .02 round via float64 to 1000000000000000.00 (CHECK passes).
	require.Equal(t, []bool{true, true, false, false}, evalCheck(legacyTable.Checks[0].Check))
	// Under fresh exact CAST 14, .01 and .02 stay distinct from .00 (CHECK rejects them).
	require.Equal(t, []bool{false, false, false, false}, evalCheck(freshTable.Checks[0].Check))

	// Also verify CREATE TABLE ... LIKE recovers and preserves CAST 15.
	legacyForLike := DeepCopyTableDef(freshTable, true)
	legacyForLike.Checks = nil
	legacyForLike.Createsql = checkDDL
	legacyForLike.Name = "legacy_json_chk"
	legacyForLike.TableType = catalog.SystemOrdinaryRel
	legacyForLike.TblId = 9701
	compiler.tables["legacy_json_chk"] = legacyForLike
	compiler.objects["legacy_json_chk"] = &ObjectRef{SchemaName: "tpch", ObjName: "legacy_json_chk", Obj: int64(legacyForLike.TblId)}
	likeDef := mustPlanWithContext(t, t.Context(), compiler, "create table like_json_chk like legacy_json_chk").GetDdl().GetCreateTable().GetTableDef()
	require.Len(t, likeDef.Checks, 1)
	likeCast := findCast(likeDef.Checks[0].Check)
	require.NotNil(t, likeCast)
	require.True(t, isCastOverload(likeCast, function.ReleasedJSONDecimalCastOverload))
	require.Equal(t, []bool{true, true, false, false}, evalCheck(likeDef.Checks[0].Check))
}
