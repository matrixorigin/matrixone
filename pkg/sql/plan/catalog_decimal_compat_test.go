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
	"encoding/json"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// legacyDecimalCatalogFixtures returns TableDefs bound and protobuf-encoded by
// the real CREATE TABLE planner at bf93e48cd3, the 4.2-dev base before
// integer -> DECIMAL casts enforced their width. See
// testdata/LEGACY_DECIMAL_CATALOG.md.
func legacyDecimalCatalogFixtures(t *testing.T) map[string][]byte {
	t.Helper()
	data, err := os.ReadFile("testdata/legacy_decimal_catalog_bf93e48cd3.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 70)
	return fixtures
}

func legacyDecimalTableDef(t *testing.T, fixtures map[string][]byte, name string) *pb.TableDef {
	t.Helper()
	data, ok := fixtures[name]
	require.True(t, ok, name)
	def := new(pb.TableDef)
	require.NoError(t, def.Unmarshal(data))
	return def
}

// legacyDecimalExpr is the CHECK, generated or DEFAULT expression of a fixture.
func legacyDecimalExpr(def *pb.TableDef) *pb.Expr {
	if len(def.Checks) > 0 {
		return def.Checks[0].Check
	}
	if generated := def.Cols[2].GetGeneratedCol(); generated != nil {
		return generated.Expr
	}
	return def.Cols[2].GetDefault().GetExpr()
}

// evalLegacyDecimalExpr evaluates expr for one row (i, tm = '00:00:01').
func evalLegacyDecimalExpr(t *testing.T, def *pb.TableDef, expr *pb.Expr, i uint64) (string, error) {
	t.Helper()
	proc := testutil.NewProc(t)
	defer proc.Free()
	input := batch.NewWithSize(2)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(makeTypeByPlan2Type(def.Cols[0].Typ))
	input.Vecs[1] = vector.NewVec(makeTypeByPlan2Type(def.Cols[1].Typ))
	if makeTypeByPlan2Type(def.Cols[0].Typ).IsInt() {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i), false, proc.Mp()))
	} else {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], i, false, proc.Mp()))
	}
	require.NoError(t, vector.AppendFixed(input.Vecs[1], types.TimeFromClock(false, 0, 0, 1, 0), false, proc.Mp()))
	input.SetRowCount(1)
	exec, err := colexec.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer exec.Free()
	result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
	if err != nil {
		return "", err
	}
	return result.RowToString(0), nil
}

func migrateLegacyDecimalTableDef(t *testing.T, stored *pb.TableDef) *pb.TableDef {
	t.Helper()
	owned := CloneTableDefForPlan(stored, true)
	require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), owned))
	return owned
}

func requireDecimalWidthError(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
	require.Contains(t, err.Error(), "beyond the range")
}

// Issue #34559: the catalog persists bound expressions. Before the width
// check, `bigint > time`, `bigint + time` and similar operators stored
// CAST(bigint AS DECIMAL64(18,0)). Reusing that cast after the upgrade
// rejected valid BIGINT values from 10^18 on. The resolver-side migration
// rebinds those operators so they accept the whole integer domain again.
func TestPersistedDecimalCoercionsSurviveCatalogUpgrade(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	const maxInt64 = uint64(math.MaxInt64)
	for _, tc := range []struct {
		name  string
		owner string
		want  func(i uint64) string
		wide  []uint64
	}{
		{"signed_compare", "check", func(uint64) string { return "true" }, []uint64{maxInt64}},
		{"unsigned_compare", "check", func(uint64) string { return "true" }, []uint64{maxInt64, math.MaxUint64}},
		{"bit_compare", "check", func(uint64) string { return "true" }, []uint64{maxInt64, math.MaxUint64}},
		{"arithmetic", "check", func(uint64) string { return "true" }, []uint64{maxInt64 - 1}},
		{"ranged_compare", "check", func(uint64) string { return "true" }, []uint64{maxInt64}},
		{"stored_compare", "stored", func(uint64) string { return "true" }, []uint64{maxInt64}},
		{"virtual_compare", "virtual", func(uint64) string { return "true" }, []uint64{maxInt64}},
		{"stored_sum", "stored", func(i uint64) string { return types.Decimal128{B0_63: i + 1}.Format(0) }, []uint64{maxInt64}},
		{"virtual_sum", "virtual", func(i uint64) string { return types.Decimal128{B0_63: i + 1}.Format(0) }, []uint64{maxInt64}},
		{"stored_mul", "stored", func(i uint64) string { return types.Decimal128{B0_63: i}.Format(0) }, []uint64{maxInt64}},
		{"stored_div", "stored", func(i uint64) string { return types.Decimal128{B0_63: i}.Format(0) }, []uint64{maxInt64}},
		{"stored_between", "stored", func(uint64) string { return "false" }, []uint64{maxInt64}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, tc.name)
			switch tc.owner {
			case "check":
				require.Len(t, stored.Checks, 1)
			case "stored", "virtual":
				require.NotNil(t, stored.Cols[2].GeneratedCol)
				require.Equal(t, tc.owner == "stored", stored.Cols[2].GeneratedCol.IsStored)
			}
			wire, err := stored.Marshal()
			require.NoError(t, err)

			// The stored expression accepts 10^18-1 but rejects 10^18: the
			// regression a fresh-schema test cannot observe.
			lower := uint64(999999999999999999)
			got, err := evalLegacyDecimalExpr(t, stored, legacyDecimalExpr(stored), lower)
			require.NoError(t, err)
			require.Equal(t, tc.want(lower), got)
			_, err = evalLegacyDecimalExpr(t, stored, legacyDecimalExpr(stored), lower+1)
			requireDecimalWidthError(t, err)

			owned := migrateLegacyDecimalTableDef(t, stored)
			for _, i := range append([]uint64{0, lower, lower + 1}, tc.wide...) {
				got, err = evalLegacyDecimalExpr(t, owned, legacyDecimalExpr(owned), i)
				require.NoError(t, err, "i=%d", i)
				if i > 1 {
					require.Equal(t, tc.want(i), got, "i=%d", i)
				}
			}

			first, err := owned.Marshal()
			require.NoError(t, err)
			require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), owned))
			second, err := owned.Marshal()
			require.NoError(t, err)
			require.Equal(t, first, second, "migration must be idempotent")
			after, err := stored.Marshal()
			require.NoError(t, err)
			require.Equal(t, wire, after, "catalog TableDef must stay unchanged")
		})
	}
}

// Only operator coercions are repaired. Declared column widths, explicit
// CASTs, and expressions whose stored targets already hold the integer domain
// keep their exact stored trees and outcomes.
func TestPersistedDecimalMigrationPreservesDeclaredAndExplicitCasts(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	const tooWide = uint64(1000000000000000000)

	t.Run("untouched", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			wantWide  string
			wantError bool
		}{
			// g DECIMAL(18,0) AS (i): the declared assignment still rejects 10^18.
			{"declared_assignment", "", true},
			// CAST(i AS DECIMAL(18,0)) keeps its clamping explicit overload.
			{"explicit_decimal", "true", false},
			{"explicit_generated", "true", false},
			{"explicit_equal", "false", false},
			// in_range already stored a DECIMAL128(19,0) domain.
			{"stored_in_range", "false", false},
			// A constant DEFAULT was folded to a literal at CREATE time.
			{"default_sum", "1000000000000000001", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stored := legacyDecimalTableDef(t, fixtures, tc.name)
				owned := migrateLegacyDecimalTableDef(t, stored)
				if len(stored.Checks) > 0 {
					require.Same(t, stored.Checks[0], owned.Checks[0])
				}
				for i := range stored.Cols {
					require.Same(t, stored.Cols[i], owned.Cols[i])
				}
				before, beforeErr := evalLegacyDecimalExpr(t, stored, legacyDecimalExpr(stored), tooWide)
				got, err := evalLegacyDecimalExpr(t, owned, legacyDecimalExpr(owned), tooWide)
				require.Equal(t, beforeErr == nil, err == nil)
				if err != nil {
					require.Equal(t, beforeErr.Error(), err.Error())
				}
				require.Equal(t, before, got)
				if tc.wantError {
					requireDecimalWidthError(t, err)
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.wantWide, got)
			})
		}
	})

	t.Run("narrow generated column keeps its declared width", func(t *testing.T) {
		// g DECIMAL(1,0) AS (i + tm): the inner operator is repaired, the
		// assignment to DECIMAL(1,0) is not.
		stored := legacyDecimalTableDef(t, fixtures, "narrow_sum")
		owned := migrateLegacyDecimalTableDef(t, stored)
		require.NotSame(t, stored.Cols[2], owned.Cols[2])
		storedRoot, ownedRoot := legacyDecimalExpr(stored), legacyDecimalExpr(owned)
		require.Equal(t, storedRoot.Typ, ownedRoot.Typ)
		require.Equal(t, storedRoot.GetF().Func, ownedRoot.GetF().Func)
		require.Equal(t, storedRoot.GetF().Args[1], ownedRoot.GetF().Args[1])
		got, err := evalLegacyDecimalExpr(t, owned, ownedRoot, 8)
		require.NoError(t, err)
		require.Equal(t, "9", got)
		for _, i := range []uint64{9, tooWide, math.MaxInt64} {
			_, err = evalLegacyDecimalExpr(t, owned, ownedRoot, i)
			requireDecimalWidthError(t, err)
			require.Contains(t, err.Error(), "DECIMAL(1,0)", "i=%d", i)
		}
	})

	t.Run("nested explicit cast keeps its overload and destination", func(t *testing.T) {
		// CAST(ABS(i + tm) AS DECIMAL(18,0)) > 0: the inner operator and ABS
		// are rebound; the explicit CAST node is copied as stored.
		stored := legacyDecimalTableDef(t, fixtures, "nested_explicit")
		owned := migrateLegacyDecimalTableDef(t, stored)
		storedCast, ownedCast := legacyDecimalExpr(stored).GetF().Args[0], legacyDecimalExpr(owned).GetF().Args[0]
		require.Equal(t, storedCast.Typ, ownedCast.Typ)
		require.Equal(t, storedCast.GetF().Func, ownedCast.GetF().Func)
		_, overload := function.DecodeOverloadID(ownedCast.GetF().Func.Obj)
		require.Equal(t, int32(1), overload, "explicit CAST overload")
		require.Equal(t, storedCast.GetF().Args[1], ownedCast.GetF().Args[1])
		_, err := evalLegacyDecimalExpr(t, stored, legacyDecimalExpr(stored), tooWide)
		requireDecimalWidthError(t, err)
		got, err := evalLegacyDecimalExpr(t, owned, legacyDecimalExpr(owned), tooWide)
		require.NoError(t, err)
		require.Equal(t, "true", got)
	})
}

// A migrated legacy expression computes the same values as the expression a
// head binary binds for the same CREATE TABLE.
func TestPersistedDecimalMigrationMatchesFreshBinding(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	for _, tc := range []struct{ name, sql string }{
		{"signed_compare", "create table legacy_cmp(i bigint, tm time(0), constraint ck check(i > tm))"},
		{"virtual_compare", "create table legacy_cmp(i bigint, tm time(0), g bool generated always as (i > tm) virtual)"},
		{"stored_sum", "create table legacy_cmp(i bigint, tm time(0), g decimal(38,0) generated always as (i + tm) stored)"},
		{"stored_between", "create table legacy_cmp(i bigint, tm time(0), g bool generated always as (i between cast('00:00:00' as time(0)) and cast('00:00:01' as time(0))) stored)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owned := migrateLegacyDecimalTableDef(t, legacyDecimalTableDef(t, fixtures, tc.name))
			p, err := runOneStmt(NewMockOptimizer(false), t, tc.sql)
			require.NoError(t, err)
			fresh := p.GetDdl().GetCreateTable().GetTableDef()
			freshOwned := CloneTableDefForPlan(fresh, true)
			require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), freshOwned))
			if len(fresh.Checks) > 0 {
				require.Same(t, fresh.Checks[0], freshOwned.Checks[0], "fresh definitions are a no-op")
			}
			require.Same(t, fresh.Cols[2], freshOwned.Cols[2], "fresh definitions are a no-op")
			for _, value := range []int64{math.MinInt64, -1000000000000000000, -1, 0, 1, 2, 999999999999999999, 1000000000000000000, math.MaxInt64 - 1} {
				want, err := evalLegacyDecimalExpr(t, fresh, legacyDecimalExpr(fresh), uint64(value))
				require.NoError(t, err, "value=%d", value)
				got, err := evalLegacyDecimalExpr(t, owned, legacyDecimalExpr(owned), uint64(value))
				require.NoError(t, err, "value=%d", value)
				require.Equal(t, want, got, "value=%d", value)
			}
		})
	}
}

// DEFAULT and ON UPDATE expressions share the copy-on-write repair. Constant
// defaults are folded at CREATE time, so this places a genuine stored operator
// tree into both slots of a planner-owned clone.
func TestPersistedDecimalMigrationRepairsDefaultAndOnUpdate(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	source := legacyDecimalTableDef(t, fixtures, "stored_sum")
	stored := legacyDecimalTableDef(t, fixtures, "default_sum")
	operator := source.Cols[2].GeneratedCol.Expr
	stored.Cols[2].Default = &pb.Default{Expr: operator, OriginString: "i + tm"}
	stored.Cols[2].OnUpdate = &pb.OnUpdate{Expr: operator, OriginString: "i + tm"}
	wire, err := stored.Marshal()
	require.NoError(t, err)

	owned := migrateLegacyDecimalTableDef(t, stored)
	require.NotSame(t, stored.Cols[2], owned.Cols[2])
	require.Same(t, stored.Cols[0], owned.Cols[0])
	require.Same(t, stored.Cols[1], owned.Cols[1])
	require.Equal(t, "i + tm", owned.Cols[2].Default.OriginString)
	for _, expr := range []*pb.Expr{owned.Cols[2].Default.Expr, owned.Cols[2].OnUpdate.Expr} {
		got, err := evalLegacyDecimalExpr(t, owned, expr, 1000000000000000000)
		require.NoError(t, err)
		require.Equal(t, "1000000000000000001", got)
	}
	after, err := stored.Marshal()
	require.NoError(t, err)
	require.Equal(t, wire, after)
}

func TestMigrateLegacyCatalogTableDefStopsOnCanceledContext(t *testing.T) {
	stored := legacyDecimalTableDef(t, legacyDecimalCatalogFixtures(t), "signed_compare")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	owned := CloneTableDefForPlan(stored, true)
	require.ErrorIs(t, MigrateLegacyCatalogTableDef(ctx, owned), context.Canceled)
	require.Same(t, stored.Checks[0], owned.Checks[0])
	require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), nil))
}

// evalBitDecimalExpr evaluates expr for one row (id = 1, b, d) of a
// `(id int primary key, b bit(8), d decimal(4,2), ...)` fixture.
func evalBitDecimalExpr(t *testing.T, def *pb.TableDef, expr *pb.Expr, b uint64, d string) (string, error) {
	t.Helper()
	proc := testutil.NewProc(t)
	defer proc.Free()
	input := batch.NewWithSize(3)
	defer input.Clean(proc.Mp())
	for i := range input.Vecs {
		input.Vecs[i] = vector.NewVec(makeTypeByPlan2Type(def.Cols[i].Typ))
	}
	require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(1), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(input.Vecs[1], b, false, proc.Mp()))
	value, err := types.ParseDecimal64(d, def.Cols[2].Typ.Width, def.Cols[2].Typ.Scale)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed(input.Vecs[2], value, false, proc.Mp()))
	input.SetRowCount(1)
	exec, err := colexec.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer exec.Free()
	result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
	if err != nil {
		return "", err
	}
	return result.RowToString(0), nil
}

func bitDecimalFixtureExpr(def *pb.TableDef) *pb.Expr {
	if len(def.Checks) > 0 {
		return def.Checks[0].Check
	}
	return def.Cols[3].GetGeneratedCol().GetExpr()
}

// Issue #34559: before the width check, GREATEST and LEAST of BIT(8) and
// DECIMAL(4,2) stored CAST(b AS DECIMAL64(4,2)) for the BIT operand, because
// their common decimal target ignored BIT. Reusing that cast after the
// upgrade rejected BIT values from 100 on. The migration rebinds GREATEST and
// LEAST so they hold the declared BIT(8) domain again.
func TestPersistedGreatestLeastBitCoercionsSurviveCatalogUpgrade(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	for _, tc := range []struct {
		name, sql string
		want      map[uint64]string
	}{
		{"old_greatest", "create table old_greatest(id int primary key, b bit(8), d decimal(4,2), g decimal(22,2) generated always as (greatest(b, d)) stored)",
			map[uint64]string{0: "12.34", 12: "12.34", 99: "99.00", 100: "100.00", 255: "255.00"}},
		{"least_virtual", "create table least_virtual(id int primary key, b bit(8), d decimal(4,2), g decimal(22,2) generated always as (least(b, d)) virtual)",
			map[uint64]string{0: "0.00", 12: "12.00", 99: "12.34", 100: "12.34", 255: "12.34"}},
		{"old_least", "create table old_least(id int primary key, b bit(8), d decimal(4,2), constraint ck check(least(b, d) > 0))",
			map[uint64]string{0: "false", 12: "true", 99: "true", 100: "true", 255: "true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, tc.name)
			wire, err := stored.Marshal()
			require.NoError(t, err)

			// The stored tree accepts 99 and rejects 100 at DECIMAL64(4,2).
			got, err := evalBitDecimalExpr(t, stored, bitDecimalFixtureExpr(stored), 99, "12.34")
			require.NoError(t, err)
			require.Equal(t, tc.want[99], got)
			for _, b := range []uint64{100, 255} {
				_, err = evalBitDecimalExpr(t, stored, bitDecimalFixtureExpr(stored), b, "12.34")
				requireDecimalWidthError(t, err)
				require.Contains(t, err.Error(), "Decimal64(4,2)")
			}

			owned := migrateLegacyDecimalTableDef(t, stored)
			expr := bitDecimalFixtureExpr(owned)
			require.Equal(t, bitDecimalFixtureExpr(stored).Typ, expr.Typ, "the result type is kept")
			p, err := runOneStmt(NewMockOptimizer(false), t, tc.sql)
			require.NoError(t, err)
			fresh := p.GetDdl().GetCreateTable().GetTableDef()
			for b, want := range tc.want {
				got, err := evalBitDecimalExpr(t, owned, expr, b, "12.34")
				require.NoError(t, err, "b=%d", b)
				require.Equal(t, want, got, "b=%d", b)
				freshGot, err := evalBitDecimalExpr(t, fresh, bitDecimalFixtureExpr(fresh), b, "12.34")
				require.NoError(t, err, "fresh b=%d", b)
				require.Equal(t, freshGot, got, "migrated and fresh bindings agree for b=%d", b)
			}

			first, err := owned.Marshal()
			require.NoError(t, err)
			require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), owned))
			second, err := owned.Marshal()
			require.NoError(t, err)
			require.Equal(t, first, second, "migration must be idempotent")
			after, err := stored.Marshal()
			require.NoError(t, err)
			require.Equal(t, wire, after, "catalog TableDef must stay unchanged")
		})
	}
}

// A rebound GREATEST keeps a declared column type and an explicit CAST. On
// the base, g DECIMAL(4,2) AS (GREATEST(b, d)) has no assignment cast because
// GREATEST already returned DECIMAL64(4,2), so the migration restores the
// cast that a fresh CREATE adds and the expression keeps the column type.
func TestPersistedGreatestKeepsDeclaredAndExplicitCasts(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)

	t.Run("declared column type", func(t *testing.T) {
		stored := legacyDecimalTableDef(t, fixtures, "greatest_declared")
		storedRoot := bitDecimalFixtureExpr(stored)
		require.Equal(t, "greatest", storedRoot.GetF().Func.ObjName, "the base stored no assignment cast")
		owned := migrateLegacyDecimalTableDef(t, stored)
		root := bitDecimalFixtureExpr(owned)
		require.Equal(t, "cast", root.GetF().Func.ObjName)
		require.Equal(t, storedRoot.Typ, root.Typ)
		rebound := root.GetF().Args[0]
		require.Equal(t, "greatest", rebound.GetF().Func.ObjName)
		require.GreaterOrEqual(t, rebound.Typ.Width-rebound.Typ.Scale, int32(3), "GREATEST holds BIT(8)")

		p, err := runOneStmt(NewMockOptimizer(false), t,
			"create table greatest_declared(id int primary key, b bit(8), d decimal(4,2), g decimal(4,2) generated always as (greatest(b, d)) stored)")
		require.NoError(t, err)
		fresh := p.GetDdl().GetCreateTable().GetTableDef()
		freshWire, err := bitDecimalFixtureExpr(fresh).Marshal()
		require.NoError(t, err)
		ownedWire, err := root.Marshal()
		require.NoError(t, err)
		require.Equal(t, freshWire, ownedWire, "the migrated tree is the fresh head binding")
		for _, def := range []*pb.TableDef{owned, fresh} {
			for b, want := range map[uint64]string{0: "12.34", 99: "99.00"} {
				got, err := evalBitDecimalExpr(t, def, bitDecimalFixtureExpr(def), b, "12.34")
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
			for _, b := range []uint64{100, 255} {
				_, err := evalBitDecimalExpr(t, def, bitDecimalFixtureExpr(def), b, "12.34")
				requireDecimalWidthError(t, err)
			}
		}
	})

	t.Run("explicit cast", func(t *testing.T) {
		// GREATEST(CAST(b AS DECIMAL(4,2)), d) keeps the explicit overload,
		// which clamps 100 to 99.99 on both revisions.
		stored := legacyDecimalTableDef(t, fixtures, "explicit_greatest")
		owned := migrateLegacyDecimalTableDef(t, stored)
		require.Same(t, stored.Cols[3], owned.Cols[3])
		explicit := bitDecimalFixtureExpr(owned).GetF().Args[0].GetF().Args[0]
		_, overload := function.DecodeOverloadID(explicit.GetF().Func.Obj)
		require.Equal(t, int32(1), overload)
		for b, want := range map[uint64]string{99: "99.00", 100: "99.99", 255: "99.99"} {
			got, err := evalBitDecimalExpr(t, owned, bitDecimalFixtureExpr(owned), b, "12.34")
			require.NoError(t, err, "b=%d", b)
			require.Equal(t, want, got, "b=%d", b)
		}
	})
}

// evalConstantExpr evaluates an expression that references no column.
func evalConstantExpr(t *testing.T, expr *pb.Expr) (string, error) {
	t.Helper()
	proc := testutil.NewProc(t)
	defer proc.Free()
	exec, err := colexec.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer exec.Free()
	result, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return "", err
	}
	return result.RowToString(0), nil
}

// registerLegacyDecimalTable adds a base-catalog TableDef to a mock planner.
func registerLegacyDecimalTable(t *testing.T, mock *MockOptimizer, def *pb.TableDef, name string, tableID uint64) {
	t.Helper()
	owned := DeepCopyTableDef(def, true)
	owned.Name = name
	owned.TblId = tableID
	owned.DbName = "tpch"
	owned.Cols = append(owned.Cols, MakeRowIdColDef())
	owned.Name2ColIndex = make(map[string]int32, len(owned.Cols))
	pk := 0
	for i, col := range owned.Cols {
		owned.Name2ColIndex[col.Name] = int32(i)
		if col.Name == owned.Pkey.GetPkeyColName() {
			pk = i
		}
	}
	mock.ctxt.tables[name] = owned
	mock.ctxt.objects[name] = &ObjectRef{SchemaName: "tpch", ObjName: name, Obj: int64(tableID)}
	mock.ctxt.id2name[tableID] = name
	mock.ctxt.pks[name] = []int{pk}
}

// Issue #34559: the base folded DEFAULT 10 for DECIMAL(1,0) into a DECIMAL64
// literal without checking its width. The definition stays readable, and a
// write that supplies the column is unaffected, but applying the default to
// a write must not persist an out-of-range value.
func TestFoldedLegacyDecimalDefaultIsValidatedWhenApplied(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)

	t.Run("folded literals", func(t *testing.T) {
		for _, tc := range []struct{ name, text, wantErr string }{
			{"default_narrow", "10", "10 beyond the range, can't be converted to Decimal64(1,0)"},
			{"default_narrow128", "1000000000000000000.00", "1000000000000000000.00 beyond the range, can't be converted to Decimal128(20,2)"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stored := legacyDecimalTableDef(t, fixtures, tc.name)
				col := stored.Cols[1]
				require.NotNil(t, col.Default.Expr.GetLit(), "the base folded the default")
				// Resolve keeps the stored definition.
				owned := migrateLegacyDecimalTableDef(t, stored)
				require.Same(t, col, owned.Cols[1])
				got, err := evalConstantExpr(t, col.Default.Expr)
				require.NoError(t, err)
				require.Equal(t, tc.text, got)

				_, err = getDefaultExpr(t.Context(), owned.Cols[1])
				requireDecimalWidthError(t, err)
				require.Contains(t, err.Error(), tc.wantErr)
			})
		}
	})

	t.Run("DECIMAL256 keeps its cast", func(t *testing.T) {
		// Plans have no DECIMAL256 literal, so the base kept the cast and the
		// head cast rejects the value when the default runs.
		stored := legacyDecimalTableDef(t, fixtures, "default_narrow256")
		col := stored.Cols[1]
		require.Nil(t, col.Default.Expr.GetLit())
		expr, err := getDefaultExpr(t.Context(), col)
		require.NoError(t, err)
		_, err = evalConstantExpr(t, expr)
		requireDecimalWidthError(t, err)
		require.Contains(t, err.Error(), "Decimal256(65,60)")
	})

	t.Run("in-range folded default", func(t *testing.T) {
		stored := legacyDecimalTableDef(t, fixtures, "default_sum")
		expr, err := getDefaultExpr(t.Context(), stored.Cols[2])
		require.NoError(t, err)
		got, err := evalConstantExpr(t, expr)
		require.NoError(t, err)
		require.Equal(t, "1000000000000000001", got)
	})

	t.Run("boundaries", func(t *testing.T) {
		literal := func(typ pb.Type, value *pb.Literal) *pb.ColDef {
			return &pb.ColDef{Name: "d", Typ: typ, Default: &pb.Default{
				NullAbility: true, Expr: &pb.Expr{Typ: typ, Expr: &pb.Expr_Lit{Lit: value}},
			}}
		}
		d64 := func(a int64) *pb.Literal {
			return &pb.Literal{Value: &pb.Literal_Decimal64Val{Decimal64Val: &pb.Decimal64{A: a}}}
		}
		dec10 := pb.Type{Id: int32(types.T_decimal64), Width: 1, Scale: 0}
		dec42 := pb.Type{Id: int32(types.T_decimal64), Width: 4, Scale: 2}
		for _, tc := range []struct {
			col *pb.ColDef
			ok  bool
		}{
			{literal(dec10, d64(9)), true},
			{literal(dec10, d64(-9)), true},
			{literal(dec10, d64(10)), false},
			{literal(dec10, d64(-10)), false},
			{literal(dec42, d64(9999)), true},
			{literal(dec42, d64(-9999)), true},
			{literal(dec42, d64(10000)), false},
			{literal(dec42, &pb.Literal{Isnull: true}), true},
		} {
			_, err := getDefaultExpr(t.Context(), tc.col)
			if tc.ok {
				require.NoError(t, err, "%v", tc.col.Default.Expr)
			} else {
				requireDecimalWidthError(t, err)
			}
		}
	})

	t.Run("write plans", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerLegacyDecimalTable(t, mock, legacyDecimalTableDef(t, fixtures, "default_narrow"), "default_narrow", 990001)
		registerLegacyDecimalTable(t, mock, legacyDecimalTableDef(t, fixtures, "default_sum"), "default_in_range", 990002)
		for _, sql := range []string{
			"select id, d from default_narrow",
			"insert into default_narrow values (2, 5)",
			"insert into default_narrow(id, d) values (2, 5)",
			"update default_narrow set d = 5 where id = 1",
			"insert into default_in_range(i, tm) values (1, '00:00:01')",
			"insert into default_in_range(i, tm, d) values (1, '00:00:01', default)",
			"update default_in_range set d = default where i = 1",
		} {
			_, err := runOneStmt(mock, t, sql)
			require.NoError(t, err, sql)
		}
		for _, sql := range []string{
			"insert into default_narrow(id) values (3)",
			"insert into default_narrow values (3, default)",
			"insert into default_narrow(id) select 3",
			"update default_narrow set d = default where id = 1",
			"replace into default_narrow(id) values (3)",
			"insert into default_narrow values (1, 5) on duplicate key update d = default",
		} {
			_, err := runOneStmt(mock, t, sql)
			requireDecimalWidthError(t, err)
			require.True(t, strings.Contains(err.Error(), "Decimal64(1,0)"), "%s: %v", sql, err)
		}
	})
}

// Issue #34559: the folded-default check validates the stored binary
// coefficient. Formatting a DECIMAL(38,38) .999... (38 nines) default and
// parsing the text again rounded it up to the out-of-range 1, so every write
// that applied the valid default failed.
func TestFoldedDecimalDefaultUsesStoredCoefficient(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	nines := func(n int) string { return strings.Repeat("9", n) }

	t.Run("base defaults at the precision boundary", func(t *testing.T) {
		for name, want := range map[string]map[string]string{
			"default_frac38":  {"p": "0." + nines(38), "n": "-0." + nines(38)},
			"default_frac18":  {"p": "0." + nines(18), "n": "-0." + nines(18)},
			"default_int_max": {"p18": nines(18), "n18": "-" + nines(18), "p38": nines(38), "n38": "-" + nines(38)},
		} {
			stored := legacyDecimalTableDef(t, fixtures, name)
			checked := 0
			for _, col := range stored.Cols {
				text, ok := want[col.Name]
				if !ok {
					continue
				}
				checked++
				require.NotNil(t, col.Default.Expr.GetLit(), "%s.%s: the base folded the default", name, col.Name)
				expr, err := getDefaultExpr(t.Context(), col)
				require.NoError(t, err, "%s.%s", name, col.Name)
				got, err := evalConstantExpr(t, expr)
				require.NoError(t, err, "%s.%s", name, col.Name)
				require.Equal(t, text, got, "%s.%s", name, col.Name)
			}
			require.Equal(t, len(want), checked, name)
		}
	})

	t.Run("write plans apply the boundary defaults", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerLegacyDecimalTable(t, mock, legacyDecimalTableDef(t, fixtures, "default_frac38"), "default_frac38", 990011)
		registerLegacyDecimalTable(t, mock, legacyDecimalTableDef(t, fixtures, "default_frac18"), "default_frac18", 990012)
		registerLegacyDecimalTable(t, mock, legacyDecimalTableDef(t, fixtures, "default_int_max"), "default_int_max", 990013)
		for _, sql := range []string{
			"insert into default_frac38(id) values (1)",
			"insert into default_frac38 values (2, default, default)",
			"update default_frac38 set p = default, n = default where id = 1",
			"insert into default_frac38 values (1, 0.5, -0.5) on duplicate key update p = default, n = default",
			"insert into default_frac18(id) values (1)",
			"insert into default_frac18 values (2, default, default)",
			"update default_frac18 set p = default, n = default where id = 1",
			"insert into default_frac18 values (1, 0.5, -0.5) on duplicate key update p = default, n = default",
			"insert into default_int_max(id) values (1)",
			"insert into default_int_max values (2, default, default, default, default)",
			"update default_int_max set p18 = default, n18 = default, p38 = default, n38 = default where id = 1",
			"insert into default_int_max values (1, 1, 1, 1, 1) on duplicate key update p18 = default, n18 = default, p38 = default, n38 = default",
		} {
			_, err := runOneStmt(mock, t, sql)
			require.NoError(t, err, sql)
		}
	})

	t.Run("coefficient bounds", func(t *testing.T) {
		d128 := func(text string, negative bool) types.Decimal128 {
			v, err := types.ParseDecimal128(text, 38, 0)
			require.NoError(t, err)
			if negative {
				v = v.Minus()
			}
			return v
		}
		plus1 := func(v types.Decimal128) types.Decimal128 {
			next, err := v.Add128(types.Decimal128{B0_63: 1})
			require.NoError(t, err)
			return next
		}
		lit128 := func(v types.Decimal128) *pb.Literal {
			return &pb.Literal{Value: &pb.Literal_Decimal128Val{Decimal128Val: &pb.Decimal128{A: int64(v.B0_63), B: int64(v.B64_127)}}}
		}
		lit64 := func(v int64) *pb.Literal {
			return &pb.Literal{Value: &pb.Literal_Decimal64Val{Decimal64Val: &pb.Decimal64{A: v}}}
		}
		max38, max18 := d128(nines(38), false), d128(nines(18), false)
		pow38, pow18 := plus1(max38), plus1(max18)
		for _, tc := range []struct {
			name         string
			oid          types.T
			width, scale int32
			litScale     int32
			lit          *pb.Literal
			ok           bool
		}{
			{"decimal(38,38) +max", types.T_decimal128, 38, 38, 38, lit128(max38), true},
			{"decimal(38,38) -max", types.T_decimal128, 38, 38, 38, lit128(max38.Minus()), true},
			{"decimal(38,38) +1", types.T_decimal128, 38, 38, 38, lit128(pow38), false},
			{"decimal(38,38) -1", types.T_decimal128, 38, 38, 38, lit128(pow38.Minus()), false},
			{"decimal(18,18) +max", types.T_decimal128, 18, 18, 18, lit128(max18), true},
			{"decimal(18,18) -max", types.T_decimal128, 18, 18, 18, lit128(max18.Minus()), true},
			{"decimal(18,18) +1", types.T_decimal128, 18, 18, 18, lit128(pow18), false},
			{"decimal(18,18) -1", types.T_decimal128, 18, 18, 18, lit128(pow18.Minus()), false},
			{"decimal(18,0) +max", types.T_decimal128, 18, 0, 0, lit128(max18), true},
			{"decimal(18,0) -max", types.T_decimal128, 18, 0, 0, lit128(max18.Minus()), true},
			{"decimal(18,0) +10^18", types.T_decimal128, 18, 0, 0, lit128(pow18), false},
			{"decimal(38,0) +max", types.T_decimal128, 38, 0, 0, lit128(max38), true},
			{"decimal(38,0) -max", types.T_decimal128, 38, 0, 0, lit128(max38.Minus()), true},
			{"decimal(38,0) -10^38", types.T_decimal128, 38, 0, 0, lit128(pow38.Minus()), false},
			{"decimal128 minimum", types.T_decimal128, 38, 0, 0, lit128(types.Decimal128{B64_127: 1 << 63}), false},
			{"decimal64(18,18) +max", types.T_decimal64, 18, 18, 18, lit64(999999999999999999), true},
			{"decimal64(18,18) -max", types.T_decimal64, 18, 18, 18, lit64(-999999999999999999), true},
			{"decimal64(18,18) +1", types.T_decimal64, 18, 18, 18, lit64(1000000000000000000), false},
			{"decimal64(18,18) -1", types.T_decimal64, 18, 18, 18, lit64(-1000000000000000000), false},
			{"decimal64 minimum", types.T_decimal64, 18, 0, 0, lit64(math.MinInt64), false},
			{"decimal(1,0) +10", types.T_decimal64, 1, 0, 0, lit64(10), false},
			{"decimal(1,0) -10", types.T_decimal64, 1, 0, 0, lit64(-10), false},
			// A literal at another scale is rescaled like a DECIMAL cast:
			// exactly upward, rounding half away from zero downward.
			{"12.34 into decimal(3,1)", types.T_decimal64, 3, 1, 2, lit64(1234), true},
			{"99.95 into decimal(3,1)", types.T_decimal64, 3, 1, 2, lit64(9995), false},
			{"-99.94 into decimal(3,1)", types.T_decimal64, 3, 1, 2, lit64(-9994), true},
			{"-99.95 into decimal(3,1)", types.T_decimal64, 3, 1, 2, lit64(-9995), false},
			{"9 into decimal(2,1)", types.T_decimal64, 2, 1, 0, lit64(9), true},
			{"10 into decimal(2,1)", types.T_decimal64, 2, 1, 0, lit64(10), false},
			{"max38 into decimal(38,1)", types.T_decimal128, 38, 1, 0, lit128(max38), false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				colTyp := pb.Type{Id: int32(tc.oid), Width: tc.width, Scale: tc.scale}
				litTyp := colTyp
				litTyp.Scale = tc.litScale
				if tc.litScale != tc.scale {
					litTyp.Width = 38
				}
				col := &pb.ColDef{Name: "d", Typ: colTyp, Default: &pb.Default{
					NullAbility: true, Expr: &pb.Expr{Typ: litTyp, Expr: &pb.Expr_Lit{Lit: tc.lit}},
				}}
				_, err := getDefaultExpr(t.Context(), col)
				if tc.ok {
					require.NoError(t, err)
					return
				}
				requireDecimalWidthError(t, err)
				require.Contains(t, err.Error(), "("+strconv.Itoa(int(tc.width))+","+strconv.Itoa(int(tc.scale))+")")
			})
		}
	})
}

// legacyDecimalFixtureSQL lists the base CREATE TABLE statements of the
// fixtures (see testdata/LEGACY_DECIMAL_CATALOG.md).
var legacyDecimalFixtureSQL = map[string]string{
	"signed_compare":    "create table legacy_cmp(i bigint, tm time(0), constraint ck check(i > tm))",
	"unsigned_compare":  "create table legacy_cmp(i bigint unsigned, tm time(0), constraint ck check(i > tm))",
	"bit_compare":       "create table legacy_cmp(i bit(64), tm time(0), constraint ck check(i > tm))",
	"arithmetic":        "create table legacy_cmp(i bigint, tm time(0), constraint ck check(abs(i + tm) > 0))",
	"ranged_compare":    "create table legacy_cmp(i bigint, tm time(0), constraint ck check(i not between tm and tm))",
	"nested_explicit":   "create table legacy_cmp(i bigint, tm time(0), constraint ck check(cast(abs(i + tm) as decimal(18,0)) > 0))",
	"stored_compare":    "create table legacy_cmp(i bigint, tm time(0), g bool generated always as (i > tm) stored)",
	"virtual_compare":   "create table legacy_cmp(i bigint, tm time(0), g bool generated always as (i > tm) virtual)",
	"stored_sum":        "create table legacy_cmp(i bigint, tm time(0), g decimal(38,0) generated always as (i + tm) stored)",
	"virtual_sum":       "create table legacy_cmp(i bigint, tm time(0), g decimal(38,0) generated always as (i + tm) virtual)",
	"stored_mul":        "create table legacy_cmp(i bigint, tm time(0), g decimal(38,0) generated always as (i * tm) stored)",
	"stored_div":        "create table legacy_cmp(i bigint, tm time(0), g bigint generated always as (i div tm) stored)",
	"stored_between":    "create table legacy_cmp(i bigint, tm time(0), g bool generated always as (i between cast('00:00:00' as time(0)) and cast('00:00:01' as time(0))) stored)",
	"narrow_sum":        "create table legacy_cmp(i bigint, tm time(0), g decimal(1,0) generated always as (i + tm) stored)",
	"old_greatest":      "create table old_greatest(id int primary key, b bit(8), d decimal(4,2), g decimal(22,2) generated always as (greatest(b, d)) stored)",
	"least_virtual":     "create table least_virtual(id int primary key, b bit(8), d decimal(4,2), g decimal(22,2) generated always as (least(b, d)) virtual)",
	"old_least":         "create table old_least(id int primary key, b bit(8), d decimal(4,2), constraint ck check(least(b, d) > 0))",
	"greatest_declared": "create table greatest_declared(id int primary key, b bit(8), d decimal(4,2), g decimal(4,2) generated always as (greatest(b, d)) stored)",
	"explicit_greatest": "create table explicit_greatest(id int primary key, b bit(8), d decimal(4,2), g decimal(22,2) generated always as (greatest(cast(b as decimal(4,2)), d)) stored)",

	"nested_coalesce":          "create table nested_coalesce(id int primary key, b bit(64), a decimal(16,0), d decimal(18,2), g decimal(38,2) generated always as (coalesce(greatest(b, a), d)) stored)",
	"nested_if":                "create table nested_if(id int primary key, b bit(64), a decimal(16,0), d decimal(18,2), g decimal(38,2) generated always as (if(b > 0, greatest(b, a), d)) stored)",
	"nested_case":              "create table nested_case(id int primary key, b bit(64), a decimal(16,0), d decimal(18,2), g decimal(38,2) generated always as (case when b > 0 then greatest(b, a) else d end) stored)",
	"nested_plus":              "create table nested_plus(id int primary key, b bit(64), a decimal(16,0), d decimal(18,2), g decimal(38,2) generated always as (greatest(b, a) + d) stored)",
	"nested_explicit_cast":     "create table nested_explicit_cast(id int primary key, b bit(64), a decimal(16,0), d decimal(18,2), g decimal(38,2) generated always as (coalesce(cast(greatest(b, a) as decimal(20,0)), d)) stored)",
	"nested_check":             "create table nested_check(id int primary key, b bit(64), a decimal(16,0), d decimal(18,2), constraint ck check(coalesce(greatest(b, a), d) > 0))",
	"greatest_null":            "create table greatest_null(id int primary key, b bit(8), d decimal(4,2), g decimal(38,2) generated always as (greatest(b, d, null)) stored)",
	"greatest_cast_null":       "create table greatest_cast_null(id int primary key, b bit(8), d decimal(4,2), g decimal(38,2) generated always as (greatest(b, d, cast(null as decimal(4,2)))) stored)",
	"greatest_null_check":      "create table greatest_null_check(id int primary key, b bit(8), d decimal(4,2), constraint ck check(greatest(b, d, null) is null))",
	"greatest_cast_null_check": "create table greatest_cast_null_check(id int primary key, b bit(8), d decimal(4,2), constraint ck check(greatest(b, d, cast(null as decimal(4,2))) is null))",
	"greatest_sum_wide":        "create table legacy_cmp(i bigint, tm time(0), wide decimal(30,2), g decimal(38,2) generated always as (greatest(i + tm, wide)) stored)",
	"coalesce_sum_wide":        "create table legacy_cmp(i bigint, tm time(0), wide decimal(30,2), g decimal(38,2) generated always as (coalesce(i + tm, wide)) stored)",
	"in_list":                  "create table legacy_cmp(i bigint, tm time(0), constraint ck check((i + tm) in (1, 2, 3)))",
	"date_add_interval":        "create table legacy_cmp(i bigint, tm time(0), dt datetime, g datetime generated always as (date_add(dt, interval (i + tm) second)) stored)",
	"literal_compare":          "create table literal_compare(id int primary key, d decimal(4,2), constraint ck check(d < 500))",
	"literal_fits":             "create table literal_fits(id int primary key, d decimal(4,2), constraint ck check(d > 5))",
	"wide_bit":                 "create table wide_bit(id int primary key, b bit(64), d decimal(65,60), g decimal(65,60) generated always as (least(b, d)) stored)",
	"wide_bit_reversed":        "create table wide_bit_reversed(id int primary key, b bit(64), d decimal(65,60), g decimal(65,60) generated always as (least(d, b)) stored)",

	"explicit_null_int":      "create table explicit_null_int(id int primary key, b bit(64), a decimal(16,0), g decimal(38,2) generated always as (greatest(b, a, cast(null as int))) stored)",
	"explicit_null_bigint":   "create table explicit_null_bigint(id int primary key, b bit(64), a decimal(16,0), g decimal(38,2) generated always as (greatest(b, a, cast(null as bigint))) stored)",
	"explicit_null_year":     "create table explicit_null_year(id int primary key, b bit(64), a decimal(16,0), g decimal(38,2) generated always as (greatest(b, a, cast(null as year))) stored)",
	"explicit_null_decimal":  "create table explicit_null_decimal(id int primary key, b bit(64), a decimal(16,0), g decimal(38,2) generated always as (greatest(b, a, cast(null as decimal(4,2)))) stored)",
	"explicit_identity_year": "create table explicit_identity_year(id int primary key, b bit(64), a decimal(16,0), y year, g decimal(38,2) generated always as (greatest(b, a, cast(y as year))) stored)",
	"explicit_null_time":     "create table explicit_null_time(id int primary key, i bigint, g decimal(38,2) generated always as (i + cast(null as time)) stored)",
	"literal_sum":            "create table literal_sum(id int primary key, tm time(0), g decimal(38,2) generated always as (5 + tm) stored)",
	"literal_sum_reversed":   "create table literal_sum_reversed(id int primary key, tm time(0), g decimal(38,2) generated always as (tm + 5) stored)",
	"literal_decimal_sum":    "create table literal_decimal_sum(id int primary key, d decimal(4,2), g decimal(38,2) generated always as (d + 5) stored)",
	"literal_time_compare":   "create table literal_time_compare(id int primary key, tm time(0), g bool generated always as (tm > 5) stored)",

	"in_literal":               "create table in_literal(id int primary key, d decimal(4,2), constraint ck check(d in (5, 500)))",
	"in_literal_generated":     "create table in_literal_generated(id int primary key, d decimal(4,2), g bool generated always as (d in (5, 500)) stored)",
	"in_literal_mixed":         "create table in_literal_mixed(id int primary key, d decimal(4,2), constraint ck check(d in (5, 500, 7)))",
	"in_literal_expr":          "create table in_literal_expr(id int primary key, d decimal(4,2), constraint ck check(abs(d) in (5, 500)))",
	"not_in_literal":           "create table not_in_literal(id int primary key, d decimal(4,2), constraint ck check(d not in (5, 500)))",
	"not_in_literal_generated": "create table not_in_literal_generated(id int primary key, d decimal(4,2), g bool generated always as (d not in (5, 500)) stored)",
	"nested_identity_cast":     "create table nested_identity_cast(id int primary key, tm time(0), g bigint generated always as (cast(cast(5 + tm as bigint) as bigint)) stored)",
	"assign_identity":          "create table assign_identity(id int primary key, b bit(64), a decimal(16,0), g decimal(20,0) generated always as (greatest(b, a)) stored)",
	"between_scale0":           "create table between_scale0(id int primary key, d decimal(4,0), constraint ck check(d between 0 and 5))",
	"between_out_of_range":     "create table between_out_of_range(id int primary key, d decimal(4,0), constraint ck check(d between 0 and 50000))",
	"between_time":             "create table between_time(id int primary key, tm time(0), constraint ck check(tm between 0 and 5))",
}

// The repaired tree is the tree a head binary binds for the same CREATE
// TABLE. ALTER ... COPY re-creates the table from its SQL, so this keeps
// catalog definitions written before and after the upgrade comparable, e.g.
// for DATA BRANCH schema reconciliation.
func TestPersistedDecimalMigrationReproducesFreshBinding(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	for name, sql := range legacyDecimalFixtureSQL {
		t.Run(name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, name)
			owned := migrateLegacyDecimalTableDef(t, stored)
			p, err := runOneStmt(NewMockOptimizer(false), t, sql)
			require.NoError(t, err)
			fresh := p.GetDdl().GetCreateTable().GetTableDef()
			require.Equal(t, len(fresh.Checks), len(owned.Checks))
			for i := range fresh.Checks {
				require.True(t, proto.Equal(fresh.Checks[i].Check, owned.Checks[i].Check),
					"check\nmigrated: %s\nfresh:    %s", owned.Checks[i].Check, fresh.Checks[i].Check)
			}
			for i, col := range fresh.Cols {
				if col.GeneratedCol == nil {
					continue
				}
				got := owned.Cols[i].GeneratedCol.Expr
				require.True(t, proto.Equal(col.GeneratedCol.Expr, got),
					"%s\nmigrated: %s\nfresh:    %s", col.Name, got, col.GeneratedCol.Expr)
			}
		})
	}
}
