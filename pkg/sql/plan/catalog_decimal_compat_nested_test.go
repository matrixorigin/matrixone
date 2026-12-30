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
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// evalLegacyRow evaluates expr for one row of def. row maps column names to
// values; a missing column is NULL.
func evalLegacyRow(t *testing.T, def *pb.TableDef, expr *pb.Expr, row map[string]string) (string, error) {
	t.Helper()
	proc := testutil.NewProc(t)
	defer proc.Free()
	proc.Base.SessionInfo.TimeZone = time.UTC
	input := batch.NewWithSize(len(def.Cols))
	defer input.Clean(proc.Mp())
	for i, col := range def.Cols {
		typ := makeTypeByPlan2Type(col.Typ)
		vec := vector.NewVec(typ)
		input.Vecs[i] = vec
		text, ok := row[col.Name]
		if !ok {
			require.NoError(t, vector.AppendNull(vec, proc.Mp()))
			continue
		}
		var err error
		switch typ.Oid {
		case types.T_json:
			doc, perr := types.ParseStringToByteJson(text)
			require.NoError(t, perr)
			data, perr := types.EncodeJson(doc)
			require.NoError(t, perr)
			err = vector.AppendBytes(vec, data, false, proc.Mp())
		case types.T_varchar:
			err = vector.AppendBytes(vec, []byte(text), false, proc.Mp())
		case types.T_bool:
			v, perr := strconv.ParseBool(text)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		case types.T_int32:
			v, perr := strconv.ParseInt(text, 10, 32)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, int32(v), false, proc.Mp())
		case types.T_int64:
			v, perr := strconv.ParseInt(text, 10, 64)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		case types.T_uint64, types.T_bit:
			v, perr := strconv.ParseUint(text, 10, 64)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		case types.T_enum:
			v, perr := strconv.ParseUint(text, 10, 16)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, types.Enum(v), false, proc.Mp())
		case types.T_timestamp:
			v, perr := types.ParseTimestamp(time.UTC, text, typ.Scale)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		case types.T_time:
			v, perr := types.ParseTime(text, typ.Scale)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		case types.T_year:
			v, perr := types.ParseMoYear(text)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		case types.T_datetime:
			v, perr := types.ParseDatetime(text, typ.Scale)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		case types.T_decimal64:
			v, perr := types.ParseDecimal64(text, typ.Width, typ.Scale)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		case types.T_decimal128:
			v, perr := types.ParseDecimal128(text, typ.Width, typ.Scale)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		case types.T_decimal256:
			v, perr := types.ParseDecimal256(text, typ.Width, typ.Scale)
			require.NoError(t, perr)
			err = vector.AppendFixed(vec, v, false, proc.Mp())
		default:
			t.Fatalf("unsupported column type %s", typ)
		}
		require.NoError(t, err)
	}
	input.SetRowCount(1)
	exec, err := colexec.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer exec.Free()
	result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
	if err != nil {
		return "", err
	}
	if result.GetType().Oid == types.T_varchar && !result.GetNulls().Contains(0) {
		return result.GetStringAt(0), nil
	}
	return result.RowToString(0), nil
}

// legacyFixtureExpr is the CHECK or generated expression of a fixture.
func legacyFixtureExpr(def *pb.TableDef) *pb.Expr {
	if len(def.Checks) > 0 {
		return def.Checks[0].Check
	}
	for _, col := range def.Cols {
		if col.GeneratedCol != nil {
			return col.GeneratedCol.Expr
		}
	}
	return nil
}

// freshLegacyFixture binds a fixture's CREATE TABLE with the head planner.
func freshLegacyFixture(t *testing.T, name string) *pb.TableDef {
	t.Helper()
	sql, ok := legacyDecimalFixtureSQL[name]
	require.True(t, ok, name)
	p, err := runOneStmt(NewMockOptimizer(false), t, sql)
	require.NoError(t, err)
	return p.GetDdl().GetCreateTable().GetTableDef()
}

// requireMigrationIsStable checks that a second migration is a no-op and the
// catalog TableDef keeps its bytes.
func requireMigrationIsStable(t *testing.T, stored, owned *pb.TableDef, wire []byte) {
	t.Helper()
	first, err := owned.Marshal()
	require.NoError(t, err)
	require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), owned))
	second, err := owned.Marshal()
	require.NoError(t, err)
	require.Equal(t, first, second, "migration must be idempotent")
	after, err := stored.Marshal()
	require.NoError(t, err)
	require.Equal(t, wire, after, "catalog TableDef must stay unchanged")
}

func requireCastOverload(t *testing.T, expr *pb.Expr, overload int32, typ pb.Type) *pb.Expr {
	t.Helper()
	fn := expr.GetF()
	require.NotNil(t, fn, "%s", expr)
	require.Equal(t, "cast", fn.Func.ObjName, "%s", expr)
	_, got := function.DecodeOverloadID(fn.Func.Obj)
	require.Equal(t, overload, got, "%s", expr)
	require.True(t, sameCatalogDecimalType(typ, expr.Typ), "want %v, got %v", typ, expr.Typ)
	return fn.Args[0]
}

func decimalPlanType(oid types.T, width, scale int32) pb.Type {
	return pb.Type{Id: int32(oid), Width: width, Scale: scale}
}

// Issue #34559: a repaired GREATEST(b, a) for BIT(64) and DECIMAL(16,0)
// widens from DECIMAL64(16,0) to DECIMAL128(20,0). The enclosing function
// must be rebound too. Keeping COALESCE's stored CAST(... AS
// DECIMAL128(18,2)) around the widened GREATEST rejected b = 10^16, which the
// base stored as 10000000000000000.00 in the DECIMAL(38,2) column.
func TestPersistedEnclosingFunctionsAreRebound(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	row := func(b string) map[string]string {
		return map[string]string{"id": "1", "b": b, "a": "1", "d": "12.34"}
	}
	for _, tc := range []struct {
		name        string
		below, edge string // results the base returned for b = 10^16-1 and 10^16
	}{
		{"nested_coalesce", "9999999999999999.00", "10000000000000000.00"},
		{"nested_if", "9999999999999999.00", "10000000000000000.00"},
		{"nested_case", "9999999999999999.00", "10000000000000000.00"},
		{"nested_plus", "10000000000000011.34", "10000000000000012.34"},
		{"nested_check", "true", "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, tc.name)
			wire, err := stored.Marshal()
			require.NoError(t, err)
			got, err := evalLegacyRow(t, stored, legacyFixtureExpr(stored), row("9999999999999999"))
			require.NoError(t, err)
			require.Equal(t, tc.below, got)
			_, err = evalLegacyRow(t, stored, legacyFixtureExpr(stored), row("10000000000000000"))
			requireDecimalWidthError(t, err)

			owned := migrateLegacyDecimalTableDef(t, stored)
			expr := legacyFixtureExpr(owned)
			require.True(t, sameCatalogDecimalType(legacyFixtureExpr(stored).Typ, expr.Typ), "the result type is kept")
			fresh := freshLegacyFixture(t, tc.name)
			require.True(t, proto.Equal(legacyFixtureExpr(fresh), expr), "migrated: %s\nfresh:    %s", expr, legacyFixtureExpr(fresh))
			for b, want := range map[string]string{"9999999999999999": tc.below, "10000000000000000": tc.edge} {
				got, err := evalLegacyRow(t, owned, expr, row(b))
				require.NoError(t, err, "b=%s", b)
				require.Equal(t, want, got, "b=%s", b)
			}
			for _, b := range []string{"0", "1", "18446744073709551615"} {
				want, wantErr := evalLegacyRow(t, fresh, legacyFixtureExpr(fresh), row(b))
				got, err := evalLegacyRow(t, owned, expr, row(b))
				require.Equal(t, wantErr, err, "b=%s", b)
				require.Equal(t, want, got, "b=%s", b)
			}
			requireMigrationIsStable(t, stored, owned, wire)
		})
	}

	t.Run("COALESCE derives its domain from the repaired operand", func(t *testing.T) {
		stored := legacyDecimalTableDef(t, fixtures, "nested_coalesce")
		storedCoalesce := legacyFixtureExpr(stored).GetF().Args[0]
		storedOperand := requireCastOverload(t, storedCoalesce.GetF().Args[0], 0, decimalPlanType(types.T_decimal128, 18, 2))
		require.Equal(t, "greatest", storedOperand.GetF().Func.ObjName)
		require.True(t, sameCatalogDecimalType(decimalPlanType(types.T_decimal64, 16, 0), storedOperand.Typ))

		owned := migrateLegacyDecimalTableDef(t, stored)
		root := legacyFixtureExpr(owned)
		coalesce := requireCastOverload(t, root, 0, decimalPlanType(types.T_decimal128, 38, 2))
		require.Equal(t, "coalesce", coalesce.GetF().Func.ObjName)
		require.True(t, sameCatalogDecimalType(decimalPlanType(types.T_decimal128, 22, 2), coalesce.Typ))
		greatest := requireCastOverload(t, coalesce.GetF().Args[0], 0, decimalPlanType(types.T_decimal128, 22, 2))
		require.Equal(t, "greatest", greatest.GetF().Func.ObjName)
		require.True(t, sameCatalogDecimalType(decimalPlanType(types.T_decimal128, 20, 0), greatest.Typ))
		// DECIMAL128(18,2) d shares the type and scale of the common domain,
		// so the binder leaves it uncast.
		require.NotNil(t, coalesce.GetF().Args[1].GetCol())
	})
}

// An explicit CAST (overload 1) above a repaired operand keeps its overload
// and declared destination; only its operand changes. Its consumer sees the
// same type as before and is not rebound.
func TestPersistedExplicitCastAboveRepairedOperand(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	stored := legacyDecimalTableDef(t, fixtures, "nested_explicit_cast")
	wire, err := stored.Marshal()
	require.NoError(t, err)
	owned := migrateLegacyDecimalTableDef(t, stored)

	storedCoalesce := legacyFixtureExpr(stored).GetF().Args[0]
	coalesce := legacyFixtureExpr(owned).GetF().Args[0]
	require.Equal(t, storedCoalesce.GetF().Func, coalesce.GetF().Func)
	require.Equal(t, storedCoalesce.Typ, coalesce.Typ)
	require.Same(t, storedCoalesce.GetF().Args[1], coalesce.GetF().Args[1], "the untouched operand is shared")
	storedExplicit := requireCastOverload(t, storedCoalesce.GetF().Args[0], 0, decimalPlanType(types.T_decimal128, 22, 2))
	explicit := requireCastOverload(t, coalesce.GetF().Args[0], 0, decimalPlanType(types.T_decimal128, 22, 2))
	greatest := requireCastOverload(t, explicit, 1, decimalPlanType(types.T_decimal128, 20, 0))
	requireCastOverload(t, storedExplicit, 1, decimalPlanType(types.T_decimal128, 20, 0))
	require.Equal(t, storedExplicit.Typ, explicit.Typ)
	require.Equal(t, storedExplicit.GetF().Func, explicit.GetF().Func)
	require.Equal(t, storedExplicit.GetF().Args[1], explicit.GetF().Args[1])
	require.True(t, sameCatalogDecimalType(decimalPlanType(types.T_decimal128, 20, 0), greatest.Typ))

	for b, want := range map[string]string{
		"9999999999999999": "9999999999999999.00", "10000000000000000": "10000000000000000.00",
	} {
		got, err := evalLegacyRow(t, owned, legacyFixtureExpr(owned), map[string]string{"id": "1", "b": b, "a": "1", "d": "12.34"})
		require.NoError(t, err, "b=%s", b)
		require.Equal(t, want, got, "b=%s", b)
	}
	// The explicit CAST still rejects what its declared DECIMAL(20,0) cannot hold.
	_, err = evalLegacyRow(t, owned, legacyFixtureExpr(owned), map[string]string{"id": "1", "b": "18446744073709551615", "a": "1", "d": "12.34"})
	require.NoError(t, err, "DECIMAL(20,0) holds the BIT(64) maximum")
	requireMigrationIsStable(t, stored, owned, wire)
}

// The base typed a bare NULL operand of GREATEST(b, d, NULL) with the
// operator's DECIMAL64(4,2) domain through an implicit CAST of the untyped
// NULL literal. A rebound GREATEST types it with the repaired DECIMAL64(5,2)
// domain. An explicit CAST(NULL AS DECIMAL(4,2)) binds to overload 1 and is
// kept.
func TestPersistedGreatestNullOperandTakesTheRepairedDomain(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	d42, d52 := decimalPlanType(types.T_decimal64, 4, 2), decimalPlanType(types.T_decimal64, 5, 2)
	for _, tc := range []struct {
		name     string
		overload int32
		nullTyp  pb.Type
		want     string
	}{
		{"greatest_null", 0, d52, "null"},
		{"greatest_null_check", 0, d52, "true"},
		{"greatest_cast_null", 1, d42, "null"},
		{"greatest_cast_null_check", 1, d42, "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, tc.name)
			wire, err := stored.Marshal()
			require.NoError(t, err)
			storedGreatest := legacyFixtureExpr(stored).GetF().Args[0]
			require.Equal(t, "greatest", storedGreatest.GetF().Func.ObjName)
			storedNull := requireCastOverload(t, storedGreatest.GetF().Args[2], tc.overload, d42)
			require.True(t, isNullExpr(storedNull), "the base cast an untyped NULL literal")
			_, err = evalLegacyRow(t, stored, legacyFixtureExpr(stored), map[string]string{"id": "1", "b": "100", "d": "12.34"})
			requireDecimalWidthError(t, err)

			owned := migrateLegacyDecimalTableDef(t, stored)
			greatest := legacyFixtureExpr(owned).GetF().Args[0]
			require.Equal(t, "greatest", greatest.GetF().Func.ObjName)
			require.True(t, sameCatalogDecimalType(d52, greatest.Typ))
			null := requireCastOverload(t, greatest.GetF().Args[2], tc.overload, tc.nullTyp)
			require.True(t, isNullExpr(null))
			fresh := freshLegacyFixture(t, tc.name)
			require.True(t, proto.Equal(legacyFixtureExpr(fresh), legacyFixtureExpr(owned)),
				"migrated: %s\nfresh:    %s", legacyFixtureExpr(owned), legacyFixtureExpr(fresh))
			for _, b := range []string{"0", "99", "100", "255"} {
				got, err := evalLegacyRow(t, owned, legacyFixtureExpr(owned), map[string]string{"id": "1", "b": b, "d": "12.34"})
				require.NoError(t, err, "b=%s", b)
				require.Equal(t, tc.want, got, "b=%s", b)
			}
			requireMigrationIsStable(t, stored, owned, wire)
		})
	}
}

// Issue #34559: `i + tm` for BIGINT and TIME(0) was stored as
// DECIMAL64(18,0). GREATEST and COALESCE with a DECIMAL(30,2) kept a stored
// CAST of it to DECIMAL128(30,2); a fresh binding derives DECIMAL256(40,2)
// from the repaired DECIMAL128(38,0) sum.
func TestPersistedSumUnderCommonDomainIsRebound(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	for _, tc := range []struct {
		name, fn string
		wantNull string
	}{
		{"greatest_sum_wide", "greatest", "null"},
		{"coalesce_sum_wide", "coalesce", "1234567890123456789012345678.99"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, tc.name)
			wire, err := stored.Marshal()
			require.NoError(t, err)
			wide := map[string]string{"i": "1000000000000000000", "tm": "00:00:01", "wide": "1.00"}
			_, err = evalLegacyRow(t, stored, legacyFixtureExpr(stored), wide)
			requireDecimalWidthError(t, err)

			owned := migrateLegacyDecimalTableDef(t, stored)
			expr := legacyFixtureExpr(owned)
			common := requireCastOverload(t, expr, 0, decimalPlanType(types.T_decimal128, 38, 2))
			require.Equal(t, tc.fn, common.GetF().Func.ObjName)
			require.True(t, sameCatalogDecimalType(decimalPlanType(types.T_decimal256, 40, 2), common.Typ), "%v", common.Typ)
			fresh := freshLegacyFixture(t, tc.name)
			require.True(t, proto.Equal(legacyFixtureExpr(fresh), expr), "migrated: %s\nfresh:    %s", expr, legacyFixtureExpr(fresh))
			for _, tr := range []struct {
				row  map[string]string
				want string
			}{
				{map[string]string{"i": "999999999999999999", "tm": "00:00:01", "wide": "1.00"}, "1000000000000000000.00"},
				{wide, "1000000000000000001.00"},
				{map[string]string{"i": strconv.FormatInt(math.MaxInt64-1, 10), "tm": "00:00:01", "wide": "1.00"}, "9223372036854775807.00"},
				{map[string]string{"tm": "00:00:01", "wide": "1234567890123456789012345678.99"}, tc.wantNull},
			} {
				got, err := evalLegacyRow(t, owned, expr, tr.row)
				require.NoError(t, err, "%v", tr.row)
				require.Equal(t, tr.want, got, "%v", tr.row)
			}
			requireMigrationIsStable(t, stored, owned, wire)
		})
	}
}

// IN binds its list items to the left operand's type. After the left operand
// is repaired, the items are bound again from their own types. For the
// DECIMAL128 sum the head binder expands the list into equalities, as it does
// for a fresh CREATE TABLE.
func TestPersistedInListIsRebound(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	stored := legacyDecimalTableDef(t, fixtures, "in_list")
	wire, err := stored.Marshal()
	require.NoError(t, err)
	_, err = evalLegacyRow(t, stored, legacyFixtureExpr(stored), map[string]string{"i": "1000000000000000000", "tm": "00:00:01"})
	requireDecimalWidthError(t, err)

	storedIn := legacyFixtureExpr(stored).GetF()
	require.Equal(t, "in", storedIn.Func.ObjName)
	for _, item := range storedIn.Args[1].GetList().List {
		requireCastOverload(t, item, 0, decimalPlanType(types.T_decimal64, 18, 0))
	}

	owned := migrateLegacyDecimalTableDef(t, stored)
	expr := legacyFixtureExpr(owned)
	fresh := freshLegacyFixture(t, "in_list")
	require.True(t, proto.Equal(legacyFixtureExpr(fresh), expr), "migrated: %s\nfresh:    %s", expr, legacyFixtureExpr(fresh))
	for i, want := range map[string]string{"0": "true", "1": "true", "2": "true", "3": "false", "1000000000000000000": "false"} {
		got, err := evalLegacyRow(t, owned, expr, map[string]string{"i": i, "tm": "00:00:01"})
		require.NoError(t, err, "i=%s", i)
		require.Equal(t, want, got, "i=%s", i)
	}
	requireMigrationIsStable(t, stored, owned, wire)
}

// A value-changing implicit cast, here DECIMAL -> BIGINT for the INTERVAL
// count of date_add, keeps its destination when its operand is repaired. Its
// consumer sees the same operand type and keeps its stored form, which the
// binder would not accept again (date_add(dt, n, unit)).
func TestPersistedValueChangingCastKeepsItsConsumer(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	stored := legacyDecimalTableDef(t, fixtures, "date_add_interval")
	wire, err := stored.Marshal()
	require.NoError(t, err)
	owned := migrateLegacyDecimalTableDef(t, stored)
	storedRoot, root := legacyFixtureExpr(stored), legacyFixtureExpr(owned)
	require.Equal(t, "date_add", root.GetF().Func.ObjName)
	require.Equal(t, storedRoot.GetF().Func, root.GetF().Func)
	require.Len(t, root.GetF().Args, 3)
	require.Same(t, storedRoot.GetF().Args[2], root.GetF().Args[2])
	count := root.GetF().Args[1]
	require.Equal(t, storedRoot.GetF().Args[1].Typ, count.Typ)
	sum := requireCastOverload(t, count, 0, pb.Type{Id: int32(types.T_int64)})
	require.Equal(t, "+", sum.GetF().Func.ObjName)
	require.Equal(t, int32(types.T_decimal128), sum.Typ.Id)
	fresh := freshLegacyFixture(t, "date_add_interval")
	require.True(t, proto.Equal(legacyFixtureExpr(fresh), root), "migrated: %s\nfresh:    %s", root, legacyFixtureExpr(fresh))
	got, err := evalLegacyRow(t, owned, root, map[string]string{"i": "1", "tm": "00:00:01", "dt": "2026-01-01 00:00:00"})
	require.NoError(t, err)
	require.Equal(t, "2026-01-01 00:00:02", got)
	requireMigrationIsStable(t, stored, owned, wire)
}

// A function the binder cannot bind again keeps its stored form, and an
// operand whose type changed is cast back to its stored type, so the table
// stays resolvable.
func TestPersistedUnrebindableFunctionKeepsStoredOperandTypes(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	stored := legacyDecimalTableDef(t, fixtures, "greatest_declared")
	storedGreatest := stored.Cols[3].GeneratedCol.Expr
	require.Equal(t, "greatest", storedGreatest.GetF().Func.ObjName)
	stored.Cols[3].GeneratedCol.Expr = &pb.Expr{
		Typ: storedGreatest.Typ,
		Expr: &pb.Expr_F{F: &pb.Function{
			Func: &pb.ObjectRef{ObjName: "legacy_function_34559"},
			Args: []*pb.Expr{storedGreatest},
		}},
	}
	wire, err := stored.Marshal()
	require.NoError(t, err)

	owned := migrateLegacyDecimalTableDef(t, stored)
	root := owned.Cols[3].GeneratedCol.Expr
	require.Equal(t, "legacy_function_34559", root.GetF().Func.ObjName)
	require.Equal(t, storedGreatest.Typ, root.Typ)
	greatest := requireCastOverload(t, root.GetF().Args[0], 0, storedGreatest.Typ)
	require.Equal(t, "greatest", greatest.GetF().Func.ObjName)
	require.True(t, sameCatalogDecimalType(decimalPlanType(types.T_decimal64, 5, 2), greatest.Typ))
	requireMigrationIsStable(t, stored, owned, wire)
}

// Issue #34559: BIT(64) with DECIMAL(65,60) has no exact DECIMAL256 common
// type. The base cast b to DECIMAL256(65,60), which holds only 5 integral
// digits once the cast checks its width. The repaired LEAST compares as
// DECIMAL256(76,60): small BIT values and the 60-digit fraction stay exact,
// and a BIT value from 10^16 on fails instead of being rounded through DOUBLE.
func TestPersistedWideBitLeastKeepsExactScale(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	const scale60 = "0.123456789012345678901234567890123456789012345678901234567891"
	const big60 = "99999.123456789012345678901234567890123456789012345678901234567891"
	d6560, d7660 := decimalPlanType(types.T_decimal256, 65, 60), decimalPlanType(types.T_decimal256, 76, 60)
	for _, name := range []string{"wide_bit", "wide_bit_reversed"} {
		t.Run(name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, name)
			wire, err := stored.Marshal()
			require.NoError(t, err)
			row := func(b, d string) map[string]string { return map[string]string{"id": "1", "b": b, "d": d} }
			got, err := evalLegacyRow(t, stored, legacyFixtureExpr(stored), row("100", scale60))
			require.NoError(t, err)
			require.Equal(t, scale60, got)
			_, err = evalLegacyRow(t, stored, legacyFixtureExpr(stored), row("100000", scale60))
			requireDecimalWidthError(t, err)

			owned := migrateLegacyDecimalTableDef(t, stored)
			least := requireCastOverload(t, legacyFixtureExpr(owned), 0, d6560)
			require.Equal(t, "least", least.GetF().Func.ObjName)
			require.True(t, sameCatalogDecimalType(d7660, least.Typ))
			fresh := freshLegacyFixture(t, name)
			require.True(t, proto.Equal(legacyFixtureExpr(fresh), legacyFixtureExpr(owned)),
				"migrated: %s\nfresh:    %s", legacyFixtureExpr(owned), legacyFixtureExpr(fresh))
			for _, tr := range []struct{ b, d, want string }{
				{"100", scale60, scale60},
				{"100000", scale60, scale60},
				{"1000000000000000", scale60, scale60},
				{"9999999999999999", big60, big60},
				{"0", scale60, "0.000000000000000000000000000000000000000000000000000000000000"},
			} {
				got, err := evalLegacyRow(t, owned, legacyFixtureExpr(owned), row(tr.b, tr.d))
				require.NoError(t, err, "b=%s", tr.b)
				require.Equal(t, tr.want, got, "b=%s", tr.b)
				freshGot, err := evalLegacyRow(t, fresh, legacyFixtureExpr(fresh), row(tr.b, tr.d))
				require.NoError(t, err, "fresh b=%s", tr.b)
				require.Equal(t, freshGot, got, "b=%s", tr.b)
			}
			for _, def := range []*pb.TableDef{owned, fresh} {
				_, err = evalLegacyRow(t, def, legacyFixtureExpr(def), row("10000000000000000", scale60))
				requireDecimalWidthError(t, err)
				require.Contains(t, err.Error(), "Decimal256(76,60)")
			}
			requireMigrationIsStable(t, stored, owned, wire)
		})
	}
}

func TestNestedBitLeastKeepsExactScale(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(false), t, `CREATE TABLE precise_g (
		id INT PRIMARY KEY, b BIT(64), a DECIMAL(16,0), d DECIMAL(65,60),
		g DECIMAL(65,60) GENERATED ALWAYS AS (LEAST(GREATEST(b,a),d)) STORED,
		UNIQUE KEY uk_g(g))`)
	require.NoError(t, err)
	def := p.GetDdl().GetCreateTable().GetTableDef()
	expr := def.Cols[4].GetGeneratedCol().GetExpr()
	inner := requireCastOverload(t, expr, 0, decimalPlanType(types.T_decimal256, 65, 60))
	require.True(t, sameCatalogDecimalType(inner.Typ, decimalPlanType(types.T_decimal256, 76, 60)))
	row := map[string]string{"id": "1", "b": "1", "a": "0"}
	for _, fraction := range []string{
		"0.500000000000000000000000000000000000000000000000000000000000",
		"0.500000000000000000000000000000000000000000000000000000000001",
	} {
		row["d"] = fraction
		got, err := evalLegacyRow(t, def, expr, row)
		require.NoError(t, err)
		require.Equal(t, fraction, got)
	}
	row["b"] = "10000000000000000"
	_, err = evalLegacyRow(t, def, expr, row)
	requireDecimalWidthError(t, err)
}

func TestNestedBitDecimalControlFlow(t *testing.T) {
	const fraction = "0.500000000000000000000000000000000000000000000000000000000001"
	const one = "1.000000000000000000000000000000000000000000000000000000000000"
	for _, tc := range []struct {
		expr          string
		first, second string
		lazy          bool
	}{
		{"least(coalesce(greatest(b,a),a),d)", fraction, fraction, false},
		{"least(d,coalesce(a,greatest(b,a)),greatest(b,a))", "0." + strings.Repeat("0", 60), "0." + strings.Repeat("0", 60), false},
		{"if(id=1,greatest(b,a),d)", one, fraction, true},
		{"iff(id=2,d,greatest(b,a))", one, fraction, true},
		{"case when id=1 then greatest(b,a) else d end", one, fraction, true},
		{"case id when 1 then greatest(b,a) when 2 then d end", one, fraction, true},
		{"case id when 1 then greatest(b,a) when 2 then d else null end", one, fraction, true},
		{"case when id=1 then greatest(b,a) when id=2 then d end", one, fraction, true},
		{"case when id=1 then greatest(b,a) when id=2 then d else null end", one, fraction, true},
		{"coalesce(if(id=1, greatest(b,a), null), iff(id=2,d,null))", one, fraction, true},
		{"coalesce(d,greatest(b,a))", fraction, fraction, true},
		{"coalesce(greatest(b,a),d,a)", one, one, false},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false), t, `CREATE TABLE flow_g (
				id INT PRIMARY KEY, b BIT(64), a DECIMAL(16,0), d DECIMAL(65,60),
				g DECIMAL(65,60) AS (`+tc.expr+`) STORED, UNIQUE KEY uk_g(g))`)
			require.NoError(t, err)
			def := p.GetDdl().GetCreateTable().GetTableDef()
			expr := def.Cols[4].GetGeneratedCol().GetExpr()
			row := map[string]string{"id": "1", "b": "1", "a": "0", "d": fraction}
			got, err := evalLegacyRow(t, def, expr, row)
			require.NoError(t, err)
			require.Equal(t, tc.first, got)
			row["id"] = "2"
			got, err = evalLegacyRow(t, def, expr, row)
			require.NoError(t, err)
			require.Equal(t, tc.second, got)
			row["b"] = "10000000000000000"
			got, err = evalLegacyRow(t, def, expr, row)
			if tc.lazy {
				require.NoError(t, err)
				require.Equal(t, fraction, got)
				row["id"] = "1"
				if strings.HasPrefix(tc.expr, "coalesce") {
					delete(row, "d")
				}
				_, err = evalLegacyRow(t, def, expr, row)
			}
			requireDecimalWidthError(t, err)
		})
	}
}

func TestGeneratedBinaryDecimalEvaluationChange(t *testing.T) {
	for _, literal := range []string{"0x01", "0b1"} {
		for _, ddl := range []string{
			"g DECIMAL(4,2) AS (" + literal + ") VIRTUAL",
			"g DECIMAL(4,2) AS (GREATEST(d, CAST(" + literal + " AS DECIMAL(4,2)))) STORED",
		} {
			t.Run(ddl, func(t *testing.T) {
				p, err := runOneStmt(NewMockOptimizer(false), t, "CREATE TABLE bin_g(id INT PRIMARY KEY, d DECIMAL(4,2), "+ddl+")")
				require.NoError(t, err)
				def := p.GetDdl().GetCreateTable().GetTableDef()
				expr := def.Cols[2].GetGeneratedCol().GetExpr()
				_, structural, err := normalizeCatalogColumnExpr(t.Context(), expr)
				require.NoError(t, err)
				require.False(t, structural)
				candidates, err := GeneratedDecimalCandidates(t.Context(), def, nil)
				require.NoError(t, err)
				require.Equal(t, []string{"g"}, candidates)
				assigned, err := evalLegacyRow(t, def, expr, map[string]string{"id": "1", "d": "0.00"})
				require.NoError(t, err)
				require.Equal(t, "1.00", assigned)
			})
		}
	}
}

func TestGeneratedDecimalChecksUseAssignment(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(false), t, "CREATE TABLE quoted_g ("+
		"id INT PRIMARY KEY, a DECIMAL(4,2), z DECIMAL(4,2), `a-z` BIT(8), `key` DECIMAL(4,2), "+
		"g DECIMAL(4,1) AS (GREATEST(`a-z`,`key`)) STORED, "+
		"h DECIMAL(4,2) AS (LEAST(`a-z`,`key`)) VIRTUAL)")
	require.NoError(t, err)
	def := p.GetDdl().GetCreateTable().GetTableDef()
	for _, historical := range []bool{false, true} {
		checks, err := GeneratedDecimalChecks(t.Context(), def, []string{"g", "h"}, historical, nil)
		require.NoError(t, err)
		row := map[string]string{"id": "1", "a": "20", "z": "1", "a-z": "1", "key": "12.34", "g": "12.3", "h": "1.00"}
		for _, check := range checks {
			diff, err := evalLegacyRow(t, def, check, row)
			require.NoError(t, err)
			require.Equal(t, "false", diff)
		}
		row["h"] = "12.34"
		diff, err := evalLegacyRow(t, def, checks[1], row)
		require.NoError(t, err)
		require.Equal(t, "true", diff)
	}
}

func TestGeneratedDecimalChecksValidateNormalizedStoredValues(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(false), t,
		"create table hist (id int primary key, b bit(8), d decimal(4,2), g decimal(4,2) as (greatest(b,d)) stored)")
	require.NoError(t, err)
	def := p.GetDdl().GetCreateTable().GetTableDef()
	candidates, err := GeneratedDecimalCandidates(t.Context(), def, nil)
	require.NoError(t, err)
	require.Empty(t, candidates)
	checks, err := GeneratedDecimalChecks(t.Context(), def, []string{"g"}, false, map[string]bool{"g": true})
	require.NoError(t, err)
	// The released coefficient occupies the same physical carrier and scale.
	// Widen the input fixture so ParseDecimal64 can construct that coefficient.
	input := DeepCopyTableDef(def, true)
	input.Cols[3].Typ.Width = 6
	_, err = evalLegacyRow(t, input, checks[0], map[string]string{"g": "100.00"})
	requireDecimalWidthError(t, err)
	diff, err := evalLegacyRow(t, input, checks[0], map[string]string{"g": "99.99"})
	require.NoError(t, err)
	require.Equal(t, "false", diff)
}

// The base cast an integer literal to the other operand's DECIMAL type
// whenever the literal fit an int32, e.g. CAST(500 AS DECIMAL64(4,2)) in
// CHECK(d < 500). With the width check that stored cast fails for every row.
// A literal cast that holds its value is left as stored.
func TestPersistedIntegerLiteralCasts(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	row := map[string]string{"id": "1", "d": "12.34"}

	stored := legacyDecimalTableDef(t, fixtures, "literal_compare")
	wire, err := stored.Marshal()
	require.NoError(t, err)
	_, err = evalLegacyRow(t, stored, legacyFixtureExpr(stored), row)
	requireDecimalWidthError(t, err)
	require.Contains(t, err.Error(), "Decimal64(4,2)")
	owned := migrateLegacyDecimalTableDef(t, stored)
	fresh := freshLegacyFixture(t, "literal_compare")
	require.True(t, proto.Equal(legacyFixtureExpr(fresh), legacyFixtureExpr(owned)),
		"migrated: %s\nfresh:    %s", legacyFixtureExpr(owned), legacyFixtureExpr(fresh))
	for d, want := range map[string]string{"12.34": "true", "-99.99": "true", "99.99": "true"} {
		got, err := evalLegacyRow(t, owned, legacyFixtureExpr(owned), map[string]string{"id": "1", "d": d})
		require.NoError(t, err, "d=%s", d)
		require.Equal(t, want, got, "d=%s", d)
	}
	requireMigrationIsStable(t, stored, owned, wire)

	stored = legacyDecimalTableDef(t, fixtures, "literal_fits")
	owned = migrateLegacyDecimalTableDef(t, stored)
	require.Same(t, stored.Checks[0], owned.Checks[0])
	got, err := evalLegacyRow(t, owned, legacyFixtureExpr(owned), row)
	require.NoError(t, err)
	require.Equal(t, "true", got)

	// Both CHECKs store CAST(lit AS DECIMAL64(4,2)) for a BIGINT literal,
	// which cannot hold the BIGINT domain. The column-vs-constant rewrite
	// that writes it for d > 5 is value-based, so it is kept; 500 does not
	// fit and is rebound.
	for name, kept := range map[string]bool{"literal_fits": true, "literal_compare": false} {
		cmp := legacyFixtureExpr(legacyDecimalTableDef(t, fixtures, name)).GetF()
		require.NotNil(t, cmp.Args[0].GetCol(), name)
		require.True(t, insufficientCatalogIntegerCast(cmp.Args[1]), name)
		require.Equal(t, kept, catalogComparisonConstantCast(cmp.Func.ObjName, cmp.Args, 1), name)
		require.Equal(t, !kept, catalogInsufficientIntegerOperand(cmp.Func.ObjName, cmp.Args), name)
	}
}

// Issue #34559: the head binders size an integer literal by its type, as
// they size a column. The base bound 5 + tm, tm + 5 and tm > 5 in
// DECIMAL64(18,0), which holds 5 but not BIGINT; a fresh binding uses
// DECIMAL128(19,0). The migration rebinds them, so DATA BRANCH sees equal
// definitions. d + 5 already stored CAST(5 AS DECIMAL128(38,0)) and is kept.
func TestPersistedIntegerLiteralOperandsAreSizedByType(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	d12819 := decimalPlanType(types.T_decimal128, 19, 0)
	for _, tc := range []struct {
		name    string
		rebound bool
		col     string
		want    map[string]string
	}{
		{"literal_sum", true, "tm", map[string]string{"00:00:01": "6.00", "838:59:59": "8385964.00", "-838:59:59": "-8385954.00"}},
		{"literal_sum_reversed", true, "tm", map[string]string{"00:00:01": "6.00", "838:59:59": "8385964.00", "-838:59:59": "-8385954.00"}},
		{"literal_time_compare", true, "tm", map[string]string{"00:00:01": "false", "00:00:06": "true", "-838:59:59": "false"}},
		{"literal_decimal_sum", false, "d", map[string]string{"12.34": "17.34", "-99.99": "-94.99", "99.99": "104.99"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, tc.name)
			wire, err := stored.Marshal()
			require.NoError(t, err)
			owned := migrateLegacyDecimalTableDef(t, stored)
			fresh := freshLegacyFixture(t, tc.name)
			expr := legacyFixtureExpr(owned)
			require.True(t, proto.Equal(legacyFixtureExpr(fresh), expr), "migrated: %s\nfresh:    %s", expr, legacyFixtureExpr(fresh))
			if !tc.rebound {
				require.Same(t, stored.Cols[2], owned.Cols[2])
			} else {
				require.NotSame(t, stored.Cols[2], owned.Cols[2])
				op := expr
				if op.GetF().Func.ObjName == "cast" {
					op = op.GetF().Args[0]
				}
				for _, arg := range op.GetF().Args {
					requireCastOverload(t, arg, 0, d12819)
				}
			}
			for v, want := range tc.want {
				row := map[string]string{"id": "1", tc.col: v}
				before, err := evalLegacyRow(t, stored, legacyFixtureExpr(stored), row)
				require.NoError(t, err, v)
				require.Equal(t, want, before, "the base tree, %s", v)
				got, err := evalLegacyRow(t, owned, expr, row)
				require.NoError(t, err, v)
				require.Equal(t, want, got, v)
			}
			requireMigrationIsStable(t, stored, owned, wire)
		})
	}
}

// Issue #34559: the parser binds CAST(... AS INT), BIGINT, YEAR and TIME to
// overload 0, the form of the binder's own operand conversion. A rebound
// operator drops only the binder's conversion of each operand to a DECIMAL
// domain, the operand's outermost CAST. The user's CAST below it, or kept as
// the operand of GREATEST's YEAR overload, stays as stored, as a fresh
// binding keeps it. The stored trees reject b = 2^64-1 and i = 10^18 at the
// legacy DECIMAL domain; the base returned NULL.
func TestPersistedOverloadZeroUserCastsAreKept(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	greatestRows := func(b string) map[string]string { return map[string]string{"id": "1", "b": b, "a": "1"} }
	for _, tc := range []struct {
		name   string
		arg    int
		user   types.T
		row    func(v string) map[string]string
		reject string
		values []string
	}{
		{"explicit_null_int", 2, types.T_int32, greatestRows, "18446744073709551615", []string{"0", "100", "10000000000000000", "18446744073709551615"}},
		{"explicit_null_bigint", 2, types.T_int64, greatestRows, "18446744073709551615", []string{"0", "100", "10000000000000000", "18446744073709551615"}},
		{"explicit_null_year", 2, types.T_year, greatestRows, "18446744073709551615", []string{"0", "100", "10000000000000000", "18446744073709551615"}},
		{"explicit_identity_year", 2, types.T_year, greatestRows, "18446744073709551615", []string{"0", "100", "10000000000000000", "18446744073709551615"}},
		{"explicit_null_time", 1, types.T_time, func(i string) map[string]string { return map[string]string{"id": "1", "i": i} },
			"1000000000000000000", []string{"0", "1", "1000000000000000000", strconv.FormatInt(math.MaxInt64, 10)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, tc.name)
			wire, err := stored.Marshal()
			require.NoError(t, err)
			_, err = evalLegacyRow(t, stored, legacyFixtureExpr(stored), tc.row(tc.reject))
			requireDecimalWidthError(t, err)

			// userCast is the user's CAST: the operand, or the operand of
			// the binder's DECIMAL conversion above it.
			userCast := func(root *pb.Expr) *pb.Expr {
				arg := root.GetF().Args[0].GetF().Args[tc.arg]
				if fn := catalogImplicitCast(arg); fn != nil && types.T(arg.Typ.Id).IsDecimal() && fn.Args[0].GetF() != nil {
					arg = fn.Args[0]
				}
				return arg
			}
			storedUser := userCast(legacyFixtureExpr(stored))
			requireCastOverload(t, storedUser, 0, storedUser.Typ)
			require.Equal(t, int32(tc.user), storedUser.Typ.Id)

			owned := migrateLegacyDecimalTableDef(t, stored)
			expr := legacyFixtureExpr(owned)
			fresh := freshLegacyFixture(t, tc.name)
			require.True(t, proto.Equal(legacyFixtureExpr(fresh), expr), "migrated: %s\nfresh:    %s", expr, legacyFixtureExpr(fresh))
			require.True(t, proto.Equal(storedUser, userCast(expr)), "the user's CAST is kept: %s", userCast(expr))
			rows := []map[string]string{}
			for _, v := range tc.values {
				rows = append(rows, tc.row(v))
			}
			if tc.name == "explicit_identity_year" {
				rows = append(rows, map[string]string{"id": "1", "b": "100", "a": "1", "y": "2024"})
			}
			for _, row := range rows {
				want, wantErr := evalLegacyRow(t, fresh, legacyFixtureExpr(fresh), row)
				require.NoError(t, wantErr, "%v", row)
				got, err := evalLegacyRow(t, owned, expr, row)
				require.NoError(t, err, "%v", row)
				require.Equal(t, want, got, "%v", row)
				if _, ok := row["y"]; !ok {
					require.Equal(t, "null", got, "%v", row)
				}
			}
			requireMigrationIsStable(t, stored, owned, wire)
		})
	}

	t.Run("explicit DECIMAL NULL", func(t *testing.T) {
		// CAST(NULL AS DECIMAL(4,2)) binds to overload 1 and is kept.
		stored := legacyDecimalTableDef(t, fixtures, "explicit_null_decimal")
		owned := migrateLegacyDecimalTableDef(t, stored)
		expr := legacyFixtureExpr(owned)
		fresh := freshLegacyFixture(t, "explicit_null_decimal")
		require.True(t, proto.Equal(legacyFixtureExpr(fresh), expr), "migrated: %s\nfresh:    %s", expr, legacyFixtureExpr(fresh))
		arg := expr.GetF().Args[0].GetF().Args[2]
		if fn := catalogImplicitCast(arg); fn != nil {
			arg = fn.Args[0]
		}
		null := requireCastOverload(t, arg, 1, decimalPlanType(types.T_decimal64, 4, 2))
		require.True(t, isNullExpr(null))
		for _, b := range []string{"0", "10000000000000000", "18446744073709551615"} {
			got, err := evalLegacyRow(t, owned, expr, greatestRows(b))
			require.NoError(t, err, b)
			require.Equal(t, "null", got, b)
		}
	})
}

// checkWriteAssert is the assertion an INSERT or UPDATE plan evaluates for
// the first CHECK of def (buildCheckConstraintExprs), over def's columns.
func checkWriteAssert(t *testing.T, def *pb.TableDef) *pb.Expr {
	t.Helper()
	mock := NewMockOptimizer(false)
	// Without a process the CN protocol gate is skipped.
	mock.ctxt.GetProcessFunc = func() *process.Process { return nil }
	builder := NewQueryBuilder(pb.Query_INSERT, mock.CurrentContext(), false, true)
	cols := make([]*pb.Expr, len(def.Cols))
	for i, col := range def.Cols {
		cols[i] = &pb.Expr{Typ: col.Typ, Expr: &pb.Expr_Col{Col: &pb.ColRef{ColPos: int32(i), Name: col.Name}}}
	}
	asserts, err := buildCheckConstraintExprs(builder, def, cols, false)
	require.NoError(t, err)
	require.Len(t, asserts, len(def.Checks))
	return asserts[0]
}

// requireCheckWrite evaluates the write-path CHECK assertion of def for row:
// it passes when the CHECK holds and raises the CHECK violation otherwise,
// never a DECIMAL range error.
func requireCheckWrite(t *testing.T, def *pb.TableDef, row map[string]string, holds bool) {
	t.Helper()
	got, err := evalLegacyRow(t, def, checkWriteAssert(t, def), row)
	if holds {
		require.NoError(t, err, "%v", row)
		require.Equal(t, "true", got, "%v", row)
		return
	}
	require.Error(t, err, "%v", row)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrConstraintViolation), "%v: %v", row, err)
	require.False(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v: %v", row, err)
	require.Contains(t, err.Error(), "Check constraint '"+def.Checks[0].Name+"' is violated")
}

// literalCastTypes maps each integer literal of expr to the type of the
// implicit CAST above it.
func literalCastTypes(expr *pb.Expr, out map[int64]pb.Type) map[int64]pb.Type {
	if fn := catalogImplicitCast(expr); fn != nil {
		if v, ok := fn.Args[0].GetLit().GetValue().(*pb.Literal_I64Val); ok {
			out[v.I64Val] = expr.Typ
		}
	}
	for _, arg := range expr.GetF().GetArgs() {
		literalCastTypes(arg, out)
	}
	for _, item := range expr.GetList().GetList() {
		literalCastTypes(item, out)
	}
	return out
}

// Issue #34559: IN and NOT IN cast a list item to the left operand's type
// only when checkNoNeedCast holds. The base admitted every INT32 literal, so
// d IN (5, 500) for DECIMAL(4,2) stored CAST(500 AS DECIMAL64(4,2)) in the
// typed list. With the width check that cast fails for every row, even
// d = 5.00, although neither the left operand nor any list item is repaired.
// A fresh binding keeps the items that fit in the column type and compares
// 500 in a DECIMAL128 domain with = or !=. The migration rebinds such a list,
// so CHECK writes and generated values follow the base outcomes and DATA
// BRANCH sees the fresh definition.
func TestPersistedInListItemsOutsideTheLeftDomain(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	d42 := decimalPlanType(types.T_decimal64, 4, 2)
	row := func(d string) map[string]string { return map[string]string{"id": "1", "d": d} }
	inWant := map[string]string{"5.00": "true", "6.00": "false", "99.99": "false", "-5.00": "false"}
	notInWant := map[string]string{"5.00": "false", "6.00": "true", "99.99": "true", "-5.00": "true"}
	for _, tc := range []struct {
		name   string
		root   string
		narrow []int64 // the items kept in DECIMAL64(4,2)
		want   map[string]string
	}{
		{"in_literal", "or", []int64{5}, inWant},
		{"in_literal_generated", "or", []int64{5}, inWant},
		{"in_literal_mixed", "or", []int64{5, 7}, map[string]string{"5.00": "true", "7.00": "true", "6.00": "false", "-7.00": "false"}},
		{"in_literal_expr", "or", []int64{5}, map[string]string{"5.00": "true", "-5.00": "true", "6.00": "false", "99.99": "false"}},
		{"not_in_literal", "and", []int64{5}, notInWant},
		{"not_in_literal_generated", "and", []int64{5}, notInWant},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, tc.name)
			wire, err := stored.Marshal()
			require.NoError(t, err)
			storedRoot := legacyFixtureExpr(stored)
			storedFn := storedRoot.GetF()
			require.Contains(t, []string{"in", "not_in"}, storedFn.Func.ObjName)
			for _, item := range storedFn.Args[1].GetList().List {
				requireCastOverload(t, item, 0, d42)
			}
			require.True(t, sameCatalogDecimalType(d42, literalCastTypes(storedRoot, map[int64]pb.Type{})[500]), "the base stored CAST(500 AS DECIMAL64(4,2))")
			require.True(t, catalogInListRejectsItem(storedFn.Func.ObjName, storedFn.Args))
			for d := range tc.want {
				_, err := evalLegacyRow(t, stored, storedRoot, row(d))
				requireDecimalWidthError(t, err)
				require.Contains(t, err.Error(), "Decimal64(4,2)")
			}

			owned := migrateLegacyDecimalTableDef(t, stored)
			expr := legacyFixtureExpr(owned)
			require.Equal(t, tc.root, expr.GetF().Func.ObjName)
			fresh := freshLegacyFixture(t, tc.name)
			require.True(t, proto.Equal(legacyFixtureExpr(fresh), expr), "migrated: %s\nfresh:    %s", expr, legacyFixtureExpr(fresh))
			casts := literalCastTypes(expr, map[int64]pb.Type{})
			require.Len(t, casts, len(tc.narrow)+1)
			for _, v := range tc.narrow {
				require.True(t, sameCatalogDecimalType(d42, casts[v]), "%d stays in the column type: %v", v, casts[v])
			}
			require.Equal(t, int32(types.T_decimal128), casts[500].Id)
			require.GreaterOrEqual(t, casts[500].Width-casts[500].Scale, int32(19), "500 is compared in a domain that holds BIGINT")
			if tc.name == "in_literal_mixed" {
				// Two fitting items keep a typed IN list.
				typed := expr.GetF().Args[0].GetF()
				require.Equal(t, "in", typed.Func.ObjName)
				require.Len(t, typed.Args[1].GetList().List, 2)
			}
			for d, want := range tc.want {
				got, err := evalLegacyRow(t, owned, expr, row(d))
				require.NoError(t, err, d)
				require.Equal(t, want, got, d)
				freshGot, err := evalLegacyRow(t, fresh, legacyFixtureExpr(fresh), row(d))
				require.NoError(t, err, d)
				require.Equal(t, freshGot, got, d)
			}
			if len(stored.Checks) > 0 {
				_, err := evalLegacyRow(t, stored, checkWriteAssert(t, stored), row("5.00"))
				requireDecimalWidthError(t, err)
				for d, want := range tc.want {
					requireCheckWrite(t, owned, row(d), want == "true")
				}
			}
			requireMigrationIsStable(t, stored, owned, wire)
		})
	}

	t.Run("lists whose items all fit are kept", func(t *testing.T) {
		for _, sql := range []string{
			"create table t(id int primary key, d decimal(4,2), constraint ck check(d in (1, 2)))",
			"create table t(id int primary key, d decimal(4,2), constraint ck check(d not in (5, 7)))",
			"create table t(id int primary key, d decimal(4,2), constraint ck check(abs(d) in (5, 7)))",
		} {
			p, err := runOneStmt(NewMockOptimizer(false), t, sql)
			require.NoError(t, err, sql)
			check := p.GetDdl().GetCreateTable().GetTableDef().Checks[0].Check
			fn := check.GetF()
			require.Contains(t, []string{"in", "not_in"}, fn.Func.ObjName, sql)
			for _, item := range fn.Args[1].GetList().List {
				require.True(t, insufficientCatalogIntegerCast(item), sql)
			}
			require.False(t, catalogInListRejectsItem(fn.Func.ObjName, fn.Args), sql)
			got, changed, err := normalizeCatalogDecimalExpr(t.Context(), check)
			require.NoError(t, err, sql)
			require.False(t, changed, sql)
			require.Same(t, check, got, sql)
		}
	})
}

// Issue #34559: the parser binds CAST(... AS BIGINT) to overload 0, and the
// binder emits it even when its operand already has the destination type, so
// CAST(CAST(5 + tm AS BIGINT) AS BIGINT) stores two CAST nodes on the base
// and on the head. The repaired sum below the inner CAST leaves the inner
// CAST's BIGINT type unchanged, so the outer CAST is kept with its repaired
// operand, as a fresh binding keeps it. An assignment CAST whose operand the
// repair widens to the column type is dropped, as a fresh CREATE omits it.
func TestPersistedIdentityCastsAboveRepairedOperands(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)

	t.Run("nested_identity_cast", func(t *testing.T) {
		stored := legacyDecimalTableDef(t, fixtures, "nested_identity_cast")
		wire, err := stored.Marshal()
		require.NoError(t, err)
		storedOuter := legacyFixtureExpr(stored)
		bigint := storedOuter.Typ
		require.Equal(t, int32(types.T_int64), bigint.Id)
		storedInner := requireCastOverload(t, storedOuter, 0, bigint)
		storedSum := requireCastOverload(t, storedInner, 0, bigint)
		require.Equal(t, "+", storedSum.GetF().Func.ObjName)
		require.True(t, sameCatalogDecimalType(decimalPlanType(types.T_decimal64, 18, 0), storedSum.Typ))

		owned := migrateLegacyDecimalTableDef(t, stored)
		require.NotSame(t, stored.Cols[2], owned.Cols[2])
		outer := legacyFixtureExpr(owned)
		inner := requireCastOverload(t, outer, 0, bigint)
		sum := requireCastOverload(t, inner, 0, bigint)
		require.Equal(t, "+", sum.GetF().Func.ObjName)
		require.True(t, sameCatalogDecimalType(decimalPlanType(types.T_decimal128, 38, 0), sum.Typ), "%v", sum.Typ)
		require.Equal(t, storedOuter.GetF().Func, outer.GetF().Func)
		require.Equal(t, storedOuter.GetF().Args[1], outer.GetF().Args[1])
		require.Equal(t, storedInner.GetF().Func, inner.GetF().Func)
		fresh := freshLegacyFixture(t, "nested_identity_cast")
		require.True(t, proto.Equal(legacyFixtureExpr(fresh), outer), "migrated: %s\nfresh:    %s", outer, legacyFixtureExpr(fresh))
		for tm, want := range map[string]string{"00:00:01": "6", "838:59:59": "8385964", "-838:59:59": "-8385954"} {
			row := map[string]string{"id": "1", "tm": tm}
			for _, def := range []*pb.TableDef{stored, owned, fresh} {
				got, err := evalLegacyRow(t, def, legacyFixtureExpr(def), row)
				require.NoError(t, err, tm)
				require.Equal(t, want, got, tm)
			}
		}
		requireMigrationIsStable(t, stored, owned, wire)
	})

	t.Run("assign_identity", func(t *testing.T) {
		// g DECIMAL(20,0) AS (GREATEST(b, a)) for BIT(64) and DECIMAL(16,0):
		// the base cast GREATEST's DECIMAL64(16,0) to the column type; the
		// repaired GREATEST returns DECIMAL128(20,0) itself.
		stored := legacyDecimalTableDef(t, fixtures, "assign_identity")
		wire, err := stored.Marshal()
		require.NoError(t, err)
		d200 := decimalPlanType(types.T_decimal128, 20, 0)
		storedGreatest := requireCastOverload(t, legacyFixtureExpr(stored), 0, d200)
		require.True(t, sameCatalogDecimalType(decimalPlanType(types.T_decimal64, 16, 0), storedGreatest.Typ))
		row := func(b string) map[string]string { return map[string]string{"id": "1", "b": b, "a": "1"} }
		_, err = evalLegacyRow(t, stored, legacyFixtureExpr(stored), row("10000000000000000"))
		requireDecimalWidthError(t, err)

		owned := migrateLegacyDecimalTableDef(t, stored)
		expr := legacyFixtureExpr(owned)
		require.Equal(t, "greatest", expr.GetF().Func.ObjName)
		require.True(t, sameCatalogDecimalType(d200, expr.Typ))
		fresh := freshLegacyFixture(t, "assign_identity")
		require.True(t, proto.Equal(legacyFixtureExpr(fresh), expr), "migrated: %s\nfresh:    %s", expr, legacyFixtureExpr(fresh))
		for _, b := range []string{"100", "9999999999999999", "10000000000000000", "18446744073709551615"} {
			got, err := evalLegacyRow(t, owned, expr, row(b))
			require.NoError(t, err, b)
			require.Equal(t, b, got, b)
		}
		requireMigrationIsStable(t, stored, owned, wire)
	})
}

// BETWEEN casts both bounds to its first operand's type only when that type
// holds both (base_binder.go "between"). d BETWEEN 0 AND 5 for DECIMAL(4,0)
// stores the same narrow casts on the base and on the head and is kept. With
// 50000 as the upper bound the base still stored DECIMAL64(4,0) casts, which
// the width check rejects for every row; a fresh binding compares both bounds
// in DECIMAL128(38,0). TIME BETWEEN 0 AND 5 cast TIME and both bounds to
// DECIMAL64(18,0) through the operator's own coercion, which a fresh binding
// sizes as DECIMAL128(19,0).
func TestPersistedBetweenBoundsAreCheckedAsAPair(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	dRow := func(d string) map[string]string { return map[string]string{"id": "1", "d": d} }
	tmRow := func(tm string) map[string]string { return map[string]string{"id": "1", "tm": tm} }

	t.Run("between_scale0", func(t *testing.T) {
		stored := legacyDecimalTableDef(t, fixtures, "between_scale0")
		fn := legacyFixtureExpr(stored).GetF()
		require.Equal(t, "between", fn.Func.ObjName)
		require.NotNil(t, fn.Args[0].GetCol())
		for i := 1; i <= 2; i++ {
			requireCastOverload(t, fn.Args[i], 0, decimalPlanType(types.T_decimal64, 4, 0))
			require.True(t, insufficientCatalogIntegerCast(fn.Args[i]))
			require.True(t, catalogComparisonConstantCast("between", fn.Args, i))
		}
		require.False(t, catalogInsufficientIntegerOperand("between", fn.Args))
		fresh := freshLegacyFixture(t, "between_scale0")
		require.True(t, proto.Equal(legacyFixtureExpr(fresh), legacyFixtureExpr(stored)), "the base and the head bind the same tree")
		_, changed, err := normalizeCatalogDecimalExpr(t.Context(), legacyFixtureExpr(stored))
		require.NoError(t, err)
		require.False(t, changed)
		owned := migrateLegacyDecimalTableDef(t, stored)
		require.Same(t, stored.Checks[0], owned.Checks[0])
		for d, want := range map[string]string{"0": "true", "5": "true", "6": "false", "-1": "false"} {
			got, err := evalLegacyRow(t, owned, legacyFixtureExpr(owned), dRow(d))
			require.NoError(t, err, d)
			require.Equal(t, want, got, d)
			requireCheckWrite(t, owned, dRow(d), want == "true")
		}
	})

	for _, tc := range []struct {
		name string
		row  func(string) map[string]string
		want map[string]string
	}{
		{"between_out_of_range", dRow, map[string]string{"0": "true", "9999": "true", "-1": "false", "-9999": "false"}},
		{"between_time", tmRow, map[string]string{"00:00:00": "true", "00:00:05": "true", "00:00:06": "false", "-00:00:01": "false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := legacyDecimalTableDef(t, fixtures, tc.name)
			wire, err := stored.Marshal()
			require.NoError(t, err)
			fn := legacyFixtureExpr(stored).GetF()
			require.Equal(t, "between", fn.Func.ObjName)
			for i := 1; i <= 2; i++ {
				require.True(t, insufficientCatalogIntegerCast(fn.Args[i]))
				require.False(t, catalogComparisonConstantCast("between", fn.Args, i))
			}
			require.True(t, catalogInsufficientIntegerOperand("between", fn.Args))

			owned := migrateLegacyDecimalTableDef(t, stored)
			expr := legacyFixtureExpr(owned)
			fresh := freshLegacyFixture(t, tc.name)
			require.True(t, proto.Equal(legacyFixtureExpr(fresh), expr), "migrated: %s\nfresh:    %s", expr, legacyFixtureExpr(fresh))
			require.Equal(t, "between", expr.GetF().Func.ObjName)
			for _, arg := range expr.GetF().Args {
				require.Equal(t, int32(types.T_decimal128), arg.Typ.Id, "%s", arg)
			}
			for v, want := range tc.want {
				got, err := evalLegacyRow(t, owned, expr, tc.row(v))
				require.NoError(t, err, v)
				require.Equal(t, want, got, v)
				requireCheckWrite(t, owned, tc.row(v), want == "true")
			}
			if tc.name == "between_out_of_range" {
				_, err := evalLegacyRow(t, stored, checkWriteAssert(t, stored), tc.row("0"))
				requireDecimalWidthError(t, err)
				require.Contains(t, err.Error(), "Decimal64(4,0)")
			}
			requireMigrationIsStable(t, stored, owned, wire)
		})
	}
}

// The value-based constant casts are recognized only in the shapes the
// binder writes them: next to a column, next to the left operand of an IN
// expansion, or as BETWEEN bounds. Next to the binder's own operand coercion
// the same cast is an operator target and is rebound.
func TestCatalogValueBasedConstantCasts(t *testing.T) {
	fixtures := legacyDecimalCatalogFixtures(t)
	// tm > 5 stored CAST(tm AS DECIMAL64(18,0)) > CAST(5 AS DECIMAL64(18,0)).
	cmp := legacyFixtureExpr(legacyDecimalTableDef(t, fixtures, "literal_time_compare")).GetF()
	require.NotNil(t, catalogImplicitCast(cmp.Args[0]))
	require.True(t, insufficientCatalogIntegerCast(cmp.Args[1]))
	for _, op := range []string{"=", "!=", "<>", "<", ">"} {
		require.False(t, catalogComparisonConstantCast(op, cmp.Args, 1), op)
	}

	for _, tc := range []struct {
		sql string
		op  string
	}{
		{"create table t(id int primary key, d decimal(4,2), constraint ck check(d not in (5, 500)))", "!="},
		{"create table t(id int primary key, d decimal(4,2), constraint ck check(abs(d) in (5, 500)))", "="},
		{"create table t(id int primary key, d decimal(4,2), constraint ck check(abs(d) not in (5, 500)))", "!="},
	} {
		p, err := runOneStmt(NewMockOptimizer(false), t, tc.sql)
		require.NoError(t, err, tc.sql)
		// The expansion compares the fitting item 5 first.
		item := p.GetDdl().GetCreateTable().GetTableDef().Checks[0].Check.GetF().Args[0].GetF()
		require.Equal(t, tc.op, item.Func.ObjName, tc.sql)
		require.True(t, insufficientCatalogIntegerCast(item.Args[1]), tc.sql)
		require.True(t, catalogComparisonConstantCast(tc.op, item.Args, 1), tc.sql)
		require.False(t, catalogInsufficientIntegerOperand(tc.op, item.Args), tc.sql)
	}
}

// With the literal digits no longer consulted, a fresh binding's
// column-vs-constant casts must still be left as bound, down to the pointers.
func TestFreshComparisonConstantsAreUntouchedByMigration(t *testing.T) {
	for _, sql := range []string{
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d >= 0))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(0 < d))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d = 5))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d != 5))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d <=> 5))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d < 500))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d between 0 and 5))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d between 0 and 500))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d in (1, 2)))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d + 5 > 0))",
		"create table t(id int primary key, d decimal(18,0), g decimal(20,0) generated always as (d + 5) stored)",
		"create table t(id int primary key, tm time(0), constraint ck check(tm > 5))",
		// BETWEEN keeps both bounds in the first operand's type when it
		// holds them; NOT BETWEEN expands to column comparisons.
		"create table t(id int primary key, d decimal(4,0), constraint ck check(d between 0 and 5))",
		"create table t(id int primary key, d decimal(4,0), constraint ck check(abs(d) between 0 and 5))",
		"create table t(id int primary key, d decimal(4,0), constraint ck check(d between 0 and 50000))",
		"create table t(id int primary key, d decimal(4,0), constraint ck check(d not between 0 and 5))",
		"create table t(id int primary key, tm time(0), constraint ck check(tm between 0 and 5))",
		// IN and NOT IN keep a fitting item in the left operand's type and
		// compare it with = or !=.
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d not in (5, 500)))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d not in (5, 7)))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d in (5, 500)))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(d in (5, 500, 7)))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(abs(d) in (5, 500)))",
		"create table t(id int primary key, d decimal(4,2), constraint ck check(abs(d) not in (5, 500)))",
		"create table t(id int primary key, d decimal(4,2), g bool generated always as (d not in (5, 500)) stored)",
		"create table t(id int primary key, d decimal(4,2), g bool generated always as (d in (5, 500)) stored)",
		"create table t(id int primary key, tm time(0), constraint ck check(tm in (0, 5)))",
		"create table t(id int primary key, tm time(0), constraint ck check(tm not in (0, 5)))",
		// The user's identity CAST above a sum the head binds as DECIMAL128.
		"create table t(id int primary key, tm time(0), g bigint generated always as (cast(cast(5 + tm as bigint) as bigint)) stored)",
	} {
		t.Run(sql, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false), t, sql)
			require.NoError(t, err)
			fresh := p.GetDdl().GetCreateTable().GetTableDef()
			for _, check := range fresh.Checks {
				got, changed, err := normalizeCatalogDecimalExpr(t.Context(), check.Check)
				require.NoError(t, err)
				require.False(t, changed, "%s", check.Check)
				require.Same(t, check.Check, got)
			}
			for _, col := range fresh.Cols {
				if col.GeneratedCol == nil {
					continue
				}
				got, changed, err := normalizeCatalogColumnExpr(t.Context(), col.GeneratedCol.Expr)
				require.NoError(t, err)
				require.False(t, changed, "%s", col.GeneratedCol.Expr)
				require.Same(t, col.GeneratedCol.Expr, got)
			}
			owned := CloneTableDefForPlan(fresh, true)
			require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), owned))
			for i := range fresh.Checks {
				require.Same(t, fresh.Checks[i], owned.Checks[i])
			}
			for i := range fresh.Cols {
				require.Same(t, fresh.Cols[i], owned.Cols[i], fresh.Cols[i].Name)
			}
		})
	}
}

// A fresh head binding has no legacy coercion: migrating it changes nothing,
// down to the pointers of every column and CHECK.
func TestFreshDecimalBindingsAreUntouchedByMigration(t *testing.T) {
	for name := range legacyDecimalFixtureSQL {
		t.Run(name, func(t *testing.T) {
			fresh := freshLegacyFixture(t, name)
			owned := CloneTableDefForPlan(fresh, true)
			require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), owned))
			for i := range fresh.Checks {
				require.Same(t, fresh.Checks[i], owned.Checks[i])
			}
			for i := range fresh.Cols {
				require.Same(t, fresh.Cols[i], owned.Cols[i], fresh.Cols[i].Name)
			}
		})
	}
}
