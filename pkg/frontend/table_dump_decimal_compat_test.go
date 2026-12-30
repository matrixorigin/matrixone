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

package frontend

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gogo/protobuf/proto"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

// Exercise the exact binding/payload boundaries used by handleDumpTable and
// handleLoadTable. A current CREATE cannot author these historical bindings.
func TestTableDumpHistoricalDecimalBoundPayload(t *testing.T) {
	type frozenDefinition struct {
		SQL      string `json:"sql"`
		TableDef []byte `json:"table_def"`
		Payload  []byte `json:"bound_expressions"`
		Digest   string `json:"expression_hash"`
	}
	fixtures := make(map[string]frozenDefinition)
	for _, input := range []struct {
		file, prefix string
		count        int
	}{
		{"legacy_decimal_dump_63a964a82f.json", "", 10},
		{"legacy_decimal_mixed_range_63a964a82f.json", "between_", 6},
		// Authored by the unmodified d5d1c5c8cc planner before integer batch widening.
		{"integer_bindings_d5d1c5c8cc.json", "integer_", 2},
	} {
		data, err := os.ReadFile(filepath.Join("..", "sql", "plan", "testdata", input.file))
		require.NoError(t, err)
		var batch map[string]frozenDefinition
		require.NoError(t, json.Unmarshal(data, &batch))
		require.Len(t, batch, input.count)
		for name, fixture := range batch {
			fixtures[input.prefix+name] = fixture
		}
	}
	for name, fixture := range fixtures {
		t.Run(name, func(t *testing.T) {
			var source pb.TableDef
			require.NoError(t, source.Unmarshal(fixture.TableDef))
			before := proto.Clone(&source)
			compiler := sqlplan.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, fixture.SQL, 1)
			require.NoError(t, err)
			defer stmt.Free()
			fresh, err := sqlplan.BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			target := fresh.GetDdl().GetCreateTable().GetTableDef()
			if strings.HasPrefix(name, "between_") {
				expr := source.Cols[2].GetGeneratedCol().GetExpr()
				if len(source.Checks) > 0 {
					expr = source.Checks[0].Check
				}
				require.Equal(t, "between", expr.GetF().GetFunc().GetObjName(), "the genuine old writer must retain BETWEEN, not its comparison fallback")
			}
			targetBefore := proto.Clone(target)
			// Functional index DDL reconstruction needs an engine resolver;
			// this fixture exercises its bound-expression archive instead.
			if name != "integer_functional_index" {
				sourceHash, err := tableSchemaHash(&source)
				require.NoError(t, err)
				targetHash, err := tableSchemaHash(target)
				require.NoError(t, err)
				require.Equal(t, sourceHash, targetHash)
			}
			sensitive, err := sqlplan.AnalyzeTableDumpBindings(compiler, &source, &source)
			require.NoError(t, err, "DUMP must accept the unchanged old catalog")
			if name != "integer_functional_index" {
				require.True(t, sensitive, "base MONTHNAME default genuinely requires a bound archive")
			}
			payload, digest, err := tableDumpBoundExpressions(&source)
			require.NoError(t, err)
			require.NotEmpty(t, fixture.Payload)
			require.Equal(t, fixture.Payload, payload, "current writer retains the actual base writer's wire bytes")
			require.Equal(t, fixture.Digest, digest)
			restored, _, err := tableDumpRestoredExpressions(target, fixture.Payload, fixture.Digest)
			require.NoError(t, err)
			_, err = sqlplan.AnalyzeTableDumpBindings(compiler, target, restored)
			require.NoError(t, err, "LOAD must verify an actual old-writer payload")
			recaptured, recapturedDigest, err := tableDumpBoundExpressions(restored)
			require.NoError(t, err)
			require.Equal(t, payload, recaptured, "preserve original payload, not a normalized substitute")
			require.Equal(t, digest, recapturedDigest)
			_, _, err = tableDumpRestoredExpressions(target, payload, "invalid-digest")
			require.ErrorContains(t, err, "checksum")

			// Recompute the digest after a forgery: checksum alone is not trust.
			forged := sqlplan.DeepCopyTableDef(&source, true)
			if name == "mixed" {
				forged.Checks[0].Check.GetF().Args[0] = sqlplan.DeepCopyExpr(target.Checks[0].Check.GetF().Args[0])
			} else if len(forged.Checks) > 0 {
				forged.Checks[0].Check = &pb.Expr{Typ: forged.Checks[0].Check.Typ, Expr: &pb.Expr_Lit{Lit: &pb.Literal{Value: &pb.Literal_Bval{Bval: true}}}}
			} else {
				forged.Cols[2].GeneratedCol.Expr = &pb.Expr{Typ: forged.Cols[2].Typ, Expr: &pb.Expr_Lit{Lit: &pb.Literal{Value: &pb.Literal_Bval{Bval: true}}}}
			}
			badPayload, badDigest, err := tableDumpBoundExpressions(forged)
			require.NoError(t, err)
			untrusted, _, err := tableDumpRestoredExpressions(target, badPayload, badDigest)
			require.NoError(t, err, "declarations and recomputed digest remain valid")
			_, err = sqlplan.AnalyzeTableDumpBindings(compiler, target, untrusted)
			require.ErrorContains(t, err, "cannot verify bound", "no per-node mixed-era or constant-substitution witness")
			require.True(t, proto.Equal(before, &source))
			require.True(t, proto.Equal(targetBefore, target))
		})
	}
}

// A v4.2.9 catalog and a fresh CREATE have the same SQL but compute different
// decimals. Exercise the writer and loader with both sets of wire IDs.
func TestTableDumpJSONDecimalV429Payload(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "sql", "plan", "testdata", "json_decimal_v429.json"))
	require.NoError(t, err)
	var fixture struct{ Table []byte }
	require.NoError(t, json.Unmarshal(data, &fixture))
	var old pb.TableDef
	require.NoError(t, old.Unmarshal(fixture.Table))
	compiler := sqlplan.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table json_prices(j json, a decimal(18,2) as (cast(j as decimal(18,2))) stored, b decimal(30,2) as (cast(j as decimal(30,2))) stored, c decimal(18,2) as (j) stored)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := sqlplan.BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	target := built.GetDdl().GetCreateTable().TableDef
	before := proto.Clone(target)
	verified, _, err := sqlplan.RecoverTableDumpV1BindingsForVerifiedRelease(compiler, target)
	require.NoError(t, err)
	require.NotNil(t, verified)
	for _, source := range []*pb.TableDef{&old, verified, target} {
		sensitive, err := sqlplan.AnalyzeTableDumpBindings(compiler, source, source)
		require.NoError(t, err)
		require.True(t, sensitive)
		payload, digest, err := tableDumpBoundExpressions(source)
		require.NoError(t, err)
		restored, changed, err := tableDumpRestoredExpressions(target, payload, digest)
		require.NoError(t, err)
		require.Equal(t, source != target, changed)
		_, err = sqlplan.AnalyzeTableDumpBindings(compiler, target, restored)
		require.NoError(t, err)
		for i := 1; i <= 3; i++ {
			require.True(t, proto.Equal(source.Cols[i].GeneratedCol, restored.Cols[i].GeneratedCol))
		}
		require.True(t, proto.Equal(before, target))
	}
}

// Frozen CREATE plans from v4.2.9 (6c05e42f9f) and pre-exact main (b7fd24e72c).
// The fingerprint is from the v4.2.9 canonical CREATE emitter. Neither the
// fingerprint nor the folded literal retains the original CAST overload.
func TestTableDumpJSONDecimalFoldedDefaults(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "sql", "plan", "testdata", "json_decimal_defaults.json"))
	require.NoError(t, err)
	var fixtures []struct {
		SQL, Name, Hash string
		Release, Base   []byte
	}
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 3)
	for _, fixture := range fixtures {
		t.Run(fixture.Name, func(t *testing.T) {
			var release, base pb.TableDef
			require.NoError(t, release.Unmarshal(fixture.Release))
			require.NoError(t, base.Unmarshal(fixture.Base))
			compiler := sqlplan.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, fixture.SQL, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := sqlplan.BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			target := built.GetDdl().GetCreateTable().TableDef
			before := proto.Clone(target)
			hash, err := tableSchemaHashWithOptions(t.Context(), target, nil, tableDumpSchemaReleasedV1)
			require.NoError(t, err)
			require.Equal(t, fixture.Hash, hash)
			fresh := target.Cols[0].Default.Expr.GetLit()
			require.NotNil(t, fresh)
			require.Nil(t, fresh.Src)
			require.Equal(t, int64(100000000000000001), fresh.GetDecimal128Val().GetA())
			require.Equal(t, int64(100000000000000000), base.Cols[0].Default.Expr.GetLit().GetDecimal128Val().GetA())
			t.Run("v1", func(t *testing.T) {
				recovered, _, err := sqlplan.RecoverTableDumpV1BindingsForVerifiedRelease(compiler, target)
				require.NoError(t, err)
				require.NotNil(t, recovered)
				require.True(t, proto.Equal(release.Cols[0].Default.Expr, recovered.Cols[0].Default.Expr))
				_, _, err = sqlplan.RecoverTableDumpV1Bindings(compiler, target)
				require.ErrorContains(t, err, "cannot verify persisted expression bindings")
			})
			for name, source := range map[string]*pb.TableDef{"release": &release, "base": &base, "fresh": target} {
				t.Run(name, func(t *testing.T) {
					sensitive, err := sqlplan.AnalyzeTableDumpBindings(compiler, source, source)
					require.NoError(t, err)
					require.True(t, sensitive)
					payload, digest, err := tableDumpBoundExpressions(source)
					require.NoError(t, err)
					restored, changed, err := tableDumpRestoredExpressions(target, payload, digest)
					require.NoError(t, err)
					require.Equal(t, source != target, changed)
					_, err = sqlplan.AnalyzeTableDumpBindings(compiler, target, restored)
					require.NoError(t, err)
					require.True(t, proto.Equal(source.Cols[0].Default.Expr, restored.Cols[0].Default.Expr))
				})
			}
			require.True(t, proto.Equal(before, target))
		})
	}
}

// These CREATE plans were serialized on main at 9f5b647537. It preserved
// integer digits, but rounded strings through the shortest float spelling.
func TestTableDumpJSONDecimalPreExactDefaults(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "sql", "plan", "testdata", "json_decimal_pre_exact.json"))
	require.NoError(t, err)
	var fixtures []struct {
		SQL                                 string
		Base                                []byte
		BaseValue, FreshValue, ReleaseValue int64
	}
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 5)
	coefficient := func(def *pb.TableDef) int64 {
		lit := def.Cols[0].Default.Expr.GetLit()
		if v := lit.GetDecimal128Val(); v != nil {
			return v.GetA()
		}
		return lit.GetDecimal64Val().GetA()
	}
	for _, fixture := range fixtures {
		t.Run(fixture.SQL, func(t *testing.T) {
			var base pb.TableDef
			require.NoError(t, base.Unmarshal(fixture.Base))
			compiler := sqlplan.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, fixture.SQL, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := sqlplan.BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			target := built.GetDdl().GetCreateTable().TableDef
			before := proto.Clone(target)
			_, _, err = sqlplan.RecoverTableDumpV1Bindings(compiler, target)
			require.ErrorContains(t, err, "cannot verify persisted expression bindings")
			released, _, err := sqlplan.RecoverTableDumpV1BindingsForVerifiedRelease(compiler, target)
			require.NoError(t, err)
			require.NotNil(t, released)
			require.Equal(t, fixture.BaseValue, coefficient(&base))
			require.Equal(t, fixture.FreshValue, coefficient(target))
			require.Equal(t, fixture.ReleaseValue, coefficient(released))
			sensitive, _, err := sqlplan.AnalyzeTableDumpWriteBindings(compiler, &base)
			require.NoError(t, err)
			require.True(t, sensitive)
			payload, digest, err := tableDumpBoundExpressions(&base)
			require.NoError(t, err)
			restored, _, err := tableDumpRestoredExpressions(target, payload, digest)
			require.NoError(t, err)
			_, err = sqlplan.AnalyzeTableDumpBindings(compiler, target, restored)
			require.NoError(t, err)
			require.True(t, proto.Equal(base.Cols[0].Default.Expr, restored.Cols[0].Default.Expr))
			require.True(t, proto.Equal(before, target))
		})
	}
}

// Main at c7205d7eea converted JSON "1e24" through float64. The stored
// value fits DECIMAL(24,0), although the exact source is out of range.
func TestTableDumpJSONDecimalOverflow(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "sql", "plan", "testdata", "json_decimal_replay.json"))
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	for _, name := range []string{"explicit", "implicit", "nested"} {
		t.Run(name, func(t *testing.T) {
			base := new(pb.TableDef)
			require.NoError(t, base.Unmarshal(fixtures[name]))
			compiler := sqlplan.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
			sensitive, _, err := sqlplan.AnalyzeTableDumpWriteBindings(compiler, base)
			require.NoError(t, err)
			require.True(t, sensitive)
			sql, err := sqlplan.ConstructCreateTableSQLForDump(base)
			require.NoError(t, err)
			manifest := &tableDumpManifest{Version: tableDumpBoundFormatVersion}
			manifest.BoundExpressions, manifest.ExpressionHash, err = tableDumpBoundExpressions(base)
			require.NoError(t, err)
			for _, mode := range sqlplan.TableDumpParserModesForOrigin(sql) {
				ddl := tableDumpTargetSQL(sql, mode, "tpch", "restored")
				for _, runes := range []bool{true, false} {
					for _, kind := range []string{"fresh", "v1", "bound"} {
						ctx := sqlplan.WithShortCharStorage(t.Context(), runes)
						if kind != "fresh" {
							ctx = sqlplan.WithTableDumpRadixReplay(sqlplan.WithTableDumpSchemaReplay(ctx, nil), kind == "bound")
						}
						compiler.SetContext(ctx)
						compiler.SetSqlModeOverride(mode)
						stmt, err := mysql.ParseOneWithSQLMode(ctx, ddl, 1, mode)
						require.NoError(t, err)
						built, err := sqlplan.BuildPlan(compiler, stmt, false, nil)
						stmt.Free()
						if kind != "bound" {
							require.ErrorContains(t, err, "JSON -> DECIMAL128")
							continue
						}
						require.NoError(t, err)
						target := built.GetDdl().GetCreateTable().TableDef
						restored, _, err := proveTableDumpBoundTarget(ctx, compiler, target, manifest, tableDumpSchemaMatch{}, mode)
						require.NoError(t, err)
						require.True(t, proto.Equal(base.Cols[0].Default.Expr, restored.definition.Cols[0].Default.Expr))
						forged := proto.Clone(base).(*pb.TableDef)
						forged.Cols[0].Default.Expr.GetLit().GetDecimal128Val().A++
						invalid := *manifest
						invalid.BoundExpressions, invalid.ExpressionHash, err = tableDumpBoundExpressions(forged)
						require.NoError(t, err)
						_, _, err = proveTableDumpBoundTarget(ctx, compiler, target, &invalid, tableDumpSchemaMatch{}, mode)
						require.Error(t, err)
					}
				}
			}
		})
	}
}
