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
	"fmt"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestPeriodR2TableDumpOwners(t *testing.T) {
	for _, tc := range []struct {
		owner, declaration string
		fid                int32
	}{
		{"generated", "g bigint as (period_add(p, 1)) stored", function.PERIOD_ADD},
		{"default", "g bigint default (period_add(p, 1))", function.PERIOD_ADD},
		{"check", "constraint ck check (period_diff(p, 200001) is not null)", function.PERIOD_DIFF},
	} {
		t.Run(tc.owner, func(t *testing.T) {
			compiler := newTestCompiler(t, false)
			compiler.tables["t"] = &planpb.TableDef{Name: "t"}
			fresh := buildTableDumpLabelEraTableDef(t, compiler, "create table t(p int, "+tc.declaration+")")
			owner := func(def *planpb.TableDef) *planpb.Expr {
				items := tableDumpExpressions(def)
				require.Len(t, items, 1)
				require.Equal(t, tc.owner, items[0].kind)
				return items[0].expr
			}
			call := func(def *planpb.TableDef) *planpb.Function {
				return periodCall(t, owner(def), tc.fid)
			}
			require.Equal(t, function.EncodeOverloadID(tc.fid, 7), call(fresh).Func.Obj)
			require.True(t, isCastOverload(call(fresh).Args[0], function.IntegerArgumentCastOverload))
			t.Run("new dump pins the binding", func(t *testing.T) {
				require.True(t, mustAnalyzeDumpBindings(t, compiler, fresh, fresh))
			})
			t.Run("ambiguous v1", func(t *testing.T) {
				for _, era := range []TableDumpV1RandomBytesEra{TableDumpV1RandomBytesUnknown, TableDumpV1RandomBytesCurrent, TableDumpV1RandomBytesReleased} {
					recovered, _, err := RecoverTableDumpV1BindingsForEra(compiler, fresh, era)
					require.Nil(t, recovered)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "era %d: %v", era, err)
					require.ErrorContains(t, err, "WITH RELEASE")
				}
			})
			t.Run("verified v1", func(t *testing.T) {
				recovered, power, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, fresh)
				require.NoError(t, err)
				require.False(t, power)
				require.NotNil(t, recovered)
				require.Equal(t, function.EncodeOverloadID(tc.fid, 0), call(recovered).Func.Obj)
				require.True(t, isCastOverload(call(recovered).Args[0], 0))
				require.Equal(t, function.EncodeOverloadID(tc.fid, 7), call(fresh).Func.Obj)
				require.True(t, mustAnalyzeDumpBindings(t, compiler, recovered, recovered))
				require.True(t, mustAnalyzeDumpBindings(t, compiler, fresh, recovered))
				// Evaluate the restored write expression on a new row with
				// the archived input and a valid non-overflow control.
				proc := compiler.GetProcess()
				input := batch.NewWithSize(1)
				input.Vecs[0] = testutil.MakeInt32Vector([]int32{999912, 200001, 1}, nil, proc.Mp())
				defer input.Clean(proc.Mp())
				input.SetRowCount(3)
				checkResult := func(def *planpb.TableDef) {
					t.Helper()
					exec := mustNewExecutor(t, proc, owner(def))
					defer exec.Free()
					out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
					require.NoError(t, err)
					if tc.owner == "check" {
						require.Equal(t, def == fresh, vector.MustFixedColNoTypeCheck[bool](out)[2])
					} else {
						require.Equal(t, def == recovered, out.IsNull(0))
						require.False(t, out.IsNull(1))
						values := vector.MustFixedColNoTypeCheck[int64](out)
						require.Equal(t, int64(200002), values[1])
						if def == fresh {
							require.Equal(t, int64(1000001), values[0])
						}
					}
				}
				checkResult(fresh)
				checkResult(recovered)
			})
			// The input is INT. Main persisted CAST 5, whereas both 4.2
			// registries used CAST 0. Never accept a mixed binding.
			for _, era := range []struct {
				name       string
				slot, cast int32
			}{
				{"pre-change main", 0, function.IntegerArgumentCastOverload},
				{"v4.2.9", 0, 0},
				{"4.2-dev", 7, 0},
			} {
				t.Run(era.name, func(t *testing.T) {
					source := proto.Clone(fresh).(*planpb.TableDef)
					fn := call(source)
					fn.Func.Obj = function.EncodeOverloadID(tc.fid, era.slot)
					fn.Args[0].GetF().Func.Obj = function.EncodeOverloadID(function.CAST, era.cast)
					require.True(t, mustAnalyzeDumpBindings(t, compiler, source, source))
					require.True(t, mustAnalyzeDumpBindings(t, compiler, fresh, source))
					fn.Func.Obj = function.EncodeOverloadID(tc.fid, era.slot+1)
					_, err := AnalyzeTableDumpBindings(compiler, fresh, source)
					require.ErrorContains(t, err, "cannot verify bound "+tc.owner)
					recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, source)
					require.ErrorContains(t, err, "cannot verify bound "+tc.owner)
					require.Nil(t, recovered)
				})
			}
		})
	}
}

func TestPeriodR2TableDumpSignatures(t *testing.T) {
	// Use the published signature order as an independent oracle. Direct
	// physical operands had no casts in either 4.2 registry.
	for slot, pair := range [][2]string{
		{"bigint", "bigint"}, {"bigint unsigned", "bigint"}, {"bigint", "bigint unsigned"},
		{"bigint unsigned", "bigint unsigned"}, {"double", "bigint"}, {"bigint", "double"}, {"double", "double"},
	} {
		t.Run(fmt.Sprintf("slot_%d", slot), func(t *testing.T) {
			compiler := newTestCompiler(t, false)
			compiler.tables["t"] = &planpb.TableDef{Name: "t"}
			fresh := buildTableDumpLabelEraTableDef(t, compiler, "create table t(p "+pair[0]+", q "+pair[1]+", g bigint as (period_add(p,q)) stored, h bigint as (period_diff(p,q)) stored)")
			for _, offset := range []int32{0, 7} {
				source := proto.Clone(fresh).(*planpb.TableDef)
				for _, col := range source.Cols[:2] {
					col.Typ.NotNullable = true
				}
				for _, item := range tableDumpExpressions(source) {
					// Rebuild the generated assignment around the historical
					// call, including any width and nullability metadata.
					expr := item.expr
					if isCastOverload(expr, 0) {
						expr = expr.GetF().Args[0]
					}
					fn := expr.GetF()
					require.NotNil(t, fn)
					fid, _ := function.DecodeOverloadID(fn.Func.Obj)
					require.Contains(t, []int32{function.PERIOD_ADD, function.PERIOD_DIFF}, fid)
					fn.Func.Obj = function.EncodeOverloadID(fid, int32(slot)+offset)
					expr.Typ.NotNullable = offset == 0
					for i, arg := range fn.Args {
						if isCastOverload(arg, function.IntegerArgumentCastOverload) {
							arg = arg.GetF().Args[0]
							fn.Args[i] = arg
						}
						require.NotNil(t, arg.GetCol())
						arg.Typ.NotNullable = true
					}
					var err error
					item.col.GeneratedCol.Expr, err = makePlan2AssignmentCastExprForColumn(t.Context(), expr, item.col.Typ, item.name)
					require.NoError(t, err)
				}
				require.True(t, mustAnalyzeDumpBindings(t, compiler, source, source))
				g := FindColumn(source.Cols, "g").GeneratedCol.Expr
				if isCastOverload(g, 0) {
					g = g.GetF().Args[0]
				}
				g.Typ.NotNullable = !g.Typ.NotNullable
				_, err := AnalyzeTableDumpBindings(compiler, source, source)
				require.ErrorContains(t, err, "cannot verify bound generated")
			}
			recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, fresh)
			require.NoError(t, err)
			require.NotNil(t, recovered)
			for _, item := range tableDumpExpressions(recovered) {
				fid := int32(function.PERIOD_ADD)
				if item.name == "h" {
					fid = function.PERIOD_DIFF
				}
				_, actual := function.DecodeOverloadID(periodCall(t, item.expr, fid).Func.Obj)
				require.Equal(t, int32(slot), actual)
			}
		})
	}
}
