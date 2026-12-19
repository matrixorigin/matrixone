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
	"fmt"
	"strings"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestStringLengthWitnessSerializedGrowth(t *testing.T) {
	for _, depth := range []int{4, 8, 16, 32, 64} {
		for _, prepare := range []bool{false, true} {
			t.Run(fmt.Sprint(depth, "_", prepare), func(t *testing.T) {
				var sizes [2]int
				for i, length := range []string{"3", "ceil(2.1)"} {
					source := "@str_var"
					if prepare {
						source = "?"
					}
					for range depth {
						source = "left(" + source + "," + length + ")"
					}
					sql := "select " + source
					if prepare {
						sql = "prepare length_witness from '" + sql + "'"
					}
					p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
					require.NoError(t, err)
					sizes[i] = proto.Size(p)
					copied := DeepCopyPlan(p)
					require.True(t, proto.Equal(p, copied), "DeepCopy must retain every declaration fact")
					t.Logf("depth=%d SQL=%d bytes plan=%d bytes constant=%s", depth, len(sql), sizes[i], length)
				}
				require.LessOrEqual(t, sizes[1], sizes[0]*4+4096, "metadata must not duplicate executable child trees in protobuf")
			})
		}
	}
}

func BenchmarkStringLengthWitnessDeepCopy(b *testing.B) {
	for _, depth := range []int{8, 16, 32} {
		b.Run(fmt.Sprint(depth), func(b *testing.B) {
			source := "@str_var"
			for range depth {
				source = "left(" + source + ",ceil(2.1))"
			}
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(b)), b, "select "+source)
			require.NoError(b, err)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_ = DeepCopyPlan(p)
			}
		})
	}
}

func TestRegexpDeclarationClosure(t *testing.T) {
	for _, tc := range []struct {
		source   string
		mismatch bool
	}{
		{"cast(lpad(@str_var,-1,'x') as binary)", false},
		{"cast(rpad(@str_var,-1,'x') as binary)", false},
		{"cast(repeat(@str_var,-1) as binary)", false},
		{"cast(left(@str_var,round(2.8)) as binary)", true},
		{"cast(left(@str_var,if(true,3,4)) as binary)", true},
		{"cast(left(@str_var,case when true then 3 else 4 end) as binary)", true},
		{"(select coalesce(null,cast('abc' as binary)))", true},
		{"(select v from (select coalesce(null,cast('abc' as binary)) v) s)", true},
		{"max(coalesce(null,cast('abc' as binary)))", true},
		{"max(cast('abc' as binary)) over()", true},
		{"min(cast('abc' as binary)) over()", true},
		{"cast(coalesce(@n,0) as binary)", true},
		{"cast(ifnull(@n,0) as binary)", true},
		{"cast(case when true then @n else 0 end as binary)", true},
		{"cast(cast('abc' as char) as binary)", true},
		{"cast(regexp_replace(_binary'abc',_binary'a',_binary'xy') as binary)", false},
		{"cast(regexp_replace(_binary'abc',_binary'a',_binary'xy') as binary(11))", true},
		{"cast(cast(@str_var as char) as binary)", false},
		{"cast(cast(@str_var as char(0)) as binary)", true},
		{"cast(cast('' as char) as binary)", true},
		{"cast(cast(123 as char) as binary)", true},
		{"cast(concat(null,'abc') as binary)", true},
		{"cast(concat_ws(',',null,'abc') as binary)", true},
	} {
		sql := "select regexp_like(" + tc.source + ",'a')"
		for _, prepare := range []bool{false, true} {
			query := sql
			if prepare {
				query = "prepare regexp_closure from '" + strings.ReplaceAll(query, "'", "''") + "'"
			}
			t.Run(query, func(t *testing.T) {
				_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, query)
				if tc.mismatch {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrCharacterSetMismatch), err)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

func TestRegexpExtremumDeclaredStringType(t *testing.T) {
	binary := func(oid types.T, width int32) types.Type {
		return types.NewWithCharset(oid, width, 0, types.CharsetBinary)
	}
	text := func(oid types.T, width int32) types.Type {
		return types.NewWithCharset(oid, width, 0, types.CharsetUTF8)
	}

	fixed := binary(types.T_binary, 3)
	varying := binary(types.T_varbinary, 8)
	tinyBlob := binary(types.T_blob, 255)
	tinyText := text(types.T_text, 255)
	mediumBlob := binary(types.T_blob, types.MaxMediumTextLen)
	unknownBlob := types.T_blob.ToType()
	unknownText := text(types.T_text, 0)
	shortText := text(types.T_varchar, 3)
	mixedResult := binary(types.T_varchar, 255)
	for _, tc := range []struct {
		name       string
		result     types.Type
		parameters []types.Type
		want       types.Type
	}{
		{"fixed binary with bare NULL", fixed, []types.Type{types.T_any.ToType(), fixed}, fixed},
		{"mixed binary widths", varying, []types.Type{fixed, varying}, varying},
		{"small BLOB", unknownBlob, []types.Type{tinyBlob, fixed}, tinyBlob},
		{"mixed BLOB and VARCHAR", mixedResult, []types.Type{tinyBlob, varying, shortText}, tinyBlob},
		{"mixed CHAR and BLOB", mixedResult, []types.Type{text(types.T_char, 3), mediumBlob, fixed}, mediumBlob},
		{"mixed VARCHAR and fixed binary", mixedResult, []types.Type{shortText, fixed}, binary(types.T_varbinary, 12)},
		{"large encoded VARCHAR in binary domain", mixedResult, []types.Type{text(types.T_varchar, 16384), fixed}, binary(types.T_blob, 65536)},
		{"small TEXT in binary domain", binary(types.T_text, 0), []types.Type{tinyText, fixed}, tinyBlob},
		{"resolved binary TEXT with aligned inputs", binary(types.T_text, 255), []types.Type{shortText, fixed}, binary(types.T_blob, 12)},
		{"mixed VARCHAR and TEXT in binary domain", mixedResult, []types.Type{fixed, shortText, tinyText}, tinyBlob},
		{"wide BLOB", unknownBlob, []types.Type{tinyBlob, mediumBlob}, mediumBlob},
		{"unknown BLOB", unknownBlob, []types.Type{tinyBlob, unknownBlob, fixed}, unknownBlob},
		{"finite text", shortText, []types.Type{text(types.T_char, 1), shortText}, shortText},
		{"bounded TEXT with bounded TEXT", tinyText, []types.Type{tinyText, tinyText}, tinyText},
		{"bounded TEXT with wider encoded VARCHAR", shortText, []types.Type{tinyText, text(types.T_varchar, 100)}, text(types.T_text, 400)},
		{"unbounded text", shortText, []types.Type{shortText, unknownText}, unknownText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := regexpExtremumDeclaredStringType(tc.result, tc.parameters)
			require.Equal(t, tc.want.Oid, got.Oid)
			require.Equal(t, tc.want.Width, got.Width)
			require.Equal(t, tc.want.Charset, got.Charset)
		})
	}
}

func TestRegexpExtremumWitnessPreservesBlobWidth(t *testing.T) {
	for _, width := range []int32{0, 255, 16777215} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			blob := types.NewWithCharset(types.T_blob, width, 0, types.CharsetBinary)
			binary := types.NewWithCharset(types.T_binary, 1, 0, types.CharsetBinary)
			expr := &Expr{Typ: makePlan2Type(&blob), Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "greatest"},
				Args: []*Expr{
					{Typ: makePlan2Type(&blob)},
					{Typ: makePlan2Type(&binary), Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{
						StringSource: uint32(types.StringSourceExpression),
					}}},
				},
			}}}
			require.Equal(t, blob, regexpDeclaredStringType(expr))
			witness := stringDeclarationWitnessArg(expr)
			encoded, err := proto.Marshal(witness)
			require.NoError(t, err)
			decoded := new(Expr)
			require.NoError(t, proto.Unmarshal(encoded, decoded))
			for _, value := range []*Expr{witness, DeepCopyExpr(witness), decoded, stringDeclarationWitnessArg(decoded)} {
				require.True(t, regexpOwnsBinaryCast(value))
				require.False(t, regexpBinaryCastOperand(value))
				require.Equal(t, blob, regexpDeclaredStringType(value))
			}

			if width > 0 {
				// A projection keeps both row domains alongside the declaration
				// that REGEXP will use to derive the result of a later slice.
				expr.GetF().Args = append(expr.GetF().Args, makePlan2StringConstExprWithType("a"))
				domains := possibleStringDomainText | possibleStringDomainBinary
				require.Equal(t, domains, possibleStringDomainsForExpr(expr))
				projected := DeepCopyExpr(stringDomainSourceWitness(expr, domains))
				require.Equal(t, domains, possibleStringDomainsForExpr(projected))
				require.Equal(t, blob, regexpDeclaredStringType(projected))
				require.True(t, regexpOwnsBinaryCast(projected))
			}
		})
	}
}
