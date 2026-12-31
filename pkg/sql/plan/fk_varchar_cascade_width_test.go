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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestModernUpdateFKVarcharCascadeWidth(t *testing.T) {
	for _, parentWidth := range []int32{1, 2, 4, 8, 16, 32, 64} {
		for _, childWidth := range []int32{1, 2, 3, 8, 16, 32, 64} {
			for _, childPrimary := range []bool{false, true} {
				t.Run(fmt.Sprintf("%d_to_%d_pk_%t", parentWidth, childWidth, childPrimary), func(t *testing.T) {
					mock := newTestOptimizer(t)
					setMockEmpDeptForeignKeyAction(t, mock, planpb.ForeignKeyDef_RESTRICT, planpb.ForeignKeyDef_CASCADE)
					parent := requireMockColumn(t, mock, "dept", "deptno")
					child := requireMockColumn(t, mock, "emp", "deptno")
					parent.Typ = Type{Id: int32(types.T_varchar), Width: parentWidth, NotNullable: true}
					child.Typ = Type{Id: int32(types.T_varchar), Width: childWidth, NotNullable: childPrimary}
					if childPrimary {
						mock.ctxt.tables["emp"].Pkey = &planpb.PrimaryKeyDef{Names: []string{"deptno"}, PkeyColName: "deptno"}
					}
					stmt, err := parsers.ParseOne(mock.CurrentContext().GetContext(), dialect.MYSQL, "UPDATE dept SET deptno = 'x'", 1)
					require.NoError(t, err)
					defer stmt.Free()
					builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
					_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
					require.NoError(t, err)
					require.True(t, builder.qry.GetHasForeignKeyAction())
					// The parent literal assignment may itself contain a cast. Only
					// count an explicit width conversion whose source is a parent
					// column reference and whose target is the child key.
					var count int
					var visit func(*planpb.Expr)
					visit = func(e *planpb.Expr) {
						if f := e.GetF(); f != nil {
							if f.Func.ObjName == "cast_strict" && len(f.Args) == 2 &&
								f.Args[0].GetCol() != nil &&
								f.Args[0].Typ.Id == int32(types.T_varchar) &&
								f.Args[0].Typ.Width == parentWidth && e.Typ.Width == childWidth {
								count++
							}
							for _, a := range f.Args {
								visit(a)
							}
						}
					}
					for _, n := range builder.qry.Nodes {
						for _, e := range n.ProjectList {
							visit(e)
						}
					}
					if parentWidth != childWidth {
						require.Positive(t, count, "the cascade must convert the actual parent value to the child domain")
					} else {
						require.Zero(t, count, "exact-type path must remain unchanged")
					}
				})
			}
		}
	}
}

func TestModernUpdateFKVarcharCascadeStorage(t *testing.T) {
	for _, pw := range []int32{1, 2, 4, 8} {
		for _, cw := range []int32{1, 3, 4, 8} {
			for _, pm := range []bool{false, true} {
				if pm && pw > types.MaxRuneLen {
					continue
				}
				for _, cm := range []bool{false, true} {
					if cm && cw > types.MaxRuneLen {
						continue
					}
					for _, childPrimary := range []bool{false, true} {
						t.Run(fmt.Sprintf("p=%d/c=%d/parentRune=%t/childRune=%t/pk=%t", pw, cw, pm, cm, childPrimary), func(t *testing.T) {
							storage := func(w int32, short bool) Type {
								if short {
									r, ok := types.NewRuneType(w, true, types.CharsetLegacy)
									require.True(t, ok)
									return r.PlanType()
								}
								return Type{Id: int32(types.T_varchar), Width: w}
							}
							parentType, childType := storage(pw, pm), storage(cw, cm)
							mock := newTestOptimizer(t)
							setMockEmpDeptForeignKeyAction(t, mock, planpb.ForeignKeyDef_RESTRICT, planpb.ForeignKeyDef_CASCADE)
							parentType.NotNullable = true
							childType.NotNullable = childPrimary
							requireMockColumn(t, mock, "dept", "deptno").Typ = parentType
							requireMockColumn(t, mock, "emp", "deptno").Typ = childType
							if childPrimary {
								mock.ctxt.tables["emp"].Pkey = &planpb.PrimaryKeyDef{Names: []string{"deptno"}, PkeyColName: "deptno"}
							}
							stmt, err := parsers.ParseOne(mock.CurrentContext().GetContext(), dialect.MYSQL, "UPDATE dept SET deptno = 'x'", 1)
							require.NoError(t, err)
							defer stmt.Free()
							builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
							_, err = builder.bindUpdate(stmt.(*tree.Update), NewBindContext(builder, nil), NewDMLContext())
							require.NoError(t, err)
							require.True(t, builder.qry.GetHasForeignKeyAction())
							var count int
							var visit func(*planpb.Expr)
							visit = func(e *planpb.Expr) {
								if f := e.GetF(); f != nil {
									if f.Func.ObjName == "cast_strict" && len(f.Args) == 2 && f.Args[0].GetCol() != nil && f.Args[0].Typ.Id == parentType.Id && f.Args[0].Typ.Width == pw && e.Typ.Id == childType.Id && e.Typ.Width == cw {
										count++
									}
									for _, a := range f.Args {
										visit(a)
									}
								}
							}
							for _, n := range builder.qry.Nodes {
								for _, e := range n.ProjectList {
									visit(e)
								}
							}
							if parentType.Id != childType.Id || pw != cw {
								require.Positive(t, count)
							} else {
								require.Zero(t, count)
							}
						})
					}
				}
			}
		}
	}
}
func TestModernUpdateFKVarcharCascadeWidthAdmission(t *testing.T) {
	valid := Type{Id: int32(types.T_varchar), Width: 8, Charset: 1, CollationVersion: 1}
	for _, width := range []int32{1, 7, 8, 9, 16, types.MaxVarcharLen} {
		for _, oid := range []types.T{types.T_varchar, types.T_char, types.T_varbinary, types.T_int64} {
			for _, change := range []string{"none", "scale", "charset", "collation", "enum"} {
				t.Run(fmt.Sprintf("%d_%d_%s", width, oid, change), func(t *testing.T) {
					child := valid
					child.Width, child.Id = width, int32(oid)
					switch change {
					case "scale":
						child.Scale++
					case "charset":
						child.Charset++
					case "collation":
						child.CollationVersion++
					case "enum":
						child.Enumvalues = "x"
					}
					want := width != valid.Width && oid == types.T_varchar && change == "none"
					require.Equal(t, want, canCastUpdateCascadeVarcharWidth(valid, child))
					require.Equal(t, want, canCastUpdateCascadeVarcharWidth(child, valid))
				})
			}
		}
	}
	for _, width := range []int32{-1, 0, types.MaxVarcharLen + 1} {
		child := valid
		child.Width = width
		require.False(t, canCastUpdateCascadeVarcharWidth(valid, child))
		require.False(t, canCastUpdateCascadeVarcharWidth(child, valid))
	}
}
