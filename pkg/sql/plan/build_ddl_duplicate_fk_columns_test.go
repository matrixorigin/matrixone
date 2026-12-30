// Copyright 2021 - 2022 Matrix Origin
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
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func duplicateFKTestContext(t *testing.T) *MockCompilerContext {
	t.Helper()
	ctx := newTestCompiler(t, true)
	ctx.SetContext(context.Background())
	ctx.tables[catalog.MOForeignKeys] = &TableDef{Name: catalog.MOForeignKeys, Cols: []*ColDef{
		{Name: "referenced_index_name"}, {Name: "on_delete_origin"}, {Name: "on_update_origin"},
	}}
	return ctx
}

func duplicateFKTestDefinition(t *testing.T, sql string) *tree.ForeignKey {
	t.Helper()
	stmt := mustParseStmt(t, context.Background(), sql)
	t.Cleanup(stmt.Free)
	for _, def := range stmt.(*tree.CreateTable).Defs {
		if fk, ok := def.(*tree.ForeignKey); ok {
			return fk
		}
	}
	t.Fatal("missing foreign key definition")
	return nil
}

func TestDuplicateLocalForeignKeyColumnsRejected(t *testing.T) {
	ctx := duplicateFKTestContext(t)
	for _, oid := range []types.T{types.T_int32, types.T_int64, types.T_uint32, types.T_varchar} {
		for size := 2; size <= 5; size++ {
			child := &TableDef{Name: "child", TblId: 101}
			names, parentNames := make([]string, size), make([]string, size)
			for i := range names {
				names[i], parentNames[i] = fmt.Sprintf("c%d", i), fmt.Sprintf("p%d", i)
				child.Cols = append(child.Cols, &ColDef{ColId: uint64(i + 1), Name: names[i], Typ: pbplan.Type{Id: int32(oid)}})
			}
			for i := range parentNames {
				child.Cols = append(child.Cols, &ColDef{ColId: uint64(size + i + 1), Name: parentNames[i], Typ: pbplan.Type{Id: int32(oid)}})
			}
			for i := 0; i < size; i++ {
				for j := i + 1; j < size; j++ {
					for spelling, ref := range []string{names[i], strings.ToUpper(names[i]), "`" + names[i] + "`"} {
						for _, check := range []int64{0, 1} {
							for _, parent := range []string{"db.parent", "db.child", "db.missing"} {
								for _, action := range []string{"cascade", "restrict"} {
									t.Run(fmt.Sprintf("%s/%d/%d=%d/spelling%d/check%d/%s/%s", oid, size, i, j, spelling, check, parent, action), func(t *testing.T) {
										ctx.ResolveVariableFunc = func(name string, _, _ bool) (interface{}, error) {
											if name == "foreign_key_checks" {
												return check, nil
											}
											return nil, moerr.NewInternalErrorNoCtx("unexpected variable")
										}
										parts := append([]string(nil), names...)
										parts[j] = ref
										fk := duplicateFKTestDefinition(t, fmt.Sprintf("create table child (id int, constraint fk foreign key (%s) references %s (%s) on update %s)", strings.Join(parts, ","), parent, strings.Join(parentNames, ","), action))
										data, err := getForeignKeyData(ctx, "db", child, fk)
										require.True(t, moerr.IsMoErrCode(err, moerr.ErrDupFieldName), err)
										require.Nil(t, data)
									})
								}
							}
						}
					}
				}
			}
		}
	}
}

func TestDuplicateLocalForeignKeyPreservesValidAndTrustedLayouts(t *testing.T) {
	for _, trusted := range []bool{false, true} {
		for _, names := range []string{"a,b", "a,a"} {
			t.Run(fmt.Sprintf("trusted=%t/%s", trusted, names), func(t *testing.T) {
				ctx := duplicateFKTestContext(t)
				if trusted {
					ctx.SetContext(context.WithValue(context.Background(), defines.TrustedForeignKeyLayout{}, true))
				}
				typ := pbplan.Type{Id: int32(types.T_int32)}
				child := &TableDef{Name: "child", Cols: []*ColDef{
					{ColId: 1, Name: "a", Typ: typ}, {ColId: 2, Name: "b", Typ: typ},
					{ColId: 3, Name: "x", Typ: typ}, {ColId: 4, Name: "y", Typ: typ},
				}}
				fk := duplicateFKTestDefinition(t, "create table child(id int, constraint f foreign key ("+names+") references db.child(x,y))")
				data, err := getForeignKeyData(ctx, "db", child, fk)
				if names == "a,a" && !trusted {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrDupFieldName), err)
					require.Nil(t, data)
					return
				}
				require.NoError(t, err)
				require.True(t, data.IsSelfRefer)
				if names == "a,b" {
					require.Equal(t, []uint64{1, 2}, data.Def.Cols)
				} else {
					require.Equal(t, []uint64{1, 1}, data.Def.Cols)
				}
			})
		}
	}
}
