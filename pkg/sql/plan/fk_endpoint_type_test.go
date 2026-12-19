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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestForeignKeyEndpointTypeCompatibility(t *testing.T) {
	newType := func(oid types.T, width int32) types.Type {
		return types.New(oid, width, 0)
	}
	withCharset := func(oid types.T, width int32, charset uint8) types.Type {
		return types.NewWithCharset(oid, width, 0, charset)
	}
	unicodeCharV1 := withCharset(types.T_char, 10, types.CharsetUTF8MB4UnicodeCI)
	unicodeCharV1.CollationVersion = types.CollationVersionV1
	unicodeVarcharV1 := withCharset(types.T_varchar, 20, types.CharsetUTF8MB4UnicodeCI)
	unicodeVarcharV1.CollationVersion = types.CollationVersionV1
	utf8mb3VarcharV1 := withCharset(types.T_varchar, 20, types.CharsetUTF8MB3UnicodeCI)
	utf8mb3VarcharV1.CollationVersion = types.CollationVersionV1
	runeChar, ok := types.NewRuneType(2, false, types.CharsetUTF8)
	require.True(t, ok)
	runeVarchar, ok := types.NewRuneType(4, true, types.CharsetUTF8)
	require.True(t, ok)

	for _, tc := range []struct {
		name   string
		parent types.Type
		child  types.Type
		want   bool
	}{
		{name: "same char different widths", parent: newType(types.T_char, 10), child: newType(types.T_char, 20), want: true},
		{name: "same varchar different widths", parent: newType(types.T_varchar, 10), child: newType(types.T_varchar, 20), want: true},
		{name: "same binary different widths", parent: newType(types.T_binary, 4), child: newType(types.T_binary, 8), want: true},
		{name: "same varbinary different widths", parent: newType(types.T_varbinary, 4), child: newType(types.T_varbinary, 8), want: true},
		{name: "char parent varchar child", parent: newType(types.T_char, 10), child: newType(types.T_varchar, 20), want: true},
		{name: "varchar parent char child", parent: newType(types.T_varchar, 10), child: newType(types.T_char, 20), want: true},
		{name: "binary parent varbinary child", parent: newType(types.T_binary, 4), child: newType(types.T_varbinary, 8), want: true},
		{name: "varbinary parent binary child", parent: newType(types.T_varbinary, 8), child: newType(types.T_binary, 4), want: true},
		{name: "general char parent binary-collated varchar child", parent: withCharset(types.T_char, 10, types.CharsetUTF8), child: withCharset(types.T_varchar, 20, types.CharsetUTF8MB4Bin)},
		{name: "binary-collated char parent general varchar child", parent: withCharset(types.T_char, 10, types.CharsetUTF8MB4Bin), child: withCharset(types.T_varchar, 20, types.CharsetUTF8)},
		{name: "general varchar parent binary-collated char child", parent: withCharset(types.T_varchar, 10, types.CharsetUTF8), child: withCharset(types.T_char, 20, types.CharsetUTF8MB4Bin)},
		{name: "binary-collated varchar parent general char child", parent: withCharset(types.T_varchar, 10, types.CharsetUTF8MB4Bin), child: withCharset(types.T_char, 20, types.CharsetUTF8)},
		{name: "matching general char parent varchar child", parent: withCharset(types.T_char, 10, types.CharsetUTF8), child: withCharset(types.T_varchar, 20, types.CharsetUTF8), want: true},
		{name: "matching general varchar parent char child", parent: withCharset(types.T_varchar, 10, types.CharsetUTF8), child: withCharset(types.T_char, 20, types.CharsetUTF8), want: true},
		{name: "matching binary-collated char parent varchar child", parent: withCharset(types.T_char, 10, types.CharsetUTF8MB4Bin), child: withCharset(types.T_varchar, 20, types.CharsetUTF8MB4Bin), want: true},
		{name: "matching binary-collated varchar parent char child", parent: withCharset(types.T_varchar, 10, types.CharsetUTF8MB4Bin), child: withCharset(types.T_char, 20, types.CharsetUTF8MB4Bin), want: true},
		{name: "matching native collation revision", parent: unicodeCharV1, child: unicodeVarcharV1, want: true},
		{name: "mismatched native collations", parent: unicodeCharV1, child: utf8mb3VarcharV1},
		{name: "same char mismatched collation remains admitted", parent: withCharset(types.T_char, 10, types.CharsetUTF8), child: withCharset(types.T_char, 20, types.CharsetUTF8MB4Bin), want: true},
		{name: "same varchar mismatched collation remains admitted", parent: withCharset(types.T_varchar, 10, types.CharsetUTF8), child: withCharset(types.T_varchar, 20, types.CharsetUTF8MB4Bin), want: true},
		{name: "mixed binary keeps family rules", parent: withCharset(types.T_binary, 4, types.CharsetUTF8), child: withCharset(types.T_varbinary, 8, types.CharsetUTF8MB4Bin), want: true},
		{name: "rune char parent varchar child", parent: runeChar, child: newType(types.T_varchar, 4), want: true},
		{name: "rune varchar parent char child", parent: runeVarchar, child: newType(types.T_char, 4), want: true},
		{name: "rune char parent rune varchar child", parent: runeChar, child: runeVarchar, want: true},
		{name: "rune char parent binary child", parent: runeChar, child: newType(types.T_binary, 4)},
		{name: "char and binary remain incompatible", parent: newType(types.T_char, 4), child: newType(types.T_binary, 4)},
		{name: "varchar and varbinary remain incompatible", parent: newType(types.T_varchar, 4), child: newType(types.T_varbinary, 4)},
		{name: "binary and varchar remain incompatible", parent: newType(types.T_binary, 4), child: newType(types.T_varchar, 4)},
		{name: "varbinary and char remain incompatible", parent: newType(types.T_varbinary, 4), child: newType(types.T_char, 4)},
		{name: "integer and varchar remain incompatible", parent: newType(types.T_int32, 32), child: newType(types.T_varchar, 4)},
		{name: "text and varchar remain incompatible", parent: newType(types.T_text, 0), child: newType(types.T_varchar, 4)},
		{name: "blob and varbinary remain incompatible", parent: newType(types.T_blob, 0), child: newType(types.T_varbinary, 4)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			childType := tc.child.PlanType()
			fkData := &FkData{
				ParentTableName: "parent",
				Def:             &planpb.ForeignKeyDef{},
				Cols:            &planpb.FkColName{Cols: []string{"child_id"}},
				ColsReferred:    &planpb.FkColName{Cols: []string{"parent_id"}},
				ColTyps:         map[int]*planpb.Type{0: &childType},
			}
			parent := &TableDef{
				Name: "parent",
				Cols: []*planpb.ColDef{{ColId: 7, Name: "parent_id", Typ: tc.parent.PlanType()}},
				Pkey: &planpb.PrimaryKeyDef{Names: []string{"parent_id"}},
			}
			err := checkForeignKeyColumns(context.Background(), fkData, parent)
			if !tc.want {
				require.ErrorContains(t, err, "type of reference column")
				return
			}
			require.NoError(t, err)
			require.Equal(t, []uint64{7}, fkData.Def.ForeignCols)
			require.Equal(t, "PRIMARY", fkData.Def.ReferencedIndexName)
		})
	}
}

func TestBindForeignKeyEndpointEquality(t *testing.T) {
	runeChar, ok := types.NewRuneType(2, false, types.CharsetUTF8)
	require.True(t, ok)
	runeVarchar, ok := types.NewRuneType(4, true, types.CharsetUTF8)
	require.True(t, ok)
	for _, tc := range []struct {
		name      string
		child     types.Type
		parent    types.Type
		wantOid   types.T
		wantWidth int32
		wantTrim  bool
	}{
		{name: "char parent varchar child", child: types.New(types.T_varchar, 20, 0), parent: types.New(types.T_char, 10, 0), wantOid: types.T_varchar, wantWidth: 20, wantTrim: true},
		{name: "varchar parent char child", child: types.New(types.T_char, 20, 0), parent: types.New(types.T_varchar, 10, 0), wantOid: types.T_varchar, wantWidth: 20, wantTrim: true},
		{name: "binary parent varbinary child", child: types.New(types.T_varbinary, 8, 0), parent: types.New(types.T_binary, 4, 0), wantOid: types.T_varbinary, wantWidth: 8},
		{name: "varbinary parent binary child", child: types.New(types.T_binary, 4, 0), parent: types.New(types.T_varbinary, 8, 0), wantOid: types.T_varbinary, wantWidth: 8},
		{name: "rune char parent rune varchar child", child: runeVarchar, parent: runeChar, wantOid: types.T_varchar, wantWidth: 4, wantTrim: true},
		{name: "rune varchar parent rune char child", child: runeChar, parent: runeVarchar, wantOid: types.T_varchar, wantWidth: 4, wantTrim: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			child := &Expr{Typ: tc.child.PlanType(), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0}}}
			parent := &Expr{Typ: tc.parent.PlanType(), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1, ColPos: 0}}}
			cond, err := bindForeignKeyEndpointEquality(context.Background(), child, parent)
			require.NoError(t, err)
			require.Equal(t, "=", cond.GetF().Func.ObjName)
			require.Len(t, cond.GetF().Args, 2)
			var hasTrim func(*Expr) bool
			hasTrim = func(expr *Expr) bool {
				if expr == nil {
					return false
				}
				fn := expr.GetF()
				if fn == nil {
					return false
				}
				if fn.Func.ObjName == "rtrim" {
					return true
				}
				for _, arg := range fn.Args {
					if hasTrim(arg) {
						return true
					}
				}
				return false
			}
			for _, arg := range cond.GetF().Args {
				typ := makeTypeByPlan2Expr(arg).DeclaredType()
				require.Equal(t, tc.wantOid, typ.Oid)
				require.Equal(t, tc.wantWidth, typ.Width)
				require.Equal(t, tc.wantTrim, hasTrim(arg))
			}
		})
	}
}
