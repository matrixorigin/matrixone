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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestFormatCatalogNumericExecution(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		`create table t(a bigint unsigned, s varchar(30), m decimal(38,2), f float, d double,
			g varchar(60) generated always as (format(a,0)) stored,
			h varchar(60) generated always as (format(a,2,'de_DE')) stored,
			v varchar(60) generated always as (format(s,0)) virtual,
			m2 varchar(60) generated always as (format(m,2)) stored,
			m3 varchar(60) generated always as (format(m,2,'de_DE')) stored,
			f2 varchar(60) generated always as (format(f,1)) stored,
			f3 varchar(60) generated always as (format(f,1,'de_DE')) stored,
			d2 varchar(60) generated always as (format(d,1)) stored,
			txt varchar(60) generated always as (format(cast(m as char),2)) stored,
			check(format(m,0,'en_US') <> '')
		)`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(NewMockCompilerContext(false), stmt, false)
	require.NoError(t, err)
	data, err := built.Marshal()
	require.NoError(t, err)
	var restored plan.Plan
	require.NoError(t, restored.Unmarshal(data))
	table := restored.GetDdl().GetCreateTable().GetTableDef()
	assertSlot := func(expr *Expr, slot int32) {
		t.Helper()
		got, found := firstFunctionOverload(expr, function.FORMAT)
		require.True(t, found)
		require.Equal(t, function.EncodeOverloadID(function.FORMAT, slot), got)
		require.Nil(t, schemaExprRebindContext(t.Context(), expr).Value(legacyFormatBindingKey{}))
	}
	for name, slot := range map[string]int32{
		"g": 2, "h": 3, "v": 6, "m2": 2, "m3": 3, "f2": 4, "f3": 5, "d2": 6, "txt": 6,
	} {
		assertSlot(FindColumn(table.Cols, name).GeneratedCol.Expr, slot)
	}
	require.Len(t, table.Checks, 1)
	assertSlot(table.Checks[0].Check, 3)
}

// A rebind of an existing definition must preserve both released overloads.
// Changing a source column's width can trigger this path even if the generated
// column and its unique index are left alone.
func TestAlterCopyPreservesLegacyFormat(t *testing.T) {
	makeTable := func(width int32) *TableDef {
		return &TableDef{Name: "t", Cols: []*ColDef{
			{ColId: 1, Name: "d", Typ: plan.Type{Id: int32(types.T_decimal64), Width: width, Scale: 1}},
			{ColId: 2, Name: "g", Typ: plan.Type{Id: int32(types.T_varchar), Width: 30}},
		}}
	}
	for _, legacy := range []bool{true, false} {
		ctx := t.Context()
		base := int32(2)
		if legacy {
			ctx = context.WithValue(ctx, legacyFormatBindingKey{}, true)
			base = 0
		}
		source := makeTable(6)
		const checkSQL = "format(d, 0) <> ''"
		check, err := bindCheckExpr(ctx, source, checkSQL, -1)
		require.NoError(t, err)
		source.Checks = []*plan.CheckDef{{Name: "c", OriginSql: checkSQL, Check: check}}
		gen, err := bindGeneratedColumnOrigin(ctx, "lower(format(d, 0, 'en_US'))", source.Cols[1], source.Cols, true)
		require.NoError(t, err)
		source.Cols[1].GeneratedCol = gen
		target := makeTable(9)
		target.Cols[1].GeneratedCol = &plan.GeneratedCol{OriginString: gen.OriginString, IsStored: true}
		target.Checks = []*plan.CheckDef{{Name: "c", OriginSql: checkSQL, Check: DeepCopyExpr(check)}}
		alter := &AlterTableContext{modifiedGenerated: map[uint64]bool{}}
		require.NoError(t, remapAlterCopySchemaExpressions(NewMockCompilerContext(false), source, target, alter))
		for _, tbl := range []*TableDef{source, target} {
			for slot, expr := range []*Expr{tbl.Checks[0].Check, tbl.Cols[1].GeneratedCol.Expr} {
				id, found := firstFunctionOverload(expr, function.FORMAT)
				require.True(t, found)
				require.Equal(t, function.EncodeOverloadID(function.FORMAT, base+int32(slot)), id)
			}
		}
	}
}
