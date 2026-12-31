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
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOriginalAlterSourceColumnUsesCurrentLineage(t *testing.T) {
	original := generatedDependencyTestTable()
	copyTable := &planpb.TableDef{Cols: make([]*planpb.ColDef, len(original.Cols))}
	for i, col := range original.Cols {
		colCopy := *col
		copyTable.Cols[i] = &colCopy
	}
	alterCtx := initAlterTableContext(original, copyTable, "test")

	copyTable.Cols[0].Name = "renamed_source"
	alterCtx.renameColumnSource("source", "renamed_source")
	source, ok, err := originalAlterSourceColumn(
		context.Background(), original, copyTable, alterCtx, "renamed_source",
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "source", source,
		"a renamed target must retain its original copy-source lineage")

	copyTable.Cols = append(copyTable.Cols, &planpb.ColDef{Name: "added"})
	alterCtx.alterColMap["added"] = selectExpr{sexprType: exprConstValue, sexprStr: "0"}
	source, ok, err = originalAlterSourceColumn(
		context.Background(), original, copyTable, alterCtx, "added",
	)
	require.NoError(t, err)
	require.False(t, ok, "constant-populated columns must not seed original dependencies")
	require.Empty(t, source)

	delete(alterCtx.alterColMap, "added")
	_, ok, err = originalAlterSourceColumn(
		context.Background(), original, copyTable, alterCtx, "added",
	)
	require.NoError(t, err)
	require.False(t, ok, "an absent mapping must not be inferred from a matching name")

	alterCtx.alterColMap["renamed_source"] = selectExpr{
		sexprType: exprColumnName,
		sexprStr:  "missing_original",
	}
	_, _, err = originalAlterSourceColumn(
		context.Background(), original, copyTable, alterCtx, "renamed_source",
	)
	require.ErrorContains(t, err, "cannot resolve original source column")
}

func TestAppendAlterGeneratedDependentsRebuildsChainedIndexes(t *testing.T) {
	tableDef := generatedDependencyTestTable()
	tableDef.Indexes = []*planpb.IndexDef{
		{
			IndexName: "idx_middle",
			IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(),
			Parts:     []string{catalog.CreateAlias("middle")},
		},
		{
			IndexName: "idx_tail",
			IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(),
			Parts:     []string{catalog.CreateAlias("tail")},
		},
		{
			IndexName: "idx_other",
			IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(),
			Parts:     []string{catalog.CreateAlias("other")},
		},
	}

	affectedCols, primaryKeyAffected, err := appendAlterGeneratedDependents(
		context.Background(), tableDef, []string{"source"}, map[string]struct{}{"source": {}},
	)
	require.NoError(t, err)
	require.False(t, primaryKeyAffected)
	require.Equal(t, []string{"source", "middle", "tail"}, affectedCols)

	affectedIndexes, err := collectAffectedIndexNamesForAlter(tableDef.Indexes, affectedCols)
	require.NoError(t, err)
	require.Equal(t, []string{"idx_middle", "idx_tail"}, affectedIndexes)
	require.NotContains(t, affectedIndexes, "idx_other",
		"unrelated indexes must remain eligible for COPY cloning")
}

func TestAppendAlterGeneratedDependentsSkipsTablesWithoutGeneratedColumns(t *testing.T) {
	tableDef := &planpb.TableDef{
		// Legacy table metadata can omit Name2ColIndex. With no generated
		// expressions there is no dependency graph to resolve.
		Cols: []*planpb.ColDef{{Name: "b"}},
	}
	affectedCols, primaryKeyAffected, err := appendAlterGeneratedDependents(
		context.Background(), tableDef, []string{"b"}, map[string]struct{}{"b": {}},
	)
	require.NoError(t, err)
	require.False(t, primaryKeyAffected)
	require.Equal(t, []string{"b"}, affectedCols)
}

func TestAlterCopyAffectedForeignKeyColumnsUsesFinalSourceTypes(t *testing.T) {
	original := generatedDependencyTestTable()
	for i, col := range original.Cols {
		col.ColId = uint64(i + 1)
		if col.GeneratedCol != nil {
			col.GeneratedCol.IsStored = true
			col.GeneratedCol.OriginString = "unchanged " + col.Name
		}
	}

	virtual := &planpb.ColDef{
		ColId: 7,
		Name:  "virtual",
		Typ:   planpb.Type{Id: int32(types.T_int64)},
		GeneratedCol: &planpb.GeneratedCol{
			Expr: generatedColumnRefExpr(planpb.Type{Id: int32(types.T_int64)}, 0, "source"),
		},
	}
	original.Cols = append(original.Cols, virtual)
	original.Name2ColIndex[virtual.Name] = int32(len(original.Cols) - 1)

	copyTable := &planpb.TableDef{
		Cols:          make([]*planpb.ColDef, len(original.Cols)),
		Name2ColIndex: original.Name2ColIndex,
	}
	changeColDefMap := make(map[uint64]*planpb.ColDef, len(original.Cols))
	for i, col := range original.Cols {
		copyCol := *col
		copyTable.Cols[i] = &copyCol
		changeColDefMap[col.ColId] = &planpb.ColDef{Name: col.Name}
	}
	copyTable.Cols[0].Typ = planpb.Type{Id: int32(types.T_int32)}

	affected, err := AlterCopyAffectedForeignKeyColumns(
		context.Background(), original, copyTable, changeColDefMap,
	)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{
		original.Cols[0].ColId: "source",
		original.Cols[1].ColId: "middle",
		original.Cols[2].ColId: "tail",
	}, affected,
		"a converted source must include the direct endpoint candidate and full transitive stored-generated closure, but exclude unrelated and virtual generated columns")
}

func TestAlterCopyPreservesLegacyTemporalGeneratedAssignment(t *testing.T) {
	for _, tc := range []struct {
		name, clause, column, operand string
		origin, baseName, expression  string
		scale                         int32
		rounds, affected, rebind      bool
	}{
		{name: "comment", clause: "modify g bigint as (x) stored comment 'doc'", column: "g", operand: "x", scale: 3},
		{name: "quoted origin", origin: "`x`", clause: "modify g bigint as (x) stored comment 'doc'", column: "g", operand: "x", scale: 3, affected: true},
		{name: "parenthesized unicode", baseName: "列", origin: "(列)", clause: "modify g bigint as ((列)) stored comment 'doc'", column: "g", operand: "列", scale: 3, affected: true},
		{name: "mixed ASCII", expression: "coalesce(x, y)", clause: "modify x datetime(4)", column: "g", operand: "x", scale: 4, affected: true, rebind: true},
		{name: "mixed Unicode", baseName: "列", expression: "coalesce(`列`, y)", origin: "coalesce(列, y)", clause: "modify 列 datetime(4)", column: "g", operand: "列", scale: 4, affected: true, rebind: true},
		{name: "compound ASCII type change", expression: "coalesce(x, x)", clause: "modify x time(4)", column: "g", operand: "x", scale: 4, affected: true, rebind: true},
		{name: "compound type change", baseName: "列", expression: "coalesce(`列`, `列`)", origin: "coalesce(列, 列)", clause: "modify 列 time(4)", column: "g", operand: "列", scale: 4, affected: true, rebind: true},
		{name: "compound unicode", baseName: "列", expression: "coalesce(`列`, y)", origin: "coalesce(列, y)", clause: "modify g bigint as (coalesce(列, y)) stored comment 'doc'", column: "g", operand: "列", scale: 3, affected: true},
		{name: "swapped operands", baseName: "列", expression: "coalesce(`列`, y)", origin: "coalesce(列, y)", clause: "modify g bigint as (coalesce(y, 列)) stored", column: "g", operand: "y", scale: 3, affected: true, rounds: true, rebind: true},
		{name: "unicode origin", baseName: "列", origin: "列", clause: "modify g bigint as (列) stored comment 'doc'", column: "g", operand: "列", scale: 3, affected: true},
		{name: "value keyword", baseName: "value", origin: "value", clause: "modify g bigint as (`value`) stored comment 'doc'", column: "g", operand: "value", scale: 3},
		{name: "graph keyword", baseName: "graph", origin: "graph", clause: "modify g bigint as (`graph`) stored comment 'doc'", column: "g", operand: "graph", scale: 3},
		{name: "rename and reorder", clause: "change g renamed bigint as (x) stored after id", column: "renamed", operand: "x", scale: 3},
		{name: "unicode precision change", baseName: "列", origin: "列", clause: "modify 列 datetime(4)", column: "g", operand: "列", scale: 4, affected: true, rebind: true},
		{name: "ASCII to time", clause: "modify x time(4)", column: "g", operand: "x", scale: 4, affected: true, rebind: true},
		{name: "Unicode to time", baseName: "列", origin: "列", clause: "modify 列 time(4)", column: "g", operand: "列", scale: 4, affected: true, rebind: true},
		{name: "operand type change", clause: "modify x datetime(4)", column: "g", operand: "x", scale: 4, affected: true, rebind: true},
		{name: "new expression", clause: "modify g bigint as (y) stored", column: "g", operand: "y", scale: 3, rounds: true, affected: true, rebind: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := "x"
			if tc.baseName != "" {
				base = "`" + tc.baseName + "`"
			}
			ddl := fmt.Sprintf("create table check_t(id int primary key, %[1]s datetime(3), y datetime(3), g bigint as (%[1]s) stored, unique key (g))", base)
			if tc.expression != "" {
				ddl = strings.Replace(ddl, "as ("+base+")", "as ("+tc.expression+")", 1)
			}
			mock := newCheckAlterOptimizer(t, ddl)
			source := mock.ctxt.tables["check_t"]
			source.Name2ColIndex = make(map[string]int32, len(source.Cols))
			for i, col := range source.Cols {
				col.ColId = uint64(i + 1)
				source.Name2ColIndex[col.Name] = int32(i)
			}
			old := FindColumn(source.Cols, "g")
			strict := old.GeneratedCol.Expr
			legacy, err := makePlan2CastExpr(t.Context(), strict.GetF().Args[0], strict.Typ)
			require.NoError(t, err)
			old.GeneratedCol.Expr = legacy
			if tc.origin != "" {
				old.GeneratedCol.OriginString = tc.origin
			}

			p := mustPlan(t, mock, "alter table check_t algorithm=copy, "+tc.clause)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, planpb.AlterTable_COPY, alter.AlgorithmType)
			target := alter.CopyTableDef
			affected, err := AlterCopyAffectedForeignKeyColumns(t.Context(), alter.TableDef, target, alter.ChangeTblColIdMap)
			require.NoError(t, err)
			_, keyAffected := affected[old.ColId]
			require.Equal(t, tc.affected, keyAffected)
			if !tc.rebind {
				require.True(t, isCastOverload(FindColumn(target.Cols, tc.column).GeneratedCol.Expr, 0))
			}

			parent, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, target)
			require.NoError(t, err)
			if tc.rebind {
				entry := ddlReplayForTable(parent, target.Name).columns[tc.column]
				require.Nil(t, entry.generated, "this case must exercise the internal CREATE's fallback binder")
			}
			mock.ctxt.SetContext(parent)
			rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql)
			cols := rebuilt.GetDdl().GetCreateTable().TableDef.Cols
			expr := FindColumn(cols, tc.column).GeneratedCol.Expr
			if tc.rounds {
				require.True(t, isTemporalBigIntAssignmentWrapper(expr))
			} else {
				require.True(t, isCastOverload(expr, 0))
			}
			input := expr.GetF().Args[0]
			if strings.HasSuffix(tc.clause, " time(4)") {
				require.Equal(t, int32(types.T_time), input.Typ.Id)
			}
			require.Equal(t, tc.scale, input.Typ.Scale)
			if tc.expression != "" {
				require.Equal(t, "coalesce", input.GetF().Func.ObjName)
				if input.Typ.Id == int32(types.T_time) {
					original := strict.GetF().Args[0]
					require.Equal(t, int32(types.T_datetime), original.Typ.Id)
					require.NotEqual(t, original.GetF().Func.Obj, input.GetF().Func.Obj)
				}
				if strings.HasPrefix(tc.name, "mixed ") {
					aligned := input.GetF().Args[1]
					require.Equal(t, int32(4), aligned.Typ.Scale)
					require.Equal(t, "y", cols[aligned.GetF().Args[0].GetCol().ColPos].Name)
				}
				input = input.GetF().Args[0]
			}
			require.Equal(t, tc.operand, cols[input.GetCol().ColPos].Name)
			require.Same(t, legacy, old.GeneratedCol.Expr)

			// Even identical SQL cannot establish value preservation when the
			// catalog and planned definitions differ in their cast boundary.
			newBinding := *old.GeneratedCol
			newBinding.Expr = strict
			require.True(t, alterCopyGeneratedDefinitionMayChangeValues(old.GeneratedCol, &newBinding))
		})
	}
}

func TestAlterCopyAffectedForeignKeyColumnsIncludesChangedExpressions(t *testing.T) {
	original := generatedDependencyTestTable()
	changeColDefMap := make(map[uint64]*planpb.ColDef, len(original.Cols))
	copyTable := &planpb.TableDef{
		Cols:          make([]*planpb.ColDef, len(original.Cols)),
		Name2ColIndex: original.Name2ColIndex,
	}
	for i, col := range original.Cols {
		col.ColId = uint64(i + 1)
		if col.GeneratedCol != nil {
			col.GeneratedCol.IsStored = true
			col.GeneratedCol.OriginString = "unchanged " + col.Name
		}
		copyCol := *col
		copyTable.Cols[i] = &copyCol
		changeColDefMap[col.ColId] = &planpb.ColDef{Name: col.Name}
	}

	// MODIFY keeps middle's type but changes its expression. Its own value and
	// tail's transitive value are recomputed, while the unrelated generated key
	// remains unchanged.
	copyTable.Cols[1].GeneratedCol = &planpb.GeneratedCol{
		Expr:         copyTable.Cols[1].GeneratedCol.Expr,
		OriginString: "source + 1",
		IsStored:     true,
	}

	affected, err := AlterCopyAffectedForeignKeyColumns(
		context.Background(), original, copyTable, changeColDefMap,
	)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{
		original.Cols[1].ColId: "middle",
		original.Cols[2].ColId: "tail",
	}, affected)
}

func TestAlterCopyAffectedForeignKeyColumnsIncludesNewStoredColumns(t *testing.T) {
	original := &planpb.TableDef{
		Cols: []*planpb.ColDef{
			{ColId: 1, Name: "source", Typ: planpb.Type{Id: int32(types.T_int32)}},
			{ColId: 2, Name: "other", Typ: planpb.Type{Id: int32(types.T_int32)}},
		},
		Name2ColIndex: map[string]int32{"source": 0, "other": 1},
	}
	copyTable := &planpb.TableDef{
		Cols: []*planpb.ColDef{
			{
				ColId: 1, Name: "source", Typ: planpb.Type{Id: int32(types.T_int32)},
				GeneratedCol: &planpb.GeneratedCol{
					Expr:         generatedColumnRefExpr(planpb.Type{Id: int32(types.T_int32)}, 1, "other"),
					OriginString: "other + 1", IsStored: true,
				},
			},
			{ColId: 2, Name: "other", Typ: planpb.Type{Id: int32(types.T_int32)}},
		},
		Name2ColIndex: map[string]int32{"source": 0, "other": 1},
	}
	changeColDefMap := map[uint64]*planpb.ColDef{
		1: {Name: "source"},
		2: {Name: "other"},
	}

	affected, err := AlterCopyAffectedForeignKeyColumns(
		context.Background(), original, copyTable, changeColDefMap,
	)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: "source"}, affected,
		"a column converted to a stored generated value may become a new FK endpoint")
}

func TestAlterCopyAffectedForeignKeyColumnsIncludesDirectValueChanges(t *testing.T) {
	tests := []struct {
		name       string
		sourceType planpb.Type
		targetType planpb.Type
		affected   bool
	}{
		{
			name:       "decimal scale change",
			sourceType: planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 1},
			targetType: planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 0},
			affected:   true,
		},
		{
			name:       "varchar capacity widening",
			sourceType: planpb.Type{Id: int32(types.T_varchar), Width: 10, Charset: uint32(types.CharsetUTF8)},
			targetType: planpb.Type{Id: int32(types.T_varchar), Width: 20, Charset: uint32(types.CharsetUTF8)},
		},
		{
			name:       "varbinary capacity widening",
			sourceType: planpb.Type{Id: int32(types.T_varbinary), Width: 10, Charset: uint32(types.CharsetBinary)},
			targetType: planpb.Type{Id: int32(types.T_varbinary), Width: 20, Charset: uint32(types.CharsetBinary)},
		},
		{
			name:       "decimal gaining unsigned despite precision widening",
			sourceType: planpb.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 2},
			targetType: planpb.Type{Id: int32(types.T_decimal128), Width: 24, Scale: 2, NumericAttributes: types.NumericAttributeZerofillMask},
			affected:   true,
		},
		{
			name:       "decimal removing unsigned",
			sourceType: planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2, NumericAttributes: types.NumericAttributeUnsigned},
			targetType: planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2},
			affected:   true,
		},
		{
			name:       "unsigned decimal changing only zerofill",
			sourceType: planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2, NumericAttributes: types.NumericAttributeUnsigned},
			targetType: planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2, NumericAttributes: types.NumericAttributeZerofillMask},
		},
		{
			name:       "decimal precision widening",
			sourceType: planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 1},
			targetType: planpb.Type{Id: int32(types.T_decimal64), Width: 12, Scale: 1},
		},
		{
			name:       "charset change",
			sourceType: planpb.Type{Id: int32(types.T_varchar), Width: 10, Charset: uint32(types.CharsetUTF8)},
			targetType: planpb.Type{Id: int32(types.T_varchar), Width: 10, Charset: uint32(types.CharsetUTF8MB4Bin)},
			affected:   true,
		},
		{
			name:       "fixed width padding change",
			sourceType: planpb.Type{Id: int32(types.T_binary), Width: 10, Charset: uint32(types.CharsetBinary)},
			targetType: planpb.Type{Id: int32(types.T_binary), Width: 20, Charset: uint32(types.CharsetBinary)},
			affected:   true,
		},
		{
			name:       "char capacity widening",
			sourceType: planpb.Type{Id: int32(types.T_char), Width: 10, Charset: uint32(types.CharsetUTF8)},
			targetType: planpb.Type{Id: int32(types.T_char), Width: 20, Charset: uint32(types.CharsetUTF8)},
		},
		{
			name:       "bit width change",
			sourceType: planpb.Type{Id: int32(types.T_bit), Width: 1},
			targetType: planpb.Type{Id: int32(types.T_bit), Width: 8},
			affected:   true,
		},
		{
			name:       "legacy unknown width widening",
			sourceType: planpb.Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetUTF8)},
			targetType: planpb.Type{Id: int32(types.T_varchar), Width: 20, Charset: uint32(types.CharsetUTF8)},
			affected:   true,
		},
		{
			name:       "table provenance metadata only",
			sourceType: planpb.Type{Id: int32(types.T_int32), Width: 32, Table: "source_table"},
			targetType: planpb.Type{Id: int32(types.T_int32), Width: 32},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			original := &planpb.TableDef{
				Cols: []*planpb.ColDef{{ColId: 1, Name: "source", Typ: tc.sourceType}},
			}
			copyTable := &planpb.TableDef{
				Cols: []*planpb.ColDef{{ColId: 1, Name: "source", Typ: tc.targetType}},
			}
			affected, err := AlterCopyAffectedForeignKeyColumns(
				context.Background(), original, copyTable,
				map[uint64]*planpb.ColDef{1: {Name: "source"}},
			)
			require.NoError(t, err)
			if tc.affected {
				require.Equal(t, map[uint64]string{1: "source"}, affected)
			} else {
				require.Empty(t, affected)
			}
		})
	}
}

func TestAlterCopyAffectedForeignKeyColumnsDoesNotSkipDirectOnlyTables(t *testing.T) {
	original := &planpb.TableDef{
		Cols: []*planpb.ColDef{{ColId: 1, Name: "source", Typ: planpb.Type{
			Id: int32(types.T_decimal64), Width: 10, Scale: 1,
		}}},
	}
	copyTable := &planpb.TableDef{
		Cols: []*planpb.ColDef{{ColId: 1, Name: "source", Typ: planpb.Type{
			Id: int32(types.T_decimal64), Width: 10, Scale: 0,
		}}},
	}
	affected, err := AlterCopyAffectedForeignKeyColumns(
		context.Background(), original, copyTable,
		map[uint64]*planpb.ColDef{1: {Name: "source"}},
	)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: "source"}, affected)
}

func TestAlterCopyAffectedForeignKeyColumnsSkipsVirtualOnlyDependencyMetadata(t *testing.T) {
	original := &planpb.TableDef{
		// A legacy table may retain a virtual generated definition without the
		// Name2ColIndex map required by the dependency walker. Direct FK checks
		// still need to run, but a virtual-only column is not materialized by
		// COPY and must not force a dependency-metadata lookup.
		Cols: []*planpb.ColDef{
			{ColId: 1, Name: "source", Typ: planpb.Type{
				Id: int32(types.T_decimal64), Width: 10, Scale: 1,
			}},
			{ColId: 2, Name: "virtual_key", Typ: planpb.Type{Id: int32(types.T_int32)},
				GeneratedCol: &planpb.GeneratedCol{Expr: generatedColumnRefExpr(
					planpb.Type{Id: int32(types.T_int32)}, 0, "source",
				)}},
		},
	}
	copyTable := &planpb.TableDef{
		Cols: []*planpb.ColDef{
			{ColId: 1, Name: "source", Typ: planpb.Type{
				Id: int32(types.T_decimal64), Width: 10, Scale: 0,
			}},
			original.Cols[1],
		},
	}
	affected, err := AlterCopyAffectedForeignKeyColumns(
		context.Background(), original, copyTable,
		map[uint64]*planpb.ColDef{1: {Name: "source"}, 2: {Name: "virtual_key"}},
	)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: "source"}, affected)
}

func TestAlterCopyAffectedForeignKeyColumnsSkipsMetadataForNewStoredColumn(t *testing.T) {
	original := &planpb.TableDef{
		// Adding a stored generated definition to an ordinary legacy table can
		// make the source an FK endpoint, but there are no original dependency
		// edges to walk. The source itself is already in affected.
		Cols: []*planpb.ColDef{{ColId: 1, Name: "source", Typ: planpb.Type{
			Id: int32(types.T_int32), Width: 32,
		}}},
	}
	copyTable := &planpb.TableDef{
		Cols: []*planpb.ColDef{{ColId: 1, Name: "source", Typ: planpb.Type{
			Id: int32(types.T_int32), Width: 32,
		}, GeneratedCol: &planpb.GeneratedCol{IsStored: true, OriginString: "1"}}},
	}
	affected, err := AlterCopyAffectedForeignKeyColumns(
		context.Background(), original, copyTable,
		map[uint64]*planpb.ColDef{1: {Name: "source"}},
	)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: "source"}, affected)
}

func TestAlterForeignKeyValidationResolvesSelfReferencesLocally(t *testing.T) {
	for _, selfMarker := range []uint64{0, 100} {
		t.Run(fmt.Sprintf("self marker %d", selfMarker), func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			int32Type := planpb.Type{Id: int32(types.T_int32)}
			int64Type := planpb.Type{Id: int32(types.T_int64)}
			selfTable := func() *planpb.TableDef {
				return &planpb.TableDef{
					TblId: 100, DbName: "db", Name: "self_ref",
					Cols: []*planpb.ColDef{
						{ColId: 1, Name: "id", Typ: int32Type},
						{ColId: 2, Name: "generated_key", Typ: int32Type},
						{ColId: 3, Name: "child_key_a", Typ: int32Type},
						{ColId: 4, Name: "child_key_b", Typ: int32Type},
					},
					Fkeys: []*planpb.ForeignKeyDef{
						{Name: "fk_unrelated", Cols: []uint64{3}, ForeignTbl: selfMarker, ForeignCols: []uint64{1}},
						{Name: "fk_second_self_reference", Cols: []uint64{4}, ForeignTbl: selfMarker, ForeignCols: []uint64{2}},
					},
					RefChildTbls: []uint64{selfMarker},
				}
			}

			t.Run("modify scans every incoming self FK", func(t *testing.T) {
				table := selfTable()
				err := checkColumnForeignkeyConstraint(
					ctx, table, table.Cols[1], &planpb.ColDef{
						ColId: table.Cols[1].ColId, Name: table.Cols[1].Name, Typ: int64Type,
					},
				)
				require.ErrorContains(t, err, "fk_second_self_reference")
				require.ErrorContains(t, err, "db.self_ref")
			})

			t.Run("modify resolves outgoing self FK", func(t *testing.T) {
				table := selfTable()
				table.Fkeys = []*planpb.ForeignKeyDef{{
					Name: "fk_outgoing_self", Cols: []uint64{3}, ForeignTbl: selfMarker, ForeignCols: []uint64{1},
				}}
				err := checkColumnForeignkeyConstraint(
					ctx, table, table.Cols[2], &planpb.ColDef{
						ColId: table.Cols[2].ColId, Name: table.Cols[2].Name, Typ: int64Type,
					},
				)
				require.ErrorContains(t, err, "fk_outgoing_self")
			})

			t.Run("drop scans every incoming self FK", func(t *testing.T) {
				table := selfTable()
				err := checkDropColumnWithForeignKey(ctx, table, table.Cols[1])
				require.ErrorContains(t, err, "fk_second_self_reference")
			})
		})
	}
}

type alterForeignKeyResolveTestContext struct {
	CompilerContext
	tables map[uint64]*TableDef
}

func (ctx *alterForeignKeyResolveTestContext) ResolveById(tableID uint64, _ *Snapshot) (*ObjectRef, *TableDef, error) {
	return nil, ctx.tables[tableID], nil
}

func TestAlterForeignKeyValidationResolvesExternalReferences(t *testing.T) {
	parent := &planpb.TableDef{
		TblId: 100, DbName: "db", Name: "parent",
		Cols: []*planpb.ColDef{
			{ColId: 1, Name: "unrelated", Typ: planpb.Type{Id: int32(types.T_int32)}},
			{ColId: 2, Name: "target", Typ: planpb.Type{Id: int32(types.T_int32)}},
		},
		RefChildTbls: []uint64{200},
	}
	child := func(includeTargetReference bool) *planpb.TableDef {
		child := &planpb.TableDef{
			TblId: 200, DbName: "child_db", Name: "child",
			Fkeys: []*planpb.ForeignKeyDef{
				{Name: "fk_other_parent", Cols: []uint64{10}, ForeignTbl: 300, ForeignCols: []uint64{2}},
				{Name: "fk_parent_id", Cols: []uint64{11}, ForeignTbl: 100, ForeignCols: []uint64{1}},
			},
		}
		if includeTargetReference {
			child.Fkeys = append(child.Fkeys, &planpb.ForeignKeyDef{
				Name: "fk_child_parent", Cols: []uint64{12}, ForeignTbl: 100, ForeignCols: []uint64{2},
			})
		}
		return child
	}

	for _, operation := range []string{"modify", "drop"} {
		for _, tc := range []struct {
			name      string
			wantError bool
		}{
			{name: "external FK uses target column", wantError: true},
			{name: "external FKs use only unrelated parent or column"},
		} {
			t.Run(operation+"/"+tc.name, func(t *testing.T) {
				ctx := &alterForeignKeyResolveTestContext{
					CompilerContext: newTestCompiler(t, false),
					tables:          map[uint64]*TableDef{200: child(tc.wantError)},
				}
				var err error
				if operation == "modify" {
					err = checkColumnForeignkeyConstraint(ctx, parent, parent.Cols[1], &planpb.ColDef{
						ColId: 2, Name: "target", Typ: planpb.Type{Id: int32(types.T_int64)},
					})
				} else {
					err = checkDropColumnWithForeignKey(ctx, parent, parent.Cols[1])
				}
				if tc.wantError {
					require.ErrorContains(t, err, "fk_child_parent")
					if operation == "modify" {
						require.ErrorContains(t, err, "child_db.child")
					} else {
						require.ErrorContains(t, err, "of table 'child'")
					}
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

func TestAlterForeignKeyValidationRejectsScaleChangesOnEveryEndpoint(t *testing.T) {
	decimal := func(scale int32) planpb.Type {
		return planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: scale}
	}

	t.Run("outgoing composite child endpoint", func(t *testing.T) {
		ctx := &alterForeignKeyResolveTestContext{
			CompilerContext: newTestCompiler(t, false),
			tables: map[uint64]*TableDef{
				200: {Cols: []*planpb.ColDef{
					{ColId: 10, Name: "parent_a", Typ: decimal(1)},
					{ColId: 11, Name: "parent_b", Typ: decimal(1)},
				}},
			},
		}
		child := &planpb.TableDef{
			TblId: 100,
			Cols: []*planpb.ColDef{
				{ColId: 1, Name: "child_a", Typ: decimal(1)},
				{ColId: 2, Name: "child_b", Typ: decimal(1)},
			},
			Fkeys: []*planpb.ForeignKeyDef{{
				Name: "fk_composite_scale", Cols: []uint64{1, 2}, ForeignTbl: 200,
				ForeignCols: []uint64{10, 11},
			}},
		}
		err := checkColumnForeignkeyConstraint(ctx, child, child.Cols[1], &planpb.ColDef{
			ColId: 2, Name: "child_b", Typ: decimal(0),
		})
		require.ErrorContains(t, err, "fk_composite_scale")
		require.ErrorContains(t, err, "child_b")
	})

	t.Run("outgoing varchar capacity widening remains legal", func(t *testing.T) {
		ctx := &alterForeignKeyResolveTestContext{
			CompilerContext: newTestCompiler(t, false),
			tables: map[uint64]*TableDef{
				200: {Cols: []*planpb.ColDef{{
					ColId: 10, Name: "parent_key", Typ: planpb.Type{
						Id: int32(types.T_varchar), Width: 10, Charset: uint32(types.CharsetUTF8),
					},
				}}},
			},
		}
		child := &planpb.TableDef{
			TblId: 100,
			Cols: []*planpb.ColDef{{
				ColId: 1, Name: "child_key", Typ: planpb.Type{
					Id: int32(types.T_varchar), Width: 10, Charset: uint32(types.CharsetUTF8),
				},
			}},
			Fkeys: []*planpb.ForeignKeyDef{{
				Name: "fk_varchar_widen", Cols: []uint64{1}, ForeignTbl: 200,
				ForeignCols: []uint64{10},
			}},
		}
		err := checkColumnForeignkeyConstraint(ctx, child, child.Cols[0], &planpb.ColDef{
			ColId: 1, Name: "child_key", Typ: planpb.Type{
				Id: int32(types.T_varchar), Width: 20, Charset: uint32(types.CharsetUTF8),
			},
		})
		require.NoError(t, err)
	})

	t.Run("incoming parent endpoint", func(t *testing.T) {
		ctx := &alterForeignKeyResolveTestContext{
			CompilerContext: newTestCompiler(t, false),
			tables: map[uint64]*TableDef{
				200: {
					Fkeys: []*planpb.ForeignKeyDef{{
						Name: "fk_incoming_scale", Cols: []uint64{20, 21}, ForeignTbl: 100,
						ForeignCols: []uint64{1, 2},
					}},
				},
			},
		}
		parent := &planpb.TableDef{
			TblId: 100, DbName: "db", Name: "scale_parent",
			Cols: []*planpb.ColDef{
				{ColId: 1, Name: "parent_a", Typ: decimal(1)},
				{ColId: 2, Name: "parent_b", Typ: decimal(1)},
			},
			RefChildTbls: []uint64{200},
		}
		err := checkColumnForeignkeyConstraint(ctx, parent, parent.Cols[0], &planpb.ColDef{
			ColId: 1, Name: "parent_a", Typ: decimal(0),
		})
		require.ErrorContains(t, err, "fk_incoming_scale")
	})

	for _, selfMarker := range []uint64{0, 100} {
		t.Run(fmt.Sprintf("self endpoint marker %d", selfMarker), func(t *testing.T) {
			table := &planpb.TableDef{
				TblId: 100, DbName: "db", Name: "scale_self",
				Cols: []*planpb.ColDef{
					{ColId: 1, Name: "parent_a", Typ: decimal(1)},
					{ColId: 2, Name: "child_a", Typ: decimal(1)},
				},
				Fkeys: []*planpb.ForeignKeyDef{{
					Name: "fk_self_scale", Cols: []uint64{2}, ForeignTbl: selfMarker,
					ForeignCols: []uint64{1},
				}},
				RefChildTbls: []uint64{selfMarker},
			}
			ctx := newTestCompiler(t, false)
			err := checkColumnForeignkeyConstraint(ctx, table, table.Cols[0], &planpb.ColDef{
				ColId: 1, Name: "parent_a", Typ: decimal(0),
			})
			require.ErrorContains(t, err, "fk_self_scale")
		})
	}
}

func addAlterTestIndex(t *testing.T, mock *MockOptimizer, base *planpb.TableDef, indexName, columnName string, unique bool) {
	t.Helper()
	if base.Name2ColIndex == nil {
		base.Name2ColIndex = make(map[string]int32, len(base.Cols))
	}
	for i, col := range base.Cols {
		base.Name2ColIndex[col.Name] = int32(i)
	}
	indexTableName := catalog.SecondaryIndexTableNamePrefix + "alter-generated-" + indexName
	base.Indexes = append(base.Indexes, &planpb.IndexDef{
		IndexName:      indexName,
		IndexAlgo:      catalog.MoIndexDefaultAlgo.ToString(),
		Parts:          []string{columnName},
		Unique:         unique,
		IndexTableName: indexTableName,
		TableExist:     true,
	})
	registerMockGeneratedIndexTable(t, mock, base, indexTableName, base.Cols[mockTableColPos(t, base, columnName)])
	registerAlterIndexVisibilityRows(t, mock, base)
}

func registerAlterIndexVisibilityRows(t *testing.T, mock *MockOptimizer, base *planpb.TableDef) {
	t.Helper()
	proc := mock.ctxt.GetProcess()
	require.NotNil(t, mock.ctxt.GetProcess())
	mock.ctxt.internalSQLExecutor = executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		require.Equal(t, fmt.Sprintf(
			"SELECT name, is_visible FROM mo_catalog.mo_indexes WHERE table_id = %d",
			base.TblId,
		), sql)
		result := executor.NewMemResult(
			[]types.Type{types.T_varchar.ToType(), types.T_int8.ToType()}, proc.Mp(),
		)
		result.NewBatchWithRowCount(len(base.Indexes))
		names := make([]string, len(base.Indexes))
		visible := make([]int8, len(base.Indexes))
		for i, index := range base.Indexes {
			names[i] = index.IndexName
			visible[i] = 1
		}
		require.NoError(t, executor.AppendStringRows(result, 0, names))
		require.NoError(t, executor.AppendFixedRows(result, 1, visible))
		return result.GetResult(), nil
	})
}

func newGeneratedIndexAlterMock(t *testing.T) *MockOptimizer {
	t.Helper()
	mock := newTestOptimizer(t)
	configureMockGeneratedIndex(t, mock, true)
	base := mock.ctxt.tables["t_on_update_gen"]
	addAlterTestIndex(t, mock, base, "idx_val", "val", false)
	addAlterTestIndex(t, mock, base, "idx_unaffected", "id", false)
	return mock
}

func TestAlterModifyRebuildsOnlyDirectAndGeneratedDependentIndexes(t *testing.T) {
	tests := []namedSQL{
		{"modify", "alter table constraint_test.t_on_update_gen modify column val bigint"},
		{"same-name change", "alter table constraint_test.t_on_update_gen change column val val bigint"},
		{"reorder then modify",
			"alter table constraint_test.t_on_update_gen modify column val int after updated_at, modify column val bigint"},
		{"rename unrelated then modify",
			"alter table constraint_test.t_on_update_gen change column updated_at changed_at timestamp, modify column val bigint"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mock := newGeneratedIndexAlterMock(t)
			logicPlan := mustPlan(t, mock, tc.sql)

			alter := logicPlan.GetDdl().GetAlterTable()
			require.NotNil(t, alter)
			require.NotNil(t, alter.Options)
			require.Contains(t, strings.ToLower(alter.CreateTmpTableSql), "generated always as (val) stored",
				"the COPY DDL must serialize and rebind the generated expression")
			require.False(t, alter.Options.SkipIndexesCopy["idx_val"],
				"an index on the directly modified source column must be rebuilt")
			require.False(t, alter.Options.SkipIndexesCopy["idx_generated_g"],
				"an index on a dependent generated column must be rebuilt")
			require.True(t, alter.Options.SkipIndexesCopy["idx_unaffected"],
				"an unrelated index must remain cloneable")
			require.False(t, alter.Options.SkipUniqueIdxDedup["idx_generated_g"],
				"COPY must retain dedup for a generated unique key")

			if tc.name == "reorder then modify" {
				copyTable := alter.GetCopyTableDef()
				valPos := mockTableColPos(t, mock.ctxt.tables["t_on_update_gen"], "val")
				val := FindColumn(copyTable.Cols, "val")
				g := FindColumn(copyTable.Cols, "g")
				require.NotNil(t, val)
				require.NotNil(t, g)
				require.NotEqual(t, valPos, mockTableColPos(t, copyTable, "val"))
				require.Equal(t, int32(mockTableColPos(t, copyTable, "val")), g.GeneratedCol.Expr.GetCol().ColPos,
					"the generated expression must reference the source's final position")
			}
		})
	}
}

func TestAlterAddThenModifyDoesNotSeedOriginalGeneratedDependencies(t *testing.T) {
	mock := newGeneratedIndexAlterMock(t)
	logicPlan := mustPlan(t, mock, "alter table constraint_test.t_on_update_gen add column added int not null default 0, modify column added bigint")

	alter := logicPlan.GetDdl().GetAlterTable()
	require.NotNil(t, alter)
	require.True(t, alter.Options.SkipIndexesCopy["idx_generated_g"],
		"the added column has no source value that could change the original generated key")
}

func TestAlterSourceAffectingGeneratedPrimaryKeyRebuildsAllIndexes(t *testing.T) {
	for _, clause := range []string{"modify column val bigint", "modify column val bigint, add column extra int"} {
		t.Run(clause, func(t *testing.T) {
			mock := newTestOptimizer(t)
			configureMockGeneratedPrimaryKey(t, mock)
			base := mock.ctxt.tables["t_on_update_gen"]
			addAlterTestIndex(t, mock, base, "idx_pk_payload", "updated_at", true)

			logicPlan := mustPlan(t, mock, "alter table constraint_test.t_on_update_gen "+clause)

			alter := logicPlan.GetDdl().GetAlterTable()
			require.NotNil(t, alter)
			require.Contains(t, strings.ToLower(alter.CreateTmpTableSql), "generated always as (val) stored",
				"the generated primary-key expression must survive temporary-table serialization")
			require.False(t, alter.Options.SkipIndexesCopy["idx_pk_payload"],
				"secondary index entries carry the primary key and must be rebuilt when its generated value can change")
		})
	}
}

func TestAlterPrimaryKeyImpactPersistsAcrossClauses(t *testing.T) {
	for _, clause := range []string{
		"modify column id bigint, add column extra int",
		"add column extra int, modify column id bigint",
		"modify column id bigint, modify column updated_at timestamp",
		"modify column id bigint, change column updated_at renamed timestamp",
		"modify column id bigint, alter column updated_at set default null",
	} {
		t.Run(clause, func(t *testing.T) {
			mock := newGeneratedIndexAlterMock(t)
			p := mustPlan(t, mock, "alter table constraint_test.t_on_update_gen "+clause)
			alter := p.GetDdl().GetAlterTable()
			require.NotNil(t, alter)
			require.NotEmpty(t, alter.CopyTableDef.Indexes)
			for _, idx := range alter.CopyTableDef.Indexes {
				require.False(t, alter.Options.SkipIndexesCopy[idx.IndexName], idx.IndexName)
			}
		})
	}
}

func TestAlterCompositePrimaryKeyRebuildsIndexes(t *testing.T) {
	for _, clause := range []string{
		"modify column ps_partkey bigint",
		"modify column ps_suppkey bigint",
		"change column ps_suppkey renamed bigint",
		"modify column ps_partkey bigint, add column extra int",
		"drop column ps_partkey",
		"drop column ps_suppkey",
		"modify column ps_partkey bigint, rename column ps_suppkey to renamed",
	} {
		t.Run(clause, func(t *testing.T) {
			mock := newTestOptimizer(t)
			base := mock.ctxt.tables["partsupp"]
			base.Pkey.PkeyColName = catalog.CPrimaryKeyColName
			base.Pkey.CompPkeyCol = MakeHiddenColDefByName(catalog.CPrimaryKeyColName)
			base.Cols = append(base.Cols, base.Pkey.CompPkeyCol)
			addAlterTestIndex(t, mock, base, "idx_qty", "ps_availqty", false)
			addAlterTestIndex(t, mock, base, "idx_cost", "ps_supplycost", true)
			p := mustPlan(t, mock, "alter table tpch.partsupp "+clause)
			alter := p.GetDdl().GetAlterTable()
			require.NotNil(t, alter)
			require.Len(t, alter.CopyTableDef.Indexes, 2)
			for _, idx := range alter.CopyTableDef.Indexes {
				require.False(t, alter.Options.SkipIndexesCopy[idx.IndexName], idx.IndexName)
			}
		})
	}
}

func TestAlterCopyIndexControls(t *testing.T) {
	for _, table := range []string{"single_idx_t", "fake_pk_t"} {
		t.Run(table, func(t *testing.T) {
			mock := newTestOptimizer(t)
			base := mock.ctxt.tables[table]
			// Add a distinct ordinary/unique index while retaining the fixture's index.
			idx := *mock.ctxt.tables["single_idx_t"].Indexes[0]
			if table == "single_idx_t" {
				idx = *mock.ctxt.tables["fake_pk_t"].Indexes[0]
				idx.Parts = []string{"id"}
			} else {
				idx.Parts = []string{"a"}
			}
			base.Indexes = append(base.Indexes, &idx)
			registerAlterIndexVisibilityRows(t, mock, base)
			base.Cols = append(base.Cols, &ColDef{Name: "payload", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 10}, Default: &planpb.Default{NullAbility: true}})
			p, err := runOneStmt(mock, t, "alter table constraint_test."+table+" modify column payload varchar(20), algorithm=copy")
			if !assert.NoError(t, err) {
				return
			}
			alter := p.GetDdl().GetAlterTable()
			if !assert.NotNil(t, alter) || !assert.Len(t, alter.CopyTableDef.Indexes, 2) {
				return
			}
			for _, index := range alter.CopyTableDef.Indexes {
				assert.True(t, alter.Options.SkipIndexesCopy[index.IndexName], index.IndexName)
			}
			if table == "fake_pk_t" {
				assert.Equal(t, 2, strings.Count(alter.InsertTmpDataSql, "`"+catalog.FakePrimaryKeyColName+"`"))
			}
		})
	}
}

func TestAlterPrimaryKeyDropControls(t *testing.T) {
	for _, triple := range []bool{false, true} {
		t.Run(fmt.Sprintf("triple=%v", triple), func(t *testing.T) {
			mock := newTestOptimizer(t)
			base := mock.ctxt.tables["partsupp"]
			base.Pkey.PkeyColName = catalog.CPrimaryKeyColName
			base.Pkey.CompPkeyCol = MakeHiddenColDefByName(catalog.CPrimaryKeyColName)
			base.Pkey.CompPkeyCol.Primary = true
			base.Cols[0].Primary = false
			base.Cols = append(base.Cols, base.Pkey.CompPkeyCol)
			idx := *mock.ctxt.tables["single_idx_t"].Indexes[0]
			idx.Parts = []string{"ps_availqty"}
			base.Indexes = []*planpb.IndexDef{&idx}
			registerAlterIndexVisibilityRows(t, mock, base)
			clause := "modify column ps_partkey bigint, drop column ps_comment"
			if triple {
				base.Pkey.Names = append(base.Pkey.Names, "ps_supplycost")
				base.Pkey.Cols = append(base.Pkey.Cols, base.Cols[3].ColId)
				assert.False(t, base.Cols[3].Primary)
				assert.Equal(t, []string{"ps_partkey", "ps_suppkey", "ps_supplycost"}, base.Pkey.Names)
				clause = "drop column ps_supplycost"
			}
			p, err := runOneStmt(mock, t, "alter table tpch.partsupp "+clause)
			if !assert.NoError(t, err) {
				return
			}
			alter := p.GetDdl().GetAlterTable()
			if !assert.NotNil(t, alter) || !assert.Len(t, alter.CopyTableDef.Indexes, 1) {
				return
			}
			assert.False(t, alter.Options.SkipIndexesCopy[idx.IndexName])
			if triple {
				assert.Equal(t, []string{"ps_partkey", "ps_suppkey"}, alter.CopyTableDef.Pkey.Names)
				assert.Equal(t, catalog.CPrimaryKeyColName, alter.CopyTableDef.Pkey.PkeyColName)
			}
		})
	}
}
