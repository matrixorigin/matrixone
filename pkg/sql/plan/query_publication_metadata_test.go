// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type queryPublicationMetadataPlanContext struct{ *MockCompilerContext }

func (*queryPublicationMetadataPlanContext) CanReadQueryPublicationMetadata() bool { return true }

type queryPublicationShowColumnNumberContext struct {
	queryPublicationOptimizerContext
	lower int64
}

func (ctx *queryPublicationShowColumnNumberContext) GetLowerCaseTableNames() int64 {
	return ctx.lower
}

func TestShowQueryPublicationColumnNumberMatchesExportNameCase(t *testing.T) {
	ctx := &queryPublicationShowColumnNumberContext{
		queryPublicationOptimizerContext: newQueryPublicationOptimizerContext(t, "select id, amount from terms"),
	}
	// CREATE PUBLICATION normalizes the stored export name in every case mode.
	for _, tc := range []struct {
		name, table string
		lower       int64
		wantError   bool
	}{
		{name: "exact spelling", table: "export"},
		{name: "case-sensitive mismatch", table: "EXPORT", wantError: true},
		{name: "lowercased lookup", table: "EXPORT", lower: 1},
		{name: "unknown export with lowercased lookup", table: "OTHER", lower: 1, wantError: true},
		{name: "case-preserving lookup", table: "EXPORT", lower: 2},
		{name: "unknown export with case-preserving lookup", table: "OTHER", lower: 2, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx.lower = tc.lower
			build := func(sql string) (*Plan, error) {
				t.Helper()
				stmt, err := mysql.ParseOne(t.Context(), sql+"sub."+tc.table, tc.lower)
				require.NoError(t, err)
				defer stmt.Free()
				return BuildPlan(ctx, stmt, false)
			}
			count, countErr := build("show column_number from ")
			_, columnsErr := build("show columns from ")
			_, selectErr := build("select id from ")
			if tc.wantError {
				for _, err := range []error{countErr, columnsErr, selectErr} {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
				}
				return
			}
			require.NoError(t, countErr)
			require.NoError(t, columnsErr)
			require.NoError(t, selectErr)
			columns := GetResultColumnsFromPlan(count)
			require.Len(t, columns, 1)
			require.Equal(t, int32(types.T_int64), columns[0].Typ.Id)
			query := count.GetQuery()
			require.True(t, query.GetHasQueryPublicationMetadata())
			require.Len(t, query.Steps, 1)
			projections := query.Nodes[query.Steps[0]].ProjectList
			require.Len(t, projections, 1)
			proc := ctx.GetProcess()
			executor, err := colexec.NewExpressionExecutor(proc, projections[0])
			require.NoError(t, err)
			defer executor.Free()
			result, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.False(t, result.IsNull(0))
			require.Equal(t, int64(2), vector.GetFixedAtNoTypeCheck[int64](result, 0))
		})
	}
}

func TestQueryPublicationColumnCollationMetadata(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	proc := ctx.GetProcess()
	def := &TableDef{Cols: []*ColDef{{Name: "character_set_name"}, {Name: "collation_name"}}}
	infoProjection, _, _ := strings.Cut(queryPublicationMetadataSQL("columns", def), " from ")
	showProjection := "select " + sysview.ColumnCollationSQL("type_bin", false)
	for _, tc := range []struct {
		name               string
		typ                types.Type
		enumCollation      uint32
		charset, collation string
		showCollation      string
	}{
		{name: "legacy VARCHAR", typ: types.New(types.T_varchar, 10, 0), charset: "utf8", collation: "utf8_bin"},
		{name: "explicit VARCHAR", typ: types.New(types.T_varchar, 10, types.UTF8MB4BinColumnScale), charset: "utf8mb4", collation: "utf8mb4_bin", showCollation: "utf8mb4_bin"},
		{name: "legacy ENUM", typ: types.T_enum.ToType()},
		{name: "binary ENUM", typ: types.T_enum.ToType(), enumCollation: types.EnumCollationUTF8Bin, charset: "utf8mb4", collation: "utf8mb4_bin", showCollation: "utf8mb4_bin"},
		{name: "general-ci ENUM", typ: types.T_enum.ToType(), enumCollation: types.EnumCollationGeneralCI, charset: "utf8mb4", collation: "utf8mb4_general_ci", showCollation: "utf8mb4_general_ci"},
		{name: "integer", typ: types.T_int32.ToType()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.typ.SetEnumCollation(tc.enumCollation)
			encoded, err := types.Encode(&tc.typ)
			require.NoError(t, err)
			typeLiteral := "unhex('" + hex.EncodeToString(encoded) + "')"
			for _, query := range []struct {
				projection string
				want       []string
			}{
				{infoProjection, []string{tc.charset, tc.collation}},
				{showProjection, []string{tc.showCollation}},
			} {
				func() {
					stmt, err := mysql.ParseOne(t.Context(), strings.ReplaceAll(query.projection, "type_bin", typeLiteral), 1)
					require.NoError(t, err)
					defer stmt.Free()
					projections := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs
					require.Len(t, projections, len(query.want))
					binder := NewDefaultBinder(t.Context(), nil, nil, Type{}, nil)
					for i, projection := range projections {
						func() {
							expr, err := binder.BindExpr(projection.Expr, 0, true)
							require.NoError(t, err)
							executor, err := colexec.NewExpressionExecutor(proc, expr)
							require.NoError(t, err)
							defer executor.Free()
							result, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
							require.NoError(t, err)
							require.Equal(t, query.want[i] == "", result.IsNull(0))
							if query.want[i] != "" {
								require.Equal(t, query.want[i], result.GetStringAt(0))
							}
						}()
					}
				}()
			}
		})
	}
}

func TestQueryPublicationColumnTypeMetadata(t *testing.T) {
	proc := NewMockCompilerContext(true).GetProcess()
	def := &TableDef{Cols: []*ColDef{{Name: "data_type"}, {Name: "column_type"}}}
	projection, _, _ := strings.Cut(queryPublicationMetadataSQL("columns", def), " from ")
	_, ordinary, ok := strings.Cut(sysview.InformationSchemaColumnsDataTypeDDL(), " as IS_NULLABLE,")
	require.True(t, ok)
	ordinary, _, ok = strings.Cut(ordinary, " as DATA_TYPE,")
	require.True(t, ok)
	for _, tc := range []struct {
		name, members, dataType, columnType string
		typ                                 types.Type
		collation                           uint32
	}{
		{name: "empty SET member", typ: types.T_uint64.ToType(), collation: types.EnumCollationUTF8Bin,
			dataType: "set", columnType: "SET('')"},
		{name: "SET with empty member", typ: types.T_uint64.ToType(), members: ",a", collation: types.EnumCollationUTF8Bin,
			dataType: "set", columnType: "SET('','a')"},
		{name: "legacy SET", typ: types.T_uint64.ToType(), members: "red,green",
			dataType: "set", columnType: "SET('red','green')"},
		{name: "unsigned integer", typ: types.New(types.T_uint64, 64, 0),
			dataType: "bigint", columnType: "BIGINT UNSIGNED(64)"},
		{name: "boolean", typ: types.T_bool.ToType(), dataType: "tinyint", columnType: "BOOL(0)"},
		{name: "signed integer", typ: types.New(types.T_int64, 64, 0), dataType: "bigint", columnType: "BIGINT(64)"},
		{name: "empty ENUM member", typ: types.T_enum.ToType(),
			dataType: "enum", columnType: "ENUM('')"},
		{name: "geometry", typ: types.T_geometry.ToType(), members: "POINT;SRID=4326",
			dataType: "point", columnType: "POINT SRID 4326"},
		{name: "JSON array", typ: types.T_json.ToType(), members: "array(varchar(20))",
			dataType: "array", columnType: "array(varchar(20))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.typ.SetEnumCollation(tc.collation)
			encoded, err := types.Encode(&tc.typ)
			require.NoError(t, err)
			typeLiteral := "unhex('" + hex.EncodeToString(encoded) + "')"
			sql := strings.NewReplacer("type_bin", typeLiteral, "members", sqlquote.String(tc.members)).Replace(projection)
			sql += ", " + strings.NewReplacer("mc.atttyp", typeLiteral, "mc.attr_enum", sqlquote.String(tc.members)).Replace(ordinary)
			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			exprs := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs
			require.Len(t, exprs, 3)
			binder := NewDefaultBinder(t.Context(), nil, nil, Type{}, nil)
			for i, want := range []string{tc.dataType, tc.columnType, tc.dataType} {
				expr, err := binder.BindExpr(exprs[i].Expr, 0, true)
				require.NoError(t, err)
				executor, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer executor.Free()
				result, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
				require.NoError(t, err)
				require.False(t, result.IsNull(0))
				require.Equal(t, want, result.GetStringAt(0))
			}
		})
	}
}

func TestQueryPublicationMetadataPushesCatalogKeys(t *testing.T) {
	const currentDatabase = "database()"
	isDatabaseCall := func(expr *Expr) bool {
		return expr.GetF().GetFunc().GetObj() == function.EncodeOverloadID(function.DATABASE, 0)
	}
	ctx := &queryPublicationMetadataPlanContext{NewMockCompilerContext(true)}
	catalogDefs := catalog.NewDefines()
	for _, table := range []struct {
		name string
		defs []engine.TableDef
	}{
		{catalog.MO_TABLES, catalogDefs.MoTablesTableDefs},
		{catalog.MO_COLUMNS, catalogDefs.MoColumnsTableDefs},
	} {
		def := &TableDef{Name: table.name}
		for _, entry := range table.defs {
			switch entry := entry.(type) {
			case *engine.AttributeDef:
				attr := entry.Attr
				def.Cols = append(def.Cols, &ColDef{Name: attr.Name, Typ: makePlan2Type(&attr.Type), Hidden: attr.IsHidden})
			case *engine.ConstraintDef:
				for _, c := range entry.Cts {
					if p, ok := c.(*engine.PrimaryKeyDef); ok {
						def.Pkey = p.Pkey
					}
				}
			}
		}
		require.NotNil(t, def.Pkey)
		ctx.tables[table.name] = def
		ctx.objects[table.name] = &ObjectRef{ObjName: table.name, SchemaName: catalog.MO_CATALOG}
	}
	for _, view := range []struct {
		name, ddl, ordinary, databaseKey, tableKey, computed string
	}{
		{"tables", sysview.InformationSchemaTablesDDL, catalog.MO_TABLES, "reldatabase", "relname", "AUTO_INCREMENT"},
		{"columns", sysview.InformationSchemaColumnsDDL, catalog.MO_COLUMNS, "att_database", "att_relname", "COLUMN_TYPE"},
	} {
		persisted, err := json.Marshal(ViewData{Stmt: view.ddl, DefaultDatabase: "information_schema"})
		require.NoError(t, err)
		ddl, err := mysql.ParseOne(t.Context(), view.ddl, 1)
		require.NoError(t, err)
		defer ddl.Free()
		source := ddl.(*tree.CreateView).AsSource.Select.(*tree.SelectClause)
		def := &TableDef{Name: view.name, TableType: catalog.SystemViewRel, ViewSql: &planpb.ViewDef{View: string(persisted)}}
		for _, projection := range source.Exprs {
			require.NotNil(t, projection.As)
			require.False(t, projection.As.Empty())
			def.Cols = append(def.Cols, &ColDef{Name: projection.As.Compare(), OriginName: projection.As.Origin()})
		}
		ctx.tables[view.name] = def
		ctx.objects[view.name] = &ObjectRef{ObjName: view.name, SchemaName: "information_schema"}

		for _, tc := range []struct {
			name, where        string
			schema, table      string
			prepared           bool
			catalogColumnNames []string
		}{
			{"two keys and residual", "where m.table_schema='qp_db' and 'qp_export'=m.table_name and m.table_catalog='def'", "qp_db", "qp_export", false, []string{view.databaseKey, view.tableKey}},
			{"database only", "where m.table_schema='qp_db'", "qp_db", "", false, []string{view.databaseKey}},
			{"current database", "where m.table_schema=database()", currentDatabase, "", false, []string{view.databaseKey}},
			{"reversed current database", "where database()=m.table_schema and m.table_name='qp_export'", currentDatabase, "qp_export", false, []string{view.databaseKey, view.tableKey}},
			{"computed database", "where m.table_schema=upper(database())", "", "", false, nil},
			{"name only", "where m.table_name='qp_export'", "", "qp_export", false, []string{view.tableKey}},
			{"disjunction", "where m.table_schema='qp_db' or m.table_name='qp_export'", "", "", false, nil},
			{"computed key", "where upper(m.table_schema)='QP_DB'", "", "", false, nil},
			{"cross-relation column", ", lineitem l where m.table_schema=l.l_comment", "", "", false, nil},
			{"full listing", "", "", "", false, nil},
			{"prepared keys", "where m.table_schema=? and ?=m.table_name", "", "", true, []string{view.databaseKey, view.tableKey}},
		} {
			t.Run(view.name+"/"+tc.name, func(t *testing.T) {
				sql := "select m." + view.computed + " from information_schema." + view.name + " m " + tc.where
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				plan, err := BuildPlan(ctx, stmt, tc.prepared)
				require.NoError(t, err)
				qry := plan.GetQuery()
				require.True(t, qry.GetHasQueryPublicationMetadata())
				var scan *Node
				catalogKeys := make(map[string]string)
				var foundUnion bool
				var residualDatabase bool
				var residualLiterals []string
				var residualParams []int32
				var walk func(int32, bool)
				walk = func(nodeID int32, aboveUnion bool) {
					node := qry.Nodes[nodeID]
					if node.NodeType == planpb.Node_UNION_ALL {
						foundUnion = true
						aboveUnion = false
					}
					if node.NodeType == planpb.Node_FUNCTION_SCAN {
						require.False(t, aboveUnion)
						scan = node
					}
					if aboveUnion && node.NodeType == planpb.Node_FILTER && !node.QueryPublicationBarrier {
						for _, filter := range node.FilterList {
							walkQueryPublicationExpr(filter, func(expr *Expr) {
								if isDatabaseCall(expr) {
									residualDatabase = true
								}
								if value, ok := expr.GetLit().GetValue().(*planpb.Literal_Sval); ok {
									residualLiterals = append(residualLiterals, value.Sval)
								}
								if param := expr.GetP(); param != nil {
									residualParams = append(residualParams, param.Pos)
								}
							})
						}
					}
					if node.GetObjRef().GetObjName() == view.ordinary && node.NodeType == planpb.Node_TABLE_SCAN {
						// Composite-key lowering may move the individual equality
						// predicates into the block filters for the same scan.
						for _, filters := range [][]*Expr{node.FilterList, node.BlockFilterList} {
							for _, filter := range filters {
								f := filter.GetF()
								if !hasNonNilFunctionArgs(f, 2) || f.GetFunc().GetObjName() != "=" {
									continue
								}
								column, value := f.Args[0].GetCol(), f.Args[1]
								if column == nil {
									column, value = f.Args[1].GetCol(), f.Args[0]
								}
								if column == nil {
									continue
								}
								// Block-only columns keep their bound names but may
								// have positions outside the scan's pruned row schema.
								name := column.Name[strings.LastIndexByte(column.Name, '.')+1:]
								if name != view.databaseKey && name != view.tableKey {
									continue
								}
								walkQueryPublicationExpr(value, func(expr *Expr) {
									if isDatabaseCall(expr) {
										catalogKeys[name] = currentDatabase
									}
									if value, ok := expr.GetLit().GetValue().(*planpb.Literal_Sval); ok {
										catalogKeys[name] = value.Sval
									}
									if param := expr.GetP(); param != nil {
										catalogKeys[name] = fmt.Sprintf("?%d", param.Pos)
									}
								})
							}
						}
					}
					for _, child := range node.Children {
						walk(child, aboveUnion)
					}
				}
				require.Len(t, qry.Steps, 1)
				walk(qry.Steps[0], true)
				require.True(t, foundUnion)
				require.NotNil(t, scan)
				wantCatalogKeys := make(map[string]string)
				for _, name := range tc.catalogColumnNames {
					if name == view.databaseKey {
						wantCatalogKeys[name] = tc.schema
						if tc.prepared {
							wantCatalogKeys[name] = "?1"
						}
					} else {
						wantCatalogKeys[name] = tc.table
						if tc.prepared {
							wantCatalogKeys[name] = "?2"
						}
					}
				}
				require.Equal(t, wantCatalogKeys, catalogKeys)
				args := scan.TblFuncExprList
				if tc.prepared {
					require.Len(t, args, 2)
					var positions []int32
					for _, arg := range args {
						walkQueryPublicationExpr(arg, func(expr *Expr) {
							if param := expr.GetP(); param != nil {
								positions = append(positions, param.Pos)
							}
						})
					}
					require.Equal(t, []int32{1, 2}, positions)
				} else if tc.schema == "" && tc.table == "" {
					require.Empty(t, args)
				} else {
					require.Len(t, args, 2)
					for i, want := range []string{tc.schema, tc.table} {
						if want == currentDatabase {
							require.True(t, isDatabaseCall(args[i]))
							continue
						}
						require.NotNil(t, args[i].GetLit())
						require.Equal(t, want, args[i].GetLit().GetSval())
						require.Equal(t, want == "", args[i].GetLit().GetIsnull())
					}
				}
				if tc.prepared {
					require.ElementsMatch(t, []int32{1, 2}, residualParams)
				}
				for _, value := range []string{tc.schema, tc.table} {
					if value == currentDatabase {
						require.True(t, residualDatabase)
					} else if value != "" {
						require.Contains(t, residualLiterals, value)
					}
				}
				if tc.name == "two keys and residual" {
					require.Contains(t, residualLiterals, "def")
				}
			})
		}
	}
}

func TestSetOperationAutoIncrementPruning(t *testing.T) {
	name := makePlan2StringConstExprWithType("t")
	lookup, err := BindFuncExprImplByPlanExpr(t.Context(), "internal_auto_increment", []*planpb.Expr{name, name})
	require.NoError(t, err)
	db, err := BindFuncExprImplByPlanExpr(t.Context(), "database", nil)
	require.NoError(t, err)
	node := &Node{}
	require.False(t, inInformationSchemaTables(node))
	require.False(t, exprCanRemoveProject(lookup))
	owner, err := FormatViewPrivilegeKey(INFORMATION_SCHEMA, "TABLES", nil, 1)
	require.NoError(t, err)
	node.OriginViews = []string{owner}
	require.True(t, inInformationSchemaTables(node))
	require.True(t, canDiscardProjection(lookup, true))
	require.False(t, canDiscardProjection(db, true))
	node.OriginViews = append(node.OriginViews, "app#tables")
	require.False(t, inInformationSchemaTables(node))
}
