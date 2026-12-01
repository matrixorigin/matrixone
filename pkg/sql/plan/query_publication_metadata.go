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
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

const (
	QueryPublicationTablesFunction  = "mo_query_publication_tables"
	QueryPublicationColumnsFunction = "mo_query_publication_columns"
)

type queryPublicationMetadataProvider interface {
	CanReadQueryPublicationMetadata() bool
}

// Only a catalog-resolved information_schema system view can request these rows.
// The persisted SELECT retains its original columns and ordinary catalog rows.
func (builder *QueryBuilder) appendQueryPublicationMetadata(source *tree.Select, def *TableDef, obj *ObjectRef, snapshot *Snapshot) (*tree.Select, func(), error) {
	noCleanup := func() {}
	if snapshot != nil || obj == nil || obj.PubInfo != nil || def.TableType != catalog.SystemViewRel || !strings.EqualFold(obj.SchemaName, "information_schema") {
		return source, noCleanup, nil
	}
	view := strings.ToLower(obj.ObjName)
	if view != "tables" && view != "columns" {
		return source, noCleanup, nil
	}
	provider, ok := builder.compCtx.(queryPublicationMetadataProvider)
	if !ok || !provider.CanReadQueryPublicationMetadata() {
		return source, noCleanup, nil
	}
	builder.qry.HasQueryPublicationMetadata = true
	selectSQL := queryPublicationMetadataSQL(view, def)
	rows, err := mysql.ParseOne(builder.GetContext(), selectSQL, 1)
	if err != nil {
		return nil, noCleanup, err
	}
	if selectRows, ok := rows.(*tree.Select); ok {
		left := &tree.ParenSelect{Select: source}
		right := &tree.ParenSelect{Select: selectRows}
		return tree.NewSelect(tree.NewUnionClause(tree.UNION, left, right, true), nil, nil), rows.Free, nil
	}
	rows.Free()
	return source, noCleanup, nil
}

func queryPublicationMetadataSQL(view string, def *TableDef) string {
	fields := map[string]string{
		"TABLE_CATALOG": "'def'", "TABLE_SCHEMA": "sub_db", "TABLE_NAME": "export_name",
	}
	functionName := QueryPublicationTablesFunction
	if view == "tables" {
		fields["TABLE_TYPE"] = "'VIEW'"
		fields["ROW_FORMAT"] = "'Compressed'"
		fields["TABLE_COLLATION"] = "'utf8mb4_0900_ai_ci'"
		fields["TABLE_COMMENT"] = "''"

	} else {
		fields["COLUMN_NAME"] = "col_name"
		fields["ORDINAL_POSITION"] = "cast(ord as int)"
		fields["IS_NULLABLE"] = "if(is_required=1,'NO','YES')"
		columnType := queryPublicationColumnTypeSQL("type_bin", "members")
		fields["DATA_TYPE"] = "split_part(split_part(upper(" + columnType + "),' SRID ',1),'(',1)"
		fields["COLUMN_TYPE"] = columnType
		fields["SRS_ID"] = "(case when upper(mo_show_visible_bin(type_bin,3)) like '% SRID %' " +
			"then cast(split_part(upper(mo_show_visible_bin(type_bin,3)), ' SRID ', 2) as bigint) else NULL end)"
		fields["CHARACTER_MAXIMUM_LENGTH"] = "internal_char_length(type_bin)"
		fields["CHARACTER_OCTET_LENGTH"] = "internal_char_size(type_bin)"
		fields["NUMERIC_PRECISION"] = "internal_numeric_precision(type_bin)"
		fields["NUMERIC_SCALE"] = "internal_numeric_scale(type_bin)"
		fields["DATETIME_PRECISION"] = "internal_datetime_scale(type_bin)"
		fields["CHARACTER_SET_NAME"] = "case internal_column_character_set(type_bin) when 0 then 'utf8' when 1 then 'utf8' else null end"
		fields["COLLATION_NAME"] = "case internal_column_character_set(type_bin) when 0 then 'utf8_bin' when 1 then 'utf8_bin' else null end"
		fields["COLUMN_KEY"] = "''"
		fields["EXTRA"] = "''"
		fields["PRIVILEGES"] = "'select'"
		fields["COLUMN_COMMENT"] = "''"
		fields["GENERATION_EXPRESSION"] = "''"
		functionName = QueryPublicationColumnsFunction
	}
	projection := make([]string, 0, len(def.Cols))
	for _, col := range def.Cols {
		if col.Hidden {
			continue
		}
		name := col.GetOriginCaseName()
		expression := fields[strings.ToUpper(name)]
		if expression == "" {
			expression = "NULL"
		}
		projection = append(projection, expression+" AS "+sqlquote.Ident(name))
	}
	return "select " + strings.Join(projection, ",") + " from " + functionName + "() as query_publication_metadata"
}

func queryPublicationColumnTypeSQL(typ, members string) string {
	return fmt.Sprintf("case when length(%s)>0 or upper(mo_show_visible_bin(%s,2))='ENUM' then mo_show_visible_bin_enum(%s,%s) else mo_show_visible_bin(%s,3) end",
		members, typ, typ, members, typ)
}

func (builder *QueryBuilder) buildQueryPublicationMetadataFunction(name string, ctx *BindContext, exprs []*Expr) (int32, error) {
	if len(exprs) != 0 {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "query publication metadata takes no arguments")
	}
	tp := Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	cols := []*ColDef{{Name: "sub_db", Typ: tp}, {Name: "export_name", Typ: tp}}
	if name == QueryPublicationColumnsFunction {
		cols = append(cols,
			&ColDef{Name: "col_name", Typ: tp}, &ColDef{Name: "ord", Typ: Type{Id: int32(types.T_int32)}},
			&ColDef{Name: "type_bin", Typ: Type{Id: int32(types.T_varbinary), Width: 128}}, &ColDef{Name: "members", Typ: tp},
			&ColDef{Name: "is_required", Typ: Type{Id: int32(types.T_int32)}})
	}
	builder.qry.HasQueryPublicationMetadata = true
	return builder.appendNode(&Node{
		NodeType: planpb.Node_FUNCTION_SCAN, Stats: &planpb.Stats{},
		TableDef:    &TableDef{TableType: "func_table", TblFunc: &planpb.TableFunction{Name: name}, Cols: cols},
		BindingTags: []int32{builder.genNewBindTag()},
	}, ctx), nil
}
