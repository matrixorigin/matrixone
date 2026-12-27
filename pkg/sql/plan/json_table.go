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
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/jsontable"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// JSONTableFunctionName is the FUNCTION_SCAN name of JSON_TABLE.
const JSONTableFunctionName = "json_table"

// buildJSONTable binds JSON_TABLE(doc, path COLUMNS (...)). The output columns
// are the non-nested COLUMNS entries in source order, flattened across
// NESTED PATH levels. The executor reads the bound column tree from the
// function parameter.
func (builder *QueryBuilder) buildJSONTable(tbl *tree.TableFunction, ctx *BindContext, exprs []*plan.Expr) (int32, error) {
	if tbl.JSONTable == nil || len(exprs) != 1 {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "JSON_TABLE requires a document, a path and COLUMNS")
	}
	switch types.T(exprs[0].Typ.Id) {
	case types.T_json, types.T_char, types.T_varchar, types.T_text:
	case types.T_any:
		// A prepared-statement parameter or NULL: read it as text.
		target := types.T_varchar.ToType()
		var err error
		exprs[0], err = appendCastBeforeExpr(builder.GetContext(), exprs[0], makePlan2Type(&target))
		if err != nil {
			return 0, err
		}
	default:
		return 0, moerr.NewInvalidInput(builder.GetContext(), "JSON_TABLE document must be JSON or a character string")
	}
	if _, err := types.ParseStringToPath(tbl.JSONTable.Path); err != nil {
		return 0, moerr.NewInvalidJSONPath(builder.GetContext())
	}

	var loc *time.Location
	if proc := builder.compCtx.GetProcess(); proc != nil && proc.GetSessionInfo() != nil {
		loc = proc.GetSessionInfo().TimeZone
	}
	// names maps a lower-case column name to its first spelling.
	names := make(map[string]string)
	colDefs := make([]*plan.ColDef, 0, len(tbl.JSONTable.Columns))
	var bindColumns func([]*tree.JSONTableColumn) ([]jsontable.Column, error)
	bindColumns = func(columns []*tree.JSONTableColumn) ([]jsontable.Column, error) {
		out := make([]jsontable.Column, 0, len(columns))
		for _, column := range columns {
			bound := jsontable.Column{
				Name:       strings.ToLower(column.Name),
				OriginName: column.Name,
				Kind:       column.Kind,
				Path:       column.Path,
				OnEmpty:    jsontable.Response{Action: jsontable.ActionNull},
				OnError:    jsontable.Response{Action: jsontable.ActionNull},
			}
			if column.Kind != tree.JSONTableColumnOrdinality {
				if _, err := types.ParseStringToPath(column.Path); err != nil {
					return nil, moerr.NewInvalidJSONPath(builder.GetContext())
				}
			}
			if column.Kind == tree.JSONTableColumnNested {
				var err error
				if bound.Children, err = bindColumns(column.Children); err != nil {
					return nil, err
				}
				out = append(out, bound)
				continue
			}
			if first, ok := names[bound.Name]; ok {
				return nil, moerr.NewErrDupFieldName(builder.GetContext(), first)
			}
			names[bound.Name] = column.Name

			// MySQL 8.0 returns FOR ORDINALITY as BIGINT.
			typ := plan.Type{Id: int32(types.T_int64), Width: 64, Scale: -1}
			if column.Kind != tree.JSONTableColumnOrdinality {
				var err error
				if typ, err = getTypeFromAst(builder.GetContext(), column.Type); err != nil {
					return nil, err
				}
				switch types.T(typ.Id) {
				case types.T_bool:
					// MySQL BOOL is TINYINT(1): JSON_TABLE stores numbers in it.
					typ = plan.Type{Id: int32(types.T_int8), Width: 1, Scale: -1}
				case types.T_bit:
					// The grammar uses zero for an omitted width and
					// DefaultDisplayWidth for an explicit BIT(0).
					switch {
					case typ.Width == 0:
						typ.Width = 1
					case typ.Width == tree.DefaultDisplayWidth:
						return nil, moerr.NewJSONTableError(builder.GetContext(), moerr.ER_INVALID_FIELD_SIZE,
							fmt.Sprintf("Invalid size for column '%s'.", column.Name))
					case typ.Width < 0 || typ.Width > types.MaxBitLen:
						return nil, moerr.NewJSONTableError(builder.GetContext(), moerr.ER_TOO_BIG_DISPLAYWIDTH,
							fmt.Sprintf("Display width out of range for column '%s' (max = %d)", column.Name, types.MaxBitLen))
					}
				}
				if !jsontable.SupportedType(types.T(typ.Id)) {
					return nil, moerr.NewNotSupportedf(builder.GetContext(), "JSON_TABLE column type %s", types.T(typ.Id).String())
				}
				if column.Kind == tree.JSONTableColumnExists && types.T(typ.Id) == types.T_json {
					// MySQL rejects the 0/1 flag as JSON text (error 3140).
					return nil, moerr.NewJSONTableError(builder.GetContext(), moerr.ER_INVALID_JSON_TEXT,
						fmt.Sprintf("Invalid JSON text: \"not a JSON text, may need CAST\" at position 0 in value for column '%s'.", column.Name))
				}
				if column.Charset != nil {
					if err = checkJSONTableCharset(builder, types.T(typ.Id), *column.Charset); err != nil {
						return nil, err
					}
				}
			}
			typ.NotNullable = false
			bound.Type = makeTypeByPlan2Type(typ)

			for _, response := range []struct {
				ast *tree.JSONTableResponse
				dst *jsontable.Response
			}{{column.OnEmpty, &bound.OnEmpty}, {column.OnError, &bound.OnError}} {
				if response.ast == nil {
					continue
				}
				response.dst.Action, response.dst.Default = response.ast.Action, response.ast.Default
				if response.ast.Action == tree.JSONTableResponseDefault {
					if _, err := jsontable.ConvertDefault(builder.GetContext(), response.ast.Default, column.Name, bound.Type, loc); err != nil {
						return nil, err
					}
				}
			}
			// The binding lower-cases Name; keep the spelling for result headings.
			colDefs = append(colDefs, &plan.ColDef{Name: column.Name, OriginName: column.Name, Typ: typ})
			out = append(out, bound)
		}
		return out, nil
	}
	columns, err := bindColumns(tbl.JSONTable.Columns)
	if err != nil {
		return 0, err
	}
	if len(colDefs) == 0 {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "JSON_TABLE requires at least one column")
	}
	param, err := json.Marshal(jsontable.Spec{RootPath: tbl.JSONTable.Path, Columns: columns})
	if err != nil {
		return 0, err
	}
	node := &plan.Node{
		NodeType: plan.Node_FUNCTION_SCAN,
		Stats:    &plan.Stats{},
		TableDef: &plan.TableDef{
			TableType: "func_table",
			Cols:      colDefs,
			TblFunc: &plan.TableFunction{
				Name:     JSONTableFunctionName,
				Param:    param,
				IsSingle: true,
			},
		},
		BindingTags:     []int32{builder.genNewBindTag()},
		TblFuncExprList: exprs,
	}
	return builder.appendNode(node, ctx), nil
}

// jsonTableAliasError is MySQL error 3667 for a JSON_TABLE without an alias.
func jsonTableAliasError(builder *QueryBuilder) error {
	return moerr.NewJSONTableError(builder.GetContext(), moerr.ER_TF_MUST_HAVE_ALIAS, "Every table function must have an alias")
}

// checkJSONTableCharset accepts the UTF-8 character sets for character string
// columns. JSON text is UTF-8, so other character sets would need a
// conversion that JSON_TABLE does not do.
func checkJSONTableCharset(builder *QueryBuilder, oid types.T, charset string) error {
	switch oid {
	case types.T_char, types.T_varchar, types.T_text:
	default:
		return moerr.NewInvalidInput(builder.GetContext(), "JSON_TABLE CHARACTER SET requires a character string column")
	}
	switch strings.ToLower(charset) {
	case "utf8mb4", "utf8", "utf8mb3":
		return nil
	}
	return moerr.NewNotSupportedf(builder.GetContext(), "JSON_TABLE character set '%s'", charset)
}

// jsonTableOfTableExpr returns the JSON_TABLE call of an aliased table
// expression, or nil.
func jsonTableOfTableExpr(expr tree.TableExpr) *tree.TableFunction {
	if aliased, ok := expr.(*tree.AliasedTableExpr); ok {
		if tf, ok := aliased.Expr.(*tree.TableFunction); ok && tf.JSONTable != nil {
			return tf
		}
	}
	return nil
}

// buildJSONTableApply joins a JSON_TABLE whose document reads the left side
// of the join, as in FROM t, JSON_TABLE(t.doc, ...). MySQL evaluates such a
// JSON_TABLE once per left row (a lateral reference), which APPLY does. An
// INNER or CROSS join becomes CROSS APPLY with its ON condition as a filter;
// a LEFT join becomes OUTER APPLY, which keeps left rows the JSON_TABLE
// returns no rows for.
func (builder *QueryBuilder) buildJSONTableApply(tbl *tree.JoinTableExpr, joinType plan.Node_JoinType,
	ctx, leftCtx, rightCtx *BindContext, leftChildID, rightChildID int32) (int32, error) {
	applyType := plan.Node_CROSSAPPLY
	switch joinType {
	case plan.Node_INNER:
	case plan.Node_LEFT:
		applyType = plan.Node_OUTERAPPLY
	default:
		alias := ""
		if aliased, ok := tbl.Right.(*tree.AliasedTableExpr); ok {
			alias = string(aliased.As.Alias)
		}
		return 0, moerr.NewJSONTableError(builder.GetContext(), moerr.ER_TF_FORBIDDEN_JOIN_TYPE,
			fmt.Sprintf("INNER or LEFT JOIN must be used for LATERAL references made by '%s'", alias))
	}
	switch tbl.JoinType {
	case tree.JOIN_TYPE_NATURAL, tree.JOIN_TYPE_NATURAL_LEFT:
		return 0, moerr.NewNotSupported(builder.GetContext(), "NATURAL JOIN with a JSON_TABLE that reads the left table")
	}
	if err := ctx.mergeContexts(builder.GetContext(), leftCtx, rightCtx); err != nil {
		return 0, err
	}
	nodeID := builder.appendNode(&plan.Node{
		NodeType:  plan.Node_APPLY,
		Children:  []int32{leftChildID, rightChildID},
		ApplyType: applyType,
	}, ctx)

	switch cond := tbl.Cond.(type) {
	case nil:
		return nodeID, nil
	case *tree.OnJoinCond:
		if applyType == plan.Node_OUTERAPPLY {
			// OUTER APPLY has no join condition of its own.
			if !isTrueCondition(cond.Expr) {
				return 0, moerr.NewNotSupported(builder.GetContext(), "LEFT JOIN condition other than ON TRUE with a JSON_TABLE that reads the left table")
			}
			return nodeID, nil
		}
		ctx.binder = NewJoinOnBinder(builder, ctx)
		conds, err := splitAndBindCondition(cond.Expr, NoAlias, ctx)
		if err != nil {
			return 0, err
		}
		for i := range conds {
			if hasSubquery(conds[i]) {
				if nodeID, conds[i], err = builder.flattenFilterSubqueries(nodeID, conds[i], ctx); err != nil {
					return 0, err
				}
			}
		}
		if len(conds) == 0 {
			return nodeID, nil
		}
		return builder.appendNode(&plan.Node{
			NodeType:   plan.Node_FILTER,
			Children:   []int32{nodeID},
			FilterList: conds,
		}, ctx), nil
	default:
		return 0, moerr.NewNotSupported(builder.GetContext(), "USING with a JSON_TABLE that reads the left table")
	}
}

// isTrueCondition reports whether an ON condition is TRUE or a non-zero
// integer literal, as in LEFT JOIN JSON_TABLE(...) AS jt ON TRUE.
func isTrueCondition(expr tree.Expr) bool {
	switch e := expr.(type) {
	case *tree.ParenExpr:
		return isTrueCondition(e.Expr)
	case *tree.NumVal:
		switch e.ValType {
		case tree.P_bool:
			return e.Bool()
		case tree.P_int64:
			v, ok := e.Int64()
			return ok && v != 0
		case tree.P_uint64:
			v, ok := e.Uint64()
			return ok && v != 0
		}
	}
	return false
}
