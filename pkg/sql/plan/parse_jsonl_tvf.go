// Copyright 2022 Matrix Origin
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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

func (builder *QueryBuilder) buildParseJsonlData(tbl *tree.TableFunction, ctx *BindContext, exprs []*plan.Expr, children []int32) (int32, error) {
	return builder.buildParseJsonl("parse_jsonl_data", tbl, ctx, exprs, children)
}

func (builder *QueryBuilder) buildParseJsonlFile(tbl *tree.TableFunction, ctx *BindContext, exprs []*plan.Expr, children []int32) (int32, error) {
	return builder.buildParseJsonl("parse_jsonl_file", tbl, ctx, exprs, children)
}

// syntax:
// parse_jsonl_data(data, options)
// parse_jsonl_file(file, options)
// options is optional, when not present, return each line as a json value.
// options as a string, can be either a "short format", or a "long format".
// short format:
//     A string.  Each line of the jsonline data must be an array, type of the array elements is
//     specified using a single character:
//     		b: boolean
//     		i: int32
//     		I: int64
//     		f: float32
//     		F: float64
//     		s: string
//     		t: timestamp
//     		example: "bits", means the array has 4 elements, the result scheuma is
//     			col1: boolean, col2: int32, col3: timestamp;, col4: varchar
// long format: it is a json object.
//    {
//     	"format": "either array or object",
//     	"cols": [
//     		{
//     			"name": "col1",
//     			"type": "boolean"
//          },
//     		{
//     			"name": "col2",
//     			"type": "int32"
// 			},
//     		{
//     			"name": "col3",
//     			"type": "timestamp"
//          },
//     		{
//     			"name": "col4",
//     			"type": "varchar"
// 			}
//      ]
//   }

type ParseJsonlOptionsCol struct {
	Name string `json:"name"`
	Type string `json:"type"`
}
type ParseJsonlOptions struct {
	Format string                 `json:"format"`
	Cols   []ParseJsonlOptionsCol `json:"cols"`
}

const (
	ParseJsonlFormatLine   = "line"   // treat each line as a single json value
	ParseJsonlFormatArray  = "array"  // each line is an array
	ParseJsonlFormatObject = "object" // each line is an object

	ParseJsonlTypeBool      = "bool"
	ParseJsonlTypeInt32     = "int32"
	ParseJsonlTypeInt64     = "int64"
	ParseJsonlTypeTimestamp = "timestamp"
	ParseJsonlTypeFloat32   = "float32"
	ParseJsonlTypeFloat64   = "float64"
	ParseJsonlTypeString    = "string"
)

// parseJsonlDeclaredOptions is the schema contract for both JSONL functions.
// It does not open files or bind the data expression.
func parseJsonlDeclaredOptions(ctx context.Context, tvfName string, args tree.Exprs) (ParseJsonlOptions, error) {
	if len(args) == 0 || len(args) > 2 {
		return ParseJsonlOptions{}, moerr.NewInvalidInput(ctx, "Invalid number of arguments (NARGS != 1 or NARGS != 2).")
	}
	if len(args) == 1 {
		return ParseJsonlOptions{Format: ParseJsonlFormatLine, Cols: []ParseJsonlOptionsCol{{Name: "value", Type: "string"}}}, nil
	}
	param2, ok := args[1].(*tree.NumVal)
	if !ok {
		return ParseJsonlOptions{}, moerr.NewInvalidInputf(ctx, "the 2nd param of %s must be a string", tvfName)
	}
	optstr := param2.String()
	opts, err := parseTVFColumnSchema(ctx, optstr)
	if err != nil {
		return ParseJsonlOptions{}, err
	}
	// The JSONL functions require a record format for the long spec.
	if strings.Contains(optstr, "{") {
		switch opts.Format {
		case ParseJsonlFormatArray, ParseJsonlFormatObject:
		default:
			return ParseJsonlOptions{}, moerr.NewInvalidInputf(ctx, "Invalid format %s in options, must be array or object", opts.Format)
		}
	}
	return opts, nil
}

func (builder *QueryBuilder) buildParseJsonl(tvfName string, tbl *tree.TableFunction, ctx *BindContext, exprs []*plan.Expr, children []int32) (int32, error) {
	opts, err := parseJsonlDeclaredOptions(builder.GetContext(), tvfName, tbl.Func.Exprs)
	if err != nil {
		return 0, err
	}
	return builder.finishParseJsonl(tvfName, opts, ctx, exprs, children)
}

func (builder *QueryBuilder) finishParseJsonl(tvfName string, opts ParseJsonlOptions, ctx *BindContext, exprs []*plan.Expr, children []int32) (int32, error) {
	// build the table def
	cols, err := buildTVFColDefs(builder.GetContext(), opts)
	if err != nil {
		return 0, err
	}

	paramData, err := json.Marshal(opts)
	if err != nil {
		return 0, err
	}

	node := &plan.Node{
		NodeType: plan.Node_FUNCTION_SCAN,
		Stats:    &plan.Stats{},
		TableDef: &plan.TableDef{
			TableType: "func_table",
			TblFunc: &plan.TableFunction{
				Name:     tvfName,
				Param:    paramData,
				IsSingle: true, // dont want to parse data twice.
			},
			Cols: cols,
		},
		BindingTags:     []int32{builder.genNewBindTag()},
		TblFuncExprList: exprs,
		Children:        children,
	}

	return builder.appendNode(node, ctx), nil
}
