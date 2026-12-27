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

package table_function

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/jsontable"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func jtColumn(name string, kind string, typ types.Type, path string) jsontable.Column {
	return jsontable.Column{
		Name: name, OriginName: name, Kind: kind, Type: typ, Path: path,
		OnEmpty: jsontable.Response{Action: jsontable.ActionNull},
		OnError: jsontable.Response{Action: jsontable.ActionNull},
	}
}

func jtNested(path string, children ...jsontable.Column) jsontable.Column {
	return jsontable.Column{Kind: jsontable.KindNested, Path: path, Children: children}
}

// runJSONTable runs the table function on one document and returns its rows
// as text, one "a,b" string per row.
func runJSONTable(t *testing.T, document string, rootPath string, columns []jsontable.Column, attrs []string) ([]string, error) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	param, err := json.Marshal(jsontable.Spec{RootPath: rootPath, Columns: columns})
	require.NoError(t, err)

	byName := make(map[string]types.Type)
	var collect func([]jsontable.Column)
	collect = func(columns []jsontable.Column) {
		for _, c := range columns {
			if c.Kind == jsontable.KindNested {
				collect(c.Children)
			} else {
				byName[c.Name] = c.Type
			}
		}
	}
	collect(columns)
	rets := make([]*plan.ColDef, len(attrs))
	retSchema := make([]types.Type, len(attrs))
	for i, name := range attrs {
		typ := byName[name]
		rets[i] = &plan.ColDef{Name: name, Typ: plan2.MakePlan2Type(&typ)}
		retSchema[i] = typ
	}
	varchar := types.T_varchar.ToType()
	tf := &TableFunction{
		Attrs:    attrs,
		Rets:     rets,
		FuncName: plan2.JSONTableFunctionName,
		Params:   param,
		Args: []*plan.Expr{{
			Typ:  plan2.MakePlan2Type(&varchar),
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: document}}},
		}},
	}
	tf.ctr.retSchema = retSchema
	state, err := jsonTablePrepare(proc, tf)
	if err != nil {
		return nil, err
	}
	defer state.free(tf, proc, false, nil)
	for i := range tf.ctr.executorsForArgs {
		tf.ctr.argVecs[i], err = tf.ctr.executorsForArgs[i].Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
	}
	defer func() {
		for _, executor := range tf.ctr.executorsForArgs {
			executor.Free()
		}
	}()
	if err = state.start(tf, proc, 0, nil); err != nil {
		return nil, err
	}
	var rows []string
	for {
		res, err := state.call(tf, proc)
		if err != nil {
			return nil, err
		}
		if res.Batch.IsDone() {
			break
		}
		for r := 0; r < res.Batch.RowCount(); r++ {
			cells := make([]string, len(res.Batch.Vecs))
			for c, vec := range res.Batch.Vecs {
				if vec.IsNull(uint64(r)) {
					cells[c] = "NULL"
				} else if vec.GetType().Oid == types.T_varchar || vec.GetType().Oid == types.T_char {
					cells[c] = vec.GetStringAt(r)
				} else {
					cells[c] = fmt.Sprint(vec.RowToString(r))
				}
			}
			rows = append(rows, strings.Join(cells, ","))
		}
	}
	require.NoError(t, state.end(tf, proc))
	return rows, nil
}

func TestJSONTableNestedRowsKeepEmptyParent(t *testing.T) {
	intType := types.T_int32.ToType()
	ordType := types.T_int64.ToType()
	columns := []jsontable.Column{
		jtColumn("a", jsontable.KindPath, intType, "$.a"),
		jtNested("$.b[*]", jtColumn("b", jsontable.KindPath, intType, "$")),
	}
	// The P12-FLAT-01 sample: five rows, the third parent with no "b" kept.
	rows, err := runJSONTable(t, `[{"a":1,"b":[11,111]},{"a":2,"b":[22,222]},{"a":3}]`, "$[*]", columns, []string{"a", "b"})
	require.NoError(t, err)
	require.Equal(t, []string{"1,11", "1,111", "2,22", "2,222", "3,NULL"}, rows)

	// Ordinality counts per level; an empty child array keeps the parent.
	columns = []jsontable.Column{
		jtColumn("id", jsontable.KindOrdinality, ordType, ""),
		jtColumn("a", jsontable.KindPath, intType, "$.a"),
		jtNested("$.b[*]",
			jtColumn("cid", jsontable.KindOrdinality, ordType, ""),
			jtColumn("b", jsontable.KindPath, intType, "$")),
	}
	rows, err = runJSONTable(t, `[{"a":1,"b":[11,111]},{"a":2,"b":[]},{"a":3}]`, "$[*]", columns, []string{"id", "a", "cid", "b"})
	require.NoError(t, err)
	require.Equal(t, []string{"1,1,1,11", "1,1,2,111", "2,2,NULL,NULL", "3,3,NULL,NULL"}, rows)

	// Projection may skip and reorder columns.
	rows, err = runJSONTable(t, `[{"a":1,"b":[11]},{"a":2}]`, "$[*]", columns, []string{"b", "id"})
	require.NoError(t, err)
	require.Equal(t, []string{"11,1", "NULL,2"}, rows)

	// count(*) projects no column but still needs every row.
	rows, err = runJSONTable(t, `[{"a":1,"b":[11,12]},{"a":2}]`, "$[*]", columns, nil)
	require.NoError(t, err)
	require.Len(t, rows, 3)
}

func TestJSONTableSiblingAndMultiLevelNested(t *testing.T) {
	intType := types.T_int32.ToType()
	ordType := types.T_int64.ToType()
	strType := types.New(types.T_varchar, 5, 0)
	columns := []jsontable.Column{
		jtColumn("a", jsontable.KindPath, intType, "$.a"),
		jtNested("$.b[*]", jtColumn("b", jsontable.KindPath, intType, "$")),
		jtNested("$.c[*]",
			jtColumn("rn", jsontable.KindOrdinality, ordType, ""),
			jtColumn("c", jsontable.KindPath, strType, "$")),
	}
	rows, err := runJSONTable(t,
		`[{"a":1,"b":[1,2],"c":["x"]},{"a":2,"b":[],"c":[]},{"a":3,"b":[],"c":["y","z"]}]`,
		"$[*]", columns, []string{"a", "b", "rn", "c"})
	require.NoError(t, err)
	// Sibling paths are not joined with each other.
	require.Equal(t, []string{
		"1,1,NULL,NULL", "1,2,NULL,NULL", "1,NULL,1,x",
		"2,NULL,NULL,NULL",
		"3,NULL,1,y", "3,NULL,2,z",
	}, rows)

	columns = []jsontable.Column{
		jtColumn("id", jsontable.KindPath, intType, "$.id"),
		jtNested("$.items[*]",
			jtColumn("io", jsontable.KindOrdinality, ordType, ""),
			jtColumn("n", jsontable.KindPath, strType, "$.n"),
			jtNested("$.tags[*]",
				jtColumn("t", jsontable.KindPath, strType, "$"),
				jtColumn("tord", jsontable.KindOrdinality, ordType, ""))),
	}
	rows, err = runJSONTable(t,
		`[{"id":1,"items":[{"n":"p","tags":["t1","t2"]},{"n":"q","tags":[]}]},{"id":2,"items":[]}]`,
		"$[*]", columns, []string{"id", "io", "n", "t", "tord"})
	require.NoError(t, err)
	require.Equal(t, []string{
		"1,1,p,t1,1", "1,1,p,t2,2", "1,2,q,NULL,NULL",
		"2,NULL,NULL,NULL,NULL",
	}, rows)
}

func TestJSONTableEmptyAndErrorPolicies(t *testing.T) {
	intType := types.T_int32.ToType()
	withPolicies := func(c jsontable.Column, onEmpty, onError jsontable.Response) jsontable.Column {
		c.OnEmpty, c.OnError = onEmpty, onError
		return c
	}
	null := jsontable.Response{Action: jsontable.ActionNull}
	fail := jsontable.Response{Action: jsontable.ActionError}
	columns := []jsontable.Column{
		withPolicies(jtColumn("a", jsontable.KindPath, intType, "$.a"),
			jsontable.Response{Action: jsontable.ActionDefault, Default: "7"},
			jsontable.Response{Action: jsontable.ActionDefault, Default: "8"}),
		jtColumn("e", jsontable.KindExists, intType, "$.a"),
	}
	rows, err := runJSONTable(t, `[{"a":1},{},{"a":"x"},{"a":null}]`, "$[*]", columns, []string{"a", "e"})
	require.NoError(t, err)
	require.Equal(t, []string{"1,1", "7,0", "8,1", "NULL,1"}, rows)

	codeOf := func(err error) uint16 {
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr)
		return moErr.MySQLCode()
	}
	_, err = runJSONTable(t, `[{}]`, "$[*]",
		[]jsontable.Column{withPolicies(jtColumn("a", jsontable.KindPath, intType, "$.a"), fail, null)}, []string{"a"})
	require.Equal(t, uint16(moerr.ER_MISSING_JSON_TABLE_VALUE), codeOf(err))
	_, err = runJSONTable(t, `[1,"x"]`, "$[*]",
		[]jsontable.Column{withPolicies(jtColumn("a", jsontable.KindPath, intType, "$"), null, fail)}, []string{"a"})
	require.Equal(t, uint16(moerr.ER_INVALID_JSON_VALUE_FOR_CAST), codeOf(err))
	_, err = runJSONTable(t, `[[1]]`, "$[*]",
		[]jsontable.Column{withPolicies(jtColumn("a", jsontable.KindPath, intType, "$"), null, fail)}, []string{"a"})
	require.Equal(t, uint16(moerr.ER_WRONG_JSON_TABLE_VALUE), codeOf(err))

	// Invalid document text.
	_, err = runJSONTable(t, `[1,`, "$[*]", []jsontable.Column{jtColumn("a", jsontable.KindPath, intType, "$")}, []string{"a"})
	require.Equal(t, uint16(moerr.ER_INVALID_JSON_TEXT_IN_PARAM), codeOf(err))
}

func TestJSONTableBitDoublePolicies(t *testing.T) {
	col := jtColumn("v", jsontable.KindPath, types.New(types.T_bit, 64, 0), "$")
	const doc = `[1e19,10000000000000000000,9e18]`
	col.OnError = jsontable.Response{Action: jsontable.ActionNull}
	rows, err := runJSONTable(t, doc, "$[*]", []jsontable.Column{col}, []string{"v"})
	require.NoError(t, err)
	require.Equal(t, []string{"NULL", "10000000000000000000", "9000000000000000000"}, rows)

	col.OnError = jsontable.Response{Action: jsontable.ActionDefault, Default: "7"}
	rows, err = runJSONTable(t, doc, "$[*]", []jsontable.Column{col}, []string{"v"})
	require.NoError(t, err)
	require.Equal(t, []string{"7", "10000000000000000000", "9000000000000000000"}, rows)

	col.OnError = jsontable.Response{Action: jsontable.ActionError}
	_, err = runJSONTable(t, doc, "$[*]", []jsontable.Column{col}, []string{"v"})
	var moErr *moerr.Error
	require.ErrorAs(t, err, &moErr)
	require.Equal(t, uint16(moerr.ER_NUMERIC_JSON_VALUE_OUT_OF_RANGE), moErr.MySQLCode())
}

func TestJSONTableRowPaths(t *testing.T) {
	intType := types.T_int32.ToType()
	columns := []jsontable.Column{jtColumn("a", jsontable.KindPath, intType, "$.a")}
	rows, err := runJSONTable(t, `{"a":5}`, "$", columns, []string{"a"})
	require.NoError(t, err)
	require.Equal(t, []string{"5"}, rows)
	rows, err = runJSONTable(t, `{"x":{"a":1},"y":{"a":2}}`, "$.*", columns, []string{"a"})
	require.NoError(t, err)
	require.Equal(t, []string{"1", "2"}, rows)
	rows, err = runJSONTable(t, `[]`, "$[*]", columns, []string{"a"})
	require.NoError(t, err)
	require.Empty(t, rows)
	rows, err = runJSONTable(t, `[1]`, "$.zz", columns, []string{"a"})
	require.NoError(t, err)
	require.Empty(t, rows)

	// More rows than one batch.
	var doc strings.Builder
	doc.WriteByte('[')
	for i := 0; i < 10000; i++ {
		if i > 0 {
			doc.WriteByte(',')
		}
		fmt.Fprintf(&doc, `{"a":%d}`, i)
	}
	doc.WriteByte(']')
	rows, err = runJSONTable(t, doc.String(), "$[*]", columns, []string{"a"})
	require.NoError(t, err)
	require.Len(t, rows, 10000)
	require.Equal(t, "9999", rows[9999])
}
