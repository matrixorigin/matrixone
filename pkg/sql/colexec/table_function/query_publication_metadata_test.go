// Copyright 2022 Matrix Origin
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

package table_function

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type testQueryPublicationMetadataCursor struct {
	pages  [][]pubsub.QueryPublicationMetadata
	closes int
}

func (c *testQueryPublicationMetadataCursor) Next(context.Context) ([]pubsub.QueryPublicationMetadata, error) {
	if len(c.pages) == 0 {
		return nil, nil
	}
	page := c.pages[0]
	c.pages = c.pages[1:]
	return page, nil
}

func (c *testQueryPublicationMetadataCursor) Close() { c.closes++ }

func TestQueryPublicationMetadataStreamsColumnPage(t *testing.T) {
	proc := testutil.NewProcess(t)
	tf := &TableFunction{FuncName: plan2.QueryPublicationColumnsFunction, Attrs: []string{"col_name", "ord"}}
	tf.ctr.retSchema = []types.Type{types.T_varchar.ToType(), types.T_int32.ToType()}

	cols := make([]pubsub.QueryPublicationColumn, 1025)
	for i := range cols {
		cols[i].Name = fmt.Sprintf("col%d", i)
	}
	cursor := &testQueryPublicationMetadataCursor{
		pages: [][]pubsub.QueryPublicationMetadata{
			{{Name: "first", Columns: cols}},
			{{Name: "second", Columns: []pubsub.QueryPublicationColumn{{Name: "other"}}}},
		},
	}
	state := &queryPublicationMetadataState{cursor: cursor}
	defer state.free(tf, proc, false, nil)
	out, err := state.call(tf, proc)
	require.NoError(t, err)
	require.Equal(t, 1024, out.Batch.RowCount())
	require.Equal(t, "col0", out.Batch.Vecs[0].GetStringAt(0))
	require.Equal(t, int32(1024), vector.GetFixedAtNoTypeCheck[int32](out.Batch.Vecs[1], 1023))
	require.Zero(t, cursor.closes)

	out, err = state.call(tf, proc)
	require.NoError(t, err)
	require.Equal(t, 2, out.Batch.RowCount())
	require.Equal(t, "col1024", out.Batch.Vecs[0].GetStringAt(0))
	require.Equal(t, "other", out.Batch.Vecs[0].GetStringAt(1))
	require.Equal(t, int32(1), vector.GetFixedAtNoTypeCheck[int32](out.Batch.Vecs[1], 1))
	require.Equal(t, 1, cursor.closes)
	state.reset(tf, proc)
	require.Equal(t, 1, cursor.closes)
	require.Zero(t, state.batch.RowCount())
}

func TestQueryPublicationMetadataResetClosesPartialReader(t *testing.T) {
	proc := testutil.NewProcess(t)
	cursor := &testQueryPublicationMetadataCursor{}
	state := &queryPublicationMetadataState{cursor: cursor}
	state.reset(nil, proc)
	state.free(nil, proc, false, nil)
	require.Equal(t, 1, cursor.closes)
}

func TestQueryPublicationMetadataEncodesCatalogColumnType(t *testing.T) {
	proc := testutil.NewProcess(t)
	tf := &TableFunction{FuncName: plan2.QueryPublicationColumnsFunction, Attrs: []string{"type_bin"}}
	tf.ctr.retSchema = []types.Type{types.T_varbinary.ToType()}
	enumType := plan.Type{Id: int32(types.T_enum), Enumvalues: "red,blue", EnumCollation: types.EnumCollationGeneralCI}
	textType := plan.Type{Id: int32(types.T_varchar), Width: 10, Scale: types.UTF8MB4BinColumnScale}
	intType := plan.Type{Id: int32(types.T_int32)}
	cursor := &testQueryPublicationMetadataCursor{
		pages: [][]pubsub.QueryPublicationMetadata{{{Columns: []pubsub.QueryPublicationColumn{
			{Name: "declared_enum", Type: textType, Charset: 3, DeclaredType: &enumType},
			{Name: "explicit_text", Type: textType},
			{Name: "integer", Type: intType, Charset: 1},
		}}}},
	}
	state := &queryPublicationMetadataState{cursor: cursor}
	defer state.free(tf, proc, false, nil)
	out, err := state.call(tf, proc)
	require.NoError(t, err)
	require.Equal(t, 3, out.Batch.RowCount())

	catalogEnum := types.T_enum.ToType()
	catalogEnum.SetEnumCollation(types.EnumCollationGeneralCI)
	for i, want := range []types.Type{catalogEnum, types.New(types.T_varchar, 10, types.UTF8MB4BinColumnScale), types.T_int32.ToType()} {
		var got types.Type
		require.NoError(t, got.Unmarshal(out.Batch.Vecs[0].GetBytesAt(i)))
		require.Equal(t, want, got)
	}
}

type queryPublicationBrokenMetadataCursor struct {
	testQueryPublicationMetadataCursor
}

func (*queryPublicationBrokenMetadataCursor) Next(context.Context) ([]pubsub.QueryPublicationMetadata, error) {
	return nil, fmt.Errorf("catalog read interrupted")
}

func TestQueryPublicationMetadataErrorClosesCursor(t *testing.T) {
	proc := testutil.NewProcess(t)
	tf := &TableFunction{FuncName: plan2.QueryPublicationTablesFunction, Attrs: []string{"sub_db"}}
	tf.ctr.retSchema = []types.Type{types.T_varchar.ToType()}
	cursor := &queryPublicationBrokenMetadataCursor{}
	state := &queryPublicationMetadataState{cursor: cursor}
	_, err := state.call(tf, proc)
	require.ErrorContains(t, err, "catalog read interrupted")
	require.Equal(t, 1, cursor.closes)
	state.free(tf, proc, true, err)
	require.Equal(t, 1, cursor.closes)
}

func TestQueryPublicationMetadataLookupKey(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		name, value            string
		isNull, isBin, wantKey bool
	}{
		{name: "exact bytes", value: "Test_db", wantKey: true},
		{name: "empty name", wantKey: true},
		{name: "null means unconstrained", isNull: true},
		{name: "binary binding", value: "Test_db", isBin: true},
		{name: "invalid UTF-8", value: string([]byte{255})},
		{name: "embedded NUL", value: string([]byte{'a', 0})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arg := vector.NewVec(types.T_text.ToType())
			defer arg.Free(proc.Mp())
			require.NoError(t, vector.AppendBytes(arg, []byte(tc.value), tc.isNull, proc.Mp()))
			arg.SetIsBin(tc.isBin)
			key := queryPublicationMetadataLookupKey(arg, 0)
			if tc.wantKey {
				require.NotNil(t, key)
				require.Equal(t, tc.value, *key)
			} else {
				require.Nil(t, key)
			}
		})
	}
}

type testQueryPublicationMetadataSession struct {
	process.Session
	lookups []pubsub.QueryPublicationMetadataLookup
}

func (s *testQueryPublicationMetadataSession) OpenQueryPublicationMetadata(_ context.Context, lookup pubsub.QueryPublicationMetadataLookup) (pubsub.QueryPublicationMetadataCursor, error) {
	s.lookups = append(s.lookups, lookup)
	return &testQueryPublicationMetadataCursor{}, nil
}

func TestQueryPublicationMetadataCallBindsLookup(t *testing.T) {
	proc := testutil.NewProcess(t)
	session := &testQueryPublicationMetadataSession{}
	proc.Session = session
	textType := plan.Type{Id: int32(types.T_text)}
	literal := func(value string) *plan.Expr {
		return &plan.Expr{Typ: textType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: value}}}}
	}
	tf := &TableFunction{
		FuncName: plan2.QueryPublicationTablesFunction,
		Attrs:    []string{"sub_db"},
		Rets:     []*plan.ColDef{{Name: "sub_db", Typ: textType}},
		Args:     []*plan.Expr{literal("db"), literal("export")},
	}
	defer tf.Free(proc, false, nil)
	require.NoError(t, tf.Prepare(proc))
	_, err := tf.Call(proc)
	require.NoError(t, err)
	require.Len(t, session.lookups, 1)
	db, name := "db", "export"
	require.Equal(t, pubsub.QueryPublicationMetadataLookup{Database: &db, Name: &name}, session.lookups[0])

	tf.Reset(proc, false, nil)
	for i := range tf.Args {
		tf.Args[i] = &plan.Expr{Typ: textType, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: int32(i)}}}
	}
	require.NoError(t, tf.Prepare(proc))
	for _, values := range [][2]string{{"first_db", "first_export"}, {"second_db", "second_export"}} {
		func() {
			params := testutil.NewVector(2, types.T_text.ToType(), proc.Mp(), false, values[:])
			proc.SetPrepareParams(params)
			defer func() {
				tf.Reset(proc, false, nil)
				proc.SetPrepareParams(nil)
				params.Free(proc.Mp())
			}()
			_, err := tf.Call(proc)
			require.NoError(t, err)
			require.Equal(t, pubsub.QueryPublicationMetadataLookup{Database: &values[0], Name: &values[1]}, session.lookups[len(session.lookups)-1])
		}()
	}
	require.Len(t, session.lookups, 3)
}

func TestQueryPublicationMetadataPartialPrepareReleasesArgs(t *testing.T) {
	proc := testutil.NewProcess(t)
	tf := &TableFunction{FuncName: plan2.QueryPublicationTablesFunction}
	defer tf.Free(proc, true, nil)
	textType := plan.Type{Id: int32(types.T_text)}
	tf.Args = []*plan.Expr{
		{Typ: textType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "subscription"}}}},
		{Typ: textType, Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: -1}}}},
	}
	memory := proc.Mp().CurrNB()
	require.Error(t, tf.Prepare(proc))
	require.Nil(t, tf.ctr.state)
	require.Empty(t, tf.ctr.executorsForArgs)
	require.Empty(t, tf.ctr.argVecs)
	require.Equal(t, memory, proc.Mp().CurrNB())
}
