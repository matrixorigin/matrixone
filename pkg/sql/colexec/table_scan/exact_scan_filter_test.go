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

package table_scan

import (
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestCompileExactScanFilterAdmission(t *testing.T) {
	typ := types.T_int32.ToType()
	columns := make([]pb.Type, 1, 2)
	columns[0] = pb.Type{Id: int32(typ.Oid)}
	require.Nil(t, compileExactScanFilter([]*pb.Expr{nil}, columns))
	expr := lateTestCompare(t, ">=", 0, 2)
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{expr}, columns))
	mismatch := lateTestCompare(t, ">=", 0, 2)
	mismatch.GetF().Args[1].Typ.Scale = 1
	require.Nil(t, compileExactScanFilter([]*pb.Expr{mismatch}, columns))
	dynamic := lateTestCompare(t, ">=", 0, 2)
	dynamic.GetF().Args[1].Expr = &pb.Expr_P{P: &pb.ParamRef{Pos: 0}}
	require.Nil(t, compileExactScanFilter([]*pb.Expr{dynamic}, columns))
	require.Nil(t, compileExactScanFilter([]*pb.Expr{expr, lateTestCol(0, typ)}, columns))
	// A string column in the scan no longer keeps it off the exact path.
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{expr}, append(columns, pb.Type{Id: int32(types.T_text)})))
	between := lateTestCompare(t, ">=", 0, 2)
	fn, err := function.GetFunctionByName(t.Context(), "between", []types.Type{typ, typ, typ})
	require.NoError(t, err)
	between.GetF().Func = &pb.ObjectRef{ObjName: "between", Obj: fn.GetEncodedOverloadID()}
	between.GetF().Args = append(between.GetF().Args, lateTestCompare(t, "<=", 0, 8).GetF().Args[1])
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{between}, columns))
	withString := append(slices.Clone(columns), pb.Type{Id: int32(types.T_varchar), Width: 10})
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{between}, withString))
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{between, expr}, withString))
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{between, expr}, columns))
	// One BETWEEN takes the exact path only for whole blocks, and only where
	// the reader's own selection serves the other blocks.
	proc := testutil.NewProc(t)
	for _, tc := range []struct {
		filters        []*pb.Expr
		columns        []pb.Type
		account        bool
		exact, whole   bool // the reader's program
		selectsBetween bool // the scan's own, for an ordinary read
	}{
		{[]*pb.Expr{between}, columns, true, true, true, false},
		{[]*pb.Expr{between}, columns, false, false, false, false},
		{[]*pb.Expr{between, expr}, columns, true, true, false, false},
		{[]*pb.Expr{between, expr}, columns, false, true, false, false},
		{[]*pb.Expr{between}, withString, true, false, false, true},
		{[]*pb.Expr{between}, withString, false, false, false, false},
		{[]*pb.Expr{between, expr}, withString, true, true, false, false},
	} {
		scan := &TableScan{Attrs: []string{"a", "s"}[:len(tc.columns)], Types: tc.columns, FilterExprs: tc.filters}
		if tc.account {
			scan.OutputAllocation = proc.Mp()
		}
		scan.prepareReaderFilter(proc)
		request := scan.ctr.readerFilter
		require.Equal(t, tc.exact, request != nil && request.Exact != nil)
		require.Equal(t, tc.whole, request != nil && request.ExactWholeBlocks)
		require.Equal(t, tc.selectsBetween, scan.ctr.between != nil)
		scan.closeExactScan()
	}
	andFn, err := function.GetFunctionByName(t.Context(), "and", []types.Type{types.T_bool.ToType(), types.T_bool.ToType()})
	require.NoError(t, err)
	compound := &pb.Expr{Typ: between.Typ, Expr: &pb.Expr_F{F: &pb.Function{
		Func: &pb.ObjectRef{ObjName: "and", Obj: andFn.GetEncodedOverloadID()},
		Args: []*pb.Expr{between, expr},
	}}}
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{compound}, columns))
	// Two different columns of one type: admitted. The same column, another
	// scale or a varlen column: refused.
	columnPair := func(left, right int32, rightType types.Type) *pb.Expr {
		e := lateTestCompare(t, "<", left, 0)
		e.GetF().Args[1] = lateTestCol(right, rightType)
		return e
	}
	pair := append(columns[:1:1], pb.Type{Id: int32(typ.Oid)})
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{columnPair(0, 1, typ)}, pair))
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{columnPair(0, 1, typ), expr}, pair))
	require.Nil(t, compileExactScanFilter([]*pb.Expr{columnPair(0, 0, typ)}, pair))
	scaled := types.New(types.T_int32, 0, 1)
	require.Nil(t, compileExactScanFilter([]*pb.Expr{columnPair(0, 1, scaled)}, pair))
	text := types.T_varchar.ToType()
	require.Nil(t, compileExactScanFilter([]*pb.Expr{columnPair(0, 1, text)}, append(columns[:1:1], pb.Type{Id: int32(types.T_varchar)})))
	// column IN (constant list) on a byte-compared string column.
	varchar := types.T_varchar.ToType()
	strColumns := []pb.Type{{Id: int32(types.T_varchar)}}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	inList := func(t *testing.T, colType, listType types.Type, values []string, null bool) *pb.Expr {
		list := vector.NewVec(listType, mp)
		defer list.Free(mp)
		for _, v := range values {
			require.NoError(t, vector.AppendBytes(list, []byte(v), false, mp))
		}
		if null {
			require.NoError(t, vector.AppendBytes(list, nil, true, mp))
		}
		data, err := list.MarshalBinary()
		require.NoError(t, err)
		fn, err := function.GetFunctionByName(t.Context(), "in", []types.Type{colType, listType})
		require.NoError(t, err)
		boolType := types.T_bool.ToType()
		// The planner types a constant list as a tuple; its vector carries
		// the string type.
		return &pb.Expr{Typ: plan.MakePlan2Type(&boolType), Expr: &pb.Expr_F{F: &pb.Function{
			Func: &pb.ObjectRef{ObjName: "in", Obj: fn.GetEncodedOverloadID()},
			Args: []*pb.Expr{lateTestCol(0, colType), {
				Typ:  pb.Type{Id: int32(types.T_tuple)},
				Expr: &pb.Expr_Vec{Vec: &pb.LiteralVec{Len: int32(list.Length()), Data: data}},
			}},
		}}}
	}
	require.NotNil(t, compileExactScanFilter([]*pb.Expr{inList(t, varchar, varchar, []string{"MAIL", "SHIP"}, false)}, strColumns))
	require.Nil(t, compileExactScanFilter([]*pb.Expr{inList(t, varchar, varchar, []string{"MAIL"}, true)}, strColumns), "a NULL in the list")
	unicode := varchar
	unicode.Charset = types.CharsetUTF8MB4UnicodeCI
	require.Nil(t, compileExactScanFilter([]*pb.Expr{inList(t, unicode, unicode, []string{"MAIL"}, false)},
		[]pb.Type{{Id: int32(types.T_varchar), Charset: uint32(types.CharsetUTF8MB4UnicodeCI)}}), "a Unicode collation")
	require.Nil(t, compileExactScanFilter([]*pb.Expr{inList(t, varchar, unicode, []string{"MAIL"}, false)}, strColumns),
		"a Unicode collation on the list only")
	char := types.New(types.T_char, 10, 0)
	charIn := compileExactScanFilter([]*pb.Expr{inList(t, char, char, []string{"MAIL", "SHIP"}, false)},
		[]pb.Type{{Id: int32(types.T_char), Width: 10}})
	require.NotNil(t, charIn, "CHAR column IN a CHAR list, as TPC-H Q12 l_shipmode")
	rangeScan := &TableScan{Attrs: []string{"v"}, Types: columns, OutputAllocation: proc.Mp(), FilterExprs: []*pb.Expr{between}}
	t.Cleanup(func() { rangeScan.Free(proc, false, nil) })
	require.NoError(t, rangeScan.Prepare(proc))
	require.NotNil(t, rangeScan.ctr.readerFilter)
	require.NotNil(t, rangeScan.ctr.readerFilter.Exact)
	scan := &TableScan{Attrs: []string{"v"}, Types: columns, FilterExprs: []*pb.Expr{expr}}
	t.Cleanup(func() { scan.Free(proc, false, nil) })
	require.NoError(t, scan.Prepare(proc))
	require.NotNil(t, scan.ctr.readerFilter)
	require.NotNil(t, scan.ctr.readerFilter.Exact)
	require.Equal(t, []int{0}, scan.ctr.earlyColumns)
	scan.Reset(proc, false, nil)
	require.Nil(t, scan.ctr.readerFilter)
	require.NoError(t, scan.Prepare(proc))
	require.NotNil(t, scan.ctr.readerFilter.Exact)

	// A deferred wide payload keeps the deferred schedule and no exact
	// program; a narrow string column is read with the filter column.
	payloadScan := func(payload pb.Type) *TableScan {
		s := &TableScan{Attrs: []string{"v", "payload"}, Types: []pb.Type{columns[0], payload}, FilterExprs: []*pb.Expr{expr}}
		t.Cleanup(func() { s.Free(proc, false, nil) })
		require.NoError(t, s.Prepare(proc))
		return s
	}
	wide := payloadScan(pb.Type{Id: int32(types.T_text)})
	require.Equal(t, []int{1}, wide.ctr.lateColumns)
	require.Equal(t, []int{0}, wide.ctr.earlyColumns)
	require.NotNil(t, wide.ctr.readerFilter)
	require.Nil(t, wide.ctr.readerFilter.Exact, "a deferred TEXT payload must not take the exact loader")
	narrow := payloadScan(pb.Type{Id: int32(types.T_varchar), Width: 10})
	require.Empty(t, narrow.ctr.lateColumns)
	require.Equal(t, []int{0, 1}, narrow.ctr.earlyColumns)
	require.NotNil(t, narrow.ctr.readerFilter.Exact)
}
