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
	"bytes"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func isBetween(e *pb.Expr) bool {
	call := e.GetF()
	if call == nil || call.Func == nil {
		return false
	}
	fid, _ := function.DecodeOverloadID(call.Func.Obj)
	return fid == function.BETWEEN && call.Func.ObjName == "between"
}

func compileExactScanFilter(exprs []*pb.Expr, columns []pb.Type) *objectio.ExactScanFilter {
	if len(exprs) == 0 {
		return nil
	}
	var predicates []objectio.ExactScanPredicate
	var add func(*pb.Expr) bool
	add = func(e *pb.Expr) bool {
		if e == nil {
			return false
		}
		call := e.GetF()
		if call == nil || call.Func == nil {
			return false
		}
		fid, _ := function.DecodeOverloadID(call.Func.Obj)
		if fid == function.AND && call.Func.ObjName == "and" && len(call.Args) == 2 {
			return add(call.Args[0]) && add(call.Args[1])
		}
		if fid == function.IN && call.Func.ObjName == "in" && len(call.Args) == 2 {
			return addStringIn(call.Args[0], call.Args[1], columns, &predicates)
		}
		if fid == function.BETWEEN && call.Func.ObjName == "between" && len(call.Args) == 3 {
			return addComparison(call.Args[0], call.Args[1], objectio.ExactScanGE, columns, &predicates) &&
				addComparison(call.Args[0], call.Args[2], objectio.ExactScanLE, columns, &predicates)
		}
		var op objectio.ExactScanOp
		var name string
		switch fid {
		case function.EQUAL:
			op, name = objectio.ExactScanEQ, "="
		case function.NOT_EQUAL:
			op, name = objectio.ExactScanNE, "<>"
		case function.LESS_THAN:
			op, name = objectio.ExactScanLT, "<"
		case function.LESS_EQUAL:
			op, name = objectio.ExactScanLE, "<="
		case function.GREAT_THAN:
			op, name = objectio.ExactScanGT, ">"
		case function.GREAT_EQUAL:
			op, name = objectio.ExactScanGE, ">="
		default:
			return false
		}
		if call.Func.ObjName != name || len(call.Args) != 2 {
			return false
		}
		if call.Args[0].GetCol() != nil && call.Args[1].GetCol() != nil {
			return addColumnComparison(call.Args[0], call.Args[1], op, columns, &predicates)
		}
		if call.Args[0].GetCol() != nil {
			return addComparison(call.Args[0], call.Args[1], op, columns, &predicates)
		}
		switch op {
		case objectio.ExactScanLT:
			op = objectio.ExactScanGT
		case objectio.ExactScanLE:
			op = objectio.ExactScanGE
		case objectio.ExactScanGT:
			op = objectio.ExactScanLT
		case objectio.ExactScanGE:
			op = objectio.ExactScanLE
		}
		return addComparison(call.Args[1], call.Args[0], op, columns, &predicates)
	}
	for _, e := range exprs {
		if !add(e) {
			return nil
		}
	}
	return objectio.NewExactScanFilter(predicates)
}

// addStringIn admits column IN (constant list) on a CHAR or VARCHAR column
// whose comparison is by bytes: no Unicode collation on either side, and
// trailing spaces removed when either side is CHAR, as the IN operator
// compares (opOperatorStrIn). The planner types the list expression as a
// tuple, so the list's string type is the one its vector carries, the type
// the IN operator reads. Lists with a NULL keep the generic path.
func addStringIn(column, list *pb.Expr, columns []pb.Type, out *[]objectio.ExactScanPredicate) bool {
	col := column.GetCol()
	vec := list.GetVec()
	if col == nil || vec == nil || col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(columns) {
		return false
	}
	typ := columns[col.ColPos]
	byteString := func(oid types.T, charset uint32) bool {
		return (oid == types.T_char || oid == types.T_varchar) &&
			charset <= 255 && !types.IsUnicodeCollation(uint8(charset))
	}
	if !byteString(types.T(typ.Id), typ.Charset) || !byteString(types.T(column.Typ.Id), column.Typ.Charset) ||
		column.Typ.Id != typ.Id {
		return false
	}
	var values vector.Vector
	if err := values.UnmarshalBinary(vec.Data); err != nil || values.Length() == 0 || values.IsConst() {
		return false
	}
	listType := values.GetType()
	if !byteString(listType.Oid, uint32(listType.Charset)) {
		return false
	}
	members := make([][]byte, 0, values.Length())
	for i := 0; i < values.Length(); i++ {
		if values.IsNull(uint64(i)) {
			return false
		}
		members = append(members, bytes.Clone(values.GetBytesAt(i)))
	}
	*out = append(*out, objectio.ExactScanPredicate{
		Column: int(col.ColPos), Type: types.New(types.T(typ.Id), typ.Width, typ.Scale),
		Op: objectio.ExactScanIn, Values: members,
		PadSpace: types.T(typ.Id) == types.T_char || listType.Oid == types.T_char,
	})
	return true
}

// addColumnComparison admits left op right for two different scan columns
// of one supported type and scale, such as l_commitdate < l_receiptdate or
// an edge's src = dst.
func addColumnComparison(left, right *pb.Expr, op objectio.ExactScanOp, columns []pb.Type, out *[]objectio.ExactScanPredicate) bool {
	a, b := left.GetCol(), right.GetCol()
	if a.RelPos != 0 || b.RelPos != 0 || a.ColPos < 0 || b.ColPos < 0 || a.ColPos == b.ColPos ||
		int(a.ColPos) >= len(columns) || int(b.ColPos) >= len(columns) {
		return false
	}
	typ := columns[a.ColPos]
	other := columns[b.ColPos]
	if typ.Id != other.Id || typ.Scale != other.Scale ||
		left.Typ.Id != typ.Id || left.Typ.Scale != typ.Scale || right.Typ.Id != typ.Id || right.Typ.Scale != typ.Scale {
		return false
	}
	// typeswitch:partial column comparisons are exact for DATE and DECIMAL64 only; other decimal and temporal types keep the generic path
	switch types.T(typ.Id) {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_date, types.T_decimal64:
	default:
		return false
	}
	*out = append(*out, objectio.ExactScanPredicate{
		Column: int(a.ColPos), Against: int(b.ColPos), Compare: true,
		Type: types.New(types.T(typ.Id), typ.Width, typ.Scale), Op: op,
	})
	return true
}

func addComparison(column, literal *pb.Expr, op objectio.ExactScanOp, columns []pb.Type, out *[]objectio.ExactScanPredicate) bool {
	if column == nil || literal == nil {
		return false
	}
	col := column.GetCol()
	lit := literal.GetLit()
	if col == nil || col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(columns) || lit == nil || lit.Isnull || lit.Src != nil {
		return false
	}
	typ := columns[col.ColPos]
	if typ.Id != column.Typ.Id || typ.Scale != column.Typ.Scale || typ.Id != literal.Typ.Id || typ.Scale != literal.Typ.Scale {
		return false
	}
	var bits uint64
	switch types.T(typ.Id) {
	case types.T_int8:
		v, ok := lit.Value.(*pb.Literal_I8Val)
		if !ok {
			return false
		}
		bits = uint64(int64(int8(v.I8Val)))
	case types.T_int16:
		v, ok := lit.Value.(*pb.Literal_I16Val)
		if !ok {
			return false
		}
		bits = uint64(int64(int16(v.I16Val)))
	case types.T_int32:
		v, ok := lit.Value.(*pb.Literal_I32Val)
		if !ok {
			return false
		}
		bits = uint64(int64(v.I32Val))
	case types.T_int64:
		v, ok := lit.Value.(*pb.Literal_I64Val)
		if !ok {
			return false
		}
		bits = uint64(v.I64Val)
	case types.T_uint8:
		v, ok := lit.Value.(*pb.Literal_U8Val)
		if !ok {
			return false
		}
		bits = uint64(v.U8Val)
	case types.T_uint16:
		v, ok := lit.Value.(*pb.Literal_U16Val)
		if !ok {
			return false
		}
		bits = uint64(v.U16Val)
	case types.T_uint32:
		v, ok := lit.Value.(*pb.Literal_U32Val)
		if !ok {
			return false
		}
		bits = uint64(v.U32Val)
	case types.T_uint64:
		v, ok := lit.Value.(*pb.Literal_U64Val)
		if !ok {
			return false
		}
		bits = v.U64Val
	case types.T_date:
		v, ok := lit.Value.(*pb.Literal_Dateval)
		if !ok {
			return false
		}
		bits = uint64(int64(v.Dateval))
	case types.T_decimal64:
		v, ok := lit.Value.(*pb.Literal_Decimal64Val)
		if !ok || v.Decimal64Val == nil {
			return false
		}
		bits = uint64(v.Decimal64Val.A)
	default:
		return false
	}
	*out = append(*out, objectio.ExactScanPredicate{Column: int(col.ColPos), Type: types.New(types.T(typ.Id), typ.Width, typ.Scale), Op: op, Value: bits})
	return true
}

func (tableScan *TableScan) prepareReaderFilter(proc *process.Process) {
	tableScan.ctr.readerFilter.FreeMembership(proc.Mp())
	tableScan.ctr.membershipPrepared, tableScan.ctr.membershipApplied = false, false
	tableScan.ctr.domainOnlyReader = false
	tableScan.closeExactScan()
	var program *objectio.ExactScanFilter
	selectable := tableScan.OutputAllocation != nil && !tableScan.ctr.padCharToFullLength
	// Only this filter's ordinary read tests all bounds in one pass too, so it
	// stays the better one for blocks with deleted rows.
	oneBetween := len(tableScan.FilterExprs) == 1 && isBetween(tableScan.FilterExprs[0])
	// The exact loader reads every column before it filters; a scan that
	// defers wide columns (TEXT, BLOB, JSON, wide VARCHAR) keeps its deferred
	// schedule, which reads them only for blocks with surviving rows.
	if len(tableScan.RuntimeFilterExprs) == 0 && !tableScan.ctr.padCharToFullLength &&
		len(tableScan.ctr.lateColumns) == 0 &&
		(!oneBetween || selectable && len(tableScan.Attrs) == len(tableScan.Types)) {
		program = compileExactScanFilter(tableScan.FilterExprs, tableScan.Types)
	}
	if program != nil && oneBetween && slices.ContainsFunc(tableScan.Types, func(typ pb.Type) bool {
		return types.T(typ.Id).ToType().IsVarlen()
	}) {
		// The ordinary read tests both bounds in one pass too, and strings
		// take most of its time and memory. Leave the reading and copying to
		// it, so that both stay as they are, and only select the rows here.
		tableScan.ctr.between, program = objectio.NewExactScanState(program), nil
	}
	if program != nil && len(tableScan.ctr.earlyColumns) == 0 {
		tableScan.ctr.earlyColumns = make([]int, len(tableScan.Types))
		for i := range tableScan.ctr.earlyColumns {
			tableScan.ctr.earlyColumns[i] = i
		}
	}
	// The reader takes a schedule of every column only with an exact program
	// or a selection callback; an Apply-only request must leave late columns.
	// PAD_CHAR_TO_FULL_LENGTH pads before filtering, so it gets neither and
	// stays on the eager path, which pads and filters the whole batch.
	if len(tableScan.ctr.earlyColumns) == 0 && selectable && len(tableScan.ctr.allFilterExecutors) > 0 &&
		len(tableScan.Attrs) == len(tableScan.Types) {
		// Keep the eager path's all-column schedule. Scoped filtering may
		// still avoid intermediate copies when publication requires owned data.
		tableScan.ctr.earlyColumns = make([]int, len(tableScan.Types))
		for i := range tableScan.ctr.earlyColumns {
			tableScan.ctr.earlyColumns[i] = i
		}
	}
	if len(tableScan.ctr.earlyColumns) == 0 {
		tableScan.ctr.readerFilter = nil
		return
	}
	tableScan.ctr.readerFilter = tableScan.newReaderFilter(proc, tableScan.OutputAllocation, program)
	tableScan.ctr.readerFilter.ExactWholeBlocks = oneBetween
	if selectable {
		tableScan.setReaderSelect(proc)
	}
}

// newReaderFilter builds the request that runs the scan's filters, if any, in
// the reader.
func (tableScan *TableScan) newReaderFilter(
	proc *process.Process, output *mpool.MPool, program *objectio.ExactScanFilter,
) *engine.ReaderFilterRequest {
	return &engine.ReaderFilterRequest{
		Apply: func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
			return tableScan.applyReaderFilter(proc, bat, loaded)
		},
		OutputAllocation: output,
		Exact:            objectio.NewExactScanState(program),
		Observe: func(stats objectio.ExactScanStats) {
			if stats.InputRows > 0 {
				op := tableScan.OpAnalyzer.GetOpStats()
				if !tableScan.ctr.membershipApplied {
					tableScan.OpAnalyzer.InputBlock()
					op.InputRows += int64(stats.InputRows)
				}
				op.InputSize += stats.InputBytes
				op.ScanBytes += stats.InputBytes
			}
			if tableScan.ctr.buf != nil {
				tableScan.ctr.maxAllocSize = max(tableScan.ctr.maxAllocSize, tableScan.ctr.buf.Size())
			}
			tableScan.ctr.filterReadMetrics = true
			tableScan.ctr.filterLateMaterialized = false
		},
	}
}

func (tableScan *TableScan) setReaderSelect(proc *process.Process) {
	tableScan.ctr.readerFilter.Select = func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
		return tableScan.selectReaderFilter(proc, bat, loaded)
	}
}

// closeExactScan closes the exact program's state, including one parked while
// a reader membership is live.
func (tableScan *TableScan) closeExactScan() {
	if tableScan.ctr.readerFilter != nil {
		tableScan.ctr.readerFilter.Exact.Close()
	}
	tableScan.ctr.parkedExact.Close()
	tableScan.ctr.parkedExact = nil
	tableScan.ctr.between.Close()
	tableScan.ctr.between = nil
}
