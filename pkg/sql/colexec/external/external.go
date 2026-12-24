// Copyright 2022 Matrix Origin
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

package external

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/geo"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/crt"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var (
	OneBatchMaxRow   = int(options.DefaultBlockMaxRows)
	S3ParallelMaxnum = 10
)

const opName = "external"

func (external *External) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": external output")
}

func (external *External) OpType() vm.OpType {
	return vm.External
}

// UsesMemoryInput is shared with compiler admission. The physical CSV reader
// has a source allocation table. JSONLINE also parses and constructs fields
// through transJson*, whose conversion scratch/expansion has no complete input
// contract here; it retains legacy execution alongside Parquet/result scans.
func (external *External) UsesMemoryInput() bool {
	_, ok := external.memoryInputParam()
	return ok
}

func (external *External) memoryInputParam() (*tree.ExternParam, bool) {
	if external == nil || external.Es == nil {
		return nil, false
	}
	if external.Es.ForeignScan != nil || external.Es.DatastreamScan != nil || external.Es.KafkaScan != nil || external.Es.ErrorMode.Tolerate || external.Es.ErrorMode.WantLine {
		return nil, false
	}
	param := external.Es.Extern
	if param == nil {
		param = &tree.ExternParam{}
		if json.Unmarshal([]byte(external.Es.CreateSql), param) != nil {
			return nil, false
		}
		if plan2.InitS3Param(param) != nil {
			return nil, false
		}
	}
	if param.ExternType == int32(plan.ExternType_RESULT_SCAN) || param.Format != tree.CSV || len(external.Es.Attrs) > len(external.Es.Cols) {
		return nil, false
	}
	for i, attr := range external.Es.Attrs {

		// getFieldFromLine substitutes a filename for this synthetic column.
		// Its length is unrelated to the bounded raw record, so that source
		// cannot claim the CSV allocation table without a separate path bound.
		if catalog.ContainExternalHidenCol(attr.ColName) || external.Es.Cols[i] == nil ||
			attr.ColIndex < 0 || int(attr.ColIndex) >= len(external.Es.Attrs) || attr.ColFieldIndex < 0 {
			return nil, false
		}
		col := external.Es.Cols[attr.ColIndex]
		if col == nil || isExternalErrorAttr(attr, external.Es.Cols) ||
			attr.ColName == catalog.ExternalFileLine && col.ColId == catalog.ExternalFileLineColId {
			return nil, false
		}
		// Geometry normalization builds parsed coordinate trees and WKB. Its
		// expansion is outside the CSV allocation contract.
		oid := types.T(external.Es.Cols[i].Typ.Id)
		if oid == types.T_geometry || oid == types.T_geometry32 {
			return nil, false
		}

	}
	return param, true
}

// MemoryInputSchema describes the physical vectors allocated by Prepare before
// any fused projection. ParallelLoad reads raw VARCHAR except for the vector
// types that 4.2 decodes directly. Keep the same makeType owner as Prepare.
func (external *External) MemoryInputSchema() ([]types.Type, bool) {
	param, ok := external.memoryInputParam()
	if !ok {
		return nil, false
	}
	parallelLoad := external.Es.ParallelLoad && param.Format != tree.PARQUET
	schema := make([]types.Type, len(external.Es.Attrs))
	for i := range schema {
		typ := &external.Es.Cols[i].Typ
		schema[i] = makeType(typ, parallelLoad && !readsStoredEnumSet(param, typ))
	}
	return schema, true
}

func (external *External) Prepare(proc *process.Process) error {
	_, span := trace.Start(proc.Ctx, "ExternalPrepare")
	defer span.End()

	if external.OpAnalyzer == nil {
		external.OpAnalyzer = process.NewAnalyzer(external.GetIdx(), external.IsFirst, external.IsLast, "external")
	} else {
		external.OpAnalyzer.Reset()
	}

	param := external.Es
	param.enumMembers = nil
	if err := param.initEnumMembers(); err != nil {
		return err
	}
	if proc.GetLim().MaxMsgSize == 0 {
		param.maxBatchSize = uint64(morpc.GetMessageSize())
	} else {
		param.maxBatchSize = proc.GetLim().MaxMsgSize
	}
	param.maxBatchSize = uint64(float64(param.maxBatchSize) * 0.6)

	if param.Extern == nil {
		if param.ForeignScan != nil {
			// Same rationale as datastream below: no file-backed ExternParam,
			// CreateSql is the foreign envelope, not JSON.
			param.Extern = ForeignExternParam(param.ForeignScan.Kind)
		} else if param.DatastreamScan != nil {
			// A datastream scan has no file-backed ExternParam; its CreateSql is
			// the datastream envelope, not JSON.  Rebuild the synthetic param
			// (remote-run decode arrives here with Extern == nil).
			param.Extern = DatastreamExternParam()
		} else if param.KafkaScan != nil {
			// Same rationale: CreateSql is the kafka envelope, not JSON.
			param.Extern = KafkaExternParam(param.KafkaScan)
		} else {
			param.Extern = &tree.ExternParam{}
			if err := json.Unmarshal([]byte(param.CreateSql), param.Extern); err != nil {
				return err
			}
			if err := plan2.InitS3Param(param.Extern); err != nil {
				return err
			}
			param.Extern.FileService = proc.Base.FileService
		}
	} else {
		// Parallel readers share the plan options, but each installs its own I/O context.
		opts := *param.Extern
		param.Extern = &opts
	}
	if param.ForeignScan != nil && param.ForeignScan.Kind == foreignScanKindESQL {
		param.ESQLTemporalUTC = true
	}
	if !loadFormatIsValid(param.Extern) {
		return moerr.NewNYIf(proc.Ctx, "load format '%s'", param.Extern.Format)
	}
	prepared := false
	acquired := false
	defer func() {
		if !prepared && acquired {
			external.Free(proc, true, nil)
		}
	}()
	if external.inputLease == nil && proc.Base.ImportMemory != nil && external.UsesMemoryInput() {
		lease, err := proc.Base.ImportMemory.AcquireInput(proc.Ctx)
		if err != nil {
			return err
		}
		external.inputLease = lease
		acquired = lease != nil
	}
	if param.Extern.ExternType == int32(plan.ExternType_LOAD) &&
		(param.Extern.Parallel || param.Extern.ParallelLoadRequested) {
		param.LoadEmptyNumericAsZero = true
	}

	// File list check
	if len(param.FileList) == 0 && param.Extern.ScanType != tree.INLINE {
		logutil.Warnf("no such file '%s'", param.Extern.Filepath)
		param.Fileparam.End = true
	}
	param.Fileparam.FileCnt = len(param.FileList)
	// INLINE mode has no FileList, set FileCnt=1 as virtual single file
	if param.Extern.ScanType == tree.INLINE {
		param.Fileparam.FileCnt = 1
	}
	param.Ctx = proc.Ctx
	if param.Extern.ScanType != tree.INLINE && !param.Extern.Local && param.ForeignScan == nil {
		param.Ctx = process.SQLFileAccessContext(proc.Ctx, proc)
	}
	param.Extern.Ctx = param.Ctx
	param.addParquetProfile(icebergParquetProfileStats(param))

	// Filter public preprocessing
	if param.Filter == nil {
		param.Filter = &FilterParam{}
	}
	name2ColIndex := make(map[string]int32, len(param.Cols))
	for i, col := range param.Cols {
		name2ColIndex[col.Name] = int32(i)
	}
	tableDef := &plan.TableDef{Name2ColIndex: name2ColIndex}
	param.Filter.columnMap, _, _, _ = plan2.GetColumnsByExpr(
		param.Filter.FilterExpr, tableDef)

	// Deep copy FilterExpr + one-time AssignAuxIdForExpr
	if param.Filter.FilterExpr != nil {
		param.Filter.FilterExpr = plan2.DeepCopyExpr(param.Filter.FilterExpr)
		param.Filter.AuxIdCnt = plan2.AssignAuxIdForExpr(param.Filter.FilterExpr, 0)
	} else {
		param.Filter.AuxIdCnt = 0
	}

	// Defensive close old reader
	if external.reader != nil {
		logutil.Debugf("external Prepare: closing leftover reader from previous execution")
		external.reader.Close()
		external.reader = nil
		external.fileOpened = false
	}

	// Error-mode columns are resolved from the pruned attribute list before any
	// reader is built, so every reader sees the same decision.
	resolveExternalErrorMode(param)

	// Create reader (single dispatch point)
	switch {
	case param.ForeignScan != nil:
		external.reader = NewForeignScanReader(param)
	case param.DatastreamScan != nil:
		external.reader = NewDataStreamReader(param)
	case param.KafkaScan != nil:
		external.reader = NewKafkaReader(param)
	case param.Extern.ExternType == int32(plan.ExternType_RESULT_SCAN):
		external.reader = NewZonemapReader(param, proc)
	case param.Extern.Format == tree.PARQUET:
		external.reader = NewParquetReader(param, proc)
	default:
		r, err := NewCsvReader(param, proc)
		if err != nil {
			return err
		}
		external.reader = r
	}
	if err := external.prepareIcebergDeleteApply(proc); err != nil {
		return err
	}

	// Projection init
	if external.ProjectList != nil {
		err := external.PrepareProjection(proc)
		if err != nil {
			return err
		}
	}
	if external.ctr.buf == nil {
		attrs := make([]string, len(param.Attrs))
		for i, attr := range param.Attrs {
			attrs[i] = attr.ColName
		}
		external.ctr.buf = batch.NewOffHeap(attrs)
		flag := param.ParallelLoad
		if param.Extern.Format == tree.PARQUET {
			flag = false
		}
		//alloc space for vector
		for i := range param.Attrs {
			colType := &param.Cols[i].Typ
			typ := makeType(colType, flag && !readsStoredEnumSet(param.Extern, colType))
			external.ctr.buf.Vecs[i] = vector.NewOffHeapVecWithType(typ)
		}
	}
	prepared = true
	return nil
}

func (external *External) checkLoadLockTableBinds(proc *process.Process) error {
	param := external.Es
	if param == nil ||
		param.Extern == nil ||
		param.Extern.ExternType != int32(plan.ExternType_LOAD) {
		return nil
	}

	txnOp := proc.GetTxnOperator()
	if txnOp == nil {
		return nil
	}
	return txnOp.CheckLockTableBinds(proc.Ctx)
}

func (external *External) Call(proc *process.Process) (vm.CallResult, error) {
	t := time.Now()
	ctx, span := trace.Start(proc.Ctx, "ExternalCall")
	t1 := time.Now()

	analyzer := external.OpAnalyzer
	param := external.Es
	defer func() {
		analyzer.AddScanTime(t1)
		param.flushParquetProfile(analyzer)
		span.End()
		v2.TxnStatementExternalScanDurationHistogram.Observe(time.Since(t).Seconds())
	}()

	result := vm.NewCallResult()
	if param.Fileparam.End {
		result.Status = vm.ExecStop
		return result, nil
	}

	// "Open file loop": skip empty files, find next non-empty file
	for !external.fileOpened {
		// INLINE mode has no FileList, skip file pointer advancement
		if param.Extern.ScanType != tree.INLINE {
			if param.Fileparam.FileIndex >= len(param.FileList) {
				param.Fileparam.End = true
				break
			}
			param.Fileparam.Filepath = param.FileList[param.Fileparam.FileIndex]
			param.Fileparam.FileIndex++
		}

		fileEmpty, err := external.reader.Open(param, proc)
		if err != nil {
			external.reader.Close()
			external.fileOpened = false
			param.Fileparam.End = true
			return result, err
		}
		if fileEmpty {
			external.reader.Close()
			external.finishCurrentFile(param)
			if param.Fileparam.End {
				break
			}
			continue
		}
		external.fileOpened = true
	}

	// All files processed (including all-empty case)
	if param.Fileparam.End && !external.fileOpened {
		result.Status = vm.ExecStop
		return result, nil
	}

	if err := external.checkLoadLockTableBinds(proc); err != nil {
		return result, err
	}

	if external.ctr.buf != nil {
		external.ctr.buf.CleanOnlyData()
	}

	fileFinished, err := external.reader.ReadBatch(ctx, external.ctr.buf, proc, analyzer)
	if err != nil {
		external.reader.Close()
		external.fileOpened = false
		param.Fileparam.End = true
		return result, err
	}
	if external.ctr.buf != nil && external.ctr.buf.RowCount() > 0 {
		if err := external.applyIcebergDeletes(ctx, external.ctr.buf, proc); err != nil {
			external.reader.Close()
			external.fileOpened = false
			param.Fileparam.End = true
			return result, err
		}
	}

	if fileFinished {
		external.reader.Close()
		external.finishCurrentFile(param)
	}

	analyzer.Input(external.ctr.buf)

	result.Batch = external.ctr.buf
	if external.ctr.buf != nil {
		external.ctr.maxAllocSize = max(external.ctr.maxAllocSize, external.ctr.buf.Size())
		param.addParquetProfile(process.ParquetProfileStats{PeakBatchBytes: int64(external.ctr.buf.Size())})
		result.Batch.ShuffleIDX = int32(param.Idx)
	}

	return result, nil
}

// finishCurrentFile handles unified file completion.
func (external *External) finishCurrentFile(param *ExternalParam) {
	external.fileOpened = false
	param.Fileparam.FileFin++
	if param.Fileparam.FileFin >= param.Fileparam.FileCnt {
		param.Fileparam.End = true
	}
}

func isFileLevelColumn(node *plan.Node, col *plan.ColRef) bool {
	if node == nil || node.TableDef == nil || node.ExternScan == nil || col == nil {
		return false
	}

	colPos := int(col.ColPos)
	if colPos < 0 || colPos >= len(node.TableDef.Cols) || colPos != len(node.TableDef.Cols)-1 {
		return false
	}
	// Two hidden trailing columns exist: __mo_filepath on ordinary external
	// tables and __mo_query on ESQL/SQL foreign tables. Either one is the
	// "file-level" column of its scan (the query text plays the file-name
	// role for foreign tables).
	switch node.TableDef.Cols[colPos].Name {
	case catalog.ExternalFilePath:
		return node.TableDef.Cols[colPos].ColId == catalog.ExternalFilePathColId
	case catalog.ExternalQuery:
		return node.TableDef.Cols[colPos].ColId == catalog.ExternalQueryColId
	}
	return false
}

func isSafeFileLevelFunction(fn *plan.Function) bool {
	ref := fn.GetFunc()
	if ref == nil || function.MayWarnOnIntegerCast(fn) {
		return false
	}
	overload, exists := function.GetFunctionByIdWithoutError(ref.Obj)
	if !exists {
		return false
	}
	// last_kafka_message_id is realTimeRelated (never constant-folded into a
	// cached plan) but is deterministic WITHIN one compile on the session CN —
	// it reads session state. Allowing it here is what makes server-side
	// exactly-once chaining work:
	//   where __mo_read_start_id = last_kafka_message_id()
	functionID, _ := function.DecodeOverloadID(ref.Obj)
	if functionID == function.LAST_KAFKA_MESSAGE_ID {
		return true
	}
	if overload.IsRealTimeRelated() {
		return false
	}
	if !overload.CannotFold() && !overload.HasRowScopedDiagnostics() {
		return true
	}

	// mo_log_date is marked volatile to prevent ordinary constant folding, but
	// it is a deterministic transform of __mo_filepath and is the established
	// file-pruning primitive. Other volatile functions (for example rand) are
	// row-dependent and must remain at row level.
	return functionID == function.MO_LOG_DATE
}

func classifyFileLevelColumns(node *plan.Node, expr *plan.Expr) (hasFileLevelColumn, hasUnsupportedColumn bool) {
	if expr == nil {
		return false, false
	}

	switch typedExpr := expr.Expr.(type) {
	case *plan.Expr_Col:
		if typedExpr.Col == nil {
			return false, true
		}
		if isFileLevelColumn(node, typedExpr.Col) {
			return true, false
		}
		return false, true
	case *plan.Expr_F:
		if typedExpr.F == nil || typedExpr.F.Func == nil {
			return false, true
		}
		if !isSafeFileLevelFunction(typedExpr.F) {
			return false, true
		}
		for _, arg := range typedExpr.F.Args {
			hasFileLevel, hasUnsupported := classifyFileLevelColumns(node, arg)
			hasFileLevelColumn = hasFileLevelColumn || hasFileLevel
			hasUnsupportedColumn = hasUnsupportedColumn || hasUnsupported
		}
		return hasFileLevelColumn, hasUnsupportedColumn
	case *plan.Expr_List:
		if typedExpr.List == nil {
			return false, false
		}
		for _, item := range typedExpr.List.List {
			hasFileLevel, hasUnsupported := classifyFileLevelColumns(node, item)
			hasFileLevelColumn = hasFileLevelColumn || hasFileLevel
			hasUnsupportedColumn = hasUnsupportedColumn || hasUnsupported
		}
		return hasFileLevelColumn, hasUnsupportedColumn
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T,
		*plan.Expr_Max, *plan.Expr_Vec, *plan.Expr_Fold:
		return false, false
	default:
		return false, true
	}
}

func isFileLevelFilter(node *plan.Node, expr *plan.Expr) bool {
	if expr == nil {
		return false
	}

	functionExpr, ok := expr.Expr.(*plan.Expr_F)
	if !ok || functionExpr.F == nil || functionExpr.F.Func == nil {
		return false
	}
	if !isSafeFileLevelFunction(functionExpr.F) {
		return false
	}
	if functionExpr.F.Func.ObjName == "or" {
		if len(functionExpr.F.Args) == 0 {
			return false
		}
		for _, arg := range functionExpr.F.Args {
			if !isFileLevelFilter(node, arg) {
				return false
			}
		}
		return true
	}

	hasFileLevelColumn, hasUnsupportedColumn := classifyFileLevelColumns(node, expr)
	return hasFileLevelColumn && !hasUnsupportedColumn
}

func makeFilepathBatch(node *plan.Node, proc *process.Process, fileList []string) (bat *batch.Batch, err error) {
	num := len(node.TableDef.Cols)
	bat = &batch.Batch{
		Attrs: make([]string, num),
		Vecs:  make([]*vector.Vector, num),
	}

	mp := proc.GetMPool()
	for i := 0; i < num; i++ {
		bat.Attrs[i] = node.TableDef.Cols[i].Name
		if i == num-1 && (catalog.ContainExternalHidenCol(bat.Attrs[i]) ||
			catalog.IsForeignQueryCol(bat.Attrs[i], node.TableDef.Cols[i].ColId)) {
			typ := types.T_varchar.ToType()
			bat.Vecs[i], err = proc.AllocVectorOfRows(typ, len(fileList), nil)
			if err != nil {
				bat.Clean(mp)
				return nil, err
			}

			for j := 0; j < len(fileList); j++ {
				if err = vector.SetStringAt(bat.Vecs[i], j, fileList[j], mp); err != nil {
					bat.Clean(mp)
					return nil, err
				}
			}
		}
	}
	bat.SetRowCount(len(fileList))
	return bat, nil
}

func filterByAccountAndFilename(ctx context.Context, node *plan.Node, proc *process.Process, fileList []string, fileSize []int64) ([]string, []int64, []*plan.Expr, error) {
	_, span := trace.Start(ctx, "filterByAccountAndFilename")
	defer span.End()
	filterList := make([]*plan.Expr, 0)
	filterList2 := make([]*plan.Expr, 0)
	for i := 0; i < len(node.FilterList); i++ {
		if isFileLevelFilter(node, node.FilterList[i]) {
			filterList = append(filterList, node.FilterList[i])
		} else {
			filterList2 = append(filterList2, node.FilterList[i])
		}
	}
	if len(filterList) == 0 {
		return fileList, fileSize, filterList2, nil
	}
	bat, err := makeFilepathBatch(node, proc, fileList)
	if err != nil {
		return nil, nil, nil, err
	}
	defer bat.Clean(proc.Mp())
	filter := colexec.RewriteFilterExprList(filterList)

	executor, err := colexec.NewExpressionExecutor(proc, filter)
	if err != nil {
		return nil, nil, nil, err
	}
	defer executor.Free()
	vec, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
	if err != nil {
		return nil, nil, nil, err
	}

	fileListTmp := make([]string, 0)
	fileSizeTmp := make([]int64, 0)
	for i := 0; i < len(fileList); i++ {
		valuePos := i
		if vec.IsConst() {
			valuePos = 0
		}
		if !vec.GetNulls().Contains(uint64(valuePos)) && vector.GetFixedAtWithTypeCheck[bool](vec, i) {
			fileListTmp = append(fileListTmp, fileList[i])
			fileSizeTmp = append(fileSizeTmp, fileSize[i])
		}
	}
	return fileListTmp, fileSizeTmp, filterList2, nil
}

func FilterFileList(ctx context.Context, node *plan.Node, proc *process.Process, fileList []string, fileSize []int64) ([]string, []int64, []*plan.Expr, error) {
	return filterByAccountAndFilename(ctx, node, proc, fileList, fileSize)
}

func readFile(param *ExternalParam, proc *process.Process) (io.ReadCloser, error) {
	var fileOffsets []int64
	var fileSizeMax int64 = math.MaxInt64
	if param.Extern.ScanType == tree.INLINE || param.Extern.Local {
		return crt.GetIOReadCloser(proc, param.Extern, param.Extern.Data, fileOffsets, fileSizeMax)
	}

	// adjust read offset for parallel load.
	if 2*param.Idx >= len(param.FileOffsetTotal[param.Fileparam.FileIndex-1].Offset) {
		return nil, nil
	}
	param.FileOffset = param.FileOffsetTotal[param.Fileparam.FileIndex-1].Offset[2*param.Idx : 2*param.Idx+2]
	fileOffsets = param.FileOffset
	fileSizeMax = param.FileSize[param.Fileparam.FileIndex-1]

	return crt.GetIOReadCloser(proc, param.Extern, param.Fileparam.Filepath, fileOffsets, fileSizeMax)
}

// At a valid JSON record boundary a closing container can be followed by
// another opening container without a comma. Inside a container JSON requires
// a separator, and a string cannot contain a raw newline. Neither a newline
// alone nor a complete-looking nested object proves a safe cut.
func jsonLineBoundary(data []byte) int {
	for start := 0; start < len(data); {
		n := bytes.IndexByte(data[start:], '\n')
		if n < 0 {
			break
		}
		left := bytes.TrimRight(data[start:start+n], " \t\r")
		start += n + 1
		if len(left) == 0 || (left[len(left)-1] != '}' && left[len(left)-1] != ']') {
			continue
		}
		right := bytes.TrimLeft(data[start:], " \t\r\n")
		if len(right) > 0 && (right[0] == '{' || right[0] == '[') {
			return start
		}
	}
	return 0
}

// Bound planning I/O independently of file size. If the window cannot prove
// a boundary, leave the range intact. The next nominal split is independent.
func probeJSONLine(ctx context.Context, fs fileservice.ETLFileService, path string, offset, span int64) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	// One range request per proposed cut, at most 1 MiB per 128 MiB of input.
	size := min(span, 1<<20)
	vec := fileservice.IOVector{
		FilePath: path,
		Policy:   fileservice.SkipAllCache,
		Entries:  []fileservice.IOEntry{{Offset: offset, Size: size}},
	}
	if err := fs.Read(ctx, &vec); err != nil {
		vec.ReleaseReadResultOnError()
		return 0, err
	}
	defer vec.Release()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	data := vec.Entries[0].Data
	if int64(len(data)) != size {
		return 0, io.ErrUnexpectedEOF
	}
	return int64(jsonLineBoundary(data)), nil
}

// The boundary proof needs the raw JSON text and physical LF or CRLF lines.
func canSplitJSONLines(param *tree.ExternParam) bool {
	if plan2.GetCSVComment(param) != "" {
		return false
	}
	if param.Tail == nil || param.Tail.Lines == nil {
		return true
	}
	lines := param.Tail.Lines
	if lines.StartingBy != "" {
		return false
	}
	return lines.TerminatedBy == nil || lines.TerminatedBy.Value == "" ||
		lines.TerminatedBy.Value == "\n" || lines.TerminatedBy.Value == "\r\n"
}

func ReadFileOffset(param *tree.ExternParam, mcpu int, fileSize int64, visibleCols []*plan.ColDef, adjustEnum bool) ([]int64, error) {
	if crt.GetCompressType(param.CompressType, param.Filepath) != tree.NOCOMPRESS {
		ctx := param.Ctx
		if ctx == nil {
			ctx = context.Background()
		}
		return nil, moerr.NewInvalidInputf(ctx, "parallel read is not supported for compressed file %s", param.Filepath)
	}
	if param.Format == tree.JSONLINE && (mcpu <= 1 || fileSize-param.FileStartOff < int64(mcpu) || !canSplitJSONLines(param)) {
		return []int64{param.FileStartOff, -1}, nil
	}

	fs, readPath, err := plan2.GetForETLWithType(param, param.Filepath)
	if err != nil {
		return nil, err
	}
	var r io.ReadCloser
	vec := fileservice.IOVector{
		FilePath: readPath,
		Policy:   fileservice.SkipAllCache,
		Entries: []fileservice.IOEntry{
			0: {
				Offset:            0,
				Size:              -1,
				ReadCloserForRead: &r,
			},
		},
	}

	// Each confirmed cut ends one half-open range and starts the next.
	ranges := []int64{param.FileStartOff}
	batchSize := (fileSize - param.FileStartOff) / int64(mcpu)

	for i := 1; i < mcpu; i++ {
		if param.Format == tree.JSONLINE {
			guess := param.FileStartOff + int64(i)*batchSize
			tail, err := probeJSONLine(param.Ctx, fs, readPath, guess, batchSize)
			if err != nil {
				return nil, err
			}
			if tail > 0 {
				ranges = append(ranges, guess+tail, guess+tail)
			}
			continue
		}
		vec.Entries[0].Offset = ranges[len(ranges)-1] + batchSize
		if vec.Entries[0].Offset >= fileSize {
			break
		}
		if err = fs.Read(param.Ctx, &vec); err != nil {
			return nil, err
		}
		tailSize, err := getTailSize(param, visibleCols, r, adjustEnum)
		if err != nil {
			break
		}
		cut := vec.Entries[0].Offset + tailSize
		ranges = append(ranges, cut, cut)
	}
	return append(ranges, -1), nil
}

func getTailSize(param *tree.ExternParam, cols []*plan.ColDef, r io.ReadCloser, adjustEnum bool) (int64, error) {
	if param.Strict {
		return getTailSizeStrict(param, cols, r, adjustEnum)
	} else {
		return getTailSizeNoStrict(r), nil
	}
}

func getTailSizeNoStrict(r io.ReadCloser) int64 {
	r2 := bufio.NewReader(r)
	line, _ := r2.ReadString('\n')
	return int64(len(line))
}

func getTailSizeStrict(param *tree.ExternParam, cols []*plan.ColDef, r io.ReadCloser, adjustEnum bool) (int64, error) {
	enumMembers, err := decodeExternalEnumMembers(cols)
	if err != nil {
		return 0, err
	}
	bufR := bufio.NewReader(r)
	// ensure the first character is not field quote symbol
	quoteByte := byte('"')
	if param.Tail.Fields != nil {
		if enclosed := param.Tail.Fields.EnclosedBy; enclosed != nil && enclosed.Value != 0 {
			quoteByte = enclosed.Value
		}
	}
	skipCount := int64(0)
	for {
		ch, err := bufR.ReadByte()
		if err != nil {
			return 0, err
		}
		if ch != quoteByte {
			err = bufR.UnreadByte()
			if err != nil {
				return 0, err
			}
			break
		}
		skipCount++
	}
	csvReader, err := newCSVParserFromReader(param, bufR)
	if err != nil {
		return 0, err
	}
	var fields []csvparser.Field
	for {
		fields, err = csvReader.Read(fields)
		if err != nil {
			return 0, err
		}
		if len(fields) < len(cols) {
			continue
		}
		if isLegalLineWithEnums(param, cols, fields, enumMembers, adjustEnum) {
			return csvReader.Pos() + skipCount, nil
		}
	}
}

func isLegalLine(param *tree.ExternParam, cols []*plan.ColDef, fields []csvparser.Field) bool {
	members, err := decodeExternalEnumMembers(cols)
	return err == nil && isLegalLineWithEnums(param, cols, fields, members, false)
}

func isLegalLineWithEnums(param *tree.ExternParam, cols []*plan.ColDef, fields []csvparser.Field, enumMembers []types.EnumMembers, adjustEnum bool) bool {
	for idx, col := range cols {
		field := fields[idx]
		id := types.T(col.Typ.Id)
		isSet := types.IsSetType(id, col.Typ.Enumvalues, col.Typ.EnumCollation)
		storedSet := param.SetAsBitmap && isSet
		// T_bit carries raw bytes (parsed byte-by-byte, not as text), so
		// whitespace bytes are data and must not be trimmed.
		if !isSet && id != types.T_char && id != types.T_varchar && id != types.T_json &&
			id != types.T_binary && id != types.T_varbinary && id != types.T_blob && id != types.T_text && id != types.T_datalink &&
			id != types.T_bit && id != types.T_enum {
			field.Val = strings.TrimSpace(field.Val)
		}
		isNullOrEmpty := field.IsNull || (getNullFlag(param.NullMap, col.Name, field.Val))
		if !isSet && id != types.T_char && id != types.T_varchar &&
			id != types.T_binary && id != types.T_varbinary && id != types.T_json && id != types.T_blob && id != types.T_text && id != types.T_datalink && id != types.T_enum {
			isNullOrEmpty = isNullOrEmpty || len(field.Val) == 0
		}
		if isNullOrEmpty {
			continue
		}
		switch id {
		case types.T_bool:
			_, err := types.ParseBool(field.Val)
			if err != nil {
				return false
			}

		case types.T_bit:
			if len(field.Val) > 8 {
				return false
			}
			width := col.Typ.Width
			var val uint64
			for i := 0; i < len(field.Val); i++ {
				val = (val << 8) | uint64(field.Val[i])
			}
			if val > uint64(1<<width-1) {
				return false
			}
		case types.T_int8:
			_, err := strconv.ParseInt(field.Val, 10, 8)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return false
				}
				f, err := strconv.ParseFloat(field.Val, 64)
				if err != nil || f < math.MinInt8 || f > math.MaxInt8 {
					return false
				}
			}
		case types.T_int16:
			_, err := strconv.ParseInt(field.Val, 10, 16)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return false
				}
				f, err := strconv.ParseFloat(field.Val, 64)
				if err != nil || f < math.MinInt16 || f > math.MaxInt16 {
					return false
				}
			}
		case types.T_int32:
			_, err := strconv.ParseInt(field.Val, 10, 32)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return false
				}
				f, err := strconv.ParseFloat(field.Val, 64)
				if err != nil || f < math.MinInt32 || f > math.MaxInt32 {
					return false
				}
			}
		case types.T_int64:
			_, err := strconv.ParseInt(field.Val, 10, 64)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return false
				}
				f, err := strconv.ParseFloat(field.Val, 64)
				if err != nil || f < math.MinInt64 || f > math.MaxInt64 {
					return false
				}
			}
		case types.T_uint8:
			_, err := strconv.ParseUint(field.Val, 10, 8)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return false
				}
				f, err := strconv.ParseFloat(field.Val, 64)
				if err != nil || f < 0 || f > math.MaxUint8 {
					return false
				}
			}
		case types.T_uint16:
			_, err := strconv.ParseUint(field.Val, 10, 16)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return false
				}
				f, err := strconv.ParseFloat(field.Val, 64)
				if err != nil || f < 0 || f > math.MaxUint16 {
					return false
				}
			}
		case types.T_uint32:
			_, err := strconv.ParseUint(field.Val, 10, 32)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return false
				}
				f, err := strconv.ParseFloat(field.Val, 64)
				if err != nil || f < 0 || f > math.MaxUint32 {
					return false
				}
			}
		case types.T_uint64:
			if isSet {
				_, err := parseExternalSet(&col.Typ, field.Val, storedSet)
				if err != nil {
					return false
				}
			} else {
				_, err := strconv.ParseUint(field.Val, 10, 64)
				if err != nil {
					if errors.Is(err, strconv.ErrRange) {
						return false
					}
					f, err := strconv.ParseFloat(field.Val, 64)
					if err != nil || f < 0 || f > math.MaxUint64 {
						return false
					}
				}
			}
		case types.T_float32:
			// origin float32 data type
			if col.Typ.Scale < 0 || col.Typ.Width == 0 {
				_, err := strconv.ParseFloat(field.Val, 32)
				if err != nil {
					return false
				}
			} else {
				_, err := types.ParseDecimal128(field.Val, col.Typ.Width, col.Typ.Scale)
				if err != nil {
					return false
				}
			}
		case types.T_float64:
			// origin float64 data type
			if col.Typ.Scale < 0 || col.Typ.Width == 0 {
				_, err := strconv.ParseFloat(field.Val, 64)
				if err != nil {
					return false
				}
			} else {
				_, err := types.ParseDecimal128(field.Val, col.Typ.Width, col.Typ.Scale)
				if err != nil {
					return false
				}

			}
		case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
			continue
		case types.T_array_float32:
			_, err := types.StringToArrayToBytes[float32](field.Val)
			if err != nil {
				return false
			}
		case types.T_array_float64:
			_, err := types.StringToArrayToBytes[float64](field.Val)
			if err != nil {
				return false
			}
		case types.T_array_bf16:
			_, err := types.StringToArrayToBytes[types.BF16](field.Val)
			if err != nil {
				return false
			}
		case types.T_array_float16:
			_, err := types.StringToArrayToBytes[types.Float16](field.Val)
			if err != nil {
				return false
			}
		case types.T_array_int8:
			_, err := types.StringToArrayToBytes[int8](field.Val)
			if err != nil {
				return false
			}
		case types.T_array_uint8:
			_, err := types.StringToArrayToBytes[uint8](field.Val)
			if err != nil {
				return false
			}
		case types.T_json:
			if param.Format == tree.CSV {
				field.Val = fmt.Sprintf("%v", strings.Trim(field.Val, "\""))
				byteJson, err := types.ParseStringToByteJson(field.Val)
				if err != nil {
					return false
				}
				_, err = types.EncodeJson(byteJson)
				if err != nil {
					return false
				}
			}
		case types.T_date:
			_, err := types.ParseDateCast(field.Val)
			if err != nil {
				return false
			}
		case types.T_time:
			_, err := types.ParseTime(field.Val, col.Typ.Scale)
			if err != nil {
				return false
			}
		case types.T_datetime:
			_, err := types.ParseDatetime(field.Val, col.Typ.Scale)
			if err != nil {
				return false
			}
		case types.T_year:
			if _, err := parseLoadDataYear(field); err != nil {
				return false
			}
		case types.T_enum:
			if _, err := parseExternalEnum(enumMembers[idx], field.Val, col.Typ.EnumCollation, param.EnumAsOrdinal); err != nil && !adjustEnum {
				return false
			}
		case types.T_decimal64:
			_, err := types.ParseDecimal64(field.Val, col.Typ.Width, col.Typ.Scale)
			if err != nil {
				// we tolerate loss of digits.
				if !moerr.IsMoErrCode(err, moerr.ErrDataTruncated) {
					return false
				}
			}
		case types.T_decimal128:
			_, err := types.ParseDecimal128(field.Val, col.Typ.Width, col.Typ.Scale)
			if err != nil {
				// we tolerate loss of digits.
				if !moerr.IsMoErrCode(err, moerr.ErrDataTruncated) {
					return false
				}
			}
		case types.T_timestamp:
			// Note: isLegalLine is only used for file offset calculation in parallel LOAD DATA,
			// not for actual data loading. It uses time.Local as fallback since proc is not available.
			// The actual data loading uses getColData which correctly uses session timezone.
			t := time.Local
			_, err := types.ParseTimestamp(t, field.Val, col.Typ.Scale)
			if err != nil {
				return false
			}
		case types.T_uuid:
			_, err := types.ParseUuid(field.Val)
			if err != nil {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func makeType(typ *plan.Type, flag bool) types.Type {
	if flag && !isDirectParallelLoadType(types.T(typ.Id)) {
		return types.New(types.T_varchar, 0, 0)
	}
	return vector.ProtoTypeToType(*typ)
}

func readsStoredEnumSet(param *tree.ExternParam, typ *plan.Type) bool {
	id := types.T(typ.Id)
	return (param.EnumAsOrdinal && id == types.T_enum) ||
		(param.SetAsBitmap && types.IsSetType(id, typ.Enumvalues, typ.EnumCollation))
}

// isDirectParallelLoadType identifies types that must be decoded by the
// external scan even when LOAD DATA is parallel.  Decoding vector values as
// varchar first retains both the CSV representation and the binary vector in
// the pipeline while the project casts the value.  Vectors are already parsed
// by getColData in the non-parallel path, so keeping their target type here
// avoids that duplicate large allocation.
func isDirectParallelLoadType(id types.T) bool {
	return id == types.T_array_float32 || id == types.T_array_float64
}

// getRealAttrCnt counts the attributes that must be present as FIELDS in the
// record. Synthesized columns — __mo_filepath and the error-mode columns — are
// produced by the scan, not read from the record, so they must not inflate the
// expected field count.
func getRealAttrCnt(attrs []plan.ExternAttr, cols []*plan.ColDef) int {
	cnt := 0
	for i := 0; i < len(attrs); i++ {
		if catalog.ContainExternalHidenCol(attrs[i].ColName) {
			cnt++
			continue
		}
		var colId uint64
		if idx := int(attrs[i].ColIndex); idx < len(cols) && cols[idx] != nil {
			colId = cols[idx].ColId
		}
		if catalog.IsExternalErrorCol(attrs[i].ColName, colId) {
			cnt++
		}
	}
	return len(attrs) - cnt
}

func checkLineValidRestrictive(param *ExternalParam, proc *process.Process, line []csvparser.Field, rowIdx int) error {
	if param.ClusterTable != nil && param.ClusterTable.GetIsClusterTable() {
		//the column account_id of the cluster table do need to be filled here
		if len(line)+1 != getRealAttrCnt(param.Attrs, param.Cols) {
			return moerr.NewInvalidInputf(proc.Ctx, "the data of row %d contained is not equal to input columns", rowIdx+1)
		}
	} else {
		if param.Extern.ExternType == int32(plan.ExternType_EXTERNAL_TB) {
			if len(line) < getRealAttrCnt(param.Attrs, param.Cols) {
				return moerr.NewInvalidInputf(proc.Ctx, "the data of row %d contained is less than input columns", rowIdx+1)
			}
			return nil
		}
		if len(line) != int(param.ColumnListLen) {
			if len(line) != int(param.ColumnListLen)+1 {
				return moerr.NewInvalidInputf(proc.Ctx, "the data of row %d contained is not equal to input columns", rowIdx+1)
			}
			field := line[len(line)-1]
			if field.Val != "" {
				return moerr.NewInvalidInputf(proc.Ctx, "the data of row %d contained is not equal to input columns", rowIdx+1)
			}
		}
	}
	return nil
}

func checkLineStrict(param *ExternalParam) bool {
	if param.Extern.Local || !param.StrictSqlMode {
		return false
	}
	return true
}

const JsonNull = "\\N"

var loadZeroBytes = []byte("0")

func getNullFlag(nullMap map[string][]string, attr, field string) bool {
	if nullMap == nil || len(nullMap[attr]) == 0 {
		return false
	}
	for _, v := range nullMap[attr] {
		if v == field {
			return true
		}
	}
	return false
}

func shouldLoadEmptyNumericAsZero(param *ExternalParam, id types.T) bool {
	if param == nil || param.Extern == nil ||
		param.Extern.ExternType != int32(plan.ExternType_LOAD) ||
		(!param.ParallelLoad && !param.LoadEmptyNumericAsZero && !shouldApplyLoadDataNonStrictAdjustments(param)) {
		return false
	}
	if !param.ParallelLoad && !param.LoadEmptyNumericAsZero {
		return isLoadNumericAdjustedValueType(id)
	}
	return isLoadNumericZeroFillType(id)
}

func shouldApplyLoadDataNonStrictAdjustments(param *ExternalParam) bool {
	return param != nil && param.Extern != nil &&
		param.Extern.ExternType == int32(plan.ExternType_LOAD) &&
		param.Extern.Local &&
		param.Extern.Format == tree.CSV &&
		!param.StrictSqlMode
}

type loadDataTemporalValue struct {
	date      types.Date
	datetime  types.Datetime
	timestamp types.Timestamp
}

func normalizeLoadDataNonStrictTemporalValue(
	proc *process.Process,
	id types.T,
	scale int32,
	val string,
) (string, loadDataTemporalValue) {
	var parsed loadDataTemporalValue
	switch id {
	case types.T_date:
		var err error
		parsed.date, err = types.ParseDateCast(val)
		if err != nil {
			parsed.date = types.ZeroDate
			val = "0000-00-00"
		}
	case types.T_datetime:
		var err error
		parsed.datetime, err = types.ParseDatetime(val, scale)
		if err != nil {
			parsed.datetime = types.ZeroDatetime
			val = "0000-00-00 00:00:00"
		}
	case types.T_timestamp:
		tz := time.Local
		if proc != nil {
			tz = proc.GetSessionInfo().TimeZone
			if tz == nil {
				tz = time.Local
			}
		}
		var err error
		parsed.timestamp, err = types.ParseTimestamp(tz, val, scale)
		if err != nil || !types.ValidTimestamp(parsed.timestamp) {
			parsed.timestamp = types.ZeroTimestamp
			val = "0000-00-00 00:00:00"
		}
	}
	return val, parsed
}

func isLoadNumericZeroFillType(id types.T) bool {
	switch id {
	case types.T_bool,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128:
		return true
	default:
		return false
	}
}

func isLoadNumericAdjustedValueType(id types.T) bool {
	switch id {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128:
		return true
	default:
		return false
	}
}

func loadDataNonStrictNumericPrefix(val string) string {
	val = strings.TrimSpace(val)
	if val == "" {
		return "0"
	}

	i := 0
	if val[i] == '+' || val[i] == '-' {
		i++
	}
	digitsStart := i
	for i < len(val) && val[i] >= '0' && val[i] <= '9' {
		i++
	}
	digits := i > digitsStart
	if i < len(val) && val[i] == '.' {
		i++
		fracStart := i
		for i < len(val) && val[i] >= '0' && val[i] <= '9' {
			i++
		}
		digits = digits || i > fracStart
	}
	if !digits {
		return "0"
	}

	end := i
	if i < len(val) && (val[i] == 'e' || val[i] == 'E') {
		exp := i + 1
		if exp < len(val) && (val[exp] == '+' || val[exp] == '-') {
			exp++
		}
		expDigits := exp
		for exp < len(val) && val[exp] >= '0' && val[exp] <= '9' {
			exp++
		}
		if exp > expDigits {
			end = exp
		}
	}
	return val[:end]
}

func truncateLoadDataStringValue(val string, width int32) string {
	if width <= 0 || utf8.RuneCountInString(val) <= int(width) {
		return val
	}
	return string([]rune(val)[:width])
}

func appendLoadEmptyNumericZero(vec *vector.Vector, id types.T, asBytes bool, mp *mpool.MPool) error {
	if asBytes {
		return vector.AppendBytes(vec, loadZeroBytes, false, mp)
	}
	switch id {
	case types.T_bool:
		return vector.AppendFixed(vec, false, false, mp)
	case types.T_int8:
		return vector.AppendFixed(vec, int8(0), false, mp)
	case types.T_int16:
		return vector.AppendFixed(vec, int16(0), false, mp)
	case types.T_int32:
		return vector.AppendFixed(vec, int32(0), false, mp)
	case types.T_int64:
		return vector.AppendFixed(vec, int64(0), false, mp)
	case types.T_uint8:
		return vector.AppendFixed(vec, uint8(0), false, mp)
	case types.T_uint16:
		return vector.AppendFixed(vec, uint16(0), false, mp)
	case types.T_uint32:
		return vector.AppendFixed(vec, uint32(0), false, mp)
	case types.T_uint64:
		return vector.AppendFixed(vec, uint64(0), false, mp)
	case types.T_float32:
		return vector.AppendFixed(vec, float32(0), false, mp)
	case types.T_float64:
		return vector.AppendFixed(vec, float64(0), false, mp)
	case types.T_decimal64:
		return vector.AppendFixed(vec, types.Decimal64(0), false, mp)
	case types.T_decimal128:
		return vector.AppendFixed(vec, types.Decimal128{}, false, mp)
	default:
		return moerr.NewInternalErrorNoCtxf("unsupported type %v for empty numeric LOAD DATA zero-fill", id)
	}
}

// resolveExternalErrorMode decides, once per scan, whether the error-mode
// columns survived column pruning. An attribute absent from param.Attrs was
// pruned, so a query that does not mention these columns behaves exactly as
// before and pays nothing per row.
func resolveExternalErrorMode(param *ExternalParam) {
	mode := ExternalErrorMode{}
	for _, attr := range param.Attrs {
		var colId uint64
		if int(attr.ColIndex) < len(param.Cols) && param.Cols[attr.ColIndex] != nil {
			colId = param.Cols[attr.ColIndex].ColId
		}
		if catalog.IsExternalErrorToleranceCol(attr.ColName, colId) {
			mode.Tolerate = true
		}
		if attr.ColName == catalog.ExternalFileLine && colId == catalog.ExternalFileLineColId {
			mode.WantLine = true
		}
	}
	param.ErrorMode = mode
}

// isSynthesizedAttr reports whether the scan produces this column itself
// rather than reading it out of the record.
func isSynthesizedAttr(attr plan.ExternAttr, colId uint64, param *ExternalParam) bool {
	switch {
	case catalog.ContainExternalHidenCol(attr.ColName):
		return true
	case param.ForeignScan != nil && attr.ColName == catalog.ExternalQuery:
		return true
	case attr.ColName == catalog.ExternalFileLine && colId == catalog.ExternalFileLineColId:
		return true
	}
	if param.KafkaScan != nil {
		if _, ok := kafkaMetaField(attr.ColName, param); ok {
			return true
		}
	}
	return false
}

func getFieldFromLine(line []csvparser.Field, colName string, colId uint64, param *ExternalParam, fieldIdx int32) csvparser.Field {
	// Error-mode columns are synthesized, never read from the record. On a row
	// that parsed, both error columns are NULL; the tolerant path overwrites
	// them for a row that did not. __mo_file_line is position metadata and is
	// filled whether or not the row parsed.
	//
	// Scoped by the reserved ColId, not by name: a table created before these
	// names were reserved can have a REAL user column called
	// __mo_error_message, and it has to keep reading its own data.
	switch {
	case colName == catalog.ExternalFileLine && colId == catalog.ExternalFileLineColId:
		if param.KafkaScan != nil {
			// A Kafka record has no line in a file; __mo_message_id is what
			// identifies it.
			return csvparser.Field{IsNull: true}
		}
		return csvparser.Field{Val: strconv.FormatInt(param.ErrorMode.RecordLine, 10)}
	case colName == catalog.ExternalErrorMessage && colId == catalog.ExternalErrorMessageColId,
		colName == catalog.ExternalErrorText && colId == catalog.ExternalErrorTextColId:
		return csvparser.Field{IsNull: true}
	}
	// __mo_filepath is synthesized by name (pre-existing behavior); __mo_query
	// only on foreign scans, so a real __mo_query data column in a
	// pre-existing generic external table still reads source data.
	if catalog.ContainExternalHidenCol(colName) ||
		(param.ForeignScan != nil && colName == catalog.ExternalQuery) {
		return csvparser.Field{Val: param.Fileparam.Filepath}
	}
	if param.KafkaScan != nil {
		if f, ok := kafkaMetaField(colName, param); ok {
			return f
		}
	}
	// Capacity forecasting also reads fields before getOneRowData applies the
	// strict-row policy. A missing field contributes no payload; validation and
	// permissive NULL filling remain with that owner.
	if fieldIdx < 0 || int64(fieldIdx) >= int64(len(line)) {
		return csvparser.Field{IsNull: true}
	}
	return line[fieldIdx]
}

// getOneRowData materializes one record into the batch.
//
// Without error mode this is exactly the historical behaviour: the first
// conversion failure aborts the statement.
//
// With error mode (the query kept __mo_error_message or __mo_error_text) a
// record that cannot be materialized must not fail the query. Columns are
// appended one at a time, so a failure part-way leaves the batch's vectors at
// unequal lengths; the row is therefore rolled back to the lengths captured
// before it and re-emitted with every user column NULL and the error columns
// describing the failure.
func getOneRowData(proc *process.Process, bat *batch.Batch, line []csvparser.Field, rowIdx int, param *ExternalParam) error {
	if !param.ErrorMode.Tolerate {
		return materializeOneRow(proc, bat, line, rowIdx, param)
	}

	mode := &param.ErrorMode
	if cap(mode.rowLens) < len(bat.Vecs) {
		mode.rowLens = make([]int, len(bat.Vecs))
	}
	lens := mode.rowLens[:len(bat.Vecs)]
	for i, vec := range bat.Vecs {
		lens[i] = vec.Length()
	}

	err := materializeOneRow(proc, bat, line, rowIdx, param)
	if err == nil {
		return nil
	}
	for i, vec := range bat.Vecs {
		vec.SetLength(lens[i])
	}
	return appendErrorRow(proc, bat, line, rowIdx, param, err)
}

// appendErrorRow emits the replacement row for a record that failed to
// materialize: every user column NULL, __mo_filepath and __mo_file_line as
// usual, and the two error columns describing the failure.
func appendErrorRow(proc *process.Process, bat *batch.Batch, line []csvparser.Field, rowIdx int, param *ExternalParam, cause error) error {
	mp := proc.GetMPool()
	message := cause.Error()
	text := recordText(line, param)
	for _, attr := range param.Attrs {
		vec := bat.Vecs[attr.ColIndex]
		var colId uint64
		if idx := int(attr.ColIndex); idx < len(param.Cols) && param.Cols[idx] != nil {
			colId = param.Cols[idx].ColId
		}
		switch {
		case attr.ColName == catalog.ExternalErrorMessage && colId == catalog.ExternalErrorMessageColId:
			if err := vector.AppendBytes(vec, []byte(message), false, mp); err != nil {
				return err
			}
		case attr.ColName == catalog.ExternalErrorText && colId == catalog.ExternalErrorTextColId:
			if err := vector.AppendBytes(vec, []byte(text), false, mp); err != nil {
				return err
			}
		case isSynthesizedAttr(attr, colId, param):
			// Position and source metadata -- __mo_filepath, __mo_file_line,
			// the Kafka message columns -- describe where the record came
			// from, which is exactly what a failed record needs to be found.
			// They are synthesized, so they do not depend on the record
			// having parsed; the ordinary column path fills them, typed as
			// the catalog declares them.
			if err := getColData(bat, line, rowIdx, param, mp, attr, proc); err != nil {
				return err
			}
		default:
			// A record that failed to parse has no trustworthy value for any
			// user column, so all of them are NULL — including the ones that
			// happened to convert before the failure.
			if err := vector.AppendBytes(vec, nil, true, mp); err != nil {
				return err
			}
		}
	}
	return nil
}

// recordText rebuilds the failed record as text for __mo_error_text. The
// parser hands back decoded fields, so the reconstruction re-joins them with
// the configured terminator: quoting and escaping are normalized rather than
// byte-identical to the file.
func recordText(line []csvparser.Field, param *ExternalParam) string {
	if param.ErrorMode.RawText != "" {
		return param.ErrorMode.RawText
	}
	sep := ","
	if param.Extern != nil && param.Extern.Tail != nil && param.Extern.Tail.Fields != nil &&
		param.Extern.Tail.Fields.Terminated != nil && param.Extern.Tail.Fields.Terminated.Value != "" {
		sep = param.Extern.Tail.Fields.Terminated.Value
	}
	var sb strings.Builder
	for i, field := range line {
		if i > 0 {
			sb.WriteString(sep)
		}
		if !field.IsNull {
			sb.WriteString(field.Val)
		}
	}
	return sb.String()
}

func materializeOneRow(proc *process.Process, bat *batch.Batch, line []csvparser.Field, rowIdx int, param *ExternalParam) error {
	mp := proc.GetMPool()
	if checkLineStrict(param) {
		if err := checkLineValidRestrictive(param, proc, line, rowIdx); err != nil {
			return err
		}
		for _, attr := range param.Attrs {
			if err := getColData(bat, line, rowIdx, param, mp, attr, proc); err != nil {
				return err
			}
		}
		return nil
	}

	if int32(len(line)) >= param.ColumnListLen {
		for _, attr := range param.Attrs {
			if err := getColData(bat, line, rowIdx, param, mp, attr, proc); err != nil {
				return err
			}
		}
		return nil
	}

	for _, attr := range param.Attrs {
		if attr.ColFieldIndex < int32(len(line)) {
			if err := getColData(bat, line, rowIdx, param, mp, attr, proc); err != nil {
				return err
			}
			continue
		}
		vec := bat.Vecs[attr.ColIndex]
		vector.AppendBytes(vec, nil, true, mp)
	}
	return nil
}

func getColData(bat *batch.Batch, line []csvparser.Field, rowIdx int, param *ExternalParam, mp *mpool.MPool, attr plan.ExternAttr, proc *process.Process) error {
	colIdx := attr.ColIndex
	colName := attr.ColName
	vec := bat.Vecs[colIdx]
	col := param.Cols[colIdx]

	fieldIdx := attr.ColFieldIndex

	var colId uint64
	if col != nil {
		colId = col.ColId
	}
	field := getFieldFromLine(line, colName, colId, param, fieldIdx)
	id := types.T(col.Typ.Id)
	isSet := types.IsSetType(id, col.Typ.Enumvalues, col.Typ.EnumCollation)
	storedSet := param.Extern.SetAsBitmap && isSet
	loadDataNonStrictAdjustments := shouldApplyLoadDataNonStrictAdjustments(param)
	trimSpace := false
	// T_bit carries raw bytes (parsed byte-by-byte, not as text), so whitespace
	// bytes are data and must not be trimmed (a whitespace-only bit value would
	// otherwise even be converted to NULL below).
	if !isSet && id != types.T_char && id != types.T_varchar && id != types.T_json &&
		id != types.T_binary && id != types.T_varbinary && id != types.T_blob && id != types.T_text && id != types.T_datalink &&
		id != types.T_bit && id != types.T_enum {
		field.Val = strings.TrimSpace(field.Val)
		trimSpace = true
	}
	// ES|QL CSV renders dates as ISO 8601 UTC ("2026-01-15T10:20:30.123Z");
	// MO's temporal parsers reject the trailing 'Z' and interpret zone-less
	// text in the session time zone, so both ESQL paths (foreign table and
	// schema-mode esql_tvf) rewrite the value as session-zone wall clock,
	// preserving the UTC instant.
	if param.ESQLTemporalUTC &&
		(id == types.T_timestamp || id == types.T_datetime || id == types.T_date) {
		field.Val = normalizeISO8601Zulu(field.Val, proc.GetSessionInfo().TimeZone)
	}
	mappedNull := getNullFlag(param.Extern.NullMap, colName, field.Val)
	isNullOrEmpty := field.IsNull || mappedNull
	if !isSet {
		emptyNumericField := len(field.Val) == 0 && !field.IsNull && !mappedNull && shouldLoadEmptyNumericAsZero(param, id)
		if emptyNumericField {
			field.Val = "0"
			isNullOrEmpty = false
		} else if trimSpace && len(field.Val) == 0 && !isNullOrEmpty {
			isNullOrEmpty = true
		}
	} else if len(field.Val) == 0 && !isNullOrEmpty && !storedSet &&
		col.Typ.EnumCollation == types.EnumCollationLegacy && !shouldLoadEmptyNumericAsZero(param, id) {
		// Released SET columns used the numeric reader, which treated an empty
		// serial field as NULL unless the load requested zero filling. Explicit
		// checkpoint bitmaps are validated separately.
		isNullOrEmpty = true
	}
	if isNullOrEmpty {
		return vector.AppendBytes(vec, nil, true, mp)
	}

	var temporalValue loadDataTemporalValue
	if loadDataNonStrictAdjustments && !isSet {
		switch {
		case isLoadNumericAdjustedValueType(id):
			if !field.HasStringQuote {
				field.Val = loadDataNonStrictNumericPrefix(field.Val)
			}
		case id == types.T_date || id == types.T_datetime || id == types.T_timestamp:
			field.Val, temporalValue = normalizeLoadDataNonStrictTemporalValue(proc, id, col.Typ.Scale, field.Val)
		case id == types.T_char || id == types.T_varchar:
			field.Val = truncateLoadDataStringValue(field.Val, col.Typ.Width)
		}
	}

	// In strict SQL mode (non-LOCAL load), an over-width CHAR/VARCHAR value is
	// rejected instead of silently truncated, matching strict assignment casts
	// (cast_strict) and MySQL's "Data too long" behavior. Uses rune count, like
	// strToStr. LOCAL / non-strict loads keep the lenient (truncate) behavior.
	if checkLineStrict(param) && (id == types.T_char || id == types.T_varchar) &&
		col.Typ.Width > 0 && utf8.RuneCountInString(field.Val) > int(col.Typ.Width) {
		return moerr.NewInternalErrorf(param.Ctx, "Data too long for column '%s' at row %d", colName, rowIdx+1)
	}

	if param.ParallelLoad && !isDirectParallelLoadType(id) && !readsStoredEnumSet(param.Extern, &col.Typ) {
		err := vector.AppendBytes(vec, []byte(field.Val), false, mp)
		if err != nil {
			return err
		}
		return nil
	}

	switch id {
	case types.T_bool:
		b, err := types.ParseBool(field.Val)
		if err != nil {
			return err
		}
		if err = vector.AppendFixed(vec, b, false, mp); err != nil {
			return err
		}
	case types.T_bit:
		if len(field.Val) > 8 {
			return moerr.NewInternalErrorf(param.Ctx, "data too long, len(val) = %v", len(field.Val))
		}

		width := col.Typ.Width
		var val uint64
		for i := 0; i < len(field.Val); i++ {
			val = (val << 8) | uint64(field.Val[i])
		}
		if val > uint64(1<<width-1) {
			return moerr.NewInternalErrorf(param.Ctx, "data too long, type width = %d, val = %b", width, val)
		}

		if err := vector.AppendFixed(vec, val, false, mp); err != nil {
			return err
		}
	case types.T_int8:
		d, err := strconv.ParseInt(field.Val, 10, 8)
		if err == nil {
			if err := vector.AppendFixed(vec, int8(d), false, mp); err != nil {
				return err
			}
		} else {
			// if field.HasStringQuote is true, like load "1.9" into int type, return error, if load 1.9, can load successful
			if errors.Is(err, strconv.ErrRange) || field.HasStringQuote {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not int8 type for column %d", field.Val, colIdx)
			}
			f, err := strconv.ParseFloat(field.Val, 64)
			if err != nil || f < math.MinInt8 || f > math.MaxInt8 {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not int8 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, int8(f), false, mp); err != nil {
				return err
			}
		}
	case types.T_int16:
		d, err := strconv.ParseInt(field.Val, 10, 16)
		if err == nil {
			if err := vector.AppendFixed(vec, int16(d), false, mp); err != nil {
				return err
			}
		} else {
			if errors.Is(err, strconv.ErrRange) || field.HasStringQuote {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not int16 type for column %d", field.Val, colIdx)
			}
			f, err := strconv.ParseFloat(field.Val, 64)
			if err != nil || f < math.MinInt16 || f > math.MaxInt16 {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not int16 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, int16(f), false, mp); err != nil {
				return err
			}
		}
	case types.T_int32:
		d, err := strconv.ParseInt(field.Val, 10, 32)
		if err == nil {
			if err := vector.AppendFixed(vec, int32(d), false, mp); err != nil {
				return err
			}
		} else {
			if errors.Is(err, strconv.ErrRange) || field.HasStringQuote {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not int32 type for column %d", field.Val, colIdx)
			}
			f, err := strconv.ParseFloat(field.Val, 64)
			if err != nil || f < math.MinInt32 || f > math.MaxInt32 {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not int32 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, int32(f), false, mp); err != nil {
				return err
			}
		}
	case types.T_int64:
		d, err := strconv.ParseInt(field.Val, 10, 64)
		if err == nil {
			if err := vector.AppendFixed(vec, d, false, mp); err != nil {
				return err
			}
		} else {
			if errors.Is(err, strconv.ErrRange) || field.HasStringQuote {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not int64 type for column %d", field.Val, colIdx)
			}
			f, err := strconv.ParseFloat(field.Val, 64)
			if err != nil || f < math.MinInt64 || f > math.MaxInt64 {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not int64 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, int64(f), false, mp); err != nil {
				return err
			}
		}
	case types.T_uint8:
		d, err := strconv.ParseUint(field.Val, 10, 8)
		if err == nil {
			if err := vector.AppendFixed(vec, uint8(d), false, mp); err != nil {
				return err
			}
		} else {
			if errors.Is(err, strconv.ErrRange) || field.HasStringQuote {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not uint8 type for column %d", field.Val, colIdx)
			}
			f, err := strconv.ParseFloat(field.Val, 64)
			if err != nil || f < 0 || f > math.MaxUint8 {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not uint8 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, uint8(f), false, mp); err != nil {
				return err
			}
		}
	case types.T_uint16:
		d, err := strconv.ParseUint(field.Val, 10, 16)
		if err == nil {
			if err := vector.AppendFixed(vec, uint16(d), false, mp); err != nil {
				return err
			}
		} else {
			if errors.Is(err, strconv.ErrRange) || field.HasStringQuote {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not uint16 type for column %d", field.Val, colIdx)
			}
			f, err := strconv.ParseFloat(field.Val, 64)
			if err != nil || f < 0 || f > math.MaxUint16 {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not uint16 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, uint16(f), false, mp); err != nil {
				return err
			}
		}
	case types.T_uint32:
		d, err := strconv.ParseUint(field.Val, 10, 32)
		if err == nil {
			if err := vector.AppendFixed(vec, uint32(d), false, mp); err != nil {
				return err
			}
		} else {
			if errors.Is(err, strconv.ErrRange) || field.HasStringQuote {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not uint32 type for column %d", field.Val, colIdx)
			}
			f, err := strconv.ParseFloat(field.Val, 64)
			if err != nil || f < 0 || f > math.MaxUint32 {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not uint32 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, uint32(f), false, mp); err != nil {
				return err
			}
		}
	case types.T_uint64:
		if isSet {
			d, err := parseExternalSet(&col.Typ, field.Val, storedSet)
			if err != nil {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return err
			}
			if err := vector.AppendFixed(vec, d, false, mp); err != nil {
				return err
			}
		} else {
			d, err := strconv.ParseUint(field.Val, 10, 64)
			if err == nil {
				if err := vector.AppendFixed(vec, d, false, mp); err != nil {
					return err
				}
			} else {
				if errors.Is(err, strconv.ErrRange) || field.HasStringQuote {
					logutil.Errorf("parse field[%v] err:%v", field.Val, err)
					return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not uint64 type for column %d", field.Val, colIdx)
				}
				f, err := strconv.ParseFloat(field.Val, 64)
				if err != nil || f < 0 || f > math.MaxUint64 {
					logutil.Errorf("parse field[%v] err:%v", field.Val, err)
					return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not uint64 type for column %d", field.Val, colIdx)
				}
				if err := vector.AppendFixed(vec, uint64(f), false, mp); err != nil {
					return err
				}
			}
		}
	case types.T_float32:
		// origin float32 data type
		if vec.GetType().Scale < 0 || vec.GetType().Width == 0 {
			d, err := strconv.ParseFloat(field.Val, 32)
			if err != nil {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not float32 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, float32(d), false, mp); err != nil {
				return err
			}
		} else {
			d, err := types.ParseDecimal128(field.Val, vec.GetType().Width, vec.GetType().Scale)
			if err != nil {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not float32 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, float32(types.Decimal128ToFloat64(d, vec.GetType().Scale)), false, mp); err != nil {
				return err
			}
		}
	case types.T_float64:
		// origin float64 data type
		if vec.GetType().Scale < 0 || vec.GetType().Width == 0 {
			d, err := strconv.ParseFloat(field.Val, 64)
			if err != nil {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not float64 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, d, false, mp); err != nil {
				return err
			}
		} else {
			d, err := types.ParseDecimal128(field.Val, vec.GetType().Width, vec.GetType().Scale)
			if err != nil {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not float64 type for column %d", field.Val, colIdx)
			}
			if err := vector.AppendFixed(vec, types.Decimal128ToFloat64(d, vec.GetType().Scale), false, mp); err != nil {
				return err
			}
		}
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
		err := vector.AppendBytes(vec, []byte(field.Val), false, mp)
		if err != nil {
			return err
		}
	case types.T_array_float32:
		arr, err := types.StringToArray[float32](field.Val)
		if err != nil {
			return err
		}
		if int(vec.GetType().Width) != types.MaxArrayDimension && int(vec.GetType().Width) != len(arr) {
			return moerr.NewArrayDefMismatchNoCtx(int(vec.GetType().Width), len(arr))
		}
		if err = vector.AppendBytes(vec, types.ArrayToBytes[float32](arr), false, mp); err != nil {
			return err
		}
	case types.T_array_float64:
		arr, err := types.StringToArray[float64](field.Val)
		if err != nil {
			return err
		}
		if int(vec.GetType().Width) != types.MaxArrayDimension && int(vec.GetType().Width) != len(arr) {
			return moerr.NewArrayDefMismatchNoCtx(int(vec.GetType().Width), len(arr))
		}
		if err = vector.AppendBytes(vec, types.ArrayToBytes[float64](arr), false, mp); err != nil {
			return err
		}
	case types.T_array_bf16:
		arr, err := types.StringToArray[types.BF16](field.Val)
		if err != nil {
			return err
		}
		if int(vec.GetType().Width) != types.MaxArrayDimension && int(vec.GetType().Width) != len(arr) {
			return moerr.NewArrayDefMismatchNoCtx(int(vec.GetType().Width), len(arr))
		}
		if err = vector.AppendBytes(vec, types.ArrayToBytes[types.BF16](arr), false, mp); err != nil {
			return err
		}
	case types.T_array_float16:
		arr, err := types.StringToArray[types.Float16](field.Val)
		if err != nil {
			return err
		}
		if int(vec.GetType().Width) != types.MaxArrayDimension && int(vec.GetType().Width) != len(arr) {
			return moerr.NewArrayDefMismatchNoCtx(int(vec.GetType().Width), len(arr))
		}
		if err = vector.AppendBytes(vec, types.ArrayToBytes[types.Float16](arr), false, mp); err != nil {
			return err
		}
	case types.T_array_int8:
		arr, err := types.StringToArray[int8](field.Val)
		if err != nil {
			return err
		}
		if int(vec.GetType().Width) != types.MaxArrayDimension && int(vec.GetType().Width) != len(arr) {
			return moerr.NewArrayDefMismatchNoCtx(int(vec.GetType().Width), len(arr))
		}
		if err = vector.AppendBytes(vec, types.ArrayToBytes[int8](arr), false, mp); err != nil {
			return err
		}
	case types.T_array_uint8:
		arr, err := types.StringToArray[uint8](field.Val)
		if err != nil {
			return err
		}
		if int(vec.GetType().Width) != types.MaxArrayDimension && int(vec.GetType().Width) != len(arr) {
			return moerr.NewArrayDefMismatchNoCtx(int(vec.GetType().Width), len(arr))
		}
		if err = vector.AppendBytes(vec, types.ArrayToBytes[uint8](arr), false, mp); err != nil {
			return err
		}
	case types.T_json:
		var jsonBytes []byte
		if param.Extern.Format != tree.CSV {
			jsonBytes = []byte(field.Val)
		} else {
			field.Val = fmt.Sprintf("%v", strings.Trim(field.Val, "\""))
			byteJson, err := types.ParseStringToByteJson(field.Val)
			if err != nil {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not json type for column %d", field.Val, colIdx)
			}
			jsonBytes, err = types.EncodeJson(byteJson)
			if err != nil {
				logutil.Errorf("encode json[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not json type for column %d", field.Val, colIdx)
			}
		}

		if err := vector.AppendBytes(vec, jsonBytes, false, mp); err != nil {
			return err
		}
	case types.T_date:
		d := temporalValue.date
		if !loadDataNonStrictAdjustments {
			var err error
			d, err = types.ParseDateCast(field.Val)
			if err != nil {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not Date type for column %d", field.Val, colIdx)
			}
		}

		if err := vector.AppendFixed(vec, d, false, mp); err != nil {
			return err
		}
	case types.T_time:
		d, err := types.ParseTime(field.Val, vec.GetType().Scale)
		if err != nil {
			logutil.Errorf("parse field[%v] err:%v", field.Val, err)
			return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not Time type for column %d", field.Val, colIdx)
		}

		if err := vector.AppendFixed(vec, d, false, mp); err != nil {
			return err
		}
	case types.T_datetime:
		d := temporalValue.datetime
		if !loadDataNonStrictAdjustments {
			var err error
			d, err = types.ParseDatetime(field.Val, vec.GetType().Scale)
			if err != nil {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not Datetime type for column %d", field.Val, colIdx)
			}
		}
		if err := vector.AppendFixed(vec, d, false, mp); err != nil {
			return err
		}
	case types.T_year:
		d, err := parseLoadDataYear(field)
		if err != nil {
			logutil.Errorf("parse field[%v] err:%v", field.Val, err)
			return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not Year type for column %d", field.Val, colIdx)
		}
		if err := vector.AppendFixed(vec, d, false, mp); err != nil {
			return err
		}
	case types.T_enum:
		if err := param.initEnumMembers(); err != nil {
			return err
		}
		value, err := parseExternalEnum(param.enumMembers[colIdx], field.Val, param.Cols[colIdx].Typ.EnumCollation, param.Extern.EnumAsOrdinal)
		if err != nil {
			if param.Extern.ExternType != int32(plan.ExternType_LOAD) || param.Extern.EnumAsOrdinal {
				return err
			}
			adjust := param.Extern.Local || !param.StrictSqlMode
			if err := function.RecordEnumTruncation(proc, proc.GetWarningDiagnosticBatch(), adjust, field.Val); err != nil {
				return err
			}
			value = 0
		}
		return vector.AppendFixed(vec, value, false, mp)

	case types.T_decimal64:
		d, err := types.ParseDecimal64(field.Val, vec.GetType().Width, vec.GetType().Scale)
		if err != nil {
			// we tolerate loss of digits.
			if !moerr.IsMoErrCode(err, moerr.ErrDataTruncated) {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is invalid Decimal64 type for column %d", field.Val, colIdx)
			}
		}
		if err := vector.AppendFixed(vec, d, false, mp); err != nil {
			return err
		}
	case types.T_decimal128:
		d, err := types.ParseDecimal128(field.Val, vec.GetType().Width, vec.GetType().Scale)
		if err != nil {
			// we tolerate loss of digits.
			if !moerr.IsMoErrCode(err, moerr.ErrDataTruncated) {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is invalid Decimal128 type for column %d", field.Val, colIdx)
			}
		}
		if err := vector.AppendFixed(vec, d, false, mp); err != nil {
			return err
		}
	case types.T_timestamp:
		d := temporalValue.timestamp
		if !loadDataNonStrictAdjustments {
			t := time.Local
			if proc != nil {
				t = proc.GetSessionInfo().TimeZone
				if t == nil {
					t = time.Local
				}
			}
			var err error
			d, err = types.ParseTimestamp(t, field.Val, vec.GetType().Scale)
			if err != nil {
				logutil.Errorf("parse field[%v] err:%v", field.Val, err)
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not Timestamp type for column %d", field.Val, colIdx)
			}
			if !types.ValidTimestamp(d) {
				return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not Timestamp type for column %d", field.Val, colIdx)
			}
		}
		if err := vector.AppendFixed(vec, d, false, mp); err != nil {
			return err
		}
	case types.T_uuid:
		d, err := types.ParseUuid(field.Val)
		if err != nil {
			logutil.Errorf("parse field[%v] err:%v", field.Val, err)
			return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not uuid type for column %d", field.Val, colIdx)
		}
		if err := vector.AppendFixed(vec, d, false, mp); err != nil {
			return err
		}
	case types.T_geometry, types.T_geometry32:
		// The CSV field is (E)WKT text such as "POINT (-87.6 41.8)". Normalize it
		// to the stored bare-WKB form (float32 for GEOMETRY32) and enforce the
		// column's declared subtype, exactly like cast_geometry_to_subtype does
		// for an INSERT, so an external read and an INSERT store identical bytes.
		// The column subtype is carried in Typ.Scale as a geo.Subtype enum.
		columnSubtype := ""
		if s := geo.Subtype(col.Typ.Scale); s != geo.GENERIC {
			columnSubtype = strings.ToUpper(s.String())
		}
		wkb, err := function.NormalizeGeometryForStorage(proc, []byte(field.Val), columnSubtype, id == types.T_geometry32)
		if err != nil {
			logutil.Errorf("parse field[%v] err:%v", field.Val, err)
			return moerr.NewInternalErrorf(param.Ctx, "the input value '%v' is not a valid geometry for column %d: %v", field.Val, colIdx, err)
		}
		if err := vector.AppendBytes(vec, wkb, false, mp); err != nil {
			return err
		}
	default:
		return moerr.NewInternalErrorf(param.Ctx, "the value type %s is not support now", id.String())
	}
	return nil
}

func parseLoadDataYear(field csvparser.Field) (types.MoYear, error) {
	if field.HasStringQuote {
		return types.ParseMoYear(field.Val)
	}
	d, err := strconv.ParseInt(field.Val, 10, 64)
	if err != nil {
		return 0, err
	}
	return types.ParseMoYearFromInt(d)
}

func loadFormatIsValid(param *tree.ExternParam) bool {
	switch param.Format {
	case tree.JSONLINE, tree.CSV, tree.PARQUET:
		return true
	}
	return false
}

// decodeExternalEnumMembers validates definitions before data errors may be
// tolerated and keeps framing work out of the per-cell conversion path.
func decodeExternalEnumMembers(cols []*plan.ColDef) ([]types.EnumMembers, error) {
	var members []types.EnumMembers
	for i, col := range cols {
		if col == nil || col.Typ.Id != int32(types.T_enum) {
			continue
		}
		if members == nil {
			members = make([]types.EnumMembers, len(cols))
		}
		var err error
		if err = types.ValidateEnumCollation(col.Typ.EnumCollation); err != nil {
			return nil, err
		}
		members[i], err = types.DecodeEnumMembers(col.Typ.Enumvalues, col.Typ.EnumEncoding)
		if err != nil {
			return nil, err
		}
	}
	return members, nil
}

func (param *ExternalParam) initEnumMembers() error {
	if param.enumMembers != nil {
		return nil
	}
	members, err := decodeExternalEnumMembers(param.Cols)
	if err != nil {
		return err
	}
	param.enumMembers = members
	return nil
}

func parseExternalEnum(members types.EnumMembers, value string, identity uint32, asOrdinal bool) (types.Enum, error) {
	if asOrdinal {
		number, err := strconv.ParseUint(value, 10, 16)
		if err != nil || number > uint64(len(members)) {
			return 0, moerr.NewInvalidInputNoCtxf("invalid stored ENUM ordinal %q", value)
		}
		return types.Enum(number), nil
	}
	return members.ParseCollated(value, identity)
}

func parseExternalSet(typ *plan.Type, value string, asBitmap bool) (uint64, error) {
	if asBitmap {
		bits, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return 0, moerr.NewInvalidInputNoCtxf("invalid stored SET bitmap %q", value)
		}
		return types.ParseSetValue(typ.Enumvalues, bits, typ.EnumCollation)
	}
	return types.ParseSet(typ.Enumvalues, value, typ.EnumCollation)
}
