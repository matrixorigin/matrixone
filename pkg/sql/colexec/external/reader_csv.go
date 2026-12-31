// Copyright 2024 Matrix Origin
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
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"encoding/base64"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/util/json"

	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/crt"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// CsvReader handles CSV and JSONLINE formats.
type CsvReader struct {
	param                  *ExternalParam
	plh                    *ParseLineHandler
	reader                 io.ReadCloser
	pending                jsonLinePending
	parallel               *localCSVParallel
	jsonLine               *jsonLineParallel
	jsonLineTestConfig     moruntime.LoadDataTestConfig
	jsonLineTestRangeSize  int64
	observeJSONLineRead    func(context.Context, jsonLineReadEvent)
	observeJSONLineConvert func(context.Context, jsonLineConvertEvent)
	ignoreLine             int
	ignoreTag              int
}

// NewCsvReader creates a CsvReader.
// JSONLINE invalid config returns explicit error to match existing semantics.
func NewCsvReader(param *ExternalParam, proc *process.Process) (*CsvReader, error) {
	if param.Extern.Format == tree.JSONLINE {
		if param.Extern.JsonData != tree.OBJECT && param.Extern.JsonData != tree.ARRAY {
			return nil, moerr.NewNotSupportedf(proc.Ctx,
				"the jsonline format '%s' is not supported now", param.Extern.JsonData)
		}
	}
	r := &CsvReader{
		ignoreTag:  int(param.Extern.Tail.IgnoredLines),
		ignoreLine: int(param.Extern.Tail.IgnoredLines),
	}
	if param.JSONLineReaders > 0 {
		if cfg, ok := moruntime.GetLoadDataTestConfig(proc.GetService(), param.Extern.Filepath); ok {
			r.jsonLineTestConfig = cfg
			r.jsonLineTestRangeSize = cfg.JSONLineRangeSize
			if cfg.OnJSONLineRead != nil {
				r.observeJSONLineRead = func(ctx context.Context, e jsonLineReadEvent) {
					cfg.OnJSONLineRead(ctx, moruntime.LoadJSONLineRead{
						Sequence: e.seq, Worker: e.worker, Offset: e.offset, Size: e.size, Begin: e.begin,
					})
				}
			}
			if cfg.OnJSONLineConvert != nil {
				r.observeJSONLineConvert = func(ctx context.Context, e jsonLineConvertEvent) {
					cfg.OnJSONLineConvert(ctx, moruntime.LoadJSONLineConvert{
						Sequence: e.seq, Segment: e.segment, Worker: e.worker,
						Rows: e.rows, Bytes: e.bytes, Begin: e.begin,
					})
				}
			}
		}
	}
	return r, nil
}

func (r *CsvReader) Open(param *ExternalParam, proc *process.Process) (fileEmpty bool, err error) {
	r.pending = jsonLinePending{}
	r.param = param
	r.ignoreLine = r.ignoreTag
	if param.JSONLineReaders > 0 {
		return r.openParallelJSONLine(param, proc)
	}

	// Open file and get io.ReadCloser (preserves offset read + decompression)
	baseReader, err := readFile(param, proc)
	if err != nil || baseReader == nil {
		return baseReader == nil && err == nil, err
	}
	// readFile selected this Open's absolute per-file range. Only offset zero
	// is a stream BOM; IGNORE prescans and shard starts expose data at nonzero.
	codec := crt.GetCompressType(param.Extern.CompressType, param.Fileparam.Filepath)
	preserveBOM := param.Extern.ExternType == int32(pbplan.ExternType_LOAD) &&
		param.Extern.Format == tree.CSV &&
		!param.Extern.Local && param.Extern.ScanType != tree.INLINE &&
		codec == tree.NOCOMPRESS &&
		len(param.FileOffset) > 0 && param.FileOffset[0] != 0
	var parallel *localCSVParallel
	if workers := localCSVWorkers(param, proc); workers >= 2 {
		parallel = &localCSVParallel{workers: workers, param: param}
		if param.Extern.Local {
			pipe := proc.GetLoadLocalReader()
			parallel.interrupt = func() { _ = pipe.CloseWithError(context.Canceled) }
		} else {
			// The owned disk reader shares its sync.Once with decoder Close.
			parallel.interrupt = func() { _ = baseReader.Close() }
		}
		if codec == tree.GZIP || codec == tree.GZ {
			// gzip.NewReader synchronously reads the header before start.
			stop := parallel.watchAbort(proc.Ctx)
			defer stop()
		}
	}
	if param.Extern.ExternType == int32(pbplan.ExternType_LOAD) && codec == tree.ZSTD {
		r.reader = crt.NewZstdLoadReader(baseReader)
	} else {
		r.reader, err = crt.GetUnCompressReader(proc, param.Extern.CompressType, param.Fileparam.Filepath, baseReader)
	}
	if err != nil {
		baseReader.Close()
		return false, err
	}
	// GetUnCompressReader returns (nil, nil) on EOF (e.g., empty compressed file)
	// Treat as empty file to avoid NPE in ReadBatch
	if r.reader == nil {
		baseReader.Close()
		return true, nil
	}

	csvParser, err := newCSVLoadParser(param.Extern, r.reader)
	if err != nil {
		r.reader.Close()
		r.reader = nil
		return false, err
	}
	csvParser.SetPreserveBOM(preserveBOM)
	r.plh = &ParseLineHandler{csvReader: csvParser}
	if parallel != nil && csvParser.SupportsBoundaryScan() {
		parallel.source = r.reader
		r.parallel = parallel
	}
	return false, nil
}

func (r *CsvReader) ReadBatch(
	ctx context.Context, buf *batch.Batch,
	proc *process.Process, analyzer process.Analyzer,
) (fileFinished bool, err error) {
	_, span := trace.Start(ctx, "CsvReader.ReadBatch")
	defer span.End()

	if p := r.jsonLine; p != nil {
		if p.cpu != nil {
			fileFinished, err = p.readBatch(ctx, r, buf)
		} else {
			fileFinished, err = r.makeBatchRows(proc, buf)
			p.success = fileFinished && err == nil
		}
		if err != nil {
			p.failure = err
			_ = r.Close()
		}
		return fileFinished, err
	}

	// Open has validated the parser, and External.Call checks statement locks
	// before reaching this first read. Admit the decoder before optional workers.
	if zstd, ok := r.reader.(*crt.ZstdLoadReader); ok {
		if err = zstd.Start(proc); err != nil {
			return false, err
		}
	}
	if r.parallel != nil {
		finished, admitted, err := r.parallel.readBatch(ctx, buf, proc)
		if admitted || err != nil {
			return finished, err
		}
		// Reservation failed before reading any source bytes.
		r.parallel = nil
	}
	return r.makeBatchRows(proc, buf)
}

func (r *CsvReader) Close() error {
	if r.jsonLine != nil {
		r.jsonLine.close()
		r.jsonLine = nil
		r.reader = nil
	}
	if r.parallel != nil {
		err := r.parallel.close()
		r.parallel = nil
		r.reader = nil
		r.plh = nil
		return err
	}
	r.pending = jsonLinePending{}
	r.plh = nil
	if r.reader != nil {
		err := r.reader.Close()
		r.reader = nil
		return err
	}
	return nil
}

// makeBatchRows reads rows from CSV/JSONLINE into the batch.
// Migrated from external.go makeBatchRows, with state from CsvReader.
func (r *CsvReader) makeBatchRows(proc *process.Process, bat *batch.Batch) (fileFinished bool, err error) {
	if bat == nil || bat.VectorCount() == 0 {
		return false, moerr.NewInternalError(proc.Ctx, "external CSV reader requires at least one materialized column")
	}
	defer func() {
		if err != nil {
			r.pending = jsonLinePending{}
		}
	}()
	param := r.param
	ctx := proc.Ctx
	csvReader := r.plh.csvReader
	var curBatchSize uint64
	var finish bool
	var row []csvparser.Field
	var published jsonLinePublication
	if r.jsonLine != nil {
		published = r.jsonLine.jsonLinePublication
	}

	for i := 0; i < OneBatchMaxRow; i++ {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		default:
		}
		if !finish {
			row, err = csvReader.Read(csvReader.LastRow)
			csvReader.LastRow = row
			if err != nil {
				if err == io.EOF {
					finish = true
				} else {
					return false, err
				}
			}
		}

		if finish {
			if param.Extern.Format == tree.JSONLINE {
				err = r.jsonLineEOF(ctx)
			} else {
				err = r.reader.Close()
				if err != nil {
					logutil.Errorf("close file failed. err:%v", err)
				}
			}
			if err != nil {
				return false, err
			}
			r.reader = nil
			r.plh = nil
			fileFinished = true
			break
		}

		if r.skipInitialLine() {
			i--
			continue
		}

		for j := 0; j < len(row); j++ {
			curBatchSize += uint64(len(row[j].Val))
		}

		// The physical line this record starts on, for __mo_file_line. Recorded
		// per record so a multi-line quoted field reports its FIRST line.
		if param.ErrorMode.WantLine {
			param.ErrorMode.RecordLine = csvReader.RecordLine()
		}

		rowIdx := i
		if param.Extern.Format == tree.JSONLINE {
			if param.ErrorMode.Tolerate {
				param.ErrorMode.RawText = row[0].Val
			}
			record, complete, rowErr := r.parseJSONLineFragment(ctx, row[0].Val)
			if complete {
				row, rowErr = record.mapFields(ctx, param, param.Attrs, param.Cols)
			}
			if rowErr != nil {
				if !param.ErrorMode.Tolerate {
					return false, rowErr
				}
				if errors.Is(rowErr, io.ErrUnexpectedEOF) {
					rowErr = moerr.NewInvalidInput(ctx, "incomplete json record")
				}
				if err = appendErrorRow(proc, bat, nil, i, param, rowErr); err != nil {
					return false, err
				}
				complete = false
			}
			if !complete {
				if curBatchSize >= param.maxBatchSize {
					break
				}
				continue
			}
		}

		if err = getOneRowData(proc, bat, row, rowIdx, param); err != nil {
			return false, err
		}

		if p := r.jsonLine; p != nil {
			pos := p.input.start + csvReader.Pos()
			var cut int64
			if p.fences.cut(pos) {
				cut = pos
			}
			published.publish(pos, cut)
		}

		if curBatchSize >= param.maxBatchSize {
			break
		}
	}

	bat.SetRowCount(bat.Vecs[0].Length())
	if r.jsonLine != nil {
		r.jsonLine.jsonLinePublication = published
	}
	return fileFinished, nil
}

func (r *CsvReader) skipInitialLine() bool {
	if r.ignoreLine <= 0 || (r.param.Extern.Parallel && r.param.FileOffset[0] != 0) {
		return false
	}
	r.ignoreLine--
	return true
}

// parseJSONLineFragment resolves a CSV field against the file's pending JSON.
// A false result with no error means the record needs another CSV field.
func (r *CsvReader) parseJSONLineFragment(ctx context.Context, raw string) (parsedJSONLine, bool, error) {
	line := r.plh.csvReader.RecordLine()
	if len(r.pending.data) != 0 {
		line = r.pending.startLine
		if err := r.pending.append(raw, r.plh.csvReader.MaxRecordSize()); err != nil {
			return parsedJSONLine{}, false, err
		}
		if !r.pending.closed {
			return parsedJSONLine{}, false, nil
		}
		raw = string(r.pending.data)
	}

	param := r.param
	record, err := parseJSONLine(ctx, param, raw, param.Attrs, param.Cols, param.Extern.JsonData)
	if err == nil {
		// Parallel conversion can run after the parser has advanced.
		record.startLine = line
		r.pending = jsonLinePending{}
		return record, true, nil
	}
	if param.ErrorMode.Tolerate || !errors.Is(err, io.ErrUnexpectedEOF) {
		return parsedJSONLine{}, false, err
	}
	if len(r.pending.data) == 0 {
		r.pending.startLine = line
		if err := r.pending.append(raw, r.plh.csvReader.MaxRecordSize()); err != nil {
			return parsedJSONLine{}, false, err
		}
	}
	if r.pending.closed {
		// A closed root reported as truncated cannot be repaired by a suffix.
		r.pending.closed = false
		r.pending.sealed = true
	}
	return parsedJSONLine{}, false, nil
}

// jsonLineTruncated reports whether a failed parse means "truncated" rather
// than "malformed": the parser ran off the end of the text, and the text opens
// the expected value, so appending the next line can still complete it. Only
// such text may be held over. The prefix test matters because the
// parser reports a bare word ("this is not json") as an unexpected EOF too,
// and holding that over would glue it onto the following line.
func jsonLineTruncated(err error, str string, open byte) bool {
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		return false
	}
	trimmed := strings.TrimSpace(str)
	return len(trimmed) > 0 && trimmed[0] == open
}

// transJson2Lines converts JSON string to CSV fields.
func (r *CsvReader) transJson2Lines(ctx context.Context, str string, attrs []plan.ExternAttr, cols []*plan.ColDef, jsonData string) ([]csvparser.Field, error) {
	record, err := parseJSONLine(ctx, r.param, str, attrs, cols, jsonData)
	if err != nil {
		return nil, err
	}
	return record.mapFields(ctx, r.param, attrs, cols)
}

// parsedJSONLine owns node and borrows raw from the caller. A raw field from
// CSVParser.Read can be overwritten by the next read. mapFields consumes node
// using the same column metadata supplied at parse time. A caller discarding
// the record frees node itself.
type parsedJSONLine struct {
	startLine    int64
	raw          string
	node         bytejson.Node
	object       bool
	fieldCount   int
	requiredKeys int
}

func parseJSONLine(ctx context.Context, param *ExternalParam, raw string, attrs []plan.ExternAttr, cols []*plan.ColDef, jsonData string) (parsedJSONLine, error) {
	record := parsedJSONLine{raw: raw}
	var open byte
	switch jsonData {
	case tree.OBJECT:
		record.object = true
		open = '{'
		// Preserve configuration errors ahead of errors parsing the object.
		var err error
		record.fieldCount, record.requiredKeys, err = jsonLineObjectLayout(ctx, param, attrs, cols)
		if err != nil {
			return parsedJSONLine{}, err
		}
	case tree.ARRAY:
		open = '['
	default:
		return parsedJSONLine{}, moerr.NewNotSupportedf(ctx, "the jsonline format '%s' is not support now", jsonData)
	}
	node, err := bytejson.ParseNodeString(raw)
	if err != nil {
		if record.object {
			logutil.Errorf("json unmarshal err:%v", err)
		}
		if jsonLineTruncated(err, raw, open) {
			return parsedJSONLine{}, err
		}
		return parsedJSONLine{}, moerr.NewInvalidInput(ctx, "the line is not a well-formed json "+jsonData)
	}
	record.node = node
	return record, nil
}

func jsonLineObjectLayout(ctx context.Context, param *ExternalParam, attrs []plan.ExternAttr, cols []*plan.ColDef) (int, int, error) {
	resultSize := 0
	realCnt := 0
	for idx, attr := range attrs {
		if catalog.ContainExternalHidenCol(attr.ColName) || isKafkaSyntheticAttr(param, attr.ColName) ||
			isExternalErrorAttr(attr, cols) {
			continue
		}
		if idx >= len(cols) || cols[idx] == nil {
			return 0, 0, moerr.NewInternalErrorf(ctx,
				"missing external column definition for attribute %s", attr.ColName)
		}
		if cols[idx].Hidden {
			continue
		}
		if attr.ColFieldIndex < 0 || attr.ColFieldIndex >= int32(plan.TableColumnCountLimit) {
			return 0, 0, moerr.NewInternalErrorf(ctx,
				"invalid external field index %d for column %s", attr.ColFieldIndex, attr.ColName)
		}
		resultSize = max(resultSize, int(attr.ColFieldIndex)+1)
		realCnt++
	}
	if param != nil && param.KafkaScan != nil {
		// The JSON object carries the declared data columns even when the scan
		// projects only an early field or synthetic message metadata.
		if param.ColumnListLen < 0 || param.ColumnListLen > int32(plan.TableColumnCountLimit) {
			return 0, 0, moerr.NewInternalErrorf(ctx,
				"invalid Kafka data column count %d", param.ColumnListLen)
		}
		realCnt = max(realCnt, int(param.ColumnListLen))
	}
	return resultSize, realCnt, nil
}

func (record parsedJSONLine) mapFields(ctx context.Context, param *ExternalParam, attrs []plan.ExternAttr, cols []*plan.ColDef) ([]csvparser.Field, error) {
	defer record.node.Free()
	if record.object {
		return record.mapObject(ctx, param, attrs, cols)
	}
	return record.mapArray(ctx, param, attrs, cols)
}

func isJSONLineLoad(param *ExternalParam) bool {
	return param != nil && param.KafkaScan == nil && param.Extern != nil &&
		param.Extern.ExternType == int32(pbplan.ExternType_LOAD)
}

func (record parsedJSONLine) location(param *ExternalParam) string {
	// IGNORE prescans and byte-range workers can start partway through a
	// file. The parser only knows the physical lines in the range it read.
	if len(param.FileOffset) > 0 && param.FileOffset[0] > 0 {
		return fmt.Sprintf("line %d of the input range starting at byte %d", record.startLine, param.FileOffset[0])
	}
	return fmt.Sprintf("line %d", record.startLine)
}

func (record parsedJSONLine) mapObject(ctx context.Context, param *ExternalParam, attrs []plan.ExternAttr, cols []*plan.ColDef) ([]csvparser.Field, error) {
	g, ok := record.node.V.(*bytejson.Group)
	if !ok || !g.Obj {
		return nil, moerr.NewInvalidInput(ctx, "not a object")
	}
	kafkaJSON := param != nil && param.KafkaScan != nil
	// A LOAD needs the actual missing name, even if unrelated keys happen
	// to bring the object up to the expected size.
	if len(g.Keys) < record.requiredKeys && !isJSONLineLoad(param) {
		if kafkaJSON {
			return nil, moerr.NewInvalidInput(ctx, "kafka json object has fewer fields than input columns")
		}
		return nil, moerr.NewInternalError(ctx, ColumnCntLargerErrorInfo)
	}
	res := make([]csvparser.Field, record.fieldCount)
	for idx, attr := range attrs {
		if catalog.ContainExternalHidenCol(attr.ColName) || cols[idx].Hidden ||
			isKafkaSyntheticAttr(param, attr.ColName) || isExternalErrorAttr(attr, cols) {
			continue
		}
		ki := slices.Index(g.Keys, attr.ColName)
		if ki < 0 {
			if isJSONLineLoad(param) {
				return nil, moerr.NewWrongValueCountOnRowf(ctx,
					"JSON object starting at %s is missing column %q", record.location(param), attr.ColName)
			}
			return nil, moerr.NewInvalidInputf(ctx, "the attr %s is not in json", attr.ColName)
		}

		valN := g.Values[ki]
		if valN.V == nil {
			res[attr.ColFieldIndex] = csvparser.Field{IsNull: true}
			continue
		}

		tp := cols[idx].Typ.Id
		if tp == int32(types.T_json) {
			data, err := valN.ByteJsonRaw()
			if err != nil {
				return nil, err
			}
			res[attr.ColFieldIndex] = csvparser.Field{Val: string(data)}
			continue
		}
		if text, ok, err := vecBlockJSONText(tp, valN); err != nil {
			return nil, err
		} else if ok {
			res[attr.ColFieldIndex] = csvparser.Field{Val: text}
			continue
		}

		val, err := jsonLineScalarText(ctx, valN, types.T(tp), legacyJSONBinary(param))
		if err != nil {
			return nil, err
		}
		res[attr.ColFieldIndex] = csvparser.Field{
			Val: val,
			// A BIT column's JSON NUMBER token carries the exported uint64
			// value, so flag the token provenance for getColData's value
			// conversion instead of letting both byte-semantic consumers read
			// the token text as raw bytes. Kafka JSON keeps its existing byte
			// conversion (#30653 is the file JSONLINE export contract).
			IsJSONNumber: !kafkaJSON && tp == int32(types.T_bit) && scalarIsJSONNumber(valN),
		}
	}
	return res, nil
}

func (record parsedJSONLine) mapArray(ctx context.Context, param *ExternalParam, attrs []plan.ExternAttr, cols []*plan.ColDef) ([]csvparser.Field, error) {
	// Kafka consumes the same array records, but #30653's export contract
	// covers file JSONLINE sources only; Kafka BIT columns keep the byte
	// conversion.
	kafkaJSON := param != nil && param.KafkaScan != nil
	g, ok := record.node.V.(*bytejson.Group)
	if !ok || g.Obj {
		return nil, moerr.NewInvalidInput(ctx, "not a json array")
	}
	// Both bounds are measured against the columns the RECORD supplies, never
	// against len(cols): the error-mode columns are synthesized and lengthen
	// the table's column list, so bounding by it would let an extra array
	// value land in a synthetic slot and turn a malformed record into a
	// successful row -- rejected without error mode, accepted with it.
	realCnt := getRealAttrCnt(attrs, cols)
	if len(g.Values) < realCnt {
		if isJSONLineLoad(param) {
			for _, attr := range attrs {
				if int(attr.ColFieldIndex) == len(g.Values) {
					return nil, moerr.NewWrongValueCountOnRowf(ctx,
						"JSON array starting at %s is missing column %q at position %d",
						record.location(param), attr.ColName, len(g.Values)+1)
				}
			}
			return nil, moerr.NewWrongValueCountOnRowf(ctx,
				"JSON array starting at %s has %d values, expected %d", record.location(param), len(g.Values), realCnt)
		}
		return nil, moerr.NewInternalError(ctx, ColumnCntLargerErrorInfo)
	}
	res := make([]csvparser.Field, 0, len(attrs))
	for idx, valN := range g.Values {
		if idx >= realCnt || idx >= len(cols) {
			return nil, moerr.NewInvalidInput(ctx, record.raw+" , wrong number of colunms")
		}

		if valN.V == nil {
			res = append(res, csvparser.Field{IsNull: true})
			continue
		}

		tp := cols[idx].Typ.Id
		if tp == int32(types.T_json) {
			data, err := valN.ByteJsonRaw()
			if err != nil {
				return nil, err
			}
			res = append(res, csvparser.Field{Val: string(data)})
			continue
		}
		if text, ok, err := vecBlockJSONText(tp, valN); err != nil {
			return nil, err
		} else if ok {
			res = append(res, csvparser.Field{Val: text})
			continue
		}

		val, err := jsonLineScalarText(ctx, valN, types.T(tp), legacyJSONBinary(param))
		if err != nil {
			return nil, err
		}
		res = append(res, csvparser.Field{
			Val: val,
			// Same scalar provenance as the object shape: a BIT column's
			// JSON NUMBER token is the exported uint64 value, not a raw-byte
			// payload. Kafka JSON keeps its existing byte conversion.
			IsJSONNumber: !kafkaJSON && tp == int32(types.T_bit) && scalarIsJSONNumber(valN),
		})
	}
	return res, nil
}

// vecBlockJSONText returns the JSON text of an object value of a vecf8/vecf4 column, the
// exact form of the cell.
func vecBlockJSONText(tp int32, valN bytejson.Node) (string, bool, error) {
	if !types.T(tp).IsBlockScaledArray() {
		return "", false, nil
	}
	if g, ok := valN.V.(*bytejson.Group); !ok || !g.Obj {
		return "", false, nil
	}
	var text strings.Builder
	if err := writeJSONLexemes(&text, valN); err != nil {
		return "", false, err
	}
	return text.String(), true, nil
}

// writeJSONLexemes writes a parsed JSON value as JSON text, numbers as their original
// lexemes (-0 stays -0).
func writeJSONLexemes(text *strings.Builder, node bytejson.Node) error {
	switch v := node.V.(type) {
	case *bytejson.Group:
		lb, rb := byte('['), byte(']')
		if v.Obj {
			lb, rb = '{', '}'
		}
		text.WriteByte(lb)
		for i, child := range v.Values {
			if i > 0 {
				text.WriteByte(',')
			}
			if v.Obj {
				key, err := json.Marshal(v.Keys[i])
				if err != nil {
					return err
				}
				text.Write(key)
				text.WriteByte(':')
			}
			if err := writeJSONLexemes(text, child); err != nil {
				return err
			}
		}
		text.WriteByte(rb)
	case json.Number:
		text.WriteString(v.String())
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		text.Write(b)
	}
	return nil
}

func legacyJSONBinary(param *ExternalParam) bool {
	return param != nil && param.Extern != nil && param.Extern.JsonBinary == plan.JSONBinaryLegacyBase64
}

// scalarIsJSONNumber reports whether the node holds an unquoted JSON NUMBER
// scalar token, as opposed to a string, group (object/array) or boolean
// token. Quoted JSON digits stay string scalars and keep byte semantics.
func scalarIsJSONNumber(node bytejson.Node) bool {
	_, ok := node.V.(json.Number)
	return ok
}

// jsonLineScalarText preserves numeric array boundaries for vector columns.
// Node.String uses Go slice formatting, whose spaces are removed by the vector
// parser. Keep the original numeric lexemes to avoid intermediate rounding.
func jsonLineScalarText(ctx context.Context, node bytejson.Node, typ types.T, legacyBinary bool) (string, error) {
	group, ok := node.V.(*bytejson.Group)
	if !(typ.IsArrayRelate() || typ.IsBlockScaledArray()) || !ok || group.Obj {
		//#30635: JSONLINE OUTFILE writes binary columns wrapped as
		// {"$binary":"<base64>"} objects so the loader can tell MO-encoded
		// binary payloads apart from plain-text JSON strings. Only the
		// explicit wrapper is decoded; bare strings pass through byte-exact
		// (legacy plain-text path), even when they happen to be valid
		// base64 such as hand-written {"raw":"test"} files.
		if (typ == types.T_binary || typ == types.T_varbinary || typ == types.T_blob) &&
			ok && group.Obj && len(group.Keys) == 1 && group.Keys[0] == JsonBinaryKey {
			if enc, sok := group.Values[0].V.(string); sok {
				decoded, derr := base64.StdEncoding.DecodeString(enc)
				if derr != nil {
					return "", moerr.NewInvalidInputf(ctx,
						"invalid base64 payload in \"%s\" value of a binary column", JsonBinaryKey)
				}
				return string(decoded), nil
			}
		}
		if legacyBinary && (typ == types.T_binary || typ == types.T_varbinary || typ == types.T_blob) {
			encoded, ok := node.V.(string)
			if !ok {
				return "", moerr.NewInvalidInput(ctx, "legacy JSONLINE binary value must be a base64 string or a $binary wrapper")
			}
			decoded, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				return "", moerr.NewInvalidInput(ctx, "invalid base64 payload in legacy JSONLINE binary column")
			}
			return string(decoded), nil
		}
		return fmt.Sprint(node), nil
	}
	var text strings.Builder
	text.WriteByte('[')
	for i, child := range group.Values {
		number, ok := child.V.(json.Number)
		if !ok {
			return "", moerr.NewInvalidInput(ctx, "JSON vector array elements must be numbers")
		}
		if i > 0 {
			text.WriteByte(',')
		}
		text.WriteString(number.String())
	}
	text.WriteByte(']')
	return text.String(), nil
}

// isExternalErrorAttr reports whether an attribute is one of the synthesized
// error-mode columns. They are produced by the scan, never matched against a
// JSON key, so they must not be counted as record fields either.
func isExternalErrorAttr(attr plan.ExternAttr, cols []*plan.ColDef) bool {
	var colId uint64
	if idx := int(attr.ColIndex); idx < len(cols) && cols[idx] != nil {
		colId = cols[idx].ColId
	}
	return catalog.IsExternalErrorCol(attr.ColName, colId)
}

func newCSVLoadParser(extern *tree.ExternParam, reader io.Reader) (*csvparser.CSVParser, error) {
	cfg := CSVConfigForLoad(extern)
	cfg.AllowUnterminatedEnclosureAtEOF = extern.ExternType == int32(pbplan.ExternType_LOAD) &&
		!extern.Parallel && extern.Format == tree.CSV
	return csvparser.NewCSVParser(cfg, bufio.NewReader(reader), csvparser.ReadBlockSize, false)
}
