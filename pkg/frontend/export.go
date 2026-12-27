// Copyright 2022 Matrix Origin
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

package frontend

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	util2 "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type ExportConfig struct {
	// configs from user input
	userConfig *tree.ExportParam

	// curFileSize
	CurFileSize        uint64
	Rows               uint64
	FileCnt            uint
	ColumnFlag         []bool
	Symbol             [][]byte
	ambiguousFieldTerm bool
	numericLineStart   byte
	// default flush size
	DefaultBufSize int64

	//file service & buffer for the line
	writeParam
	FileService fileservice.FileService
	Ctx         context.Context
	AsyncReader *io.PipeReader
	AsyncWriter *io.PipeWriter
	AsyncGroup  *errgroup.Group
	mrs         *MysqlResultSet
	ctx         context.Context
	service     string
	// proc borrows the current statement identity; export never owns or changes it.
	proc *process.Process

	// Parquet writer for parquet format export
	parquetWriter *ParquetWriter
	// The statement stops submissions before joining workers or clearing metadata.
	cancel          context.CancelFunc
	workers         sync.WaitGroup
	stopFileCancel  func() bool
	fileCancelDone  chan struct{}
	ownsFileService bool
}

type writeParam struct {
	First        bool
	Index        atomic.Int32
	exportedRows atomic.Uint64
	WriteIndex   atomic.Int32
	ByteChan     chan *BatchByte
	BatchMap     map[int32][]byte
}

type BatchByte struct {
	index     int32
	writeByte []byte
	err       error
}

type CloseExportData struct {
	stopExportData chan interface{}
	onceClose      sync.Once
}

func NewCloseExportData() *CloseExportData {
	return &CloseExportData{
		stopExportData: make(chan interface{}),
	}
}

func (cld *CloseExportData) Open() {
}

func (cld *CloseExportData) Close() {
	cld.onceClose.Do(func() {
		close(cld.stopExportData)
	})
}

// needExportToFile checks needing to export into file or not
func (ec *ExportConfig) needExportToFile() bool {
	return ec != nil && ec.userConfig != nil && ec.userConfig.Outfile
}

// MySQL uses the field terminator for records too when LINES TERMINATED BY
// is explicitly empty. Keep the original settings for ordinary MO exports.
func (ec *ExportConfig) lineTerminator() string {
	if lines := ec.userConfig.Lines; lines != nil && lines.TerminatedBy != nil {
		line := lines.TerminatedBy.Value
		if line == "" && ec.userConfig.Fields != nil && ec.userConfig.Fields.Optionally && ec.userConfig.Fields.Terminated != nil {
			return ec.userConfig.Fields.Terminated.Value
		}
		return line
	}
	return ""
}

// MySQL OUTFILE treats escape letters and characters in numeric output
// specially when deciding whether a separator is safe to escape.
const (
	outfileEscapeChars  = "ntrb0ZN"
	outfileNumericChars = ".0123456789e+-"
)

// MySQL leaves ambiguous field terminators unescaped in unenclosed data.
// A numeric separator is ambiguous only if the projection includes numbers.
func ambiguousFieldTerminator(fields *tree.Fields, columns []Column) bool {
	if fields == nil || !fields.Optionally || fields.Terminated == nil || fields.Terminated.Value == "" {
		return false
	}
	first := fields.Terminated.Value[0]
	if (fields.EnclosedBy == nil || fields.EnclosedBy.Value == 0) && strings.IndexByte(outfileEscapeChars, first) >= 0 {
		return true
	}
	if strings.IndexByte(outfileNumericChars, first) < 0 {
		return false
	}
	for _, col := range columns {
		switch col.ColumnType() {
		case defines.MYSQL_TYPE_TINY, defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_INT24,
			defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_LONGLONG, defines.MYSQL_TYPE_YEAR,
			defines.MYSQL_TYPE_FLOAT, defines.MYSQL_TYPE_DOUBLE, defines.MYSQL_TYPE_DECIMAL,
			defines.MYSQL_TYPE_NEWDECIMAL, defines.MYSQL_TYPE_BOOL, defines.MYSQL_TYPE_BIT:
			return true
		}
	}
	return false
}

func initExportFileParam(ep *ExportConfig, mrs *MysqlResultSet) {
	ep.DefaultBufSize *= 1024 * 1024
	n := (int)(mrs.GetColumnCount())
	if n <= 0 {
		return
	}
	ep.Symbol = make([][]byte, n)
	for i := 0; i < n-1; i++ {
		ep.Symbol[i] = []byte(ep.userConfig.Fields.Terminated.Value)
	}
	ep.Symbol[n-1] = []byte(ep.lineTerminator())
	fields := ep.userConfig.Fields
	ep.ambiguousFieldTerm = ambiguousFieldTerminator(fields, mrs.Columns)
	// Numbers are normally written verbatim. With a numeric separator,
	// MySQL also escapes a distinct line terminator inside a number.
	ep.numericLineStart = 0
	if ep.ambiguousFieldTerm && len(ep.Symbol[n-1]) > 0 {
		sep, line := fields.Terminated.Value[0], ep.Symbol[n-1][0]
		if fields.EnclosedBy != nil && fields.EnclosedBy.Value != 0 {
			sep = fields.EnclosedBy.Value
		}
		if line != fields.Terminated.Value[0] && strings.IndexByte(outfileNumericChars, sep) >= 0 && strings.IndexByte(outfileNumericChars, line) >= 0 {
			ep.numericLineStart = line
		}
	}
	columnsSet := make(map[string]int)
	for i := 0; i < len(mrs.Columns); i++ {
		columnsSet[mrs.Columns[i].Name()] = i
	}
	ep.ColumnFlag = make([]bool, len(mrs.Columns))
	// With no field separator, even adjacent numbers need enclosures.
	// ColumnFlag is shared by the vector and result-set writers.
	if fields.Optionally && fields.Terminated.Value == "" && fields.EnclosedBy != nil && fields.EnclosedBy.Value != 0 {
		for i := range ep.ColumnFlag {
			ep.ColumnFlag[i] = true
		}
	}
	for i := 0; i < len(ep.userConfig.ForceQuote); i++ {
		col, ok := columnsSet[ep.userConfig.ForceQuote[i]]
		if ok {
			ep.ColumnFlag[col] = true
		}
	}
}

var openNewFile = func(ctx context.Context, ep *ExportConfig, mrs *MysqlResultSet) error {
	var err error
	var filePath string
	ep.CurFileSize = 0

	// For parquet format, we don't use pipe-based writing
	// Parquet data is accumulated in memory and written at the end
	if ep.getExportFormat() == "parquet" {
		ep.Rows = 0
		return nil
	}

	if len(ep.userConfig.StageFilePath) != 0 {
		filePath = getExportFilePath(ep.userConfig.StageFilePath, ep.FileCnt)
	} else {
		filePath = getExportFilePath(ep.userConfig.FilePath, ep.FileCnt)
	}

	// fileservice is determined from filepath
	// if filepath is SHARED:/path, return getGlobalPu().FileService, filepath
	// otherwise, return fileservice.GetForETL(ctx, nil, filepath)
	fspath, err := fileservice.ParsePath(filePath)
	if err != nil {
		return err
	}

	if err := process.AuthorizeSQLFileAccessPath(ep.proc, fspath); err != nil {
		return err
	}
	var readPath string
	if fspath.Service == defines.SharedFileServiceName {
		ep.FileService = getPu(ep.service).FileService
		readPath = filePath

	} else {
		ep.ownsFileService = true
		ep.FileService, readPath, err = fileservice.GetForETLWithParsedPath(process.SQLFileAccessContext(ctx, ep.proc), nil, filePath, fspath)
		if err != nil {
			return err
		}

	}

	reader, writer := io.Pipe()
	ep.AsyncReader, ep.AsyncWriter = reader, writer
	fs := ep.FileService
	// Capture this file's endpoints: a split may install another pair later.
	ep.fileCancelDone = make(chan struct{})
	cancelDone := ep.fileCancelDone
	ep.stopFileCancel = context.AfterFunc(ctx, func() {
		defer close(cancelDone)
		_ = reader.CloseWithError(ctx.Err())
		_ = writer.CloseWithError(ctx.Err())
	})
	ep.AsyncGroup, _ = errgroup.WithContext(ctx)
	ep.AsyncGroup.Go(func() error {
		err := fs.Write(ctx, fileservice.IOVector{FilePath: readPath, Entries: []fileservice.IOEntry{{ReaderForWrite: reader, Size: -1}}})
		// Release a blocked producer even when the sink fails before reading.
		_ = reader.CloseWithError(err)
		return err
	})

	// Only write CSV header for CSV format (not for jsonline or parquet)
	exportFormat := ep.userConfig.ExportFormat
	if exportFormat == "" {
		exportFormat = "csv"
	}
	if ep.userConfig.Header && exportFormat == "csv" {
		var header string
		n := len(mrs.Columns)
		if n == 0 {
			return nil
		}
		for i := 0; i < n-1; i++ {
			header += mrs.Columns[i].Name() + ep.userConfig.Fields.Terminated.Value
		}
		header += mrs.Columns[n-1].Name() + ep.lineTerminator()
		maxSize := getEffectiveMaxFileSize(ep)
		if maxSize != 0 && uint64(len(header)) >= maxSize {
			return moerr.NewInternalError(ctx, "the header line size is over the maxFileSize/splitSize")
		}
		if err := writeDataToCSVFile(ep, []byte(header)); err != nil {
			return err
		}
	}

	ep.Rows = 0
	return nil
}

// formatSpecifierRegex matches printf-style integer format specifiers like %d, %5d, %05d
var formatSpecifierRegex = regexp.MustCompile(`%[0-9]*d`)

// getExportFilePath returns the file path for export, supporting printf-style format specifiers.
// If filename contains a format specifier like %d or %05d, it uses fmt.Sprintf to format the fileCnt.
// Otherwise, it falls back to legacy behavior: append ".N" suffix for fileCnt > 0.
func getExportFilePath(filename string, fileCnt uint) string {
	// Check if filename contains a valid format specifier
	if formatSpecifierRegex.MatchString(filename) {
		return fmt.Sprintf(filename, fileCnt)
	}
	// Legacy behavior
	if fileCnt == 0 {
		return filename
	}
	return fmt.Sprintf("%s.%d", filename, fileCnt)
}

var formatOutputString = func(oq *ExportConfig, tmp, symbol []byte, enclosed byte, flag bool, buffer *bytes.Buffer) error {
	if c := oq.numericLineStart; !flag && c != 0 && bytes.IndexByte(tmp, c) >= 0 {
		tmp = bytes.ReplaceAll(tmp, []byte{c}, []byte{'\\', c})
	}
	var err error
	if flag && enclosed != 0 {
		if _, err = buffer.Write([]byte{enclosed}); err != nil {
			return err
		}
	}
	if _, err = buffer.Write(tmp); err != nil {
		return err
	}
	if flag && enclosed != 0 {
		if _, err = buffer.Write([]byte{enclosed}); err != nil {
			return err
		}
	}
	if _, err = buffer.Write(symbol); err != nil {
		return err
	}
	return nil
}

// Close completes one file, including a split, without stopping conversion.
var Close = func(ep *ExportConfig) error {
	ep.FileCnt++
	return ep.closeFile(nil)
}

// Preserve the primary error's concrete type: transaction policy and MySQL
// error-code consumers still use direct *moerr.Error assertions.
func exportCleanupError(primary, cleanup error) error {
	if primary == nil {
		return cleanup
	}
	if cleanup != nil && !errors.Is(primary, cleanup) && !errors.Is(cleanup, io.ErrClosedPipe) && !errors.Is(cleanup, context.Canceled) {
		logutil.Warn("secondary export cleanup failure", zap.Error(cleanup), zap.NamedError("primary", primary))
	}
	return primary
}

func (ec *ExportConfig) closeFile(cause error) error {
	var err error
	if ec.AsyncWriter != nil {
		if cause != nil {
			err = ec.AsyncWriter.CloseWithError(cause)
			if ec.AsyncReader != nil {
				err = exportCleanupError(err, ec.AsyncReader.CloseWithError(cause))
			}
		} else {
			err = ec.AsyncWriter.Close()
		}
	}
	if ec.AsyncGroup != nil {
		err = exportCleanupError(err, ec.AsyncGroup.Wait())
	}
	if ec.AsyncReader != nil {
		err = exportCleanupError(err, ec.AsyncReader.Close())
	}
	if ec.stopFileCancel != nil && !ec.stopFileCancel() {
		<-ec.fileCancelDone
	}
	if ec.ownsFileService && ec.FileService != nil {
		ec.FileService.Close(context.Background())
	}
	ec.AsyncReader, ec.AsyncWriter, ec.AsyncGroup = nil, nil, nil
	ec.stopFileCancel, ec.fileCancelDone = nil, nil
	ec.FileService = nil
	ec.ownsFileService = false
	return err
}

var Write = func(ep *ExportConfig, output []byte) (int, error) {
	n, err := ep.AsyncWriter.Write(output)
	if err != nil {
		// Closing our own endpoint can surface ErrClosedPipe instead of the cause.
		if errors.Is(err, io.ErrClosedPipe) && ep.ctx != nil && ep.ctx.Err() != nil {
			err = ep.ctx.Err()
		}
		_ = ep.AsyncWriter.CloseWithError(err)
	}
	return n, err
}

// getEffectiveMaxFileSize returns the effective max file size for splitting.
// SplitSize takes precedence over MaxFileSize if both are set.
// SplitSize is in bytes, MaxFileSize is in bytes (already converted from KB in parser).
func getEffectiveMaxFileSize(ep *ExportConfig) uint64 {
	if ep.userConfig.SplitSize != 0 {
		return ep.userConfig.SplitSize
	}
	return ep.userConfig.MaxFileSize
}

// writeToCSVFile function may create a new file. Make sure the output buffer contains the complete CSV row to keep the CSV parser happy.
func writeToCSVFile(ep *ExportConfig, output []byte) error {
	maxSize := getEffectiveMaxFileSize(ep)
	if maxSize != 0 && ep.CurFileSize+uint64(len(output)) > maxSize {
		if err := Close(ep); err != nil {
			return err
		}
		if err := openNewFile(ep.ctx, ep, ep.mrs); err != nil {
			return err
		}
	}

	if err := writeDataToCSVFile(ep, output); err != nil {
		return err
	}
	return nil
}

var writeDataToCSVFile = func(ep *ExportConfig, output []byte) error {

	for {
		if n, err := Write(ep, output); err != nil {
			return err
		} else if n == len(output) {
			break
		}
	}
	ep.CurFileSize += uint64(len(output))
	return nil
}

func escapeJSONControlChars(s string) string {
	var builder strings.Builder
	builder.Grow(len(s))

	// \\t
	// \\\\t
	// abc\t
	// {"a": "abc", "b": "abc\t"}
	for i := 0; i < len(s); {
		if i+2 > len(s) {
			builder.WriteString(s[i:])
			break
		}
		switch s[i : i+2] {
		case `\t`:
			i += 2
			builder.WriteString(`\\t`)
		case `\n`:
			i += 2
			builder.WriteString(`\\n`)
		case `\r`:
			i += 2
			builder.WriteString(`\\r`)
		case `\f`:
			i += 2
			builder.WriteString(`\\f`)
		case `\\`:
			i += 2
			builder.WriteString(`\\\\`)
		default:
			builder.WriteString(s[i : i+1])
			i++
		}
	}

	return builder.String()
}

func sendExportBatchByte(
	ctx context.Context,
	byteChan chan *BatchByte,
	value *BatchByte,
) bool {
	select {
	case byteChan <- value:
		return true
	case <-ctx.Done():
		return false
	}
}

func constructByte(ctx context.Context, obj FeSession, bat *batch.Batch, index int32, ByteChan chan *BatchByte, ep *ExportConfig) {
	var (
		ok      bool
		backSes *backSession
		ss      *Session
		mp      *mpool.MPool
	)

	if ss, ok = obj.(*Session); !ok {
		backSes = obj.(*backSession)
		mp = backSes.GetMemPool()
	} else {
		mp = ss.GetMemPool()
	}
	defer bat.Clean(mp)
	if ctx.Err() != nil {
		return
	}

	symbol := ep.Symbol
	closeby := ep.userConfig.Fields.EnclosedBy.Value
	flag := ep.ColumnFlag

	buffer := &bytes.Buffer{}

	for i := 0; i < bat.RowCount(); i++ {
		if ctx.Err() != nil {
			return
		}
		for j, vec := range bat.Vecs {
			if vec.GetNulls().Contains(uint64(i)) {
				formatOutputString(ep, []byte("\\N"), symbol[j], closeby, flag[j] && !ep.userConfig.Fields.Optionally, buffer)
				continue
			}
			switch vec.GetType().Oid { //get col
			case types.T_json:
				val := types.DecodeJson(vec.GetBytesAt(i))
				value := ep.escapeField([]byte(val.String()), closeby)
				formatOutputString(ep, value, symbol[j], closeby, true, buffer)
			case types.T_bool:
				val := vector.GetFixedAtNoTypeCheck[bool](vec, i)
				if val {
					formatOutputString(ep, []byte("true"), symbol[j], closeby, flag[j], buffer)
				} else {
					formatOutputString(ep, []byte("false"), symbol[j], closeby, flag[j], buffer)
				}
			case types.T_bit:
				val := vector.GetFixedAtNoTypeCheck[uint64](vec, i)
				bitLength := vec.GetType().Width
				byteLength := (bitLength + 7) / 8
				b := types.EncodeUint64(&val)[:byteLength]
				slices.Reverse(b)
				formatOutputString(ep, b, symbol[j], closeby, flag[j], buffer)
			case types.T_int8:
				val := vector.GetFixedAtNoTypeCheck[int8](vec, i)
				formatOutputString(ep, []byte(strconv.FormatInt(int64(val), 10)), symbol[j], closeby, flag[j], buffer)
			case types.T_int16:
				val := vector.GetFixedAtNoTypeCheck[int16](vec, i)
				formatOutputString(ep, []byte(strconv.FormatInt(int64(val), 10)), symbol[j], closeby, flag[j], buffer)
			case types.T_int32:
				val := vector.GetFixedAtNoTypeCheck[int32](vec, i)
				formatOutputString(ep, []byte(strconv.FormatInt(int64(val), 10)), symbol[j], closeby, flag[j], buffer)
			case types.T_int64:
				val := vector.GetFixedAtNoTypeCheck[int64](vec, i)
				formatOutputString(ep, []byte(strconv.FormatInt(int64(val), 10)), symbol[j], closeby, flag[j], buffer)
			case types.T_uint8:
				val := vector.GetFixedAtNoTypeCheck[uint8](vec, i)
				formatOutputString(ep, []byte(strconv.FormatUint(uint64(val), 10)), symbol[j], closeby, flag[j], buffer)
			case types.T_uint16:
				val := vector.GetFixedAtNoTypeCheck[uint16](vec, i)
				formatOutputString(ep, []byte(strconv.FormatUint(uint64(val), 10)), symbol[j], closeby, flag[j], buffer)
			case types.T_uint32:
				val := vector.GetFixedAtNoTypeCheck[uint32](vec, i)
				formatOutputString(ep, []byte(strconv.FormatUint(uint64(val), 10)), symbol[j], closeby, flag[j], buffer)
			case types.T_uint64:
				val := vector.GetFixedAtNoTypeCheck[uint64](vec, i)
				formatOutputString(ep, []byte(strconv.FormatUint(uint64(val), 10)), symbol[j], closeby, flag[j], buffer)
			case types.T_float32:
				val := vector.GetFixedAtNoTypeCheck[float32](vec, i)
				if vec.GetType().Scale < 0 || vec.GetType().Width == 0 {
					formatOutputString(ep, []byte(strconv.FormatFloat(float64(val), 'f', -1, 32)), symbol[j], closeby, flag[j], buffer)
				} else {
					formatOutputString(ep, []byte(strconv.FormatFloat(float64(val), 'f', int(vec.GetType().Scale), 64)), symbol[j], closeby, flag[j], buffer)
				}
			case types.T_float64:
				val := vector.GetFixedAtNoTypeCheck[float64](vec, i)
				if vec.GetType().Scale < 0 || vec.GetType().Width == 0 {
					formatOutputString(ep, []byte(strconv.FormatFloat(val, 'f', -1, 64)), symbol[j], closeby, flag[j], buffer)
				} else {
					formatOutputString(ep, []byte(strconv.FormatFloat(float64(val), 'f', int(vec.GetType().Scale), 64)), symbol[j], closeby, flag[j], buffer)
				}
			case types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_binary, types.T_varbinary, types.T_datalink:
				value := ep.escapeField(vec.GetBytesAt(i), closeby)
				formatOutputString(ep, value, symbol[j], closeby, true, buffer)
			case types.T_geometry, types.T_geometry32:
				text, err := planfunction.GeometryPayloadToText(vec.GetBytesAt(i))
				if err != nil {
					sendExportBatchByte(ctx, ByteChan, &BatchByte{err: err})
					return
				}
				value := ep.escapeField([]byte(text), closeby)
				formatOutputString(ep, value, symbol[j], closeby, true, buffer)
			case types.T_array_float32:
				arrStr := types.BytesToArrayToString[float32](vec.GetBytesAt(i))
				value := ep.escapeField(util2.UnsafeStringToBytes(arrStr), closeby)
				formatOutputString(ep, value, symbol[j], closeby, true, buffer)
			case types.T_array_float64:
				arrStr := types.BytesToArrayToString[float64](vec.GetBytesAt(i))
				value := ep.escapeField(util2.UnsafeStringToBytes(arrStr), closeby)
				formatOutputString(ep, value, symbol[j], closeby, true, buffer)
			case types.T_array_bf16:
				arrStr := types.BytesToArrayToString[types.BF16](vec.GetBytesAt(i))
				value := ep.escapeField(util2.UnsafeStringToBytes(arrStr), closeby)
				formatOutputString(ep, value, symbol[j], closeby, true, buffer)
			case types.T_array_float16:
				arrStr := types.BytesToArrayToString[types.Float16](vec.GetBytesAt(i))
				value := ep.escapeField(util2.UnsafeStringToBytes(arrStr), closeby)
				formatOutputString(ep, value, symbol[j], closeby, true, buffer)
			case types.T_array_int8:
				arrStr := types.BytesToArrayToString[int8](vec.GetBytesAt(i))
				value := ep.escapeField(util2.UnsafeStringToBytes(arrStr), closeby)
				formatOutputString(ep, value, symbol[j], closeby, true, buffer)
			case types.T_array_uint8:
				// []uint8 aliases []byte; BytesToArrayToString[uint8] renders the values
				// as an array string ("[1, 2, 3]"), not the raw bytes as a string.
				arrStr := types.BytesToArrayToString[uint8](vec.GetBytesAt(i))
				value := ep.escapeField(util2.UnsafeStringToBytes(arrStr), closeby)
				formatOutputString(ep, value, symbol[j], closeby, true, buffer)
			case types.T_date:
				val := vector.GetFixedAtNoTypeCheck[types.Date](vec, i)
				ep.formatText([]byte(val.String()), symbol[j], closeby, flag[j], buffer)
			case types.T_datetime:
				scale := vec.GetType().Scale
				val := vector.GetFixedAtNoTypeCheck[types.Datetime](vec, i).String2(scale)
				ep.formatText([]byte(val), symbol[j], closeby, flag[j], buffer)
			case types.T_time:
				scale := vec.GetType().Scale
				val := vector.GetFixedAtNoTypeCheck[types.Time](vec, i).String2(scale)
				ep.formatText([]byte(val), symbol[j], closeby, flag[j], buffer)
			case types.T_timestamp:
				var timeZone *time.Location
				if ss != nil {
					timeZone = ss.GetTimeZone()
				} else {
					timeZone = backSes.GetTimeZone()
				}
				scale := vec.GetType().Scale
				val := vector.GetFixedAtNoTypeCheck[types.Timestamp](vec, i).String2(timeZone, scale)
				ep.formatText([]byte(val), symbol[j], closeby, flag[j], buffer)
			case types.T_year:
				val := vector.GetFixedAtNoTypeCheck[types.MoYear](vec, i).String()
				formatOutputString(ep, []byte(val), symbol[j], closeby, flag[j], buffer)
			case types.T_decimal64:
				scale := vec.GetType().Scale
				val := vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, i).Format(scale)
				formatOutputString(ep, []byte(val), symbol[j], closeby, flag[j], buffer)
			case types.T_decimal128:
				scale := vec.GetType().Scale
				val := vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, i).Format(scale)
				formatOutputString(ep, []byte(val), symbol[j], closeby, flag[j], buffer)
			case types.T_decimal256:
				scale := vec.GetType().Scale
				val := vector.GetFixedAtNoTypeCheck[types.Decimal256](vec, i).Format(scale)
				formatOutputString(ep, []byte(val), symbol[j], closeby, flag[j], buffer)
			case types.T_uuid:
				val := vector.GetFixedAtNoTypeCheck[types.Uuid](vec, i).String()
				ep.formatText([]byte(val), symbol[j], closeby, flag[j], buffer)
			case types.T_Rowid:
				val := vector.GetFixedAtNoTypeCheck[types.Rowid](vec, i)
				ep.formatText([]byte(val.String()), symbol[j], closeby, flag[j], buffer)
			case types.T_Blockid:
				val := vector.GetFixedAtNoTypeCheck[types.Blockid](vec, i)
				ep.formatText([]byte(val.String()), symbol[j], closeby, flag[j], buffer)
			case types.T_enum:
				val := vector.GetFixedAtNoTypeCheck[types.Enum](vec, i).String()
				ep.formatText([]byte(val), symbol[j], closeby, flag[j], buffer)
			default:
				if ss != nil {
					ss.Error(ctx,
						"Failed to construct byte due to unsupported type",
						zap.Int("typeOid", int(vec.GetType().Oid)))
				} else {
					backSes.Error(ctx,
						"Failed to construct byte due to unsupported type",
						zap.Int("typeOid", int(vec.GetType().Oid)))
				}

				// stop early if downstream already failed
				sendExportBatchByte(ctx, ByteChan, &BatchByte{
					err: moerr.NewInternalErrorf(ctx, "constructByte : unsupported type %d", vec.GetType().Oid),
				})
				return
			}
		}
	}

	// copy data. byteBuffer.Bytes() is not able to pass to channel
	reslen := buffer.Len()
	result := make([]byte, reslen)
	copy(result, buffer.Bytes())
	buffer = nil

	if !sendExportBatchByte(ctx, ByteChan, &BatchByte{
		index:     index,
		writeByte: result,
		err:       nil,
	}) {
		return
	}

}

// Temporal values and other textual results use string quoting in MySQL
// OUTFILE. The ordinary MO CSV writer retains its per-column quote flag.
func (ec *ExportConfig) formatText(value, symbol []byte, enclosure byte, quote bool, buffer *bytes.Buffer) error {
	if ec.userConfig.Fields.Optionally {
		value = ec.escapeField(value, enclosure)
		quote = true
	}
	return formatOutputString(ec, value, symbol, enclosure, quote, buffer)
}

// MySQL tests the first byte of a terminator even for multi-byte delimiters.
// A quoted field is protected by its enclosure, but still escapes line breaks.
func (ec *ExportConfig) escapeField(value []byte, enclosure byte) []byte {
	fields := ec.userConfig.Fields
	if !fields.Optionally {
		return addEscapeToString(value, enclosure)
	}
	var fieldStart, lineStart byte
	if enclosure == 0 && fields.Terminated != nil && fields.Terminated.Value != "" {
		fieldStart = fields.Terminated.Value[0]
	}
	if line := ec.lineTerminator(); line != "" {
		lineStart = line[0]
	}
	needsEscape := func(b byte) bool {
		if b == fieldStart && b != 0 {
			return !ec.ambiguousFieldTerm
		}
		return b == 0 || b == '\\' || b == enclosure || b == lineStart
	}

	extra := 0
	for _, b := range value {
		if needsEscape(b) {
			extra++
		}
	}
	if extra == 0 {
		return value
	}

	out := make([]byte, 0, len(value)+extra)
	start := 0
	for i, b := range value {
		if !needsEscape(b) {
			continue
		}
		out = append(out, value[start:i]...)
		escape := byte('\\')
		if b == enclosure && b != 0 && strings.IndexByte(outfileEscapeChars, b) >= 0 {
			escape = b
		}
		if b == 0 {
			b = '0'
		}
		out = append(out, escape, b)
		start = i + 1
	}
	return append(out, value[start:]...)
}

func addEscapeToString(s []byte, escape byte) []byte {
	s = bytes.ReplaceAll(s, []byte("\\"[:1]), []byte("\\\\"[:2]))
	if escape != 0 && escape != "\\"[0] {
		s = bytes.ReplaceAll(s, []byte{escape}, []byte{escape, escape})
	}
	return s
}

func exportDataFromResultSetToCSVFile(oq *ExportConfig) error {
	symbol := oq.Symbol
	closeby := oq.userConfig.Fields.EnclosedBy.Value
	flag := oq.ColumnFlag

	buffer := &bytes.Buffer{}

	for i := uint64(0); i < oq.mrs.GetColumnCount(); i++ {

		column, err := oq.mrs.GetColumn(oq.ctx, i)
		if err != nil {
			return err
		}
		mysqlColumn, ok := column.(*MysqlColumn)
		if !ok {
			return moerr.NewInternalError(oq.ctx, "sendColumn need MysqlColumn")
		}
		if isNil, err := oq.mrs.ColumnIsNull(oq.ctx, 0, i); err != nil {
			return err
		} else if isNil {
			//NULL is output as \N
			if err = formatOutputString(oq, []byte{'\\', 'N'}, symbol[i], closeby, false, buffer); err != nil {
				return err
			}
			continue
		}

		switch mysqlColumn.ColumnType() {
		case defines.MYSQL_TYPE_DECIMAL:
			value, err := oq.mrs.GetString(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if err = formatOutputString(oq, []byte(value), symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_BOOL:
			value, err := oq.mrs.GetString(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if err = formatOutputString(oq, []byte(value), symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_BIT:
			value, err := oq.mrs.GetString(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if err = formatOutputString(oq, []byte(value), symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_TINY, defines.MYSQL_TYPE_SHORT, defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_YEAR:
			value, err := oq.mrs.GetInt64(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if mysqlColumn.ColumnType() == defines.MYSQL_TYPE_YEAR {
				if value == 0 {
					if err = formatOutputString(oq, []byte("0000"), symbol[i], closeby, flag[i], buffer); err != nil {
						return err
					}
				} else {
					var lineStr []byte
					lineStr = strconv.AppendInt(lineStr, value, 10)
					if err = formatOutputString(oq, lineStr, symbol[i], closeby, flag[i], buffer); err != nil {
						return err
					}
				}
			} else {
				var lineStr []byte
				lineStr = strconv.AppendInt(lineStr, value, 10)
				if err = formatOutputString(oq, lineStr, symbol[i], closeby, flag[i], buffer); err != nil {
					return err
				}
			}
		case defines.MYSQL_TYPE_FLOAT, defines.MYSQL_TYPE_DOUBLE:
			value, err := oq.mrs.GetFloat64(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			lineStr := []byte(fmt.Sprintf("%v", value))
			if err = formatOutputString(oq, lineStr, symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_LONGLONG:
			if uint32(mysqlColumn.Flag())&defines.UNSIGNED_FLAG != 0 {
				if value, err := oq.mrs.GetUint64(oq.ctx, 0, i); err != nil {
					return err
				} else {
					var lineStr []byte
					lineStr = strconv.AppendUint(lineStr, value, 10)
					if err = formatOutputString(oq, lineStr, symbol[i], closeby, flag[i], buffer); err != nil {
						return err
					}
				}
			} else {
				if value, err := oq.mrs.GetInt64(oq.ctx, 0, i); err != nil {
					return err
				} else {
					var lineStr []byte
					lineStr = strconv.AppendInt(lineStr, value, 10)
					if err = formatOutputString(oq, lineStr, symbol[i], closeby, flag[i], buffer); err != nil {
						return err
					}
				}
			}
		// Binary/varbinary has mysql_type_varchar.
		case defines.MYSQL_TYPE_VARCHAR, defines.MYSQL_TYPE_VAR_STRING, defines.MYSQL_TYPE_STRING,
			defines.MYSQL_TYPE_BLOB, defines.MYSQL_TYPE_TEXT, defines.MYSQL_TYPE_GEOMETRY:
			value, err := oq.mrs.GetValue(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			var text []byte
			switch v := value.(type) {
			case []byte:
				text = v
				if !oq.userConfig.Fields.Optionally {
					text = addEscapeToString(text, closeby)
				}
			case []float32:
				text = []byte(types.ArrayToString(v))
			case []float64:
				text = []byte(types.ArrayToString(v))
			case []types.BF16:
				text = []byte(types.ArrayToString(v))
			case []types.Float16:
				text = []byte(types.ArrayToString(v))
			case []int8:
				text = []byte(types.ArrayToString(v))
			case string:
				// Includes the display string for uint8 vectors.
				text = []byte(v)
			default:
				return moerr.NewInternalErrorf(oq.ctx, "unsupported export value %T", value)
			}
			if err = oq.formatText(text, symbol[i], closeby, true, buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_DATE:
			value, err := oq.mrs.GetValue(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if err = oq.formatText([]byte(value.(types.Date).String()), symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_TIME:
			value, err := oq.mrs.GetValue(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if err = oq.formatText([]byte(value.(types.Time).String()), symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_DATETIME:
			value, err := oq.mrs.GetValue(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if err = oq.formatText([]byte(value.(string)), symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_TIMESTAMP:
			value, err := oq.mrs.GetString(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if err = oq.formatText([]byte(value), symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_JSON:
			value, err := oq.mrs.GetValue(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			jsonText := []byte(value.(bytejson.ByteJson).String())
			if err = oq.formatText(jsonText, symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_UUID:
			value, err := oq.mrs.GetString(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if err = oq.formatText([]byte(value), symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		case defines.MYSQL_TYPE_ENUM:
			value, err := oq.mrs.GetString(oq.ctx, 0, i)
			if err != nil {
				return err
			}
			if err = oq.formatText([]byte(value), symbol[i], closeby, flag[i], buffer); err != nil {
				return err
			}
		default:
			return moerr.NewInternalErrorf(oq.ctx, "unsupported column type %d ", mysqlColumn.ColumnType())
		}
	}

	// write the complete CSV row to CSV Writer
	err := writeToCSVFile(oq, buffer.Bytes())
	if err != nil {
		return err
	}
	oq.Rows++
	return err
}

// acceptExportBatch and flushExportBatches have one ordered-consumer owner.
func acceptExportBatch(ep *ExportConfig, value *BatchByte) error {
	if value.err != nil {
		return value.err
	}
	ep.BatchMap[value.index] = value.writeByte
	return flushExportBatches(ep)
}

func flushExportBatches(ep *ExportConfig) error {
	for {
		if ep.ctx != nil && ep.ctx.Err() != nil {
			return ep.ctx.Err()
		}
		next := ep.WriteIndex.Load() + 1
		value, ok := ep.BatchMap[next]
		if !ok {
			return nil
		}
		if err := writeToCSVFile(ep, value); err != nil {
			return err
		}
		delete(ep.BatchMap, next)
		ep.WriteIndex.Store(next)
	}
}

func exportDataFromBatchToCSVFile(ep *ExportConfig) error {
	select {
	case value, ok := <-ep.ByteChan:
		if !ok {
			return moerr.NewInternalErrorNoCtx("export result channel closed before finalization")
		}
		return acceptExportBatch(ep, value)
	default:
		return flushExportBatches(ep)
	}
}

func exportAllDataFromBatches(ep *ExportConfig) error {
	if ep.getExportFormat() == "parquet" {
		return finalizeParquetExport(ep)
	}
	ctx := ep.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	// Submissions have stopped. Canceled workers need not publish their indices.
	target := ep.Index.Load()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := flushExportBatches(ep); err != nil {
			return err
		}
		if ep.WriteIndex.Load() == target {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case value, ok := <-ep.ByteChan:
			if !ok {
				return moerr.NewInternalErrorNoCtx("export result channel closed with missing batches")
			}
			if err := acceptExportBatch(ep, value); err != nil {
				return err
			}
		}
	}
}

// finalizeParquetExport closes the parquet writer and writes the complete parquet file
func finalizeParquetExport(ep *ExportConfig) error {
	// Empty results may deliver no batches. Close a schema-only writer so
	// the output still contains a readable Parquet footer.
	if ep.parquetWriter == nil && ep.FileCnt == 0 {
		writer, err := NewParquetWriter(ep.ctx, ep.mrs)
		if err != nil {
			return err
		}
		ep.parquetWriter = writer
	}
	return ep.flushParquetFile()
}

// writeParquetToFile writes the complete parquet data to the output file
func writeParquetToFile(ep *ExportConfig, data []byte) error {
	var filePath string
	if len(ep.userConfig.StageFilePath) != 0 {
		filePath = getExportFilePath(ep.userConfig.StageFilePath, ep.FileCnt)
	} else {
		filePath = getExportFilePath(ep.userConfig.FilePath, ep.FileCnt)
	}

	// Parse file path to determine file service
	fspath, err := fileservice.ParsePath(filePath)
	if err != nil {
		return err
	}

	if err := process.AuthorizeSQLFileAccessPath(ep.proc, fspath); err != nil {
		return err
	}
	var fs fileservice.FileService
	var readPath string
	if fspath.Service == defines.SharedFileServiceName {
		fs = getPu(ep.service).FileService
		readPath = filePath
	} else {
		fs, readPath, err = fileservice.GetForETLWithParsedPath(process.SQLFileAccessContext(ep.ctx, ep.proc), nil, filePath, fspath)
		if err != nil {
			return err
		}
	}

	// Write the parquet data to file service
	vec := fileservice.IOVector{
		FilePath: readPath,
		Entries: []fileservice.IOEntry{
			{
				Data: data,
				Size: int64(len(data)),
			},
		},
	}

	return fs.Write(ep.ctx, vec)
}

var _ CsvWriter = &ExportConfig{}

func (ec *ExportConfig) init() {
	ctx := ec.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	ec.ctx, ec.cancel = context.WithCancel(ctx)
	ec.ByteChan = make(chan *BatchByte, 10)
	ec.BatchMap = make(map[int32][]byte)
	ec.exportedRows.Store(0)
	ec.Index.Store(0)
	ec.WriteIndex.Store(0)
}

func (ec *ExportConfig) Write(execCtx *ExecCtx, crs *perfcounter.CounterSet, bat *batch.Batch) error {
	if ec.ctx != nil && ec.ctx.Err() != nil {
		return ec.ctx.Err()
	}
	// CSV and JSON conversion runs asynchronously and can outlive runner.Run.
	// The worker copy therefore belongs to the export pipeline, not to the
	// producing statement's allocation account.
	copied, err := cloneExportWorkerBatch(bat, execCtx.ses.GetMemPool())
	if err != nil {
		return err
	}

	ec.exportedRows.Add(uint64(copied.RowCount()))
	idx := ec.Index.Add(1)
	// Parquet is synchronous; CSV/JSON copies belong to joined conversion workers.
	convert := func(fn func(context.Context, FeSession, *batch.Batch, int32, chan *BatchByte, *ExportConfig)) {
		ec.workers.Add(1)
		go func() { defer ec.workers.Done(); fn(ec.ctx, execCtx.ses, copied, idx, ec.ByteChan, ec) }()
	}
	// Choose the appropriate constructor based on export format
	switch ec.getExportFormat() {
	case "jsonline":
		convert(constructJSONLine)
	case "parquet":
		// Parquet export: write batch to parquet writer
		return ec.writeParquet(execCtx, copied)
	default: // csv
		convert(constructByte)
	}

	if err = exportDataFromBatchToCSVFile(ec); err != nil {
		execCtx.ses.Error(execCtx.reqCtx,
			"Error occurred while exporting to file",
			zap.Error(err))
		return err
	}
	return nil
}

func cloneExportWorkerBatch(
	bat *batch.Batch,
	mp *mpool.MPool,
) (*batch.Batch, error) {
	return bat.DupWithoutAllocationAccount(mp)
}

// writeParquet writes a batch to the parquet writer
func (ec *ExportConfig) writeParquet(execCtx *ExecCtx, bat *batch.Batch) error {
	defer bat.Clean(execCtx.ses.GetMemPool())

	// Initialize parquet writer if not already done
	if ec.parquetWriter == nil {
		var err error
		if ec.mrs == nil {
			return moerr.NewInternalError(execCtx.reqCtx, "mrs is nil for parquet export")
		}
		ec.parquetWriter, err = NewParquetWriter(execCtx.reqCtx, ec.mrs)
		if err != nil {
			return err
		}
	}

	// Get timezone from session
	var timeZone *time.Location
	if ss, ok := execCtx.ses.(*Session); ok {
		timeZone = ss.GetTimeZone()
	} else {
		timeZone = time.UTC
	}

	// Write batch to parquet writer
	if err := ec.parquetWriter.WriteBatch(bat, execCtx.ses.GetMemPool(), timeZone); err != nil {
		return err
	}

	// Check if we need to split the file
	splitSize := getEffectiveMaxFileSize(ec)
	if shouldSplitParquetFile(uint64(ec.parquetWriter.Size()), splitSize) {
		// Flush current parquet file
		if err := ec.flushParquetFile(); err != nil {
			return err
		}
		// Increment file counter
		ec.FileCnt++
		// Create new parquet writer for next file
		var err error
		ec.parquetWriter, err = NewParquetWriter(execCtx.reqCtx, ec.mrs)
		if err != nil {
			return err
		}
	}

	return nil
}

// shouldSplitParquetFile checks if the parquet file should be split based on current size
func shouldSplitParquetFile(currentSize, splitSize uint64) bool {
	if splitSize == 0 {
		return false
	}
	return currentSize >= splitSize
}

// flushParquetFile closes the current parquet writer and writes data to file
func (ec *ExportConfig) flushParquetFile() error {
	if ec.parquetWriter == nil {
		return nil
	}

	// Close the parquet writer to get the complete parquet data (including footer)
	writer := ec.parquetWriter
	ec.parquetWriter = nil
	parquetData, err := writer.Close()
	if err != nil {
		return err
	}

	// Write the parquet data to file
	if err := writeParquetToFile(ec, parquetData); err != nil {
		return err
	}

	return nil
}

// finish is called after the producer and ordered consumer stop accessing ec.
func (ec *ExportConfig) finish(err error) error {
	if ec == nil {
		return err
	}
	if err == nil && ec.ctx != nil {
		err = ec.ctx.Err()
	}
	if err != nil {
		if ec.cancel != nil {
			ec.cancel()
		}
		err = exportCleanupError(err, ec.closeFile(err))
	}
	ec.workers.Wait()
	if err == nil {
		if ec.AsyncWriter != nil || ec.AsyncGroup != nil {
			err = Close(ec)
		}
		if err == nil && ec.ctx != nil {
			err = ec.ctx.Err()
		}
	}
	if ec.cancel != nil {
		ec.cancel()
	}
	// No worker can publish or read request fields beyond this point.
	ec.ByteChan, ec.BatchMap = nil, nil
	ec.mrs, ec.ctx, ec.cancel = nil, nil, nil
	ec.Ctx, ec.parquetWriter = nil, nil
	ec.proc = nil
	return err
}

func (ec *ExportConfig) Close() {
	if ec != nil {
		_ = ec.finish(context.Canceled)
	}
}

// getExportFormat returns the export format, defaulting to "csv" if not specified
func (ec *ExportConfig) getExportFormat() string {
	if ec.userConfig.ExportFormat == "" {
		return "csv"
	}
	return ec.userConfig.ExportFormat
}

// inferFormatFromSuffix infers the export format from file suffix.
// Returns empty string if suffix is not recognized.
func inferFormatFromSuffix(filePath string) string {
	lowerPath := strings.ToLower(filePath)

	// Check for known suffixes
	switch {
	case strings.HasSuffix(lowerPath, ".csv"):
		return "csv"
	case strings.HasSuffix(lowerPath, ".jsonl"),
		strings.HasSuffix(lowerPath, ".jsonline"),
		strings.HasSuffix(lowerPath, ".ndjson"):
		return "jsonline"
	case strings.HasSuffix(lowerPath, ".parquet"):
		return "parquet"
	default:
		return ""
	}
}

// validateExportFormat validates that FORMAT matches file suffix,
// or infers FORMAT from suffix if not specified.
func validateExportFormat(ctx context.Context, ep *tree.ExportParam) error {
	if ep == nil {
		return nil
	}

	inferredFormat := inferFormatFromSuffix(ep.FilePath)

	// Case 1: No FORMAT specified - infer from suffix
	if ep.ExportFormat == "" {
		if inferredFormat != "" {
			ep.ExportFormat = inferredFormat
		} else {
			// Unknown suffix, default to csv
			ep.ExportFormat = "csv"
		}
		return nil
	}

	// Case 2: FORMAT specified - validate against suffix if suffix is recognized
	if inferredFormat != "" && ep.ExportFormat != inferredFormat {
		// Get the actual suffix for error message
		lowerPath := strings.ToLower(ep.FilePath)
		var suffix string
		for _, s := range []string{".csv", ".jsonl", ".jsonline", ".ndjson", ".parquet"} {
			if strings.HasSuffix(lowerPath, s) {
				suffix = s
				break
			}
		}
		return moerr.NewInternalErrorf(ctx, "format '%s' does not match file suffix '%s'", ep.ExportFormat, suffix)
	}

	// Case 3: FORMAT specified with unknown suffix - allow
	return nil
}

// constructJSONLine constructs JSONLINE format output from a batch
func constructJSONLine(ctx context.Context, obj FeSession, bat *batch.Batch, index int32, ByteChan chan *BatchByte, ep *ExportConfig) {
	var (
		ok      bool
		backSes *backSession
		ss      *Session
		mp      *mpool.MPool
	)

	if ss, ok = obj.(*Session); !ok {
		backSes = obj.(*backSession)
		mp = backSes.GetMemPool()
	} else {
		mp = ss.GetMemPool()
	}
	defer bat.Clean(mp)
	if ctx.Err() != nil {
		return
	}

	buffer := &bytes.Buffer{}
	columnNames := make([]string, len(ep.mrs.Columns))
	for i, col := range ep.mrs.Columns {
		columnNames[i] = col.Name()
	}

	for i := 0; i < bat.RowCount(); i++ {
		if ctx.Err() != nil {
			return
		}
		row := make(map[string]interface{})
		for j, vec := range bat.Vecs {
			colName := columnNames[j]
			if vec.GetNulls().Contains(uint64(i)) {
				row[colName] = nil
				continue
			}
			val, err := vectorValueToJSON(vec, i, ss, backSes)
			if err != nil {
				if !sendExportBatchByte(ctx, ByteChan, &BatchByte{
					err: err,
				}) {
					return
				}
				return
			}
			row[colName] = val
		}
		jsonBytes, err := json.Marshal(row)
		if err != nil {
			if !sendExportBatchByte(ctx, ByteChan, &BatchByte{
				err: moerr.NewInternalErrorf(ctx, "failed to marshal JSON: %v", err),
			}) {
				return
			}
			return
		}
		buffer.Write(jsonBytes)
		buffer.WriteByte('\n')
	}

	reslen := buffer.Len()
	result := make([]byte, reslen)
	copy(result, buffer.Bytes())
	buffer = nil

	if !sendExportBatchByte(ctx, ByteChan, &BatchByte{
		index:     index,
		writeByte: result,
		err:       nil,
	}) {
		return
	}

}

// vectorValueToJSON converts a vector value at index i to a JSON-compatible Go value
func vectorValueToJSON(vec *vector.Vector, i int, ss *Session, backSes *backSession) (interface{}, error) {
	switch vec.GetType().Oid {
	case types.T_json:
		val := types.DecodeJson(vec.GetBytesAt(i))
		// Return as raw JSON string to be embedded
		return json.RawMessage(val.String()), nil
	case types.T_bool:
		return vector.GetFixedAtNoTypeCheck[bool](vec, i), nil
	case types.T_bit:
		val := vector.GetFixedAtNoTypeCheck[uint64](vec, i)
		return val, nil
	case types.T_int8:
		return vector.GetFixedAtNoTypeCheck[int8](vec, i), nil
	case types.T_int16:
		return vector.GetFixedAtNoTypeCheck[int16](vec, i), nil
	case types.T_int32:
		return vector.GetFixedAtNoTypeCheck[int32](vec, i), nil
	case types.T_int64:
		return vector.GetFixedAtNoTypeCheck[int64](vec, i), nil
	case types.T_uint8:
		return vector.GetFixedAtNoTypeCheck[uint8](vec, i), nil
	case types.T_uint16:
		return vector.GetFixedAtNoTypeCheck[uint16](vec, i), nil
	case types.T_uint32:
		return vector.GetFixedAtNoTypeCheck[uint32](vec, i), nil
	case types.T_uint64:
		return vector.GetFixedAtNoTypeCheck[uint64](vec, i), nil
	case types.T_float32:
		return vector.GetFixedAtNoTypeCheck[float32](vec, i), nil
	case types.T_float64:
		return vector.GetFixedAtNoTypeCheck[float64](vec, i), nil
	case types.T_char, types.T_varchar, types.T_text:
		return string(vec.GetBytesAt(i)), nil
	case types.T_binary, types.T_varbinary, types.T_blob:
		// Bare JSON strings, even valid Base64, are ordinary user data.
		return map[string]any{external.JsonBinaryKey: base64.StdEncoding.EncodeToString(vec.GetBytesAt(i))}, nil
	case types.T_datalink:
		return string(vec.GetBytesAt(i)), nil
	case types.T_geometry, types.T_geometry32:
		return planfunction.GeometryPayloadToText(vec.GetBytesAt(i))
	case types.T_array_float32:
		return types.BytesToArray[float32](vec.GetBytesAt(i)), nil
	case types.T_array_float64:
		return types.BytesToArray[float64](vec.GetBytesAt(i)), nil
	case types.T_array_bf16:
		// bf16/f16 are uint16-backed; widen to float32 so JSON emits their float values
		// (a raw []BF16 would marshal the uint16 bit patterns).
		return types.BF16ToFloat32Slice(types.BytesToArray[types.BF16](vec.GetBytesAt(i))), nil
	case types.T_array_float16:
		return types.Float16ToFloat32Slice(types.BytesToArray[types.Float16](vec.GetBytesAt(i))), nil
	case types.T_array_int8:
		return types.BytesToArray[int8](vec.GetBytesAt(i)), nil
	case types.T_array_uint8:
		// []uint8 aliases []byte and json.Marshal would base64-encode it; widen to
		// []uint16 so it serializes as a JSON number array like the other vectors.
		src := types.BytesToArray[uint8](vec.GetBytesAt(i))
		out := make([]uint16, len(src))
		for k, v := range src {
			out[k] = uint16(v)
		}
		return out, nil
	case types.T_date:
		val := vector.GetFixedAtNoTypeCheck[types.Date](vec, i)
		return val.String(), nil
	case types.T_datetime:
		scale := vec.GetType().Scale
		val := vector.GetFixedAtNoTypeCheck[types.Datetime](vec, i).String2(scale)
		return val, nil
	case types.T_time:
		scale := vec.GetType().Scale
		val := vector.GetFixedAtNoTypeCheck[types.Time](vec, i).String2(scale)
		return val, nil
	case types.T_timestamp:
		var timeZone *time.Location
		if ss != nil {
			timeZone = ss.GetTimeZone()
		} else if backSes != nil {
			timeZone = backSes.GetTimeZone()
		} else {
			timeZone = time.UTC
		}
		scale := vec.GetType().Scale
		val := vector.GetFixedAtNoTypeCheck[types.Timestamp](vec, i).String2(timeZone, scale)
		return val, nil
	case types.T_decimal64:
		scale := vec.GetType().Scale
		val := vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, i).Format(scale)
		return val, nil
	case types.T_decimal128:
		scale := vec.GetType().Scale
		val := vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, i).Format(scale)
		return val, nil
	case types.T_decimal256:
		scale := vec.GetType().Scale
		val := vector.GetFixedAtNoTypeCheck[types.Decimal256](vec, i).Format(scale)
		return val, nil
	case types.T_uuid:
		val := vector.GetFixedAtNoTypeCheck[types.Uuid](vec, i).String()
		return val, nil
	case types.T_Rowid:
		val := vector.GetFixedAtNoTypeCheck[types.Rowid](vec, i)
		return val.String(), nil
	case types.T_Blockid:
		val := vector.GetFixedAtNoTypeCheck[types.Blockid](vec, i)
		return val.String(), nil
	case types.T_enum:
		val := vector.GetFixedAtNoTypeCheck[types.Enum](vec, i).String()
		return val, nil
	default:
		return nil, moerr.NewInternalErrorf(context.Background(), "vectorValueToJSON: unsupported type %d", vec.GetType().Oid)
	}
}
