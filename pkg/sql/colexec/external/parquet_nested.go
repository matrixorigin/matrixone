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
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/parquet-go/parquet-go"
)

// isNestedTargetTypeSupported checks if nested type can map to target type
func isNestedTargetTypeSupported(t types.T) bool {
	switch t {
	case types.T_json, types.T_text, types.T_varchar, types.T_char:
		return true
	default:
		return false
	}
}

// getNestedMapper creates mapper for nested type column
func (h *ParquetHandler) getNestedMapper(col *parquet.Column, dt plan.Type) *columnMapper {
	return &columnMapper{
		srcNull:            col.Optional(),
		dstNull:            !dt.NotNullable,
		maxDefinitionLevel: byte(col.MaxDefinitionLevel()),
		mapper:             nil, // nested columns use row mode
	}
}

// projectedParquetRowGroup exposes only the selected physical leaf chunks to
// parquet-go's row reader. The chunks retain their source column indexes so the
// existing nested reconstruction logic can consume the returned rows directly.
type projectedParquetRowGroup struct {
	rowGroup parquet.RowGroup
	schema   *parquet.Schema
	chunks   []parquet.ColumnChunk
}

func (g *projectedParquetRowGroup) NumRows() int64 {
	return g.rowGroup.NumRows()
}

func (g *projectedParquetRowGroup) ColumnChunks() []parquet.ColumnChunk {
	return g.chunks
}

func (g *projectedParquetRowGroup) Schema() *parquet.Schema {
	return g.schema
}

func (*projectedParquetRowGroup) SortingColumns() []parquet.SortingColumn {
	return nil
}

func (g *projectedParquetRowGroup) Rows() parquet.Rows {
	return parquet.NewRowGroupRowReader(g)
}

func projectParquetRowGroup(
	ctx context.Context,
	rowGroup parquet.RowGroup,
	columns []*parquet.Column,
) (parquet.RowGroup, error) {
	if rowGroup == nil || rowGroup.Schema() == nil {
		return nil, moerr.NewInternalError(ctx, "cannot project a nil parquet row group")
	}

	root := make(parquet.Group, len(columns))
	for _, col := range columns {
		if col != nil {
			root[col.Name()] = col
		}
	}
	if len(root) == 0 {
		return nil, moerr.NewInternalError(ctx, "parquet row projection has no physical columns")
	}

	sourceSchema := rowGroup.Schema()
	projectedSchema := parquet.NewSchema(sourceSchema.Name(), root)
	sourceChunks := rowGroup.ColumnChunks()
	projectedChunks := make([]parquet.ColumnChunk, 0, len(projectedSchema.Columns()))
	for _, path := range projectedSchema.Columns() {
		leaf, ok := sourceSchema.Lookup(path...)
		if !ok || leaf.ColumnIndex < 0 || leaf.ColumnIndex >= len(sourceChunks) {
			return nil, moerr.NewInternalErrorf(ctx,
				"parquet projected column %v does not map to a physical leaf chunk", path)
		}
		projectedChunks = append(projectedChunks, sourceChunks[leaf.ColumnIndex])
	}

	return &projectedParquetRowGroup{
		rowGroup: rowGroup,
		schema:   projectedSchema,
		chunks:   projectedChunks,
	}, nil
}

// getDataByRow reads data row by row when all projected physical columns are
// nested. Mixed nested/scalar projections use getDataByRowAndPage below.
func (h *ParquetHandler) getDataByRow(bat *batch.Batch, param *ExternalParam, proc *process.Process) error {
	_, span := trace.Start(proc.Ctx, "ParquetHandler.getDataByRow")
	defer span.End()

	rowModeStart := time.Now()
	defer func() {
		param.addParquetProfile(process.ParquetProfileStats{
			RowModeTime: time.Since(rowModeStart).Nanoseconds(),
		})
	}()
	if h.batchCnt <= 0 {
		bat.SetRowCount(0)
		return nil
	}
	batchLimit := int(h.batchCnt)

	if h.offset > 0 {
		if err := h.rowReader.SeekToRow(h.offset); err != nil {
			return moerr.ConvertGoError(param.Ctx, err)
		}
	}

	// Bound decoder lookahead before the actual materialized batch size can be
	// checked. Any unread rows are revisited from h.offset on the next call.
	const maxReadRows = 1024
	rowBuf := make([]parquet.Row, min(batchLimit, maxReadRows))
	rowsRead := 0
	eof := false
	batchBoundary := false
	checkpoints := make([]vector.AppendCheckpoint, len(bat.Vecs))
	for rowsRead < batchLimit && !h.parquetBatchAtByteBudget(bat, rowsRead, param) {
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		toRead := nextParquetBatchRows(rowsRead, min(len(rowBuf), batchLimit-rowsRead), h.estimatedBatchSize(bat, rowsRead, param), param.maxBatchSize)
		n, err := h.rowReader.ReadRows(rowBuf[:toRead])
		if err != nil && !errors.Is(err, io.EOF) {
			return moerr.ConvertGoError(param.Ctx, err)
		}
		if n < 0 || n > len(rowBuf) {
			return moerr.NewInvalidInputf(param.Ctx,
				"malformed parquet row reader: returned %d rows for buffer of %d",
				n, len(rowBuf))
		}
		if errors.Is(err, io.EOF) {
			eof = true
		}
		for _, row := range rowBuf[:n] {
			if err := context.Cause(proc.Ctx); err != nil {
				return err
			}
			for colIdx, vec := range bat.Vecs {
				if vec != nil {
					checkpoints[colIdx] = vec.MakeAppendCheckpoint()
				}
			}
			if err := h.processRow(row, bat, param, proc); err != nil {
				for colIdx, vec := range bat.Vecs {
					if vec != nil {
						err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoints[colIdx], 1))
					}
				}
				return err
			}
			if h.parquetBatchAtByteBudget(bat, rowsRead+1, param) {
				if rowsRead > 0 {
					var err error
					for colIdx, vec := range bat.Vecs {
						if vec != nil {
							err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoints[colIdx], 1))
						}
					}
					if err != nil {
						return err
					}
					batchBoundary = true
					break
				}
				rowsRead++
				batchBoundary = true
				break
			}
			rowsRead++
		}
		if n == 0 || eof || batchBoundary || h.parquetBatchAtByteBudget(bat, rowsRead, param) {
			break
		}
	}
	if eof && !batchBoundary {
		if err := validateParquetRowModeEOF(param.Ctx, h.offset+int64(rowsRead), h.rowGroupRows); err != nil {
			h.cleanup()
			return err
		}
	}

	bat.SetRowCount(rowsRead)
	h.offset += int64(rowsRead)

	finish := (eof && rowsRead == 0) || h.isFinished()
	if finish {
		h.cleanup()
		// File completion (FileFin/End) is now handled by Call's finishCurrentFile
	}

	return nil
}

// getDataByRowAndPage combines the two Parquet readers when a projection has
// both nested and scalar columns. The row reader is restricted to nested
// columns so it can reconstruct LIST values that span data pages, while scalar
// columns continue to use the vectorized page mappers.
func (h *ParquetHandler) getDataByRowAndPage(bat *batch.Batch, param *ExternalParam, proc *process.Process) error {
	_, span := trace.Start(proc.Ctx, "ParquetHandler.getDataByRowAndPage")
	defer span.End()

	rowModeStart := time.Now()
	defer func() {
		param.addParquetProfile(process.ParquetProfileStats{
			RowModeTime: time.Since(rowModeStart).Nanoseconds(),
		})
	}()

	if h.batchCnt <= 0 {
		bat.SetRowCount(0)
		return nil
	}
	if h.rowReader == nil {
		return moerr.NewInternalError(proc.Ctx, "parquet hybrid mode has no row reader")
	}
	var warnings parquetAssignmentWarnings
	mappingProc := proc
	if h.timeAssignment {
		mappingProc = warnings.mappingProcess(proc)
		defer warnings.Reset()
	}

	batchLimit := int(h.batchCnt)
	rowStart := h.offset
	if err := h.rowReader.SeekToRow(rowStart); err != nil {
		return moerr.ConvertGoError(param.Ctx, err)
	}

	// Keep row-reader lookahead bounded. If the byte budget accepts fewer rows
	// than were decoded, the reader is rewound to the accepted boundary below.
	const maxReadRows = 1024
	rowBuf := make([]parquet.Row, min(batchLimit, maxReadRows))
	length := 0
	eof := false
	batchBoundary := false

	rollbackRows := func(checkpoints []vector.AppendCheckpoint, attemptedRows int) (err error) {
		for colIdx, vec := range bat.Vecs {
			if vec != nil {
				err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoints[colIdx], attemptedRows))
			}
		}
		return err
	}

	for length < batchLimit && !h.parquetBatchAtByteBudget(bat, length, param) {
		available := int64(batchLimit - length)
		for _, colIdx := range h.dataColIndices {
			eofPage, err := h.ensureCurrentPage(colIdx, param)
			if err != nil {
				return err
			}
			if eofPage {
				if err := validateParquetPageModeEOF(param.Ctx, h.offset+int64(length), h.rowGroupRows); err != nil {
					return h.closePagesOnError(param.Ctx, err)
				}
				available = 0
				break
			}
			page := h.currentPage[colIdx]
			if err := validateParquetPageRows(param.Ctx, page.NumRows(), h.pageOffset[colIdx],
				h.offset+int64(length), h.rowGroupRows); err != nil {
				return h.closePagesOnError(param.Ctx, err)
			}
			if len(page.RepetitionLevels()) != 0 && !h.mappers[colIdx].allowRepetition {
				return h.closePagesOnError(param.Ctx, moerr.NewNYI(param.Ctx, "page has repetition"))
			}
			available = min(available, page.NumRows()-h.pageOffset[colIdx])
		}
		if available <= 0 {
			break
		}

		toRead := int64(nextParquetBatchRows(length, int(available),
			h.estimatedBatchSize(bat, length, param), param.maxBatchSize))
		if length > 0 && param.maxBatchSize > 0 && len(h.budgetColIndices) > 0 {
			remainingBudget := parquetRemainingBudget(h.estimatedBatchSize(bat, length, param), param.maxBatchSize)
			toRead = min(toRead, h.rowsToSourceBudget(toRead, remainingBudget))
		}
		toRead = min(toRead, int64(len(rowBuf)))
		if toRead <= 0 {
			break
		}

		n, readErr := h.rowReader.ReadRows(rowBuf[:toRead])
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return moerr.ConvertGoError(param.Ctx, readErr)
		}
		if errors.Is(readErr, io.EOF) {
			eof = true
		}
		if n < 0 || n > int(toRead) {
			return moerr.NewInvalidInputf(param.Ctx,
				"malformed parquet row reader: returned %d rows for buffer of %d", n, toRead)
		}
		if n == 0 {
			break
		}
		if int64(n) > available {
			return h.closePagesOnError(param.Ctx, moerr.NewInvalidInputf(param.Ctx,
				"parquet row reader returned %d rows, but scalar pages have only %d rows available", n, available))
		}

		checkpoints := make([]vector.AppendCheckpoint, len(bat.Vecs))
		for colIdx, vec := range bat.Vecs {
			if vec != nil {
				checkpoints[colIdx] = vec.MakeAppendCheckpoint()
			}
		}
		batchBytesBefore := h.physicalBatchSize(bat)
		for _, row := range rowBuf[:n] {
			if err := context.Cause(proc.Ctx); err != nil {
				return vector.JoinAppendRollbackError(err, rollbackRows(checkpoints, n))
			}
			if err := h.processNestedRow(row, bat, param, proc); err != nil {
				return vector.JoinAppendRollbackError(err, rollbackRows(checkpoints, n))
			}
		}
		if _, err := h.mapCurrentPageRows(bat, param, mappingProc, int64(n)); err != nil {
			return h.closePagesOnError(param.Ctx, vector.JoinAppendRollbackError(err, rollbackRows(checkpoints, n)))
		}

		accepted := n
		if h.parquetBatchAtByteBudget(bat, length+n, param) {
			acceptedRows := h.parquetRowsToByteBudget(
				bat, length, length+n, batchBytesBefore, param)
			accepted = acceptedRows - length
			if accepted < 0 {
				accepted = 0
			}
			if accepted < n {
				if rollbackErr := rollbackRows(checkpoints, n); rollbackErr != nil {
					return rollbackErr
				}
				warnings.Reset()
				if accepted > 0 {
					for _, row := range rowBuf[:accepted] {
						if err := h.processNestedRow(row, bat, param, proc); err != nil {
							return vector.JoinAppendRollbackError(err, rollbackRows(checkpoints, accepted))
						}
					}
					if _, err := h.mapCurrentPageRows(bat, param, mappingProc, int64(accepted)); err != nil {
						return h.closePagesOnError(param.Ctx, vector.JoinAppendRollbackError(err, rollbackRows(checkpoints, accepted)))
					}
				}
				// The row reader has already decoded n rows. Rewind the unread
				// suffix so the next batch starts at the same logical row as the
				// scalar page offsets.
				if err := h.rowReader.SeekToRow(rowStart + int64(length+accepted)); err != nil {
					return vector.JoinAppendRollbackError(moerr.ConvertGoError(param.Ctx, err), rollbackRows(checkpoints, accepted))
				}
				batchBoundary = true
			}
		}

		h.advanceCurrentPages(int64(accepted))
		length += accepted
		warnings.Flush(proc)
		if accepted < n || h.parquetBatchAtByteBudget(bat, length, param) {
			batchBoundary = true
		}
		if n < int(toRead) || eof || batchBoundary {
			break
		}
	}

	if eof && !batchBoundary {
		if err := validateParquetRowModeEOF(param.Ctx, h.offset+int64(length), h.rowGroupRows); err != nil {
			h.cleanup()
			return err
		}
	}

	bat.SetRowCount(length)
	h.offset += int64(length)
	finish := (eof && length == 0) || h.isFinished()
	if finish {
		h.cleanup()
		if err := h.closePages(param.Ctx); err != nil {
			return err
		}
	}
	return nil
}

// cleanup releases resources
func (h *ParquetHandler) cleanup() {
	if h.rowReader != nil {
		h.rowReader.Close()
		h.rowReader = nil
	}
	for _, mapper := range h.mappers {
		if mapper != nil && mapper.rowBuffer != nil {
			mapper.rowBuffer.Reset()
			mapper.rowBuffer = nil
		}
	}
}

// processRow processes a single row
func (h *ParquetHandler) processRow(row parquet.Row, bat *batch.Batch, param *ExternalParam, proc *process.Process) error {
	for colIdx, col := range h.cols {
		if col == nil || param.Cols[colIdx].Hidden || h.mappers[colIdx] == nil {
			continue
		}
		vec := bat.Vecs[colIdx]
		def := param.Cols[colIdx]

		if !col.Leaf() {
			if err := h.processNestedValue(row, col, h.mappers[colIdx], vec, def, proc); err != nil {
				return err
			}
		} else {
			if err := h.processLeafValue(row, col, vec, def, proc, h.mappers[colIdx]); err != nil {
				return err
			}
		}
	}
	return nil
}

// processNestedRow materializes only nested columns. Scalar leaf columns are
// populated by the page mapper in the hybrid path.
func (h *ParquetHandler) processNestedRow(row parquet.Row, bat *batch.Batch, param *ExternalParam, proc *process.Process) error {
	for _, colIdx := range h.nestedColIndices {
		col := h.cols[colIdx]
		if col == nil || param.Cols[colIdx].Hidden || h.mappers[colIdx] == nil {
			continue
		}
		if err := h.processNestedValue(row, col, h.mappers[colIdx], bat.Vecs[colIdx], param.Cols[colIdx], proc); err != nil {
			return err
		}
	}
	return nil
}

// processLeafValue processes a leaf column value
func (h *ParquetHandler) processLeafValue(
	row parquet.Row,
	col *parquet.Column,
	vec *vector.Vector,
	def *plan.ColDef,
	proc *process.Process,
	mapper ...*columnMapper,
) error {
	var columnMapping *columnMapper
	if len(mapper) != 0 {
		columnMapping = mapper[0]
	}
	colIndex := col.Index()
	var value parquet.Value
	found := false
	for _, v := range row {
		if v.Column() == colIndex {
			value = v
			found = true
			break
		}
	}

	if !found {
		return appendNull(vec, def, columnMapping, proc, h.outputPool(proc))
	}
	isNull, err := validateParquetLeafValue(proc.Ctx, col, value)
	if err != nil {
		return err
	}
	if isNull {
		return appendNull(vec, def, columnMapping, proc, h.outputPool(proc))
	}

	if !canAppendParquetRowLeafDirectly(types.T(def.Typ.Id), col.Type()) {
		if columnMapping == nil || columnMapping.mapper == nil {
			return moerr.NewNYIf(proc.Ctx, "row mode convert to %s", types.T(def.Typ.Id).String())
		}
		return mapParquetRowLeafWithPageMapper(value, col, columnMapping, vec, proc)
	}
	return appendLeafValue(value, col, vec, def, proc, h.outputPool(proc))
}

func canAppendParquetRowLeafDirectly(targetType types.T, sourceType parquet.Type) bool {
	sourceKind := sourceType.Kind()
	simpleScalar := sourceKind == parquet.Boolean ||
		sourceKind == parquet.Int32 ||
		sourceKind == parquet.Int64 ||
		sourceKind == parquet.Float ||
		sourceKind == parquet.Double
	switch targetType {
	case types.T_bool,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64:
		return simpleScalar
	case types.T_char, types.T_varchar, types.T_text, types.T_blob,
		types.T_binary, types.T_varbinary:
		return isPlainStringLikeType(sourceType)
	default:
		return false
	}
}

func mapParquetRowLeafWithPageMapper(
	value parquet.Value,
	col *parquet.Column,
	mapper *columnMapper,
	vec *vector.Vector,
	proc *process.Process,
) error {
	if mapper.rowBuffer == nil {
		schema := parquet.NewSchema("row", parquet.Group{col.Name(): col})
		mapper.rowBuffer = parquet.NewBuffer(schema)
	} else {
		mapper.rowBuffer.Reset()
	}
	localValue := value.Level(0, value.DefinitionLevel(), 0)
	if _, err := mapper.rowBuffer.WriteRows([]parquet.Row{{localValue}}); err != nil {
		return moerr.ConvertGoError(proc.Ctx, err)
	}
	chunks := mapper.rowBuffer.ColumnChunks()
	if len(chunks) != 1 {
		return moerr.NewInternalErrorf(proc.Ctx,
			"row mode leaf projection for %s produced %d chunks", col.Name(), len(chunks))
	}
	pages := chunks[0].Pages()
	page, err := pages.ReadPage()
	if err != nil {
		_ = pages.Close()
		return moerr.ConvertGoError(proc.Ctx, err)
	}
	mapErr := mapper.mapping(page, proc, vec)
	closeErr := pages.Close()
	if mapErr != nil {
		return mapErr
	}
	if closeErr != nil {
		return moerr.ConvertGoError(proc.Ctx, closeErr)
	}
	return nil
}

func validateParquetLeafValue(ctx context.Context, col *parquet.Column, value parquet.Value) (bool, error) {
	maxDefinitionLevel := col.MaxDefinitionLevel()
	definitionLevel := value.DefinitionLevel()
	if definitionLevel > maxDefinitionLevel {
		return false, moerr.NewInvalidInputf(ctx,
			"malformed parquet leaf value: definition level %d exceeds maximum %d",
			definitionLevel, maxDefinitionLevel)
	}
	expectedNull := definitionLevel < maxDefinitionLevel
	if expectedNull != value.IsNull() {
		return false, moerr.NewInvalidInputf(ctx,
			"malformed parquet leaf value: NULL status disagrees with definition level %d",
			definitionLevel)
	}
	return expectedNull, nil
}

// appendNull appends a NULL value to vector
func appendNull(vec *vector.Vector, def *plan.ColDef, mapper *columnMapper, proc *process.Process, pool *mpool.MPool) error {
	if def.NotNull {
		if mapper != nil && mapper.loadTargetColumn != "" {
			return mapper.nullViolation(proc.Ctx)
		}
		return moerr.NewConstraintViolation(proc.Ctx, "NULL value not allowed")
	}
	return vector.AppendAny(vec, nil, true, pool)
}

// appendLeafValue appends a leaf value to vector
func appendLeafValue(
	v parquet.Value,
	col *parquet.Column,
	vec *vector.Vector,
	def *plan.ColDef,
	proc *process.Process,
	pool *mpool.MPool,
) error {
	targetType := types.T(def.Typ.Id)
	st := col.Type()

	switch targetType {
	case types.T_bool:
		value, err := parquetValueToBool(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, value, false, pool)
	case types.T_int8:
		value, err := parquetRowValueToInt64(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		if value < math.MinInt8 || value > math.MaxInt8 {
			return moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows TINYINT", value)
		}
		return vector.AppendFixed(vec, int8(value), false, pool)
	case types.T_int16:
		value, err := parquetRowValueToInt64(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		if value < math.MinInt16 || value > math.MaxInt16 {
			return moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows SMALLINT", value)
		}
		return vector.AppendFixed(vec, int16(value), false, pool)
	case types.T_int32:
		value, err := parquetRowValueToInt64(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		if value < math.MinInt32 || value > math.MaxInt32 {
			return moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows INT", value)
		}
		return vector.AppendFixed(vec, int32(value), false, pool)
	case types.T_int64:
		value, err := parquetRowValueToInt64(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, value, false, pool)
	case types.T_uint8:
		value, err := parquetRowValueToUint64(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		if value > math.MaxUint8 {
			return moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows TINYINT UNSIGNED", value)
		}
		return vector.AppendFixed(vec, uint8(value), false, pool)
	case types.T_uint16:
		value, err := parquetRowValueToUint64(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		if value > math.MaxUint16 {
			return moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows SMALLINT UNSIGNED", value)
		}
		return vector.AppendFixed(vec, uint16(value), false, pool)
	case types.T_uint32:
		value, err := parquetRowValueToUint64(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		if value > math.MaxUint32 {
			return moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows INT UNSIGNED", value)
		}
		return vector.AppendFixed(vec, uint32(value), false, pool)
	case types.T_uint64:
		value, err := parquetRowValueToUint64(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, value, false, pool)
	case types.T_float32:
		value, err := parquetValueToFloat32(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, value, false, pool)
	case types.T_float64:
		value, err := parquetValueToFloat64(proc.Ctx, st, v)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, value, false, pool)
	case types.T_char, types.T_varchar, types.T_text, types.T_blob,
		types.T_binary, types.T_varbinary:
		return appendParquetVarlenValue(proc.Ctx, vec, v.ByteArray(), false, pool, types.MustTypeFromPlan(def.Typ))
	default:
		return moerr.NewNYIf(proc.Ctx, "row mode convert to %s", targetType.String())
	}
}

func parquetRowValueToInt64(ctx context.Context, st parquet.Type, v parquet.Value) (int64, error) {
	if isParquetRoundedIntegerSource(st) {
		return parquetValueToRoundedInt64(ctx, st, v)
	}
	return parquetValueToInt64(ctx, st, v)
}

func parquetRowValueToUint64(ctx context.Context, st parquet.Type, v parquet.Value) (uint64, error) {
	if isParquetRoundedIntegerSource(st) {
		return parquetValueToRoundedUint64(ctx, st, v)
	}
	return parquetValueToUint64(ctx, st, v)
}

// processNestedValue processes a nested column value
func (h *ParquetHandler) processNestedValue(
	row parquet.Row,
	col *parquet.Column,
	mapper *columnMapper,
	vec *vector.Vector,
	def *plan.ColDef,
	proc *process.Process,
) error {
	colValues := extractNestedColumnValues(row, col)
	if err := validateParquetNestedValues(proc.Ctx, col, colValues); err != nil {
		return err
	}

	if mapper != nil && mapper.listValuesMapper != nil {
		return mapper.listValuesMapper(mapper, colValues, 1, proc, vec)
	}
	if isNestedColumnNull(colValues, col) {
		return appendNull(vec, def, mapper, proc, h.outputPool(proc))
	}

	nested, err := reconstructNestedValue(proc.Ctx, col, colValues)
	if err != nil {
		return moerr.NewInternalErrorf(proc.Ctx,
			"failed to reconstruct nested column %s: %v", col.Name(), err)
	}

	return writeNestedToVector(nested, types.MustTypeFromPlan(def.Typ), vec, proc, h.outputPool(proc))
}

func validateParquetNestedValues(ctx context.Context, col *parquet.Column, values []parquet.Value) error {
	if col == nil {
		return moerr.NewInvalidInput(ctx, "malformed parquet nested column: column is nil")
	}

	for i, value := range values {
		leaf := findNestedLeafByIndex(col, value.Column())
		if leaf == nil {
			return moerr.NewInvalidInputf(ctx,
				"malformed parquet nested value at row %d: column index %d is not in %s",
				i, value.Column(), col.Name())
		}
		if value.RepetitionLevel() < 0 || value.RepetitionLevel() > leaf.MaxRepetitionLevel() {
			return moerr.NewInvalidInputf(ctx,
				"malformed parquet nested value at row %d: repetition level %d exceeds maximum %d",
				i, value.RepetitionLevel(), leaf.MaxRepetitionLevel())
		}
		if _, err := validateParquetLeafValue(ctx, leaf, value); err != nil {
			return err
		}
		if !value.IsNull() && value.Kind() != leaf.Type().Kind() {
			return moerr.NewInvalidInputf(ctx,
				"malformed parquet nested value at row %d: value kind %s, expected %s",
				i, value.Kind(), leaf.Type().Kind())
		}
	}
	return nil
}

func findNestedLeafByIndex(col *parquet.Column, index int) *parquet.Column {
	if col == nil {
		return nil
	}
	if col.Leaf() {
		if col.Index() == index {
			return col
		}
		return nil
	}
	for _, child := range col.Columns() {
		if leaf := findNestedLeafByIndex(child, index); leaf != nil {
			return leaf
		}
	}
	return nil
}

// extractNestedColumnValues extracts all values for a nested column from row
func extractNestedColumnValues(row parquet.Row, col *parquet.Column) []parquet.Value {
	startIdx, endIdx := getNestedColumnIndexRange(col)
	var values []parquet.Value
	for _, v := range row {
		colIdx := v.Column()
		if colIdx >= startIdx && colIdx < endIdx {
			values = append(values, v)
		}
	}
	return values
}

// getNestedColumnIndexRange gets leaf column index range for nested column
func getNestedColumnIndexRange(col *parquet.Column) (start, end int) {
	leaves := collectLeafColumns(col)
	if len(leaves) == 0 {
		return -1, -1
	}
	start = leaves[0].Index()
	end = leaves[len(leaves)-1].Index() + 1
	return
}

// collectLeafColumns recursively collects all leaf columns
func collectLeafColumns(col *parquet.Column) []*parquet.Column {
	if col.Leaf() {
		return []*parquet.Column{col}
	}
	var leaves []*parquet.Column
	for _, child := range col.Columns() {
		leaves = append(leaves, collectLeafColumns(child)...)
	}
	return leaves
}

// isNestedColumnNull checks if nested column is NULL
func isNestedColumnNull(values []parquet.Value, col *parquet.Column) bool {
	if len(values) == 0 {
		return true
	}
	if col != nil && col.Optional() {
		return values[0].DefinitionLevel() < col.MaxDefinitionLevel()
	}
	return false
}

// reconstructNestedValue reconstructs nested structure to Go type
func reconstructNestedValue(ctx context.Context, col *parquet.Column, values []parquet.Value) (any, error) {
	// Check LogicalType first
	logicalType := col.Type().LogicalType()
	if logicalType != nil {
		if logicalType.List != nil {
			return reconstructList(ctx, col, values)
		}
		if logicalType.Map != nil {
			// Map with LogicalType annotation has structure:
			// metadata (Map) -> key_value (repeated) -> key, value
			// We need to pass the key_value child to reconstructMap
			children := col.Columns()
			if len(children) == 1 {
				return reconstructMap(ctx, children[0], values)
			}
			return reconstructMap(ctx, col, values)
		}
	}

	// Check for Parquet 3-level List pattern (without LogicalType annotation)
	// Pattern: group (optional) -> repeated group "list" -> element
	if isParquetListPattern(col) {
		return reconstructListFromPattern(ctx, col, values)
	}

	// Check for Parquet Map pattern (without LogicalType annotation)
	// Pattern: group (optional) -> repeated group "key_value" -> key, value
	if isParquetMapPattern(col) {
		return reconstructMapFromPattern(ctx, col, values)
	}

	return reconstructStruct(ctx, col, values)
}

// isParquetListPattern checks if column matches Parquet 3-level List pattern
// Pattern: group (optional) -> repeated group "list" -> element
func isParquetListPattern(col *parquet.Column) bool {
	if col.Leaf() {
		return false
	}
	children := col.Columns()
	if len(children) != 1 {
		return false
	}
	listChild := children[0]
	// Check if child is named "list" and is repeated
	return listChild.Name() == "list" && listChild.Repeated()
}

// isParquetMapPattern checks if column matches Parquet Map pattern
// Pattern: group (optional) -> repeated group "key_value" -> key, value
func isParquetMapPattern(col *parquet.Column) bool {
	if col.Leaf() {
		return false
	}
	children := col.Columns()
	if len(children) != 1 {
		return false
	}
	kvChild := children[0]
	// Check if child is named "key_value" and is repeated
	return kvChild.Name() == "key_value" && kvChild.Repeated()
}

// reconstructListFromPattern reconstructs List from 3-level pattern
func reconstructListFromPattern(ctx context.Context, col *parquet.Column, values []parquet.Value) ([]any, error) {
	// Extract values from the "list.element" path
	listChild := col.Columns()[0]
	if len(listChild.Columns()) == 0 {
		return nil, moerr.NewInternalErrorf(ctx, "list child has no element column")
	}
	return reconstructList(ctx, listChild, values)
}

// reconstructMapFromPattern reconstructs Map from pattern
func reconstructMapFromPattern(ctx context.Context, col *parquet.Column, values []parquet.Value) (map[string]any, error) {
	// Extract values from the "key_value.key" and "key_value.value" paths
	kvChild := col.Columns()[0]
	return reconstructMap(ctx, kvChild, values)
}

// reconstructListOfNested reconstructs List of nested structures (Struct/Map/List)
func reconstructListOfNested(ctx context.Context, elementCol *parquet.Column, values []parquet.Value) ([]any, error) {
	result := make([]any, 0)
	if len(values) == 0 {
		return result, nil
	}

	leafCols := collectLeafColumns(elementCol)
	if len(leafCols) == 0 {
		return result, nil
	}

	// Values in a parquet row are stored column-major. For an element made up
	// only of non-repeated fields, the value at ordinal n in every leaf belongs
	// to the same list element. This also preserves elements whose optional
	// fields are populated in different columns. Nested repeated fields need
	// repetition-level grouping below because their leaf counts can differ.
	if !hasNestedRepeatedDescendant(elementCol) {
		for _, group := range groupNestedValuesByLeafOrdinal(leafCols, values) {
			nested, err := reconstructNestedByType(ctx, elementCol, group)
			if err != nil {
				return nil, err
			}
			result = append(result, nested)
		}
		return result, nil
	}

	for _, group := range groupNestedValuesByOuterRepetition(elementCol, leafCols, values) {
		nested, err := reconstructNestedByType(ctx, elementCol, group)
		if err != nil {
			return nil, err
		}
		result = append(result, nested)
	}

	return result, nil
}

func groupNestedValuesByOuterRepetition(
	elementCol *parquet.Column,
	leafCols []*parquet.Column,
	values []parquet.Value,
) [][]parquet.Value {
	valuesByColumn := make(map[int][][]parquet.Value, len(leafCols))
	maxGroups := 0
	for _, leaf := range leafCols {
		localRepetitionLevel, ok := repeatedDepthToLeaf(elementCol, leaf)
		if !ok {
			continue
		}
		outerRepetitionLevel := leaf.MaxRepetitionLevel() - localRepetitionLevel
		if outerRepetitionLevel < 0 {
			outerRepetitionLevel = 0
		}
		columnGroups := make([][]parquet.Value, 0)
		for _, value := range values {
			if value.Column() != leaf.Index() {
				continue
			}
			if len(columnGroups) == 0 || int(value.RepetitionLevel()) <= outerRepetitionLevel {
				columnGroups = append(columnGroups, nil)
			}
			last := len(columnGroups) - 1
			columnGroups[last] = append(columnGroups[last], value)
		}
		valuesByColumn[leaf.Index()] = columnGroups
		if len(columnGroups) > maxGroups {
			maxGroups = len(columnGroups)
		}
	}

	groups := make([][]parquet.Value, 0, maxGroups)
	for i := 0; i < maxGroups; i++ {
		group := make([]parquet.Value, 0, len(leafCols))
		for _, leaf := range leafCols {
			columnGroups := valuesByColumn[leaf.Index()]
			if i < len(columnGroups) {
				group = append(group, columnGroups[i]...)
			}
		}
		if len(group) > 0 {
			groups = append(groups, group)
		}
	}
	return groups
}

func repeatedDepthToLeaf(col, target *parquet.Column) (int, bool) {
	if col == target {
		return 0, true
	}
	for _, child := range col.Columns() {
		depth, ok := repeatedDepthToLeaf(child, target)
		if !ok {
			continue
		}
		if child.Repeated() {
			depth++
		}
		return depth, true
	}
	return 0, false
}

func groupNestedValuesByLeafOrdinal(leafCols []*parquet.Column, values []parquet.Value) [][]parquet.Value {
	valuesByColumn := make(map[int][]parquet.Value, len(leafCols))
	expectedCols := make(map[int]struct{}, len(leafCols))
	maxValues := 0
	for _, leaf := range leafCols {
		expectedCols[leaf.Index()] = struct{}{}
	}
	for _, v := range values {
		if _, ok := expectedCols[v.Column()]; !ok {
			continue
		}
		valuesByColumn[v.Column()] = append(valuesByColumn[v.Column()], v)
		if len(valuesByColumn[v.Column()]) > maxValues {
			maxValues = len(valuesByColumn[v.Column()])
		}
	}

	groups := make([][]parquet.Value, 0, maxValues)
	for i := 0; i < maxValues; i++ {
		group := make([]parquet.Value, 0, len(leafCols))
		for _, leaf := range leafCols {
			columnValues := valuesByColumn[leaf.Index()]
			if i < len(columnValues) {
				group = append(group, columnValues[i])
			}
		}
		if len(group) > 0 {
			groups = append(groups, group)
		}
	}
	return groups
}

func hasNestedRepeatedDescendant(col *parquet.Column) bool {
	for _, child := range col.Columns() {
		if child.Repeated() || hasNestedRepeatedDescendant(child) {
			return true
		}
	}
	return false
}

func reconstructList(ctx context.Context, col *parquet.Column, values []parquet.Value) ([]any, error) {
	result := make([]any, 0)
	// Empty list case: no values at all
	if len(values) == 0 {
		return result, nil
	}
	elementCol := listElementColumn(col)
	// An empty list is represented by a NULL placeholder at the definition
	// level immediately before the element becomes defined. An optional
	// element has one additional definition level, so a NULL element must not
	// be mistaken for the empty-list marker.
	if elementCol != nil && isEmptyListValues(elementCol, values) {
		return result, nil
	}
	if elementCol != nil && !elementCol.Leaf() {
		return reconstructListOfNested(ctx, elementCol, values)
	}
	for _, v := range values {
		if v.IsNull() {
			result = append(result, nil)
		} else {
			result = append(result, parquetValueToGo(v))
		}
	}
	return result, nil
}

func logicalListElementColumn(col *parquet.Column) *parquet.Column {
	if col == nil || col.Leaf() {
		return nil
	}
	children := col.Columns()
	if len(children) != 1 || children[0].Name() != "list" || !children[0].Repeated() {
		return nil
	}
	elements := children[0].Columns()
	if len(elements) != 1 {
		return nil
	}
	return elements[0]
}

func listElementColumn(col *parquet.Column) *parquet.Column {
	if elementCol := logicalListElementColumn(col); elementCol != nil {
		return elementCol
	}
	if col == nil || !col.Repeated() || col.Name() != "list" {
		return nil
	}
	children := col.Columns()
	if len(children) != 1 {
		return nil
	}
	return children[0]
}

func listEmptyDefinitionLevel(elementCol *parquet.Column) int {
	level := elementCol.MaxDefinitionLevel() - 1
	if elementCol.Optional() {
		level--
	}
	return level
}

func isEmptyListValues(elementCol *parquet.Column, values []parquet.Value) bool {
	if len(values) == 0 {
		return false
	}
	emptyLevel := listEmptyDefinitionLevel(elementCol)
	for _, value := range values {
		if !value.IsNull() || value.DefinitionLevel() != emptyLevel {
			return false
		}
	}
	return true
}

// reconstructMap reconstructs Map type
func reconstructMap(ctx context.Context, col *parquet.Column, values []parquet.Value) (map[string]any, error) {
	result := make(map[string]any)

	// Find key and value columns
	var keyCol, valueCol *parquet.Column
	for _, child := range col.Columns() {
		if child.Name() == "key" {
			keyCol = child
		} else if child.Name() == "value" {
			valueCol = child
		}
	}

	if keyCol == nil {
		return result, nil
	}

	keys, err := collectMapKeys(ctx, keyCol, values)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return result, nil
	}

	// Simple case: both key and value are leaf columns
	if keyCol.Leaf() && (valueCol == nil || valueCol.Leaf()) {
		valColIdx := -1
		if valueCol != nil {
			valColIdx = valueCol.Index()
		}

		var vals []parquet.Value
		for _, v := range values {
			switch v.Column() {
			case valColIdx:
				vals = append(vals, v)
			}
		}

		for i := 0; i < len(keys); i++ {
			if keys[i].IsNull() {
				return nil, moerr.NewInvalidInput(ctx, "parquet map key cannot be NULL")
			}
			keyStr := stringifyMapKey(keys[i])
			if _, exists := result[keyStr]; exists {
				return nil, moerr.NewInternalErrorf(ctx, "duplicate map key: %s", keyStr)
			}
			if i < len(vals) {
				if vals[i].IsNull() {
					result[keyStr] = nil
				} else {
					result[keyStr] = parquetValueToGo(vals[i])
				}
			} else {
				result[keyStr] = nil
			}
		}
		return result, nil
	}

	// Complex case: value is nested (List/Struct/Map)
	if valueCol != nil && !valueCol.Leaf() {
		if !hasNestedRepeatedDescendant(valueCol) {
			valueGroups := groupNestedValuesByLeafOrdinal(collectLeafColumns(valueCol), values)
			for i, key := range keys {
				if key.IsNull() {
					return nil, moerr.NewInvalidInput(ctx, "parquet map key cannot be NULL")
				}
				keyStr := stringifyMapKey(key)
				if _, exists := result[keyStr]; exists {
					return nil, moerr.NewInternalErrorf(ctx, "duplicate map key: %s", keyStr)
				}
				if i >= len(valueGroups) || len(valueGroups[i]) == 0 {
					result[keyStr] = nil
					continue
				}
				nested, err := reconstructNestedByType(ctx, valueCol, valueGroups[i])
				if err != nil {
					return nil, err
				}
				result[keyStr] = nested
			}
			return result, nil
		}

		// Group each leaf column independently before merging by entry ordinal.
		// The first value in a column can have repetition level zero even when
		// another leaf column already emitted values for the same map entry.
		// Grouping the column-major stream as one sequence would split one
		// nested value into multiple map entries.
		valueGroups := groupNestedValuesByOuterRepetition(
			valueCol,
			collectLeafColumns(valueCol),
			values,
		)

		for i, key := range keys {
			if key.IsNull() {
				return nil, moerr.NewInvalidInput(ctx, "parquet map key cannot be NULL")
			}
			keyStr := stringifyMapKey(key)
			if _, exists := result[keyStr]; exists {
				return nil, moerr.NewInternalErrorf(ctx, "duplicate map key: %s", keyStr)
			}
			if i >= len(valueGroups) || len(valueGroups[i]) == 0 {
				result[keyStr] = nil
			} else {
				nested, err := reconstructNestedByType(ctx, valueCol, valueGroups[i])
				if err != nil {
					return nil, err
				}
				result[keyStr] = nested
			}
		}
	}

	return result, nil
}

func collectMapKeys(ctx context.Context, keyCol *parquet.Column, values []parquet.Value) ([]parquet.Value, error) {
	keyValues := make([]parquet.Value, 0)
	for _, value := range values {
		if value.Column() == keyCol.Index() {
			keyValues = append(keyValues, value)
		}
	}

	hasPresentKey := false
	for _, key := range keyValues {
		if !key.IsNull() {
			hasPresentKey = true
			break
		}
	}
	if hasPresentKey {
		for _, key := range keyValues {
			if key.IsNull() {
				return nil, moerr.NewInvalidInput(ctx, "parquet map key cannot be NULL")
			}
		}
		return keyValues, nil
	}

	// A repeated key_value group that is absent is represented by NULL
	// placeholders at the definition level immediately before that group.
	// Treat the whole row as an empty map only when every key is such a
	// placeholder and no value leaf proves that an entry was present.
	emptyLevel := keyCol.MaxDefinitionLevel() - 1
	for _, key := range keyValues {
		if key.DefinitionLevel() != emptyLevel {
			return nil, moerr.NewInvalidInput(ctx, "parquet map key cannot be NULL")
		}
	}
	for _, value := range values {
		if value.Column() == keyCol.Index() {
			continue
		}
		if !value.IsNull() || value.DefinitionLevel() > emptyLevel {
			return nil, moerr.NewInvalidInput(ctx, "parquet map key cannot be NULL")
		}
	}
	return nil, nil
}

// stringifyMapKey converts map key to string
func stringifyMapKey(v parquet.Value) string {
	if v.IsNull() {
		return "null"
	}
	switch v.Kind() {
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return string(v.ByteArray())
	default:
		return fmt.Sprintf("%v", parquetValueToGo(v))
	}
}

// reconstructStruct reconstructs Struct type
func reconstructStruct(ctx context.Context, col *parquet.Column, values []parquet.Value) (map[string]any, error) {
	result := make(map[string]any)
	for _, child := range col.Columns() {
		fieldName := child.Name()
		if child.Leaf() {
			for _, v := range values {
				if v.Column() == child.Index() {
					if v.IsNull() {
						result[fieldName] = nil
					} else {
						result[fieldName] = parquetValueToGo(v)
					}
					break
				}
			}
		} else {
			childValues := filterValuesByColumn(values, child)
			childResult, err := reconstructNestedByType(ctx, child, childValues)
			if err != nil {
				return nil, err
			}
			result[fieldName] = childResult
		}
	}
	return result, nil
}

// filterValuesByColumn filters values belonging to nested column
func filterValuesByColumn(values []parquet.Value, col *parquet.Column) []parquet.Value {
	startIdx, endIdx := getNestedColumnIndexRange(col)
	var result []parquet.Value
	for _, v := range values {
		colIdx := v.Column()
		if colIdx >= startIdx && colIdx < endIdx {
			result = append(result, v)
		}
	}
	return result
}

// reconstructNestedByType reconstructs nested structure by type
func reconstructNestedByType(ctx context.Context, col *parquet.Column, values []parquet.Value) (any, error) {
	if col.Optional() && isNestedColumnNull(values, col) {
		return nil, nil
	}

	logicalType := col.Type().LogicalType()
	if logicalType != nil {
		if logicalType.List != nil {
			return reconstructList(ctx, col, values)
		}
		if logicalType.Map != nil {
			children := col.Columns()
			if len(children) == 1 {
				return reconstructMap(ctx, children[0], values)
			}
			return reconstructMap(ctx, col, values)
		}
	}

	// Check for Parquet 3-level List pattern (without LogicalType annotation)
	if isParquetListPattern(col) {
		return reconstructListFromPattern(ctx, col, values)
	}

	// Check for Parquet Map pattern (without LogicalType annotation)
	if isParquetMapPattern(col) {
		return reconstructMapFromPattern(ctx, col, values)
	}

	return reconstructStruct(ctx, col, values)
}

// parquetValueToGo converts parquet.Value to Go type
func parquetValueToGo(v parquet.Value) any {
	if v.IsNull() {
		return nil
	}
	switch v.Kind() {
	case parquet.Boolean:
		return v.Boolean()
	case parquet.Int32:
		return int64(v.Int32())
	case parquet.Int64:
		return v.Int64()
	case parquet.Float:
		return float64(v.Float())
	case parquet.Double:
		return v.Double()
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return string(v.ByteArray())
	default:
		return nil
	}
}

// writeNestedToVector writes nested structure to vector
func writeNestedToVector(nested any, targetType types.Type, vec *vector.Vector, proc *process.Process, pool *mpool.MPool) error {
	bj, err := bytejson.CreateByteJSON(nested)
	if err != nil {
		return moerr.NewInternalErrorf(proc.Ctx, "failed to create JSON: %v", err)
	}

	switch targetType.Oid {
	case types.T_json:
		jsonBytes, err := types.EncodeJson(bj)
		if err != nil {
			return moerr.NewInternalErrorf(proc.Ctx, "failed to encode JSON: %v", err)
		}
		return vector.AppendBytes(vec, jsonBytes, false, pool)
	case types.T_text, types.T_varchar, types.T_char:
		jsonStr := bj.String()
		return appendParquetVarlenValue(proc.Ctx, vec, []byte(jsonStr), false, pool, targetType)
	default:
		return moerr.NewInternalErrorf(proc.Ctx, "unsupported target type: %s", targetType.Oid.String())
	}
}
