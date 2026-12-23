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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/big"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/arrowbridge"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/datalink"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/geo"
	icebergio "github.com/matrixorigin/matrixone/pkg/iceberg/io"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/format"
)

var maxParquetBatchCnt int64 = 100000

const maxParquetS3PrefetchSize int64 = 128 * 1024 * 1024

const (
	parquetRangeReadAheadMaxRequest    int64 = 256 * 1024
	parquetRangeReadAheadMaxBytes      int64 = 1024 * 1024
	parquetRangeReadAheadAmplification       = 4
)

func newParquetHandler(param *ExternalParam) (*ParquetHandler, error) {
	h := ParquetHandler{
		batchCnt:                       maxParquetBatchCnt,
		filepathColIndex:               -1, // sentinel: not projected
		icebergDMLDataFilePathColIndex: -1,
		icebergDMLRowOrdinalColIndex:   -1,
	}
	opened := false
	defer func() {
		if !opened {
			h.closeFS()
		}
	}()
	hints := hiveParquetComparisons(param)
	var options []parquet.FileOption
	if len(hints) > 0 {
		// Read optional indexes on demand after consulting row-group bounds.
		options = []parquet.FileOption{parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true)}
	}
	err := h.openFile(param, len(hints) == 0 && hasPhysicalParquetAttrs(param), options...)
	if err != nil {
		return nil, err
	}
	if param.Extern.HiveTable != nil {
		if err := validateHiveParquetSchema(param.Ctx, h.file.Root(), param.Extern.HiveTable); err != nil {
			return nil, err
		}
	}
	if err := h.selectRowGroups(param, hints); err != nil {
		return nil, err
	}

	// Empty file handling (0 rows): only check column count, skip column name and type checks.
	if h.file.NumRows() == 0 {
		if param.Extern.ExternType == int32(plan.ExternType_LOAD) &&
			param.ColumnListLen > int32(len(param.Attrs)) {
			return nil, moerr.NewNYI(param.Ctx, "parquet load with @variables in column list")
		}
		// Skip column count check in Hive mode: partition-only projections have
		// 0 expected physical columns while the empty file still has schema columns.
		if !param.Extern.HivePartitioning && !isIcebergParquetScan(param) {
			parquetColCnt := len(h.file.Root().Columns())
			tableColCnt := getParquetExpectedColCnt(param)
			if parquetColCnt != tableColCnt {
				return nil, moerr.NewInvalidInputf(param.Ctx,
					"column count mismatch: parquet file has %d columns, but table has %d columns",
					parquetColCnt, tableColCnt)
			}
		}
		// Caller treats (nil, nil) as "empty file, advance to next".
		return nil, nil
	}
	if h.rowGroupRows == 0 {
		return nil, nil
	}

	err = h.prepare(param)
	if err != nil {
		return nil, err
	}

	if h.hivePagePrefix > 0 && !h.hasNestedCols && !h.rowCountOnly && h.hivePagePrefix < h.rowGroupRows {
		param.addParquetProfile(process.ParquetProfileStats{PageIndexRowsSkipped: h.rowGroupRows - h.hivePagePrefix})
		h.rowGroupRows = h.hivePagePrefix
		for i, pages := range h.pages {
			if pages != nil {
				h.pages[i] = &hivePrefixPages{Pages: pages, limit: h.hivePagePrefix, remaining: h.hivePagePrefix}
			}
		}
	}
	// A positive Bloom probe or unusable index can leave every row selected.
	// For a small S3 object, one GET is cheaper than hundreds of page ranges.
	// Retain the validated footer and switch only its underlying data reader.
	if h.hiveDataReader != nil && h.rowGroupRows == h.file.NumRows() {
		size := h.file.Size()
		data := make([]byte, size)
		if _, err := h.hiveDataReader.ReadAt(data, 0); err != nil {
			h.cleanup()
			return nil, h.closePagesOnError(param.Ctx, err)
		}
		h.hiveDataReader.ReaderAt = bytes.NewReader(data)
		param.addParquetProfile(process.ParquetProfileStats{PrefetchBytes: size})
	}
	opened = true
	return &h, nil
}

// closeFS closes the file service openFile created, if any.
func (h *ParquetHandler) closeFS() {
	if h.ownedFS != nil {
		h.ownedFS.Close(context.Background())
		h.ownedFS = nil
	}
}

func (h *ParquetHandler) selectRowGroups(param *ExternalParam, hints []hiveParquetComparison) error {
	all := h.file.RowGroups()
	bound := bindHiveParquetComparisons(param, h.file, hints)
	metadata := h.file.Metadata().RowGroups
	var pruned, bloomPruned, pagePruned int64
	selectRange := func(start, end int) {
		if len(bound) == 0 {
			h.rowGroups = append(h.rowGroups, all[start:end]...)
			return
		}
		for i := start; i < end; i++ {
			excluded := false
			for _, b := range bound {
				if b.excludes(&metadata[i]) {
					excluded = true
					break
				}
			}
			if !excluded && metadata[i].TotalByteSize >= hiveMinIndexedGroupBytes &&
				(metadata[i].TotalCompressedSize == 0 || metadata[i].TotalCompressedSize >= hiveMinIndexedGroupBytes) {
				for _, b := range bound[:min(len(bound), 4)] {
					if b.bloomExcludes(h.file, &metadata[i]) {
						bloomPruned++
						excluded = true
						break
					}
					prefix, ok := b.pagePrefix(h.file, &metadata[i])
					if !ok {
						continue
					}
					if prefix == 0 {
						pagePruned++
						excluded = true
						break
					}
					// A partial prefix is enabled for a single whole-file row group.
					// No later row group may be lost at this file-level boundary.
					if len(all) == 1 && (h.hivePagePrefix == 0 || prefix < h.hivePagePrefix) {
						h.hivePagePrefix = prefix
					}
				}
			}
			if excluded {
				pruned++
			} else {
				h.rowGroups = append(h.rowGroups, all[i])
			}
		}
	}
	if len(param.ParquetRowGroupShards) == 0 {
		if len(bound) == 0 {
			h.rowGroups = all
		} else {
			selectRange(0, len(all))
		}
	} else {
		rowGroupStarts := parquetRowGroupStartOrdinals(all)
		currentFileIndex := 0
		if param.Fileparam != nil && param.Fileparam.FileIndex > 0 {
			currentFileIndex = param.Fileparam.FileIndex - 1
		}
		var lastEnd int
		matched := 0
		for _, shard := range param.ParquetRowGroupShards {
			if int(shard.FileIndex) != currentFileIndex {
				continue
			}
			start := int(shard.RowGroupStart)
			end := int(shard.RowGroupEnd)
			if start < 0 || end <= start || end > len(all) {
				return moerr.NewInvalidInputf(param.Ctx,
					"invalid parquet row group shard [%d,%d) for file index %d with %d row groups",
					start, end, currentFileIndex, len(all))
			}
			if matched == 0 {
				h.rowOrdinalBase = rowGroupStarts[start]
			} else if param.NeedRowOrdinal && start != lastEnd {
				return moerr.NewInvalidInputf(param.Ctx,
					"iceberg row ordinal requires contiguous parquet row group shards for file index %d",
					currentFileIndex)
			}
			selectRange(start, end)
			lastEnd = end
			matched++
		}
		// Iceberg can mix whole-file tasks and row-group shards in one scan.
		if matched == 0 && isIcebergWholeFileTask(param, currentFileIndex) {
			h.rowGroups = all
		}
	}
	if pruned > 0 {
		// An empty selection must still validate every projected column and its mapper.
		if len(h.rowGroups) == 0 {
			h.rowGroup = all[0]
			if err := h.prepareColumns(param, true); err != nil {
				return err
			}
		}
		param.addParquetProfile(process.ParquetProfileStats{RowGroupsPruned: pruned, BloomGroupsPruned: bloomPruned, PageIndexGroupsPruned: pagePruned})
	}
	if len(h.rowGroups) == 0 {
		h.rowGroup = parquet.MultiRowGroup()
		h.rowGroupRows = 0
		return nil
	}
	h.rowGroup = parquet.MultiRowGroup(h.rowGroups...)
	h.rowGroupRows = h.rowGroup.NumRows()
	return nil
}

func isIcebergWholeFileTask(param *ExternalParam, fileIndex int) bool {
	if param.Extern == nil || param.Extern.ExternType != int32(plan.ExternType_ICEBERG_TB) ||
		param.Fileparam == nil || param.Fileparam.FileIndex <= 0 || fileIndex >= len(param.IcebergDataTasks) {
		return false
	}
	task := param.IcebergDataTasks[fileIndex]
	return task != nil && task.FilePath != "" && task.FilePath == param.Fileparam.Filepath &&
		task.RowGroupStart == 0 && task.RowGroupEnd == 0
}

func parquetRowGroupStartOrdinals(rowGroups []parquet.RowGroup) []int64 {
	starts := make([]int64, len(rowGroups)+1)
	var next int64
	for i, rowGroup := range rowGroups {
		starts[i] = next
		if rowGroup != nil && rowGroup.NumRows() > 0 {
			next += rowGroup.NumRows()
		}
	}
	starts[len(rowGroups)] = next
	return starts
}

func hasPhysicalParquetAttrs(param *ExternalParam) bool {
	for _, attr := range param.Attrs {
		colIdx := int(attr.ColIndex)
		if colIdx < 0 || colIdx >= len(param.Cols) {
			return true
		}
		if param.Cols[colIdx].Hidden {
			continue
		}
		if param.isHivePartitionCol(attr.ColName) {
			continue
		}
		if catalog.ContainExternalHidenCol(attr.ColName) {
			continue
		}
		if isIcebergDMLMetadataAttr(attr.ColName) {
			continue
		}
		return true
	}
	return false
}

func (h *ParquetHandler) openFile(param *ExternalParam, prefetchS3 bool, options ...parquet.FileOption) error {
	var r io.ReaderAt
	var fileSize int64
	switch {
	case param.Extern.ScanType == tree.INLINE:
		data := util.UnsafeStringToBytes(param.Extern.Data)
		r = bytes.NewReader(data)
		fileSize = int64(len(data))
		param.addParquetProfile(process.ParquetProfileStats{BytesRead: fileSize})
	case param.Extern.Local:
		return moerr.NewNYI(param.Ctx, "load parquet local")
	default:
		fs, readPath, err := parquetFileServiceForCurrentFile(param)
		if err != nil {
			return err
		}
		if parquetOwnsFileService(param) {
			h.ownedFS = fs
		}
		// Validate FileIndex to avoid out-of-bounds access
		if param.Fileparam.FileIndex <= 0 || param.Fileparam.FileIndex > len(param.FileSize) {
			return moerr.NewInternalErrorf(param.Ctx, "invalid FileIndex %d for FileSize length %d",
				param.Fileparam.FileIndex, len(param.FileSize))
		}
		fileSize = param.FileSize[param.Fileparam.FileIndex-1]

		var pinned io.ReaderAt
		if param.Extern.ScanType == tree.S3 && param.Extern.ExternType == int32(plan.ExternType_LOAD) {
			pinned, err = parquetLoadReader(param, fs, readPath, fileSize)
			if err != nil {
				return err
			}
		}
		if shouldPrefetchS3Parquet(param.Extern.ScanType, prefetchS3, fileSize, len(param.ParquetRowGroupShards) > 0, param.ParquetWholeFileFanout) {
			data := make([]byte, int(fileSize))
			if pinned != nil {
				_, err = pinned.ReadAt(data, 0)
			} else {
				vec := fileservice.IOVector{
					FilePath: readPath,
					Entries:  []fileservice.IOEntry{{Size: fileSize, Data: data}},
				}
				defer vec.Release()
				err = fs.Read(param.Ctx, &vec)
			}
			if err != nil {
				return err
			}
			param.addParquetProfile(process.ParquetProfileStats{
				BytesRead:     fileSize,
				PrefetchBytes: fileSize,
			})
			r = bytes.NewReader(data)
		} else {
			baseReader := &fsReaderAt{
				fs:       fs,
				readPath: readPath,
				ctx:      param.Ctx,
				param:    param,
			}
			if s3, ok := fs.(*fileservice.S3FS); ok {
				baseReader.versioned, err = s3.OpenCachedReaderAt(param.Ctx, readPath, fileSize)
				if err != nil {
					return err
				}
			}
			r = baseReader
			// A LOAD must use the same generation as its footer, including
			// when the FileService has a cached reader for another generation.
			if pinned != nil {
				baseReader.versioned = pinned
			}
			if len(options) > 0 && param.Extern.ScanType == tree.S3 && len(param.ParquetRowGroupShards) == 0 &&
				fileSize >= hiveMinIndexedGroupBytes && fileSize <= hiveSmallObjectPrefetchBytes && hasPhysicalParquetAttrs(param) {
				h.hiveDataReader = &hiveParquetDataReader{ReaderAt: baseReader}
				r = h.hiveDataReader
			}
			if baseReader.versioned != nil || shouldReadAheadParquetRanges(param) {
				r = &parquetRangeReadAheadReaderAt{
					reader:   baseReader,
					fileSize: fileSize,
				}
			}
		}
	}
	var err error
	h.file, err = parquet.OpenFile(r, fileSize, append(options, parquetLoadFileOptions(param)...)...)
	return moerr.ConvertGoError(param.Ctx, err)
}

func parquetLoadReader(param *ExternalParam, fs fileservice.ETLFileService, path string, size int64) (io.ReaderAt, error) {
	s3, ok := fs.(*fileservice.S3FS)
	if !ok || !s3.SupportsObjectIdentity() {
		if len(param.Extern.ParquetLoadIdentities) > 0 {
			return nil, moerr.NewNotSupported(param.Ctx, "S3 Parquet LOAD requires conditional reads")
		}
		return nil, nil
	}
	id, ok := param.Extern.ParquetLoadIdentities[param.Fileparam.Filepath]
	if !ok {
		// A row-group worker must never choose its own generation. Whole
		// files that skipped footer planning have only one reader.
		if len(param.ParquetRowGroupShards) > 0 || len(param.Extern.ParquetLoadIdentities) > 0 {
			return nil, moerr.NewInvalidInput(param.Ctx, "missing Parquet LOAD file identity")
		}
		var err error
		id, err = s3.StatFileIdentity(param.Ctx, path)
		if err != nil {
			return nil, err
		}
	}
	if id.Size != size {
		return nil, fileservice.ErrObjectChanged
	}
	return s3.ReaderAtWithIdentity(param.Ctx, path, id)
}

// parquetLoadFileOptions omits file-wide indexes in fanout scopes. They are
// not consumed by LOAD's row-group selection or decoding, and opening them in
// every scope multiplies otherwise unused object-store range reads.
func parquetLoadFileOptions(param *ExternalParam) []parquet.FileOption {
	if param == nil || (len(param.ParquetRowGroupShards) == 0 && !param.ParquetWholeFileFanout) {
		return nil
	}
	return []parquet.FileOption{
		parquet.SkipPageIndex(true),
		parquet.SkipBloomFilters(true),
	}
}

func parquetFileServiceForCurrentFile(param *ExternalParam) (fileservice.ETLFileService, string, error) {
	if strings.TrimSpace(param.IcebergObjectIORef) != "" {
		return icebergio.ResolveObjectIORef(param.Ctx, param.IcebergObjectIORef, param.Fileparam.Filepath)
	}
	return plan2.GetForETLWithType(param.Extern, param.Fileparam.Filepath)
}

// parquetOwnsFileService reports whether parquetFileServiceForCurrentFile creates the file
// service of the current file.
func parquetOwnsFileService(param *ExternalParam) bool {
	return strings.TrimSpace(param.IcebergObjectIORef) == "" && plan2.OwnsETLWithType(param.Extern, param.Fileparam.Filepath)
}

func shouldPrefetchS3Parquet(scanType int, prefetchS3 bool, fileSize int64, hasRowGroupShards, parallelLoadFileFanout bool) bool {
	return scanType == tree.S3 &&
		prefetchS3 &&
		!hasRowGroupShards &&
		!parallelLoadFileFanout &&
		fileSize >= 0 &&
		fileSize <= maxParquetS3PrefetchSize
}

func shouldReadAheadParquetRanges(param *ExternalParam) bool {
	return param != nil &&
		param.Extern != nil &&
		param.Extern.ScanType == tree.S3 &&
		param.Extern.ExternType == int32(plan.ExternType_LOAD) &&
		(len(param.ParquetRowGroupShards) > 0 || param.ParquetWholeFileFanout)
}

type parquetColumnLookup struct {
	exact       map[string]*parquet.Column
	folded      map[string][]*parquet.Column
	fieldIDs    map[int][]*parquet.Column
	hasFieldIDs bool
}

func newParquetColumnLookup(root *parquet.Column) parquetColumnLookup {
	lookup := parquetColumnLookup{
		exact:    make(map[string]*parquet.Column),
		folded:   make(map[string][]*parquet.Column),
		fieldIDs: make(map[int][]*parquet.Column),
	}
	for _, col := range root.Columns() {
		lookup.exact[col.Name()] = col
		nameLower := strings.ToLower(col.Name())
		lookup.folded[nameLower] = append(lookup.folded[nameLower], col)
		if id := col.ID(); id > 0 {
			lookup.hasFieldIDs = true
			lookup.fieldIDs[id] = append(lookup.fieldIDs[id], col)
		}
	}
	return lookup
}

// find finds a column in the Parquet schema with case-insensitive matching.
// It returns an ambiguity error if multiple columns match case-insensitively,
// even when one of them is an exact match.
func (lookup parquetColumnLookup) find(ctx context.Context, name string) (*parquet.Column, error) {
	caseInsensitiveMatches := lookup.folded[strings.ToLower(name)]
	// Check for ambiguity: multiple columns match case-insensitively
	if len(caseInsensitiveMatches) > 1 {
		return nil, moerr.NewInvalidInputf(ctx,
			"ambiguous column name %s: multiple columns match case-insensitively (%s and %s)",
			name, caseInsensitiveMatches[0].Name(), caseInsensitiveMatches[1].Name())
	}

	// Return exact match if found, otherwise the single case-insensitive match
	if exactMatch := lookup.exact[name]; exactMatch != nil {
		return exactMatch, nil
	}
	if len(caseInsensitiveMatches) == 1 {
		return caseInsensitiveMatches[0], nil
	}

	return nil, nil
}

func (lookup parquetColumnLookup) findByFieldID(ctx context.Context, fieldID int32) (*parquet.Column, error) {
	matches := lookup.fieldIDs[int(fieldID)]
	switch len(matches) {
	case 0:
		return nil, nil
	case 1:
		return matches[0], nil
	default:
		return nil, moerr.NewInvalidInputf(ctx,
			"ambiguous parquet field id %d: multiple columns match (%s and %s)",
			fieldID, matches[0].Name(), matches[1].Name())
	}
}

func (lookup parquetColumnLookup) findIcebergColumn(
	ctx context.Context,
	mapping *pipeline.IcebergColumnMapping,
) (*parquet.Column, error) {
	if mapping == nil {
		return nil, moerr.NewInvalidInput(ctx, "iceberg column mapping is required")
	}
	if mapping.IcebergFieldId <= 0 {
		return nil, moerr.NewInvalidInputf(ctx,
			"invalid iceberg field id %d for column %s",
			mapping.IcebergFieldId, icebergMappingName(mapping))
	}
	if col, err := lookup.findByFieldID(ctx, mapping.IcebergFieldId); err != nil || col != nil {
		return col, err
	}

	fallbackName := strings.TrimSpace(mapping.ParquetPathHint)
	if fallbackName == "" {
		return nil, nil
	}
	col, err := lookup.find(ctx, fallbackName)
	if err != nil || col == nil {
		return col, err
	}
	if id := col.ID(); id != 0 && int32(id) != mapping.IcebergFieldId {
		return nil, moerr.NewInvalidInputf(ctx,
			"iceberg parquet field id mismatch for column %s: expected field_id=%d, parquet column %s has field_id=%d",
			icebergMappingName(mapping), mapping.IcebergFieldId, col.Name(), id)
	}
	return col, nil
}

// findColumnIgnoreCase is kept for direct unit tests; prepare() builds the
// lookup once and uses it for all target columns.
func (h *ParquetHandler) findColumnIgnoreCase(ctx context.Context, name string) (*parquet.Column, error) {
	return newParquetColumnLookup(h.file.Root()).find(ctx, name)
}

func (h *ParquetHandler) prepare(param *ExternalParam) error {
	return h.prepareColumns(param, false)
}

func (h *ParquetHandler) prepareColumns(param *ExternalParam, schemaOnly bool) error {
	isLoad := param.Extern != nil && param.Extern.ExternType == int32(plan.ExternType_LOAD)
	h.timeAssignment = isLoad
	if h.rowGroup == nil && h.file != nil {
		if len(h.rowGroups) == 0 {
			h.rowGroups = h.file.RowGroups()
		}
		if len(h.rowGroups) > 0 {
			h.rowGroup = parquet.MultiRowGroup(h.rowGroups...)
			h.rowGroupRows = h.rowGroup.NumRows()
		}
	}

	h.cols = make([]*parquet.Column, len(param.Cols))
	h.mappers = make([]*columnMapper, len(param.Cols))
	h.outputMP = param.outputMP
	h.pages = make([]parquet.Pages, len(param.Cols))
	h.currentPage = make([]parquet.Page, len(param.Cols))
	h.pageOffset = make([]int64, len(param.Cols))
	columnLookup := newParquetColumnLookup(h.file.Root())
	icebergMappings, err := parquetIcebergColumnMappings(param)
	if err != nil {
		return err
	}
	if icebergMappings != nil || param.Extern != nil && param.Extern.HiveTable != nil {
		h.missingColumnNullFill = make([]bool, len(param.Cols))
	}
	var rowGroupChunks []parquet.ColumnChunk
	if h.rowGroup != nil {
		rowGroupChunks = h.rowGroup.ColumnChunks()
	}
	projectedColumns := make([]*parquet.Column, 0, len(param.Attrs))
	for _, attr := range param.Attrs {
		colIdx := int(attr.ColIndex)
		if colIdx < 0 || colIdx >= len(param.Cols) {
			return moerr.NewInvalidInputf(param.Ctx, "invalid column index %d for column %s", attr.ColIndex, attr.ColName)
		}
		def := param.Cols[colIdx]
		if def.Hidden {
			continue
		}

		// Skip virtual columns: they are not in Parquet schema.
		if param.isHivePartitionCol(attr.ColName) {
			h.partitionColIndices = append(h.partitionColIndices, colIdx)
			continue
		}
		if catalog.ContainExternalHidenCol(attr.ColName) {
			h.filepathColIndex = colIdx
			continue
		}
		if isIcebergDMLDataFilePathAttr(attr.ColName) {
			if !isIcebergDMLStringColumn(def) {
				return moerr.NewInvalidInputf(param.Ctx,
					"iceberg DML data-file metadata column %s must be VARCHAR/TEXT, got %s",
					attr.ColName, types.T(def.Typ.Id).String())
			}
			h.icebergDMLDataFilePathColIndex = colIdx
			continue
		}
		if isIcebergDMLRowOrdinalAttr(attr.ColName) {
			if types.T(def.Typ.Id) != types.T_int64 {
				return moerr.NewInvalidInputf(param.Ctx,
					"iceberg DML row-ordinal metadata column %s must be BIGINT, got %s",
					attr.ColName, types.T(def.Typ.Id).String())
			}
			h.icebergDMLRowOrdinalColIndex = colIdx
			continue
		}

		col, err := findParquetColumnForAttr(param, columnLookup, icebergMappings, attr, def)
		if err != nil {
			return err
		}
		if col == nil {
			h.missingColumnNullFill[colIdx] = true
			continue
		}
		h.hasPhysicalCol = true
		// The row reader is only needed for nested columns.  Keeping scalar
		// siblings out of the projected row group lets them stay on the
		// vectorized page mapper when a LIST column is present.
		if !col.Leaf() {
			projectedColumns = append(projectedColumns, col)
		}

		physicalCol := col
		var fn *columnMapper
		if !col.Leaf() {
			h.nestedColIndices = append(h.nestedColIndices, colIdx)
			targetType := types.T(def.Typ.Id)
			switch targetType {
			case types.T_array_float32, types.T_array_float64,
				types.T_array_bf16, types.T_array_float16,
				types.T_array_int8, types.T_array_uint8,
				types.T_array_float8, types.T_array_float4:
				_, fn = h.getNestedListMapper(col, def.Typ)
				if fn != nil && def.NotNull {
					fn.dstNull = false
				}
				// Repeated values in V1 data pages may continue a logical row
				// from the preceding page. Keep the logical LIST column here so
				// parquet-go's row reader reconstructs that row before mapping.
				physicalCol = col
				h.hasNestedCols = true
			default:
				if !isNestedTargetTypeSupported(targetType) {
					return moerr.NewInvalidInputf(param.Ctx,
						"parquet nested column %s must map to JSON or TEXT type, got %s",
						attr.ColName, targetType.String())
				}
				h.hasNestedCols = true
				fn = h.getNestedMapper(col, def.Typ)
			}
		} else {
			// Mapper selection uses the same LOAD staging predicate as the
			// output vector allocation in external.go: an external-table scan
			// over an attributed DECIMAL column receives a physical DECIMAL
			// vector and must not be handed the varlena text staging mapper.
			fn = h.getMapperWithStaging(col, def.Typ, loadAttributedDecimalTextInput(param, &def.Typ))
		}
		if fn == nil {
			st := col.Type().String()
			if col.Optional() {
				st += "(optional)"
			} else {
				st += "(required)"
			}
			dt := types.T(def.Typ.Id).String()
			if def.NotNull {
				dt += " NOT NULL"
			} else {
				dt += " NULL"
			}
			return moerr.NewNYIf(param.Ctx, "load %s to %s", st, dt)
		}
		if isLoad {
			fn.loadTargetColumn = attr.ColName
		}
		h.cols[colIdx] = physicalCol
		fn.pool = h.outputMP
		h.mappers[colIdx] = fn
		if physicalCol.Leaf() {
			leafIdx := int(physicalCol.Index())
			if leafIdx < 0 || leafIdx >= len(rowGroupChunks) {
				return moerr.NewInvalidInputf(param.Ctx,
					"invalid parquet leaf column index %d for column %s", leafIdx, attr.ColName)
			}
		}
	}

	if schemaOnly {
		return nil
	}
	if !h.hasPhysicalCol {
		h.rowCountOnly = true
	}

	if h.hasNestedCols {
		projectedRowGroup, err := projectParquetRowGroup(param.Ctx, h.rowGroup, projectedColumns)
		if err != nil {
			return err
		}
		h.rowReader = projectedRowGroup.Rows()
	}
	// Scalar leaf columns always use the page path, including when a nested
	// column requires the row reader.  The hybrid path combines both readers
	// at the same logical row offset.
	for colIdx, col := range h.cols {
		if col != nil && col.Leaf() {
			h.pages[colIdx] = rowGroupChunks[col.Index()].Pages()
			h.dataColIndices = append(h.dataColIndices, colIdx)
			sourceKind := col.Type().Kind()
			if types.T(param.Cols[colIdx].Typ.Id).ToType().IsVarlen() ||
				sourceKind == parquet.ByteArray || sourceKind == parquet.FixedLenByteArray {
				h.budgetColIndices = append(h.budgetColIndices, colIdx)
			}
		}
	}

	return nil
}

func isIcebergDMLMetadataAttr(name string) bool {
	return isIcebergDMLDataFilePathAttr(name) || isIcebergDMLRowOrdinalAttr(name)
}

func isIcebergDMLDataFilePathAttr(name string) bool {
	return strings.EqualFold(strings.TrimSpace(name), IcebergDMLDataFilePathAttr)
}

func isIcebergDMLRowOrdinalAttr(name string) bool {
	return strings.EqualFold(strings.TrimSpace(name), IcebergDMLRowOrdinalAttr)
}

func isIcebergDMLStringColumn(def *plan.ColDef) bool {
	if def == nil {
		return false
	}
	switch types.T(def.Typ.Id) {
	case types.T_char, types.T_varchar, types.T_text:
		return true
	default:
		return false
	}
}

func parquetIcebergColumnMappings(param *ExternalParam) (map[int]*pipeline.IcebergColumnMapping, error) {
	if param == nil || !isIcebergParquetScan(param) {
		return nil, nil
	}
	mappings := make(map[int]*pipeline.IcebergColumnMapping, len(param.IcebergColumns))
	for _, mapping := range param.IcebergColumns {
		if mapping == nil {
			continue
		}
		colIdx := int(mapping.MoColIndex)
		if colIdx < 0 || colIdx >= len(param.Cols) {
			return nil, moerr.NewInvalidInputf(param.Ctx,
				"invalid iceberg column mapping index %d for field_id=%d",
				mapping.MoColIndex, mapping.IcebergFieldId)
		}
		if prev := mappings[colIdx]; prev != nil {
			return nil, moerr.NewInvalidInputf(param.Ctx,
				"duplicate iceberg column mapping for column index %d: field_id=%d and field_id=%d",
				colIdx, prev.IcebergFieldId, mapping.IcebergFieldId)
		}
		mappings[colIdx] = mapping
	}
	return mappings, nil
}

func isIcebergParquetScan(param *ExternalParam) bool {
	return len(param.IcebergColumns) > 0 ||
		(param.Extern != nil && param.Extern.ExternType == int32(plan.ExternType_ICEBERG_TB))
}

func findParquetColumnForAttr(
	param *ExternalParam,
	columnLookup parquetColumnLookup,
	icebergMappings map[int]*pipeline.IcebergColumnMapping,
	attr plan.ExternAttr,
	def *plan.ColDef,
) (*parquet.Column, error) {
	if icebergMappings == nil {
		col, err := columnLookup.find(param.Ctx, attr.ColName)
		if err != nil {
			return nil, err
		}
		if col == nil && param.Extern != nil && param.Extern.HiveTable != nil && !def.NotNull {
			return nil, nil
		}
		if col == nil {
			return nil, moerr.NewInvalidInputf(param.Ctx, "column %s not found", attr.ColName)
		}
		return col, nil
	}

	mapping := icebergMappings[int(attr.ColIndex)]
	if mapping == nil {
		return nil, moerr.NewInvalidInputf(param.Ctx,
			"iceberg column mapping not found for column %s index %d",
			attr.ColName, attr.ColIndex)
	}
	col, err := columnLookup.findIcebergColumn(param.Ctx, mapping)
	if err != nil {
		return nil, err
	}
	if col != nil {
		return col, nil
	}
	if icebergCanNullFillMissingColumn(mapping, def, columnLookup) {
		return nil, nil
	}
	return nil, icebergColumnNotFoundError(param, mapping)
}

func icebergCanNullFillMissingColumn(mapping *pipeline.IcebergColumnMapping, def *plan.ColDef, lookup parquetColumnLookup) bool {
	if mapping == nil || def == nil || mapping.Required || def.NotNull {
		return false
	}
	return mapping.DefaultNullFill || lookup.hasFieldIDs
}

func icebergColumnNotFoundError(param *ExternalParam, mapping *pipeline.IcebergColumnMapping) error {
	snapshotID := int64(0)
	if param.IcebergSnapshot != nil {
		snapshotID = param.IcebergSnapshot.SnapshotId
	}
	filePath := ""
	if param.Fileparam != nil {
		filePath = param.Fileparam.Filepath
	}
	return moerr.NewInvalidInputf(param.Ctx,
		"iceberg parquet column not found: field_id=%d field_name=%s snapshot_id=%d file=%s",
		mapping.IcebergFieldId, icebergMappingName(mapping), snapshotID, icebergio.RedactObjectPath(filePath))
}

func icebergMappingName(mapping *pipeline.IcebergColumnMapping) string {
	if mapping == nil {
		return ""
	}
	if mapping.SnapshotFieldName != "" {
		return mapping.SnapshotFieldName
	}
	if mapping.CurrentFieldName != "" {
		return mapping.CurrentFieldName
	}
	return mapping.ParquetPathHint
}

func configureParquetListMapper[T types.ArrayElement](
	mp *columnMapper,
	width int,
	convert func(context.Context, parquet.Value) (T, error),
) {
	mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
		return processParquetListToArray(proc.Ctx, mp, page, proc, vec, width,
			func(v parquet.Value) (T, error) { return convert(proc.Ctx, v) })
	}
	mp.listValuesMapper = func(
		mp *columnMapper,
		values []parquet.Value,
		numRows int,
		proc *process.Process,
		vec *vector.Vector,
	) error {
		return processParquetListValuesToArray(proc.Ctx, mp, values, numRows, proc, vec, width,
			func(v parquet.Value) (T, error) { return convert(proc.Ctx, v) })
	}
}

// configureParquetBlockScaledListMapper maps a FLOAT/DOUBLE list to vecf8/vecf4,
// quantizing each row with the block-scaled codec.
func configureParquetBlockScaledListMapper(
	mp *columnMapper,
	width int,
	f types.BlockScaledFormat,
	convert func(context.Context, parquet.Value) (float32, error),
) {
	encode := func(row []float32) ([]byte, error) { return types.AppendBlockScaled(nil, f, row) }
	mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
		return processParquetListToArrayEnc(proc.Ctx, mp, page, proc, vec, width,
			func(v parquet.Value) (float32, error) { return convert(proc.Ctx, v) }, encode)
	}
	mp.listValuesMapper = func(
		mp *columnMapper,
		values []parquet.Value,
		numRows int,
		proc *process.Process,
		vec *vector.Vector,
	) error {
		return processParquetListValuesToArrayEnc(proc.Ctx, mp, values, numRows, proc, vec, width,
			func(v parquet.Value) (float32, error) { return convert(proc.Ctx, v) }, encode)
	}
}

func (*ParquetHandler) getNestedListMapper(sc *parquet.Column, dt plan.Type) (*parquet.Column, *columnMapper) {
	leaf, ok := parquetListElementLeaf(sc)
	if !ok {
		return nil, nil
	}
	width := int(dt.Width)
	if width <= 0 {
		width = types.MaxArrayDimension
	}
	elemCanBeNull := leaf.Optional()
	if elemCanBeNull && width == types.MaxArrayDimension {
		// MO array vectors cannot represent NULL elements inside variable-length array rows yet.
		return nil, nil
	}
	if sc.Optional() && dt.NotNullable {
		return nil, nil
	}
	maxDefinitionLevel := byte(leaf.MaxDefinitionLevel())
	if maxDefinitionLevel == 0 {
		return nil, nil
	}
	listEmptyLevel := maxDefinitionLevel - 1
	if elemCanBeNull {
		if maxDefinitionLevel < 2 {
			return nil, nil
		}
		listEmptyLevel = maxDefinitionLevel - 2
	}

	mp := &columnMapper{
		srcNull:            true,
		dstNull:            !dt.NotNullable,
		maxDefinitionLevel: maxDefinitionLevel,
		maxRepetitionLevel: byte(leaf.MaxRepetitionLevel()),
		allowRepetition:    true,
		listCanBeNull:      sc.Optional(),
		listElemCanBeNull:  elemCanBeNull,
		// maxDL means "element present"; empty-list rows use the level before element presence.
		listEmptyLevel: listEmptyLevel,
	}
	if mp.listElemCanBeNull {
		mp.listElemNullLevel = maxDefinitionLevel - 1
	}
	if mp.listCanBeNull {
		if mp.listEmptyLevel == 0 {
			return nil, nil
		}
		mp.listNullLevel = mp.listEmptyLevel - 1
	}

	switch types.T(dt.Id) {
	case types.T_array_float32:
		switch leaf.Type().Kind() {
		case parquet.Float:
			configureParquetListMapper(mp, width, func(ctx context.Context, v parquet.Value) (float32, error) {
				f := v.Float()
				return f, parquetVectorElemFinite(ctx, float64(f))
			})
		case parquet.Double:
			configureParquetListMapper(mp, width, func(ctx context.Context, v parquet.Value) (float32, error) {
				f, err := parquetFloat64ToFloat32(ctx, v.Double())
				if err != nil {
					return 0, err
				}
				return f, parquetVectorElemFinite(ctx, float64(f))
			})
		default:
			return nil, nil
		}
	case types.T_array_float64:
		switch leaf.Type().Kind() {
		case parquet.Float:
			configureParquetListMapper(mp, width, func(ctx context.Context, v parquet.Value) (float64, error) {
				f := float64(v.Float())
				return f, parquetVectorElemFinite(ctx, f)
			})
		case parquet.Double:
			configureParquetListMapper(mp, width, func(ctx context.Context, v parquet.Value) (float64, error) {
				f := v.Double()
				return f, parquetVectorElemFinite(ctx, f)
			})
		default:
			return nil, nil
		}
	case types.T_array_float8, types.T_array_float4:
		// vecf8/vecf4 load from FLOAT or DOUBLE lists, quantized per row.
		f, _ := types.T(dt.Id).BlockScaledFormat()
		switch leaf.Type().Kind() {
		case parquet.Float:
			configureParquetBlockScaledListMapper(mp, width, f, func(_ context.Context, v parquet.Value) (float32, error) {
				return v.Float(), nil
			})
		case parquet.Double:
			configureParquetBlockScaledListMapper(mp, width, f, func(ctx context.Context, v parquet.Value) (float32, error) {
				return parquetFloat64ToFloat32(ctx, v.Double())
			})
		default:
			return nil, nil
		}
	case types.T_array_bf16:
		// bf16/f16 vectors are stored in parquet as FLOAT leaves and narrowed on load.
		if leaf.Type().Kind() != parquet.Float {
			return nil, nil
		}
		configureParquetListMapper(mp, width, func(ctx context.Context, v parquet.Value) (types.BF16, error) {
			// Check the narrowed value: a finite FLOAT beyond the bf16 range
			// becomes ±Inf only after narrowing, as in the SQL input path.
			bf := types.BF16FromFloat32(v.Float())
			return bf, parquetVectorElemFinite(ctx, float64(bf.ToFloat32()))
		})
	case types.T_array_float16:
		if leaf.Type().Kind() != parquet.Float {
			return nil, nil
		}
		configureParquetListMapper(mp, width, func(ctx context.Context, v parquet.Value) (types.Float16, error) {
			h := types.Float16FromFloat32(v.Float())
			return h, parquetVectorElemFinite(ctx, float64(h.ToFloat32()))
		})
	case types.T_array_int8:
		// int8/uint8 vectors are stored in parquet as INT32 leaves; load is strict
		// (out-of-range values are rejected, mirroring the int8 string parse).
		if leaf.Type().Kind() != parquet.Int32 {
			return nil, nil
		}
		configureParquetListMapper(mp, width, func(_ context.Context, v parquet.Value) (int8, error) {
			x := v.Int32()
			if x < math.MinInt8 || x > math.MaxInt8 {
				return 0, moerr.NewOutOfRangeNoCtxf("vecint8", "value %d out of range [-128,127]", x)
			}
			return int8(x), nil
		})
	case types.T_array_uint8:
		if leaf.Type().Kind() != parquet.Int32 {
			return nil, nil
		}
		configureParquetListMapper(mp, width, func(_ context.Context, v parquet.Value) (uint8, error) {
			x := v.Int32()
			if x < 0 || x > math.MaxUint8 {
				return 0, moerr.NewOutOfRangeNoCtxf("vecuint8", "value %d out of range [0,255]", x)
			}
			return uint8(x), nil
		})
	default:
		return nil, nil
	}
	mapper := mp.mapper
	expectedDataKind := parquetEncodingKind(leaf.Type().Kind())
	mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
		if page.Dictionary() == nil {
			data := page.Data()
			if data.Kind() != expectedDataKind {
				return moerr.NewInvalidInputf(proc.Ctx,
					"malformed parquet list page values with type %s, expected %s",
					data.Kind(), expectedDataKind)
			}
		}
		return mapper(mp, page, proc, vec)
	}
	return leaf, mp
}

func parquetListElementLeaf(sc *parquet.Column) (*parquet.Column, bool) {
	if sc == nil || sc.Leaf() {
		return nil, false
	}
	st := sc.Type()
	if st == nil {
		return nil, false
	}
	lt := st.LogicalType()
	if lt == nil || lt.List == nil {
		return nil, false
	}

	listCol := sc.Column("list")
	if listCol == nil || !listCol.Repeated() {
		return nil, false
	}
	elem := listCol.Column("element")
	if elem == nil {
		elem = listCol.Column("item")
	}
	if elem == nil && len(listCol.Columns()) == 1 {
		elem = listCol.Columns()[0]
	}
	if elem == nil || !elem.Leaf() {
		return nil, false
	}
	return elem, true
}

// makeMediumIntMapper preserves the existing INT and INT UNSIGNED fast paths;
// only width-24 targets take this checked path so Parquet loads for other
// integer columns do not acquire per-row range checks.
func makeMediumIntMapper(st parquet.Type, unsigned bool) func(*columnMapper, parquet.Page, *process.Process, *vector.Vector) error {
	const signedMin, signedMax = -(1 << 23), (1 << 23) - 1
	const unsignedMax = (1 << 24) - 1
	targetName := "MEDIUMINT"
	if unsigned {
		targetName += " UNSIGNED"
	}
	if isParquetRoundedIntegerSource(st) {
		if unsigned {
			return func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint32(0), func(v parquet.Value) (uint32, error) {
					value, err := parquetValueToRoundedUint64InRange(proc.Ctx, st, v, unsignedMax, targetName)
					return uint32(value), err
				})
			}
		}
		return func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int32(0), func(v parquet.Value) (int32, error) {
				value, err := parquetValueToRoundedInt64InRange(proc.Ctx, st, v, signedMin, signedMax, targetName)
				return int32(value), err
			})
		}
	}
	if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
		if unsigned {
			return func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec, func(data []byte) (uint32, error) {
					value, err := strconv.ParseUint(util.UnsafeBytesToString(data), 10, 64)
					if err != nil {
						return 0, err
					}
					if value > unsignedMax {
						return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows %s", value, targetName)
					}
					return uint32(value), nil
				}, uint32(0))
			}
		}
		return func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToFixed(proc.Ctx, mp, page, proc, vec, func(data []byte) (int32, error) {
				value, err := strconv.ParseInt(util.UnsafeBytesToString(data), 10, 64)
				if err != nil {
					return 0, err
				}
				if value < signedMin || value > signedMax {
					return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows %s", value, targetName)
				}
				return int32(value), nil
			}, int32(0))
		}
	}
	if !isParquetIntegerSource(st, true) {
		return nil
	}
	if unsigned {
		return func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint32(0), func(v parquet.Value) (uint32, error) {
				value, err := parquetValueToUint64(proc.Ctx, st, v)
				if err != nil {
					return 0, err
				}
				if value > unsignedMax {
					return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows %s", value, targetName)
				}
				return uint32(value), nil
			})
		}
	}
	return func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
		return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int32(0), func(v parquet.Value) (int32, error) {
			value, err := parquetValueToInt64(proc.Ctx, st, v)
			if err != nil {
				return 0, err
			}
			if value < signedMin || value > signedMax {
				return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows %s", value, targetName)
			}
			return int32(value), nil
		})
	}
}

// getAttributedDecimalTextMapper stages an attributed DECIMAL LOAD target as
// rendered text. Encoding rule per source kind: DECIMAL logical types decode
// the unbounded coefficient and render coeff x 10^-sf through the shared
// arrowbridge staging renderer (fixed-point text for a well-formed schema
// 0 <= sf <= 76 and pf <= 76, bounded scientific text otherwise); STRING
// physicals yield the raw field text; integer physicals render exact integer
// text; float/double physicals render shortest round-trip text. The engine's
// decimal parsers consume both rendered forms, including exponent forms whose
// scale application is allocation-free.
func (h *ParquetHandler) getAttributedDecimalTextMapper(sc *parquet.Column, dt plan.Type) *columnMapper {
	st := sc.Type()
	mp := &columnMapper{
		srcNull:            sc.Optional(),
		dstNull:            !dt.NotNullable,
		maxDefinitionLevel: byte(sc.MaxDefinitionLevel()),
	}
	if isDecimalLogicalType(st.LogicalType()) {
		pf, sf := parquetDecimalPrecision(st), parquetDecimalScale(st)
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToStagingBytes(proc.Ctx, mp, page, proc, vec,
				func(v parquet.Value) ([]byte, error) {
					coeff, err := parquetDecimalValueToBigInt(proc.Ctx, st, v)
					if err != nil {
						return nil, err
					}
					return []byte(arrowbridge.RenderStagingDecimalText(coeff, pf, sf)), nil
				})
		}
		return mp
	}
	switch st.Kind() {
	case parquet.Boolean:
		// Boolean stages through the shared scalar decimal renderer
		// (true/false -> 1/0 text), matching the typed decimal mapper's
		// accepted cast sources. NULL values record as nulls and never
		// reach this value-level rendering.
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToStagingBytes(proc.Ctx, mp, page, proc, vec,
				func(v parquet.Value) ([]byte, error) {
					s, err := parquetValueToDecimalString(proc.Ctx, st, v)
					if err != nil {
						return nil, err
					}
					return []byte(s), nil
				})
		}
	case parquet.ByteArray, parquet.FixedLenByteArray:
		// STRING-physical decimal: raw field text.
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToStagingBytes(proc.Ctx, mp, page, proc, vec,
				func(v parquet.Value) ([]byte, error) {
					return v.ByteArray(), nil
				})
		}
	case parquet.Int32, parquet.Int64:
		// Plain integer physicals render exact integer text, sign faithful.
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToStagingBytes(proc.Ctx, mp, page, proc, vec,
				func(v parquet.Value) ([]byte, error) {
					if lt := st.LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
						val, err := parquetValueToUint64(proc.Ctx, st, v)
						if err != nil {
							return nil, err
						}
						return []byte(strconv.FormatUint(val, 10)), nil
					}
					val, err := parquetValueToInt64(proc.Ctx, st, v)
					if err != nil {
						return nil, err
					}
					return []byte(strconv.FormatInt(val, 10)), nil
				})
		}
	case parquet.Float:
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToStagingBytes(proc.Ctx, mp, page, proc, vec,
				func(v parquet.Value) ([]byte, error) {
					return []byte(strconv.FormatFloat(float64(v.Float()), 'g', -1, 32)), nil
				})
		}
	case parquet.Double:
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToStagingBytes(proc.Ctx, mp, page, proc, vec,
				func(v parquet.Value) ([]byte, error) {
					return []byte(strconv.FormatFloat(v.Double(), 'g', -1, 64)), nil
				})
		}
	default:
		return nil
	}
	return mp
}

// parquetDecimalPrecision reads the file schema's declared DECIMAL precision;
// an absent DECIMAL logical type reports zero (the raw-text branch).
func parquetDecimalPrecision(st parquet.Type) int32 {
	if lt := st.LogicalType(); lt != nil && lt.Decimal != nil {
		return lt.Decimal.Precision
	}
	return 0
}

func (h *ParquetHandler) getMapper(sc *parquet.Column, dt plan.Type) *columnMapper {
	return h.getMapperWithStaging(sc, dt, false)
}

// getMapperWithStaging selects the leaf page mapper. loadStaging is the shared
// LOAD staging predicate (loadAttributedDecimalTextInput in external.go): the
// attributed-DECIMAL text mapper writes varlena staging text that only a LOAD
// scan's VARCHAR staging vector can receive. External-table scans project the
// physical DECIMAL vector, so they must take the typed mapper even when the
// column carries the unsigned attribute.
func (h *ParquetHandler) getMapperWithStaging(sc *parquet.Column, dt plan.Type, loadStaging bool) *columnMapper {
	if sc == nil || sc.Type() == nil {
		return nil
	}
	st := sc.Type()
	if st.PhysicalType() == nil {
		return nil
	}
	if loadStaging && isAttributedDecimalStagingTarget(&dt) {
		// Attributed DECIMAL LOAD stages text rendered from the decoded value,
		// never a target-rescaled decimal: the shared admission boundary
		// classifies the exact source sign and digits. NULL values record as
		// nulls and are never rendered.
		return h.getAttributedDecimalTextMapper(sc, dt)
	}
	mp := &columnMapper{
		srcNull:            sc.Optional(),
		dstNull:            !dt.NotNullable,
		maxDefinitionLevel: byte(sc.MaxDefinitionLevel()),
	}
	switch types.T(dt.Id) {
	case types.T_bool:
		if st.Kind() != parquet.Boolean {
			if (st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray) && !isDecimalLogicalType(st.LogicalType()) {
				mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
					return processStringToFixed(proc.Ctx, mp, page, proc, vec,
						func(data []byte) (bool, error) {
							return types.ParseBool(util.UnsafeBytesToString(data))
						},
						false,
					)
				}
				break
			}
			if isParquetScalarBoolConvertibleSource(st) {
				mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
					return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, false, func(v parquet.Value) (bool, error) {
						return parquetValueToBool(proc.Ctx, st, v)
					})
				}
			}
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			if dict := page.Dictionary(); dict != nil {
				nc, err := prepareNullCheck(proc.Ctx, mp, page)
				if err != nil {
					return err
				}
				data := page.Data()
				if data.Kind() != encoding.Int32 {
					return moerr.NewInvalidInputf(proc.Ctx,
						"malformed BOOLEAN dictionary indexes with type %s", data.Kind())
				}
				indices := data.Int32()
				if err := validateDictionaryIndicesCount(proc.Ctx, indices, nc.actualNonNulls); err != nil {
					return err
				}
				return copyBoolDictPageToVec(mp, page, proc, vec, dict, indices, nc)
			}
			nc, err := prepareNullCheck(proc.Ctx, mp, page)
			if err != nil {
				return err
			}
			return copyPlainBoolPageToVec(mp, page, proc, vec, nc)
		}
	case types.T_uint8:
		if isParquetRoundedIntegerSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint8(0), func(v parquet.Value) (uint8, error) {
					val, err := parquetValueToRoundedUint64InRange(proc.Ctx, st, v, 255, "TINYINT UNSIGNED")
					if err != nil {
						return 0, err
					}
					return uint8(val), nil
				})
			}
			break
		}
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (uint8, error) {
						intVal, err := strconv.ParseUint(util.UnsafeBytesToString(data), 10, 8)
						if err != nil {
							return 0, err
						}
						return uint8(intVal), nil
					},
					uint8(0),
				)
			}
			break
		}
		if !isParquetIntegerSource(st, true) {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint8(0), func(v parquet.Value) (uint8, error) {
				val, err := parquetValueToUint64(proc.Ctx, st, v)
				if err != nil {
					return 0, err
				}
				if val > 255 {
					return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows TINYINT UNSIGNED", val)
				}
				return uint8(val), nil
			})
		}
	case types.T_int8:
		if isParquetRoundedIntegerSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int8(0), func(v parquet.Value) (int8, error) {
					val, err := parquetValueToRoundedInt64InRange(proc.Ctx, st, v, -128, 127, "TINYINT")
					if err != nil {
						return 0, err
					}
					return int8(val), nil
				})
			}
			break
		}
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (int8, error) {
						intVal, err := strconv.ParseInt(util.UnsafeBytesToString(data), 10, 8)
						if err != nil {
							return 0, err
						}
						return int8(intVal), nil
					},
					int8(0),
				)
			}
			break
		}
		if !isParquetIntegerSource(st, true) {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int8(0), func(v parquet.Value) (int8, error) {
				val, err := parquetValueToInt64(proc.Ctx, st, v)
				if err != nil {
					return 0, err
				}
				if val < -128 || val > 127 {
					return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows TINYINT", val)
				}
				return int8(val), nil
			})
		}
	case types.T_uint16:
		if isParquetRoundedIntegerSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint16(0), func(v parquet.Value) (uint16, error) {
					val, err := parquetValueToRoundedUint64InRange(proc.Ctx, st, v, 65535, "SMALLINT UNSIGNED")
					if err != nil {
						return 0, err
					}
					return uint16(val), nil
				})
			}
			break
		}
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (uint16, error) {
						intVal, err := strconv.ParseUint(util.UnsafeBytesToString(data), 10, 16)
						if err != nil {
							return 0, err
						}
						return uint16(intVal), nil
					},
					uint16(0),
				)
			}
			break
		}
		if !isParquetIntegerSource(st, true) {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint16(0), func(v parquet.Value) (uint16, error) {
				val, err := parquetValueToUint64(proc.Ctx, st, v)
				if err != nil {
					return 0, err
				}
				if val > 65535 {
					return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows SMALLINT UNSIGNED", val)
				}
				return uint16(val), nil
			})
		}
	case types.T_int16:
		if isParquetRoundedIntegerSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int16(0), func(v parquet.Value) (int16, error) {
					val, err := parquetValueToRoundedInt64InRange(proc.Ctx, st, v, -32768, 32767, "SMALLINT")
					if err != nil {
						return 0, err
					}
					return int16(val), nil
				})
			}
			break
		}
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (int16, error) {
						intVal, err := strconv.ParseInt(util.UnsafeBytesToString(data), 10, 16)
						if err != nil {
							return 0, err
						}
						return int16(intVal), nil
					},
					int16(0),
				)
			}
			break
		}
		if !isParquetIntegerSource(st, true) {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int16(0), func(v parquet.Value) (int16, error) {
				val, err := parquetValueToInt64(proc.Ctx, st, v)
				if err != nil {
					return 0, err
				}
				if val < -32768 || val > 32767 {
					return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows SMALLINT", val)
				}
				return int16(val), nil
			})
		}
	case types.T_int32:
		if dt.Width == 24 {
			mp.mapper = makeMediumIntMapper(st, false)
			break
		}
		if isParquetRoundedIntegerSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int32(0), func(v parquet.Value) (int32, error) {
					val, err := parquetValueToRoundedInt64InRange(proc.Ctx, st, v, -2147483648, 2147483647, "INT")
					if err != nil {
						return 0, err
					}
					return int32(val), nil
				})
			}
			break
		}
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (int32, error) {
						intVal, err := strconv.ParseInt(util.UnsafeBytesToString(data), 10, 32)
						if err != nil {
							return 0, err
						}
						return int32(intVal), nil
					},
					int32(0),
				)
			}
			break
		}
		if !isParquetIntegerSource(st, true) {
			break
		}
		if st.Kind() == parquet.Int32 && isPlainOrSignedIntegerLogical(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				data := page.Data()
				if dict := page.Dictionary(); dict != nil {
					dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Int32)
					if err != nil {
						return err
					}
					dictValues := dictData.Int32()
					indices, err := parquetDictionaryIndexes(proc.Ctx, data)
					if err != nil {
						return err
					}
					return copyDictPageToVec(mp, page, proc, vec, len(dictValues), indices, func(idx int32) int32 {
						return dictValues[int(idx)]
					})
				}
				return copyPageToVec(mp, page, proc, vec, data.Int32())
			}
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int32(0), func(v parquet.Value) (int32, error) {
				val, err := parquetValueToInt64(proc.Ctx, st, v)
				if err != nil {
					return 0, err
				}
				if val < -2147483648 || val > 2147483647 {
					return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows INT", val)
				}
				return int32(val), nil
			})
		}
	case types.T_int64:
		if isParquetRoundedIntegerSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int64(0), func(v parquet.Value) (int64, error) {
					return parquetValueToRoundedInt64(proc.Ctx, st, v)
				})
			}
			break
		}
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (int64, error) {
						intVal, err := strconv.ParseInt(util.UnsafeBytesToString(data), 10, 64)
						if err != nil {
							return 0, err
						}
						return intVal, nil
					},
					int64(0),
				)
			}
			break
		}
		if !isParquetIntegerSource(st, true) {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, int64(0), func(v parquet.Value) (int64, error) {
				return parquetValueToInt64(proc.Ctx, st, v)
			})
		}
	case types.T_uint32:
		if dt.Width == 24 {
			mp.mapper = makeMediumIntMapper(st, true)
			break
		}
		if isParquetRoundedIntegerSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint32(0), func(v parquet.Value) (uint32, error) {
					val, err := parquetValueToRoundedUint64InRange(proc.Ctx, st, v, 4294967295, "INT UNSIGNED")
					if err != nil {
						return 0, err
					}
					return uint32(val), nil
				})
			}
			break
		}
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (uint32, error) {
						intVal, err := strconv.ParseUint(util.UnsafeBytesToString(data), 10, 32)
						if err != nil {
							return 0, err
						}
						return uint32(intVal), nil
					},
					uint32(0),
				)
			}
			break
		}
		if !isParquetIntegerSource(st, true) {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint32(0), func(v parquet.Value) (uint32, error) {
				val, err := parquetValueToUint64(proc.Ctx, st, v)
				if err != nil {
					return 0, err
				}
				if val > 4294967295 {
					return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows INT UNSIGNED", val)
				}
				return uint32(val), nil
			})
		}
	case types.T_uint64:
		if dt.Enumvalues != "" && (isParquetRoundedIntegerSource(st) || isParquetIntegerSource(st, true)) {
			definition := dt.Enumvalues
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint64(0), func(v parquet.Value) (uint64, error) {
					var bits uint64
					var err error
					if isParquetRoundedIntegerSource(st) {
						bits, err = parquetValueToRoundedUint64(proc.Ctx, st, v)
					} else {
						bits, err = parquetValueToUint64(proc.Ctx, st, v)
					}
					if err != nil {
						return 0, err
					}
					return types.ParseSetValue(definition, bits)
				})
			}
			break
		}
		if isParquetRoundedIntegerSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint64(0), func(v parquet.Value) (uint64, error) {
					return parquetValueToRoundedUint64(proc.Ctx, st, v)
				})
			}
			break
		}
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			enumValues := dt.Enumvalues
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixedWithTrim(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (uint64, error) {
						text := util.UnsafeBytesToString(data)
						if enumValues != "" {
							// SET columns are stored as T_uint64 with their member
							// definition in Enumvalues. Exported SET display strings
							// must be converted back to the bitmap before insertion.
							return types.ParseSet(enumValues, text)
						}
						return strconv.ParseUint(text, 10, 64)
					},
					uint64(0),
					enumValues == "", // SET member names preserve lexical whitespace.
				)
			}
			break
		}
		if !isParquetIntegerSource(st, true) {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint64(0), func(v parquet.Value) (uint64, error) {
				return parquetValueToUint64(proc.Ctx, st, v)
			})
		}
	case types.T_bit:
		if (st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray) && !isDecimalLogicalType(st.LogicalType()) {
			bitWidth := parquetBitWidth(dt)
			maxValue := maxParquetBitValue(bitWidth)
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (uint64, error) {
						text := util.UnsafeBytesToString(data)
						val, err := strconv.ParseUint(text, 10, 64)
						if err != nil {
							boolVal, boolErr := types.ParseBool(text)
							if boolErr != nil {
								return 0, err
							}
							if boolVal {
								val = 1
							}
						}
						if val > maxValue {
							return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows BIT(%d)", val, bitWidth)
						}
						return val, nil
					},
					uint64(0),
				)
			}
			break
		}
		if !isParquetIntegerSource(st, true) {
			break
		}
		bitWidth := parquetBitWidth(dt)
		maxValue := maxParquetBitValue(bitWidth)
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, uint64(0), func(v parquet.Value) (uint64, error) {
				val, err := parquetValueToUint64(proc.Ctx, st, v)
				if err != nil {
					return 0, err
				}
				if val > maxValue {
					return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d overflows BIT(%d)", val, bitWidth)
				}
				return val, nil
			})
		}
	case types.T_float32:
		if st.Kind() == parquet.Boolean {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, float32(0), func(v parquet.Value) (float32, error) {
					if v.Boolean() {
						return 1, nil
					}
					return 0, nil
				})
			}
			break
		}
		if (st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray) && !isDecimalLogicalType(st.LogicalType()) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (float32, error) {
						floatVal, err := strconv.ParseFloat(util.UnsafeBytesToString(data), 32)
						if err != nil {
							return 0, err
						}
						return float32(floatVal), nil
					},
					float32(0),
				)
			}
			break
		}
		if !isParquetFloatConvertibleSource(st) {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, float32(0), func(v parquet.Value) (float32, error) {
				return parquetValueToFloat32(proc.Ctx, st, v)
			})
		}
	case types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
		if !isParquetFloatConvertibleSource(st) {
			break
		}
		switch oid := types.T(dt.Id); oid {
		case types.T_bf16:
			mp.mapper = parquetLowPrecFloatMapper(st, oid, types.BF16FromFloat32)
		case types.T_float16:
			mp.mapper = parquetLowPrecFloatMapper(st, oid, types.Float16FromFloat32)
		case types.T_float8:
			mp.mapper = parquetLowPrecFloatMapper(st, oid, types.Float8FromFloat32)
		case types.T_float4:
			mp.mapper = parquetLowPrecFloatMapper(st, oid, types.Float4FromFloat32)
		}
	case types.T_float64:
		if st.Kind() == parquet.Boolean {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, float64(0), func(v parquet.Value) (float64, error) {
					if v.Boolean() {
						return 1, nil
					}
					return 0, nil
				})
			}
			break
		}
		if (st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray) && !isDecimalLogicalType(st.LogicalType()) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (float64, error) {
						floatVal, err := strconv.ParseFloat(util.UnsafeBytesToString(data), 64)
						if err != nil {
							return 0, err
						}
						return floatVal, nil
					},
					float64(0),
				)
			}
			break
		}
		if !isParquetFloatConvertibleSource(st) {
			break
		}
		if st.LogicalType() == nil {
			switch st.Kind() {
			case parquet.Double:
				mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
					data := page.Data()
					if dict := page.Dictionary(); dict != nil {
						dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Double)
						if err != nil {
							return err
						}
						dictValues := dictData.Double()
						indices, err := parquetDictionaryIndexes(proc.Ctx, data)
						if err != nil {
							return err
						}
						return copyDictPageToVec(mp, page, proc, vec, len(dictValues), indices, func(idx int32) float64 {
							return dictValues[int(idx)]
						})
					}
					return copyPageToVec(mp, page, proc, vec, data.Double())
				}
			case parquet.Float:
				mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
					data := page.Data()
					if dict := page.Dictionary(); dict != nil {
						dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Float)
						if err != nil {
							return err
						}
						dictValues := dictData.Float()
						indices, err := parquetDictionaryIndexes(proc.Ctx, data)
						if err != nil {
							return err
						}
						return copyDictPageToVec(mp, page, proc, vec, len(dictValues), indices, func(idx int32) float64 {
							return float64(dictValues[int(idx)])
						})
					}
					return copyPageToVecMap(mp, page, proc, vec, data.Float(), func(v float32) float64 {
						return float64(v)
					})
				}
			}
			if mp.mapper != nil {
				break
			}
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, float64(0), func(v parquet.Value) (float64, error) {
				return parquetValueToFloat64(proc.Ctx, st, v)
			})
		}
	case types.T_date:
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			// Support STRING to DATE conversion
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (types.Date, error) {
						dateVal, err := types.ParseDateCast(util.UnsafeBytesToString(data))
						if err != nil {
							return 0, err
						}
						return dateVal, nil
					},
					types.Date(0),
				)
			}
		} else {
			lt := st.LogicalType()
			if lt == nil {
				break
			}
			if lt.Timestamp != nil {
				assignment := h.timeAssignment
				mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
					loc := parquetSessionLocation(proc)
					return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Date(0), func(v parquet.Value) (types.Date, error) {
						if assignment {
							dt, err := parquetLoadTimestampValueToDatetime(proc.Ctx, st, v, loc)
							if err != nil {
								return 0, err
							}
							return dt.ToDate(), nil
						}
						dt, err := parquetTimestampValueToDatetime(proc.Ctx, st, v, loc)
						if err != nil {
							return 0, err
						}
						return dt.ToDate(), nil
					})
				}
				break
			}
			dateT := lt.Date
			// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#date
			if dateT == nil {
				break
			}
			assignment := h.timeAssignment
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				if assignment {
					return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Date(0), func(v parquet.Value) (types.Date, error) {
						return parquetLoadDate32(proc.Ctx, v.Int32())
					})
				}
				data := page.Data()
				dict := page.Dictionary()
				if dict == nil {
					bs, _ := data.Data()
					ls := types.DecodeSlice[int32](bs)
					return copyPageToVecMap(mp, page, proc, vec, ls, func(t int32) types.Date {
						return types.DaysFromUnixEpochToDate(t)
					})
				}

				dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Int32)
				if err != nil {
					return err
				}
				bs, _ := dictData.Data()
				dictDates := types.DecodeSlice[int32](bs)
				indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
				if err != nil {
					return err
				}
				return copyDictPageToVec(mp, page, proc, vec, len(dictDates), indexes, func(idx int32) types.Date {
					return types.DaysFromUnixEpochToDate(dictDates[int(idx)])
				})
			}
		}
	case types.T_timestamp:
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			// Support STRING to TIMESTAMP conversion
			scale := dt.Scale
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				// Get timezone from process (must be done at runtime)
				loc := parquetSessionLocation(proc)

				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (types.Timestamp, error) {
						timestampVal, err := types.ParseTimestamp(loc, util.UnsafeBytesToString(data), scale)
						if err != nil {
							return 0, err
						}
						return timestampVal, nil
					},
					types.Timestamp(0),
				)
			}
		} else {
			lt := st.LogicalType()
			if lt == nil {
				break
			}
			if lt.Date != nil {
				assignment := h.timeAssignment
				mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
					loc := parquetSessionLocation(proc)
					return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Timestamp(0), func(v parquet.Value) (types.Timestamp, error) {
						if assignment {
							date, err := parquetLoadDate32(proc.Ctx, v.Int32())
							if err != nil {
								return 0, err
							}
							return date.ToTimestamp(loc), nil
						}
						return types.DaysFromUnixEpochToDate(v.Int32()).ToTimestamp(loc), nil
					})
				}
				break
			}
			// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#timestamp
			tsT := lt.Timestamp
			if tsT == nil {
				break
			}
			// isAdjustedToUTC: true=UTC (use directly), false=local wall-clock time.
			isAdjustedToUTC := tsT.IsAdjustedToUTC
			assignment := h.timeAssignment
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				if assignment {
					// LOAD stages the true source precision (scale 6) and lets
					// the standard assignment cast own target-scale rounding,
					// SQL mode, and the final row-domain check.
					loc := parquetSessionLocation(proc)
					return processParquetTemporalAssignment[types.Timestamp](mp, page, proc, vec,
						parquetTimestampStagingType,
						func(v parquet.Value) (types.Timestamp, error) {
							micros, err := parquetTimestampValueToMicros(proc.Ctx, v, lt)
							if err != nil {
								return 0, err
							}
							return parquetLoadTimestampMicrosToTimestamp(proc.Ctx, micros, isAdjustedToUTC, loc)
						})
				}
				data := page.Data()
				dict := page.Dictionary()

				if tsT.Unit.Nanos == nil && tsT.Unit.Micros == nil && tsT.Unit.Millis == nil {
					return moerr.NewInvalidInput(proc.Ctx, "missing parquet timestamp unit")
				}
				var loc *time.Location
				if !isAdjustedToUTC {
					loc = parquetSessionLocation(proc)
				}
				convert := func(micros int64) types.Timestamp {
					if isAdjustedToUTC {
						return types.UnixMicroToTimestamp(micros)
					}
					return parquetLocalTimestampMicrosToTimestamp(micros, loc)
				}
				switch {
				case tsT.Unit.Nanos != nil:
					if dict != nil {
						dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Int64)
						if err != nil {
							return err
						}
						dictValues := dictData.Int64()
						converted := make([]types.Timestamp, len(dictValues))
						for i, v := range dictValues {
							converted[i] = convert(v / 1000)
						}
						indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
						if err != nil {
							return err
						}
						return copyDictPageToVec(mp, page, proc, vec, len(converted), indexes, func(idx int32) types.Timestamp {
							return converted[int(idx)]
						})
					}
					return copyPageToVecMap(mp, page, proc, vec, data.Int64(), func(v int64) types.Timestamp {
						return convert(v / 1000)
					})
				case tsT.Unit.Micros != nil:
					if dict != nil {
						dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Int64)
						if err != nil {
							return err
						}
						dictValues := dictData.Int64()
						converted := make([]types.Timestamp, len(dictValues))
						for i, v := range dictValues {
							converted[i] = convert(v)
						}
						indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
						if err != nil {
							return err
						}
						return copyDictPageToVec(mp, page, proc, vec, len(converted), indexes, func(idx int32) types.Timestamp {
							return converted[int(idx)]
						})
					}
					return copyPageToVecMap(mp, page, proc, vec, data.Int64(), func(v int64) types.Timestamp {
						return convert(v)
					})
				case tsT.Unit.Millis != nil:
					if dict != nil {
						dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Int64)
						if err != nil {
							return err
						}
						dictValues := dictData.Int64()
						converted := make([]types.Timestamp, len(dictValues))
						for i, v := range dictValues {
							micros, err := parquetTimestampMillisToMicros(proc.Ctx, v)
							if err != nil {
								return err
							}
							converted[i] = convert(micros)
						}
						indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
						if err != nil {
							return err
						}
						return copyDictPageToVec(mp, page, proc, vec, len(converted), indexes, func(idx int32) types.Timestamp {
							return converted[int(idx)]
						})
					}
					rawValues := data.Int64()
					for _, v := range rawValues {
						if _, err := parquetTimestampMillisToMicros(proc.Ctx, v); err != nil {
							return err
						}
					}
					return copyPageToVecMap(mp, page, proc, vec, rawValues, func(v int64) types.Timestamp {
						return convert(v * 1000)
					})
				default:
					return moerr.NewInternalError(proc.Ctx, "unknown unit")
				}
			}
		}
	case types.T_datetime:
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			// Support STRING to DATETIME conversion
			scale := dt.Scale
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (types.Datetime, error) {
						datetimeVal, err := types.ParseDatetime(util.UnsafeBytesToString(data), scale)
						if err != nil {
							return 0, err
						}
						return datetimeVal, nil
					},
					types.Datetime(0),
				)
			}
			break
		}
		lt := st.LogicalType()
		if lt == nil {
			break
		}
		if lt.Date != nil {
			assignment := h.timeAssignment
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				if assignment {
					return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Datetime(0), func(v parquet.Value) (types.Datetime, error) {
						date, err := parquetLoadDate32(proc.Ctx, v.Int32())
						if err != nil {
							return 0, err
						}
						return date.ToDatetime(), nil
					})
				}
				data := page.Data()
				dict := page.Dictionary()
				if dict == nil {
					bs, _ := data.Data()
					ls := types.DecodeSlice[int32](bs)
					return copyPageToVecMap(mp, page, proc, vec, ls, func(t int32) types.Datetime {
						return types.DaysFromUnixEpochToDate(t).ToDatetime()
					})
				}

				dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Int32)
				if err != nil {
					return err
				}
				bs, _ := dictData.Data()
				dictDates := types.DecodeSlice[int32](bs)
				indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
				if err != nil {
					return err
				}
				return copyDictPageToVec(mp, page, proc, vec, len(dictDates), indexes, func(idx int32) types.Datetime {
					return types.DaysFromUnixEpochToDate(dictDates[int(idx)]).ToDatetime()
				})
			}
			break
		}
		if lt.Time != nil {
			scale := dt.Scale
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Datetime(0), func(v parquet.Value) (types.Datetime, error) {
					t, err := parquetTimeValueToTime(proc.Ctx, v, lt)
					if err != nil {
						return 0, err
					}
					return t.ToDatetime(scale), nil
				})
			}
			break
		}
		if lt.Timestamp == nil {
			break
		}
		assignment := h.timeAssignment
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			loc := parquetSessionLocation(proc)
			if assignment {
				return processParquetTemporalAssignment[types.Datetime](mp, page, proc, vec,
					parquetDatetimeStagingType,
					func(v parquet.Value) (types.Datetime, error) {
						return parquetLoadTimestampValueToDatetime(proc.Ctx, st, v, loc)
					})
			}
			return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Datetime(0), func(v parquet.Value) (types.Datetime, error) {
				return parquetTimestampValueToDatetime(proc.Ctx, st, v, loc)
			})
		}
	case types.T_year:
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (types.MoYear, error) {
						return types.ParseMoYear(util.UnsafeBytesToString(data))
					},
					types.MoYear(0),
				)
			}
		} else if isParquetIntegerSource(st, false) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.MoYear(0), func(v parquet.Value) (types.MoYear, error) {
					value, err := parquetValueToInt64(proc.Ctx, st, v)
					if err != nil {
						return 0, err
					}
					return types.ParseMoYearFromInt(value)
				})
			}
		}
	case types.T_time:
		if st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray {
			// Support STRING to TIME conversion
			scale := dt.Scale
			assignment := h.timeAssignment
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				if assignment {
					return processStringToTimeAssignment(mp, page, proc, vec)
				}
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (types.Time, error) {
						return types.ParseTime(util.UnsafeBytesToString(data), scale)
					},
					types.Time(0),
				)
			}
		} else if isParquetIntegerSource(st, false) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Time(0), func(v parquet.Value) (types.Time, error) {
					val, err := parquetValueToInt64(proc.Ctx, st, v)
					if err != nil {
						return 0, err
					}
					return types.Time(val), nil
				})
			}
		} else {
			// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#time
			lt := st.LogicalType()
			if lt == nil {
				break
			}
			if lt.Timestamp != nil {
				scale := dt.Scale
				if h.timeAssignment {
					// Preserve microseconds until assignment resolves rounding versus
					// TIME_TRUNCATE_FRACTIONAL at the target precision.
					scale = 6
				}
				mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
					loc := parquetSessionLocation(proc)
					return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Time(0), func(v parquet.Value) (types.Time, error) {
						dt, err := parquetTimestampValueToDatetime(proc.Ctx, st, v, loc)
						if err != nil {
							return 0, err
						}
						return dt.ToTime(scale), nil
					})
				}
				break
			}
			timeT := lt.Time
			if timeT == nil {
				break
			}
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				data := page.Data()
				dict := page.Dictionary()
				switch {
				case timeT.Unit.Nanos != nil:
					if dict != nil {
						dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Int64)
						if err != nil {
							return err
						}
						dictValues := dictData.Int64()
						converted := make([]types.Time, len(dictValues))
						for i, v := range dictValues {
							converted[i] = types.Time(v / 1000)
						}
						indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
						if err != nil {
							return err
						}
						return copyDictPageToVec(mp, page, proc, vec, len(converted), indexes, func(idx int32) types.Time {
							return converted[int(idx)]
						})
					}
					return copyPageToVecMap(mp, page, proc, vec, data.Int64(), func(v int64) types.Time {
						return types.Time(v / 1000)
					})
				case timeT.Unit.Micros != nil:
					if dict != nil {
						dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Int64)
						if err != nil {
							return err
						}
						bs, _ := dictData.Data()
						dictTimes := types.DecodeSlice[types.Time](bs)
						indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
						if err != nil {
							return err
						}
						return copyDictPageToVec(mp, page, proc, vec, len(dictTimes), indexes, func(idx int32) types.Time {
							return dictTimes[int(idx)]
						})
					}
					bs, _ := data.Data()
					return copyPageToVec(mp, page, proc, vec, types.DecodeSlice[types.Time](bs))
				case timeT.Unit.Millis != nil:
					if dict != nil {
						dictData, err := parquetDictionaryValues(proc.Ctx, dict, encoding.Int32)
						if err != nil {
							return err
						}
						dictValues := dictData.Int32()
						converted := make([]types.Time, len(dictValues))
						for i, v := range dictValues {
							converted[i] = types.Time(v) * 1000
						}
						indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
						if err != nil {
							return err
						}
						return copyDictPageToVec(mp, page, proc, vec, len(converted), indexes, func(idx int32) types.Time {
							return converted[int(idx)]
						})
					}
					return copyPageToVecMap(mp, page, proc, vec, data.Int32(), func(v int32) types.Time {
						return types.Time(v) * 1000
					})
				default:
					return moerr.NewInternalError(proc.Ctx, "unknown unit")
				}
			}
		}
	case types.T_geometry, types.T_geometry32, types.T_datalink:
		if !isPlainStringLikeType(st) {
			break
		}
		targetType := types.MustTypeFromPlan(dt)
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processParquetValuesToBytes(proc.Ctx, mp, page, proc, vec, func(v parquet.Value) ([]byte, error) {
				data := v.ByteArray()
				if targetType.Oid == types.T_datalink {
					if _, _, err := datalink.ParseDatalink(util.UnsafeBytesToString(data), proc); err != nil {
						return nil, err
					}
					return data, nil
				}
				return parquetGeometryToStorage(proc, data, targetType)
			})
		}
	case types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob:
		if isParquetValueStringConvertibleSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToBytes(proc.Ctx, mp, page, proc, vec, func(v parquet.Value) ([]byte, error) {
					val, err := parquetValueToString(proc.Ctx, st, v)
					if err != nil {
						return nil, err
					}
					return []byte(val), nil
				})
			}
			break
		}
		if lt := st.LogicalType(); lt != nil && lt.UUID != nil &&
			(types.T(dt.Id) == types.T_char || types.T(dt.Id) == types.T_varchar || types.T(dt.Id) == types.T_text) {
			// A native UUID column imported into a text target carries the UUID
			// value as its canonical spelling instead of leaking raw bytes as
			// text; binary-family targets keep the raw 16 storage bytes below.
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToBytes(proc.Ctx, mp, page, proc, vec, func(v parquet.Value) ([]byte, error) {
					u, err := parquetUuidBytesToUuid(proc.Ctx, v.ByteArray())
					if err != nil {
						return nil, err
					}
					s, err := types.UuidToString(u)
					if err != nil {
						return nil, err
					}
					return []byte(s), nil
				})
			}
			break
		}
		if st.Kind() != parquet.ByteArray && st.Kind() != parquet.FixedLenByteArray {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			numRows, err := parquetPageCount(proc.Ctx, "NumRows()", page.NumRows())
			if err != nil {
				return err
			}
			if numRows == 0 {
				return nil
			}

			// Prepare null check info once
			nc, err := prepareNullCheck(proc.Ctx, mp, page)
			if err != nil {
				return err
			}

			var loader strLoader
			var indices []int32
			var cache []*types.Varlena
			dict := page.Dictionary()
			if dict == nil {
				if err := loader.initChecked(proc.Ctx, page.Data()); err != nil {
					return err
				}
				// Validate string data count for non-dictionary mode
				if err := validateStringDataCount(proc.Ctx, &loader, nc.actualNonNulls); err != nil {
					return err
				}
			} else {
				if err := loader.initChecked(proc.Ctx, dict.Page().Data()); err != nil {
					return err
				}
				data := page.Data()
				indices, err = parquetDictionaryIndexes(proc.Ctx, data)
				if err != nil {
					return err
				}
				dictLen := int(dict.Len())
				if err := validateStringDataCount(proc.Ctx, &loader, int64(dictLen)); err != nil {
					return err
				}

				// Validate dictionary indices count matches expected non-null rows
				if err := validateDictionaryIndicesCount(proc.Ctx, indices, nc.actualNonNulls); err != nil {
					return err
				}

				// Validate dictionary indices are in range
				if err := ensureDictionaryIndexes(proc.Ctx, dictLen, indices); err != nil {
					return err
				}
				cache = make([]*types.Varlena, dictLen)
			}

			if err := vec.PreExtend(vec.Length()+numRows, mp.outputPool(proc)); err != nil {
				return err
			}
			checkpoint := vec.MakeAppendCheckpoint()
			rollback := func(err error) error {
				err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, numRows))
				return err
			}
			targetType := types.MustTypeFromPlan(dt)
			for i := 0; i < numRows; i++ {
				if nc.isNull(i) {
					err := appendParquetVarlenValue(proc.Ctx, vec, nil, true, mp.outputPool(proc), targetType)
					if err != nil {
						return rollback(err)
					}
					continue
				}

				if dict == nil {
					data := loader.loadNext()
					err := appendParquetVarlenValue(proc.Ctx, vec, data, false, mp.outputPool(proc), targetType)
					if err != nil {
						return rollback(err)
					}
					continue
				}

				idx := indices[loader.next]
				loader.next++
				// idx is already validated by ensureDictionaryIndexes above
				if cache[idx] != nil {
					err := vector.AppendFixed(vec, *cache[idx], false, mp.outputPool(proc))
					if err != nil {
						return rollback(err)
					}
					continue
				}

				data := loader.loadAt(idx)
				err = appendParquetVarlenValue(proc.Ctx, vec, data, false, mp.outputPool(proc), targetType)
				if err == nil {
					va := vector.GetFixedAtNoTypeCheck[types.Varlena](vec, vec.Length()-1)
					cache[idx] = &va
				} else {
					return rollback(err)
				}
			}
			return nil
		}
	case types.T_decimal64:
		lt := st.LogicalType()
		precision := int32(dt.Width)
		scale := int32(dt.Scale)
		if (st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray) && !isDecimalLogicalType(lt) {
			// STRING to DECIMAL64
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (types.Decimal64, error) {
						decVal, err := parseStringToDecimal64(util.UnsafeBytesToString(data), precision, scale)
						if err != nil {
							return 0, err
						}
						return decVal, nil
					},
					types.Decimal64(0),
				)
			}
		} else if canUseRawDecimalMapping(st, precision, scale) {
			// Binary DECIMAL
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				kind := st.Kind()
				data := page.Data()
				dict := page.Dictionary()
				if dict == nil {
					values, err := decodeDecimal64Values(proc.Ctx, kind, data)
					if err != nil {
						return err
					}
					return copyPageToVec(mp, page, proc, vec, values)
				}

				dictValues, err := decodeDecimal64Values(proc.Ctx, kind, dict.Page().Data())
				if err != nil {
					return err
				}
				indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
				if err != nil {
					return err
				}
				return copyDictPageToVec(mp, page, proc, vec, len(dictValues), indexes, func(idx int32) types.Decimal64 {
					return dictValues[int(idx)]
				})
			}
		} else if isDecimalLogicalType(lt) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Decimal64(0), func(v parquet.Value) (types.Decimal64, error) {
					return parquetDecimalValueToDecimal64(proc.Ctx, st, v, precision, scale)
				})
			}
		} else if isParquetDecimalCastSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Decimal64(0), func(v parquet.Value) (types.Decimal64, error) {
					val, err := parquetValueToDecimalString(proc.Ctx, st, v)
					if err != nil {
						return 0, err
					}
					return parseStringToDecimal64(val, precision, scale)
				})
			}
		}
	case types.T_decimal128:
		lt := st.LogicalType()
		precision := int32(dt.Width)
		scale := int32(dt.Scale)
		if (st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray) && !isDecimalLogicalType(lt) {
			// STRING to DECIMAL128 conversion (no DECIMAL LogicalType means it's stored as string)
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (types.Decimal128, error) {
						decVal, err := parseStringToDecimal128(util.UnsafeBytesToString(data), precision, scale)
						if err != nil {
							return types.Decimal128{}, err
						}
						return decVal, nil
					},
					types.Decimal128{},
				)
			}
		} else if canUseRawDecimalMapping(st, precision, scale) {
			// Binary DECIMAL (INT32/INT64/FixedLenByteArray/ByteArray with DECIMAL LogicalType)
			// PyArrow stores DECIMAL as FixedLenByteArray with DECIMAL LogicalType (big-endian two's complement)
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				kind := st.Kind()
				data := page.Data()
				dict := page.Dictionary()
				if dict == nil {
					values, err := decodeDecimal128Values(proc.Ctx, kind, data)
					if err != nil {
						return err
					}
					return copyPageToVec(mp, page, proc, vec, values)
				}

				dictValues, err := decodeDecimal128Values(proc.Ctx, kind, dict.Page().Data())
				if err != nil {
					return err
				}
				indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
				if err != nil {
					return err
				}
				return copyDictPageToVec(mp, page, proc, vec, len(dictValues), indexes, func(idx int32) types.Decimal128 {
					return dictValues[int(idx)]
				})
			}
		} else if isDecimalLogicalType(lt) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Decimal128{}, func(v parquet.Value) (types.Decimal128, error) {
					return parquetDecimalValueToDecimal128(proc.Ctx, st, v, precision, scale)
				})
			}
		} else if isParquetDecimalCastSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Decimal128{}, func(v parquet.Value) (types.Decimal128, error) {
					val, err := parquetValueToDecimalString(proc.Ctx, st, v)
					if err != nil {
						return types.Decimal128{}, err
					}
					return parseStringToDecimal128(val, precision, scale)
				})
			}
		}
	case types.T_decimal256:
		lt := st.LogicalType()
		precision := int32(dt.Width)
		scale := int32(dt.Scale)
		if (st.Kind() == parquet.ByteArray || st.Kind() == parquet.FixedLenByteArray) && !isDecimalLogicalType(lt) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processStringToFixed(proc.Ctx, mp, page, proc, vec,
					func(data []byte) (types.Decimal256, error) {
						return parseStringToDecimal256(util.UnsafeBytesToString(data), precision, scale)
					},
					types.Decimal256{},
				)
			}
		} else if canUseRawDecimalMapping(st, precision, scale) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				kind := st.Kind()
				data := page.Data()
				dict := page.Dictionary()
				if dict == nil {
					values, err := decodeDecimal256Values(proc.Ctx, kind, data)
					if err != nil {
						return err
					}
					return copyPageToVec(mp, page, proc, vec, values)
				}

				dictValues, err := decodeDecimal256Values(proc.Ctx, kind, dict.Page().Data())
				if err != nil {
					return err
				}
				indexes, err := parquetDictionaryIndexes(proc.Ctx, data)
				if err != nil {
					return err
				}
				return copyDictPageToVec(mp, page, proc, vec, len(dictValues), indexes, func(idx int32) types.Decimal256 {
					return dictValues[int(idx)]
				})
			}
		} else if isDecimalLogicalType(lt) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Decimal256{}, func(v parquet.Value) (types.Decimal256, error) {
					return parquetDecimalValueToDecimal256(proc.Ctx, st, v, precision, scale)
				})
			}
		} else if isParquetDecimalCastSource(st) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Decimal256{}, func(v parquet.Value) (types.Decimal256, error) {
					val, err := parquetValueToDecimalString(proc.Ctx, st, v)
					if err != nil {
						return types.Decimal256{}, err
					}
					return parseStringToDecimal256(val, precision, scale)
				})
			}
		}
	case types.T_json:
		if isParquetValueJsonConvertibleSource(st) &&
			(st.Kind() != parquet.ByteArray && st.Kind() != parquet.FixedLenByteArray || isDecimalLogicalType(st.LogicalType())) {
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToJson(proc.Ctx, mp, page, proc, vec, func(v parquet.Value) (bytejson.ByteJson, error) {
					return parquetValueToByteJson(proc.Ctx, st, v)
				})
			}
			break
		}
		if st.Kind() != parquet.ByteArray && st.Kind() != parquet.FixedLenByteArray {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToJson(proc.Ctx, mp, page, proc, vec)
		}
	case types.T_uuid:
		if lt := st.LogicalType(); lt != nil && lt.UUID != nil {
			// Native Parquet UUID annotation: the column physically carries the
			// raw 16 RFC 4122 UUID bytes, not UUID text (LogicalTypes.md#uuid),
			// so import the bytes as they are. Schema-invalid lengths (compliant
			// writers only emit fixed_len_byte_array(16) here) are rejected as
			// ordinary input errors before any row lands.
			mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
				return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Uuid{},
					func(v parquet.Value) (types.Uuid, error) {
						return parquetUuidBytesToUuid(proc.Ctx, v.ByteArray())
					})
			}
			break
		}
		if st.Kind() != parquet.ByteArray && st.Kind() != parquet.FixedLenByteArray {
			break
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToFixed(proc.Ctx, mp, page, proc, vec,
				func(data []byte) (types.Uuid, error) {
					return types.ParseUuid(util.UnsafeBytesToString(data))
				},
				types.Uuid{},
			)
		}
	case types.T_enum:
		members, domainErr := types.DecodeEnumMembers(dt.Enumvalues, dt.GetEnumEncoding())
		if domainErr != nil {
			mp.mapper = func(*columnMapper, parquet.Page, *process.Process, *vector.Vector) error { return domainErr }
			break
		}
		if st.Kind() != parquet.ByteArray && st.Kind() != parquet.FixedLenByteArray {
			if isParquetIntegerSource(st, false) {
				mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
					return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, types.Enum(0), func(v parquet.Value) (types.Enum, error) {
						val, err := parquetValueToUint64(proc.Ctx, st, v)
						if err != nil {
							return 0, err
						}
						if val == 0 || val > uint64(len(members)) {
							return 0, moerr.NewInvalidInputf(proc.Ctx, "parquet value %d is outside enum ordinal range [1, %d]", val, len(members))
						}
						return types.Enum(val), nil
					})
				}
			}
			break
		}
		lookup, lookupErr := types.NewEnumLookup(members, dt.EnumCollation, len(members) >= 16)
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			if lookupErr != nil {
				return lookupErr
			}
			return processStringToFixed(proc.Ctx, mp, page, proc, vec,
				func(data []byte) (types.Enum, error) {
					value := util.UnsafeBytesToString(data)
					ordinal, truncated, err := lookup.Assign(value)
					if err != nil {
						return 0, err
					}
					if truncated {
						return 0, moerr.NewInvalidInputf(proc.Ctx, "invalid enum value %q", value)
					}
					return ordinal, nil
				},
				types.Enum(0),
			)
		}
	case types.T_array_float32:
		if !isPlainStringLikeType(st) {
			break
		}
		width := int(dt.Width)
		if width <= 0 {
			width = types.MaxArrayDimension
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToArray[float32](proc.Ctx, mp, page, proc, vec, width)
		}
	case types.T_array_float64:
		if !isPlainStringLikeType(st) {
			break
		}
		width := int(dt.Width)
		if width <= 0 {
			width = types.MaxArrayDimension
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToArray[float64](proc.Ctx, mp, page, proc, vec, width)
		}
	case types.T_array_float8, types.T_array_float4:
		if !isPlainStringLikeType(st) {
			break
		}
		width := int(dt.Width)
		if width <= 0 {
			width = types.MaxArrayDimension
		}
		f, _ := types.T(dt.Id).BlockScaledFormat()
		encode := func(row []float32) ([]byte, error) { return types.AppendBlockScaled(nil, f, row) }
		exact := func(text string) ([]byte, error) { return types.BlockScaledFromJSON(f, text) }
		var binary func([]byte) ([]byte, error)
		if st.LogicalType() == nil {
			// a column without a logical type is binary: the stored cell or float32 elements
			binary = func(b []byte) ([]byte, error) { return types.BlockScaledFromBinary(f, width, b) }
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToArrayEnc[float32](proc.Ctx, mp, page, proc, vec, width, encode, exact, binary)
		}
	case types.T_array_bf16:
		if !isPlainStringLikeType(st) {
			break
		}
		width := int(dt.Width)
		if width <= 0 {
			width = types.MaxArrayDimension
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToArray[types.BF16](proc.Ctx, mp, page, proc, vec, width)
		}
	case types.T_array_float16:
		if !isPlainStringLikeType(st) {
			break
		}
		width := int(dt.Width)
		if width <= 0 {
			width = types.MaxArrayDimension
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToArray[types.Float16](proc.Ctx, mp, page, proc, vec, width)
		}
	case types.T_array_int8:
		if !isPlainStringLikeType(st) {
			break
		}
		width := int(dt.Width)
		if width <= 0 {
			width = types.MaxArrayDimension
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToArray[int8](proc.Ctx, mp, page, proc, vec, width)
		}
	case types.T_array_uint8:
		if !isPlainStringLikeType(st) {
			break
		}
		width := int(dt.Width)
		if width <= 0 {
			width = types.MaxArrayDimension
		}
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			return processStringToArray[uint8](proc.Ctx, mp, page, proc, vec, width)
		}
	}
	if mp.mapper != nil {
		mapper := mp.mapper
		expectedDataKind := parquetEncodingKind(st.Kind())
		mp.mapper = func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
			if page.Dictionary() == nil {
				data := page.Data()
				if data.Kind() != expectedDataKind {
					return moerr.NewInvalidInputf(proc.Ctx,
						"malformed parquet page values with type %s, expected %s",
						data.Kind(), expectedDataKind)
				}
			}
			return mapper(mp, page, proc, vec)
		}
		return mp
	}
	return nil
}

// nullCheckInfo holds pre-processed information for null checking.
// This avoids calling page.DefinitionLevels() repeatedly in tight loops.
type nullCheckInfo struct {
	noNulls            bool   // fast path: no null check needed
	levels             []byte // DefinitionLevels array
	maxDefinitionLevel byte   // definition level for non-null values
	actualNonNulls     int64  // actual non-null count from traversing levels
}

// isNull checks if the value at the given index is null.
// This method is inline-friendly for use in tight loops.
func (nc *nullCheckInfo) isNull(index int) bool {
	if nc.noNulls {
		return false
	}
	return nc.levels[index] != nc.maxDefinitionLevel
}

func (mp *columnMapper) nullViolation(ctx context.Context) error {
	if mp.loadTargetColumn != "" {
		return moerr.NewBadNullError(ctx, mp.loadTargetColumn)
	}
	return moerr.NewConstraintViolationf(ctx, "cannot load NULL value into NOT NULL column")
}

// prepareNullCheck prepares null check information outside of the loop.
// It traverses DefinitionLevels to compute actual non-null count, not trusting NumNulls().
func prepareNullCheck(ctx context.Context, mp *columnMapper, page parquet.Page) (nullCheckInfo, error) {
	numRows, err := parquetPageCount(ctx, "NumRows()", page.NumRows())
	if err != nil {
		return nullCheckInfo{}, err
	}
	numNulls := page.NumNulls()
	if numNulls < 0 {
		return nullCheckInfo{}, moerr.NewInvalidInputf(ctx,
			"malformed page: NumNulls() %d is negative", numNulls)
	}
	if numNulls > int64(numRows) {
		return nullCheckInfo{}, moerr.NewInvalidInputf(ctx,
			"malformed page: NumNulls() %d exceeds NumRows() %d", numNulls, numRows)
	}

	// Fast path: source doesn't allow null
	if !mp.srcNull {
		if numNulls != 0 {
			return nullCheckInfo{}, moerr.NewInvalidInputf(ctx,
				"malformed page: required source has %d NULLs", numNulls)
		}
		if err := validateParquetNoNullDefinitionLevels(ctx, page.DefinitionLevels(), numRows, mp.maxDefinitionLevel); err != nil {
			return nullCheckInfo{}, err
		}
		return nullCheckInfo{
			noNulls:            true,
			maxDefinitionLevel: mp.maxDefinitionLevel,
			actualNonNulls:     int64(numRows),
		}, nil
	}

	// Fast path: page has no null values
	if numNulls == 0 {
		if err := validateParquetNoNullDefinitionLevels(ctx, page.DefinitionLevels(), numRows, mp.maxDefinitionLevel); err != nil {
			return nullCheckInfo{}, err
		}
		return nullCheckInfo{
			noNulls:            true,
			maxDefinitionLevel: mp.maxDefinitionLevel,
			actualNonNulls:     int64(numRows),
		}, nil
	}

	// Page has NULLs - check if destination allows them
	if !mp.dstNull {
		return nullCheckInfo{}, mp.nullViolation(ctx)
	}

	levels := page.DefinitionLevels()

	// Length validation
	if len(levels) != numRows {
		return nullCheckInfo{}, moerr.NewInvalidInputf(ctx,
			"malformed page: definition levels length %d != numRows %d",
			len(levels), numRows)
	}

	// Traverse levels to compute actual non-null count, not trusting NumNulls()
	var actualNonNulls int64
	for i, level := range levels {
		if level > mp.maxDefinitionLevel {
			return nullCheckInfo{}, moerr.NewInvalidInputf(ctx,
				"malformed page: definition level %d at row %d exceeds maximum %d",
				level, i, mp.maxDefinitionLevel)
		}
		if level == mp.maxDefinitionLevel {
			actualNonNulls++
		}
	}

	// Consistency check with NumNulls() to detect corrupted pages
	expectedNonNulls := int64(numRows) - numNulls
	if actualNonNulls != expectedNonNulls {
		return nullCheckInfo{}, moerr.NewInvalidInputf(ctx,
			"malformed page: NumNulls() indicates %d non-nulls, but definition levels show %d",
			expectedNonNulls, actualNonNulls)
	}

	return nullCheckInfo{
		noNulls:            false,
		levels:             levels,
		maxDefinitionLevel: mp.maxDefinitionLevel,
		actualNonNulls:     actualNonNulls,
	}, nil
}

func validateParquetNoNullDefinitionLevels(ctx context.Context, levels []byte, numRows int, maxDefinitionLevel byte) error {
	if len(levels) == 0 {
		if numRows > 0 && maxDefinitionLevel > 0 {
			return moerr.NewInvalidInputf(ctx,
				"malformed page: definition levels are empty for %d optional rows",
				numRows)
		}
		return nil
	}
	if len(levels) != numRows {
		return moerr.NewInvalidInputf(ctx,
			"malformed page: definition levels length %d != numRows %d",
			len(levels), numRows)
	}
	for i, level := range levels {
		if level != maxDefinitionLevel {
			return moerr.NewInvalidInputf(ctx,
				"malformed page: definition level %d at row %d is not non-null level %d",
				level, i, maxDefinitionLevel)
		}
	}
	return nil
}

// validateStringDataCount validates that string data count matches expected non-null rows.
func validateStringDataCount(ctx context.Context, loader *strLoader, expectedNonNulls int64) error {
	var actualCount int64

	if loader.fixedLen {
		// FixedLenByteArray
		if loader.size <= 0 {
			return moerr.NewInvalidInputf(ctx, "malformed page: invalid fixed length %d", loader.size)
		}
		// Check len(buf) % size == 0
		if len(loader.buf)%loader.size != 0 {
			return moerr.NewInvalidInputf(ctx,
				"malformed page: buffer length %d is not divisible by element size %d",
				len(loader.buf), loader.size)
		}
		actualCount = int64(len(loader.buf) / loader.size)
	} else {
		// ByteArray
		if err := validateParquetByteArrayOffsets(ctx, loader.buf, loader.offsets); err != nil {
			return err
		}
		if len(loader.offsets) == 0 {
			actualCount = 0
		} else {
			actualCount = int64(len(loader.offsets) - 1)
		}
	}

	if actualCount != expectedNonNulls {
		return moerr.NewInvalidInputf(ctx,
			"malformed page: expected %d non-null values, but data contains %d",
			expectedNonNulls, actualCount)
	}

	return nil
}

func validateParquetByteArrayOffsets(ctx context.Context, buf []byte, offsets []uint32) error {
	if len(offsets) == 0 {
		return nil
	}
	// Page slices may keep offsets relative to a shared backing buffer, so the
	// first offset is not required to be zero.
	previous := offsets[0]
	if uint64(previous) > uint64(len(buf)) {
		return moerr.NewInvalidInputf(ctx,
			"malformed page: string offset %d at index 0 exceeds buffer length %d",
			previous, len(buf))
	}
	for i := 1; i < len(offsets); i++ {
		offset := offsets[i]
		if uint64(offset) > uint64(len(buf)) {
			return moerr.NewInvalidInputf(ctx,
				"malformed page: string offset %d at index %d exceeds buffer length %d",
				offset, i, len(buf))
		}
		if offset < previous {
			return moerr.NewInvalidInputf(ctx,
				"malformed page: string offset %d at index %d precedes previous offset %d",
				offset, i, previous)
		}
		previous = offset
	}
	return nil
}

// validateDictionaryIndicesCount validates that dictionary indices count matches expected non-null rows.
func validateDictionaryIndicesCount(ctx context.Context, indices []int32, expectedNonNulls int64) error {
	if int64(len(indices)) != expectedNonNulls {
		return moerr.NewInvalidInputf(ctx,
			"malformed page: expected %d dictionary indices, but got %d",
			expectedNonNulls, len(indices))
	}
	return nil
}

// wrapParseError wraps parse errors with row context.
// If the error is already a *moerr.Error, it returns it directly to preserve the original error code.
func wrapParseError(ctx context.Context, row int, parseErr error) error {
	if parseErr == nil {
		return nil
	}

	// If already a moerr, return directly to preserve original error code
	var moErr *moerr.Error
	if errors.As(parseErr, &moErr) {
		return parseErr
	}

	// Only wrap plain errors with row context
	return moerr.NewInternalErrorf(ctx, "row %d: %v", row, parseErr)
}

// processStringToFixed is a generic function for STRING → fixed-length type conversion.
// Execution order: validate → extend length → process data
func processStringToFixed[T any](
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	parseFunc func(data []byte) (T, error),
	zeroVal T,
) error {
	return processStringToFixedWithTrim(ctx, mp, page, proc, vec, parseFunc, zeroVal, true)
}

// A STRING may describe a valid TIME beyond the internal int64 duration range.
// Preserve its spelling for the same assignment owner used by native DML,
// while keeping the Parquet scan's declared TIME vector stable. All staging is
// scoped to this already bounded page slice; typed Parquet sources stay typed.
func processStringToTimeAssignment(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
	// This is transport staging, not a VARCHAR target. A declared VARCHAR
	// capacity must not reject a long TIME spelling before assignment sees it.
	text := vector.NewVec(types.New(types.T_varchar, -1, 0), proc.Mp())
	defer text.Free(proc.Mp())
	if err := processParquetValuesToBytes(proc.Ctx, mp.stagingMapper(), page, proc, text, func(v parquet.Value) ([]byte, error) {
		return bytes.TrimSpace(v.ByteArray()), nil
	}); err != nil {
		return err
	}
	result := vector.NewFunctionResultWrapper(*vec.GetType(), proc.Mp())
	defer result.Free()
	if err := result.PreExtendAndReset(text.Length()); err != nil {
		return err
	}
	cast := function.NewAssignCast
	if proc.GetStmtProfile().GetStatementIgnore() {
		cast = function.NewAssignIgnoreCast
	}
	if err := cast([]*vector.Vector{text, vec}, result, proc, text.Length()); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	if err := vec.UnionBatch(result.GetResultVector(), 0, text.Length(), nil, mp.outputPool(proc)); err != nil {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, text.Length()))
		return err
	}
	return nil
}

// SET display strings require the original bytes; numeric/date conversions
// retain their existing trimming policy. Both use the same validated loader
// and rollback path.
func processStringToFixedWithTrim[T any](
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	parseFunc func(data []byte) (T, error),
	zeroVal T,
	trimSpace bool,
) error {
	numRows, err := parquetPageCount(ctx, "NumRows()", page.NumRows())
	if err != nil {
		return err
	}
	if numRows == 0 {
		return nil
	}

	// ========== Phase 1: Validate (don't modify vector state) ==========

	// 1.1 Prepare null check info (traverse DefinitionLevels to compute actual non-null count)
	nc, err := prepareNullCheck(ctx, mp, page)
	if err != nil {
		return err
	}

	// 1.2 Initialize strLoader and dictionary indices
	var loader strLoader
	var indices []int32
	dict := page.Dictionary()

	if dict == nil {
		if err := loader.initChecked(ctx, page.Data()); err != nil {
			return err
		}
		// 1.3 Validate plain page data count
		if err := validateStringDataCount(ctx, &loader, nc.actualNonNulls); err != nil {
			return err
		}
	} else {
		if err := loader.initChecked(ctx, dict.Page().Data()); err != nil {
			return err
		}
		if err := validateStringDataCount(ctx, &loader, int64(dict.Len())); err != nil {
			return err
		}
		data := page.Data()
		indices, err = parquetDictionaryIndexes(ctx, data)
		if err != nil {
			return err
		}
		// 1.4 Validate dictionary indices count
		if err := validateDictionaryIndicesCount(ctx, indices, nc.actualNonNulls); err != nil {
			return err
		}
		// 1.5 Validate dictionary index bounds
		if err := ensureDictionaryIndexes(ctx, int(dict.Len()), indices); err != nil {
			return err
		}
	}

	// ========== Phase 2: Extend vector (only after validation passes) ==========

	length := vec.Length()
	if err := preExtendParquetFixedVector(vec, numRows+length, mp.outputPool(proc), !nc.noNulls); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	vec.SetLength(numRows + length)
	ret := vector.MustFixedColWithTypeCheck[T](vec)
	rollback := func(err error) error {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, numRows))
		return err
	}

	// ========== Phase 3: Process data ==========

	for i := 0; i < numRows; i++ {
		if nc.isNull(i) {
			vec.GetNulls().Add(uint64(i + length))
			ret[i+length] = zeroVal
			continue
		}

		// Read data
		var data []byte
		if dict == nil {
			data = loader.loadNext()
		} else {
			idx := indices[loader.next]
			loader.next++
			data = loader.loadAt(idx)
		}

		if trimSpace {
			data = bytes.TrimSpace(data)
		}

		// Parse and write
		val, parseErr := parseFunc(data)
		if parseErr != nil {
			return rollback(wrapParseError(ctx, i, parseErr))
		}
		ret[i+length] = val
	}

	return nil
}

func processStringToJson(
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
) error {
	numRows, err := parquetPageCount(ctx, "NumRows()", page.NumRows())
	if err != nil {
		return err
	}
	if numRows == 0 {
		return nil
	}

	nc, err := prepareNullCheck(ctx, mp, page)
	if err != nil {
		return err
	}

	var loader strLoader
	var indices []int32
	dict := page.Dictionary()
	if dict == nil {
		if err := loader.initChecked(ctx, page.Data()); err != nil {
			return err
		}
		if err := validateStringDataCount(ctx, &loader, nc.actualNonNulls); err != nil {
			return err
		}
	} else {
		if err := loader.initChecked(ctx, dict.Page().Data()); err != nil {
			return err
		}
		if err := validateStringDataCount(ctx, &loader, int64(dict.Len())); err != nil {
			return err
		}
		data := page.Data()
		indices, err = parquetDictionaryIndexes(ctx, data)
		if err != nil {
			return err
		}
		if err := validateDictionaryIndicesCount(ctx, indices, nc.actualNonNulls); err != nil {
			return err
		}
		if err := ensureDictionaryIndexes(ctx, int(dict.Len()), indices); err != nil {
			return err
		}
	}

	if err := vec.PreExtend(vec.Length()+numRows, mp.outputPool(proc)); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	rollback := func(err error) error {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, numRows))
		return err
	}
	for i := 0; i < numRows; i++ {
		if nc.isNull(i) {
			if err := vector.AppendBytes(vec, nil, true, mp.outputPool(proc)); err != nil {
				return rollback(err)
			}
			continue
		}

		var data []byte
		if dict == nil {
			data = loader.loadNext()
		} else {
			idx := indices[loader.next]
			loader.next++
			data = loader.loadAt(idx)
		}

		val, parseErr := types.ParseSliceToByteJson(bytes.TrimSpace(data))
		if parseErr != nil {
			return rollback(wrapParseError(ctx, i, parseErr))
		}
		if err := vector.AppendByteJson(vec, val, false, mp.outputPool(proc)); err != nil {
			return rollback(err)
		}
	}
	return nil
}

func processStringToArray[T types.ArrayElement](
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	width int,
) error {
	return processStringToArrayEnc[T](ctx, mp, page, proc, vec, width, nil, nil, nil)
}

// processStringToArrayEnc is processStringToArray with an optional row encoder; nil
// stores the row as a typed element array. exact builds a row given as the vecblock JSON
// text; binary, when set, builds every row from its bytes instead of text.
func processStringToArrayEnc[T types.ArrayElement](
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	width int,
	encode func([]T) ([]byte, error),
	exact func(string) ([]byte, error),
	binary func([]byte) ([]byte, error),
) error {
	numRows, err := parquetPageCount(ctx, "NumRows()", page.NumRows())
	if err != nil {
		return err
	}
	if numRows == 0 {
		return nil
	}
	if width <= 0 {
		return moerr.NewInvalidInputf(ctx, "invalid vector dimension %d", width)
	}

	nc, err := prepareNullCheck(ctx, mp, page)
	if err != nil {
		return err
	}

	var loader strLoader
	var indices []int32
	dict := page.Dictionary()
	if dict == nil {
		if err := loader.initChecked(ctx, page.Data()); err != nil {
			return err
		}
		if err := validateStringDataCount(ctx, &loader, nc.actualNonNulls); err != nil {
			return err
		}
	} else {
		if err := loader.initChecked(ctx, dict.Page().Data()); err != nil {
			return err
		}
		if err := validateStringDataCount(ctx, &loader, int64(dict.Len())); err != nil {
			return err
		}
		data := page.Data()
		indices, err = parquetDictionaryIndexes(ctx, data)
		if err != nil {
			return err
		}
		if err := validateDictionaryIndicesCount(ctx, indices, nc.actualNonNulls); err != nil {
			return err
		}
		if err := ensureDictionaryIndexes(ctx, int(dict.Len()), indices); err != nil {
			return err
		}
	}

	if err := vec.PreExtend(vec.Length()+numRows, mp.outputPool(proc)); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	rollback := func(err error) error {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, numRows))
		return err
	}
	for i := 0; i < numRows; i++ {
		if nc.isNull(i) {
			if err := vector.AppendArray[T](vec, nil, true, mp.outputPool(proc)); err != nil {
				return rollback(err)
			}
			continue
		}

		var data []byte
		if dict == nil {
			data = loader.loadNext()
		} else {
			idx := indices[loader.next]
			loader.next++
			data = loader.loadAt(idx)
		}

		if binary != nil {
			cell, err := binary(data)
			if err != nil {
				return rollback(wrapParseError(ctx, i, err))
			}
			if err := vector.AppendBytes(vec, cell, false, mp.outputPool(proc)); err != nil {
				return rollback(err)
			}
			continue
		}
		if text := util.UnsafeBytesToString(data); exact != nil && types.IsBlockScaledJSON(text) {
			cell, err := exact(text)
			if err != nil {
				return rollback(wrapParseError(ctx, i, err))
			}
			if dim := types.BlockScaledDim(cell); width != types.MaxArrayDimension && dim != width {
				return rollback(moerr.NewArrayDefMismatchNoCtx(width, dim))
			}
			if err := vector.AppendBytes(vec, cell, false, mp.outputPool(proc)); err != nil {
				return rollback(err)
			}
			continue
		}
		val, parseErr := parseStringArrayValue[T](data)
		if parseErr != nil {
			return rollback(wrapParseError(ctx, i, parseErr))
		}
		if width != types.MaxArrayDimension && len(val) != width {
			return rollback(moerr.NewArrayDefMismatchNoCtx(width, len(val)))
		}
		if encode != nil {
			cell, err := encode(val)
			if err != nil {
				return rollback(err)
			}
			if err := vector.AppendBytes(vec, cell, false, mp.outputPool(proc)); err != nil {
				return rollback(err)
			}
			continue
		}
		if err := vector.AppendArray[T](vec, val, false, mp.outputPool(proc)); err != nil {
			return rollback(err)
		}
	}
	return nil
}

func parseStringArrayValue[T types.ArrayElement](data []byte) ([]T, error) {
	text := strings.TrimSpace(util.UnsafeBytesToString(data))
	if isEmptyArrayText(text) {
		return []T{}, nil
	}
	return types.StringToArray[T](text)
}

func isEmptyArrayText(text string) bool {
	if len(text) < 2 || text[0] != '[' || text[len(text)-1] != ']' {
		return false
	}
	return strings.TrimSpace(text[1:len(text)-1]) == ""
}

func parquetPageCount(ctx context.Context, name string, count int64) (int, error) {
	if count < 0 {
		return 0, moerr.NewInvalidInputf(ctx,
			"malformed page: %s %d is negative", name, count)
	}
	n := int(count)
	if int64(n) != count {
		return 0, moerr.NewInvalidInputf(ctx,
			"malformed page: %s %d does not fit in int", name, count)
	}
	return n, nil
}

func readParquetPageValues(ctx context.Context, page parquet.Page) ([]parquet.Value, error) {
	n, err := parquetPageCount(ctx, "NumRows()", page.NumRows())
	if err != nil {
		return nil, err
	}
	values := make([]parquet.Value, n)
	read, err := page.Values().ReadValues(values)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, moerr.ConvertGoError(ctx, err)
	}
	if read != n {
		return nil, moerr.NewInternalErrorf(ctx, "short read parquet values: got %d, expected %d", read, n)
	}
	if err := validateParquetValueKinds(ctx, page, values); err != nil {
		return nil, err
	}
	return values, nil
}

func readParquetPageAllValues(ctx context.Context, page parquet.Page) ([]parquet.Value, error) {
	n, err := parquetPageCount(ctx, "NumValues()", page.NumValues())
	if err != nil {
		return nil, err
	}
	values := make([]parquet.Value, n)
	read, err := page.Values().ReadValues(values)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, moerr.ConvertGoError(ctx, err)
	}
	if read != n {
		return nil, moerr.NewInternalErrorf(ctx, "short read parquet values: got %d, expected %d", read, n)
	}
	if err := validateParquetValueKinds(ctx, page, values); err != nil {
		return nil, err
	}
	return values, nil
}

func validateParquetValueKinds(ctx context.Context, page parquet.Page, values []parquet.Value) error {
	expected := page.Type().Kind()
	for i, value := range values {
		if value.IsNull() {
			continue
		}
		if value.Kind() != expected {
			return moerr.NewInvalidInputf(ctx,
				"malformed parquet page: value kind %s at row %d, expected %s",
				value.Kind(), i, expected)
		}
	}
	return nil
}

func processParquetListToArray[T types.ArrayElement](
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	width int,
	convert func(parquet.Value) (T, error),
) error {
	return processParquetListToArrayEnc(ctx, mp, page, proc, vec, width, convert, nil)
}

// processParquetListToArrayEnc is processParquetListToArray with an optional row
// encoder; nil stores the row as a typed element array.
func processParquetListToArrayEnc[T types.ArrayElement](
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	width int,
	convert func(parquet.Value) (T, error),
	encode func([]T) ([]byte, error),
) error {
	if err := validateParquetDictionaryPage(ctx, page, nil); err != nil {
		return err
	}
	values, err := readParquetPageAllValues(ctx, page)
	if err != nil {
		return err
	}
	numRows, err := parquetPageCount(ctx, "NumRows()", page.NumRows())
	if err != nil {
		return err
	}
	return processParquetListValuesToArrayEnc(ctx, mp, values, numRows, proc, vec, width, convert, encode)
}

func processParquetListValuesToArray[T types.ArrayElement](
	ctx context.Context,
	mp *columnMapper,
	values []parquet.Value,
	numRows int,
	proc *process.Process,
	vec *vector.Vector,
	width int,
	convert func(parquet.Value) (T, error),
) error {
	return processParquetListValuesToArrayEnc(ctx, mp, values, numRows, proc, vec, width, convert, nil)
}

// processParquetListValuesToArrayEnc is processParquetListValuesToArray with an
// optional row encoder; nil stores the row as a typed element array.
func processParquetListValuesToArrayEnc[T types.ArrayElement](
	ctx context.Context,
	mp *columnMapper,
	values []parquet.Value,
	numRows int,
	proc *process.Process,
	vec *vector.Vector,
	width int,
	convert func(parquet.Value) (T, error),
	encode func([]T) ([]byte, error),
) error {
	if numRows == 0 {
		return nil
	}
	if len(values) == 0 {
		return moerr.NewInvalidInputf(ctx, "malformed parquet list page: %d rows but no values", numRows)
	}
	if values[0].RepetitionLevel() != 0 {
		return moerr.NewInvalidInputf(ctx, "malformed parquet list page: first repetition level is %d", values[0].RepetitionLevel())
	}
	if err := vec.PreExtend(vec.Length()+numRows, mp.outputPool(proc)); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	rollback := func(err error) error {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, numRows))
		return err
	}

	capHint := width
	if capHint == types.MaxArrayDimension {
		capHint = 0
	}
	row := make([]T, 0, capHint)
	rowNull := false
	rowEmpty := false
	rowCount := 0
	flushRow := func() error {
		if rowNull {
			rowCount++
			return vector.AppendArray[T](vec, nil, true, mp.outputPool(proc))
		}
		if width != types.MaxArrayDimension && len(row) != width {
			return moerr.NewArrayDefMismatchNoCtx(width, len(row))
		}
		rowCount++
		if encode != nil {
			cell, err := encode(row)
			if err != nil {
				return err
			}
			return vector.AppendBytes(vec, cell, false, mp.outputPool(proc))
		}
		return vector.AppendArray[T](vec, row, false, mp.outputPool(proc))
	}

	for i, v := range values {
		if i%1024 == 0 {
			if err := context.Cause(ctx); err != nil {
				return rollback(err)
			}
		}
		if mp.allowRepetition && v.RepetitionLevel() > int(mp.maxRepetitionLevel) {
			return rollback(moerr.NewInvalidInputf(ctx,
				"malformed parquet list page: repetition level %d exceeds maximum %d",
				v.RepetitionLevel(), mp.maxRepetitionLevel))
		}
		if i > 0 && v.RepetitionLevel() == 0 {
			if err := flushRow(); err != nil {
				return rollback(err)
			}
			row = row[:0]
			rowNull = false
			rowEmpty = false
		}

		definitionLevel := byte(v.DefinitionLevel())
		if v.DefinitionLevel() < 0 || definitionLevel > mp.maxDefinitionLevel {
			return rollback(moerr.NewInvalidInputf(ctx,
				"parquet list definition level %d exceeds maximum %d",
				v.DefinitionLevel(), mp.maxDefinitionLevel))
		}
		expectedNull := definitionLevel < mp.maxDefinitionLevel
		if v.IsNull() != expectedNull {
			return rollback(moerr.NewInvalidInputf(ctx,
				"malformed parquet list page: definition level and value NULL status disagree at row %d",
				i))
		}
		if mp.listCanBeNull && definitionLevel == mp.listNullLevel {
			if len(row) != 0 || rowEmpty || v.RepetitionLevel() != 0 {
				return rollback(moerr.NewInvalidInput(ctx, "malformed parquet list page: NULL row has repeated values"))
			}
			if !mp.dstNull {
				return rollback(moerr.NewConstraintViolationf(ctx, "cannot load NULL value into NOT NULL column"))
			}
			rowNull = true
			continue
		}
		if mp.listElemCanBeNull && definitionLevel == mp.listElemNullLevel {
			return rollback(moerr.NewInvalidInput(ctx, "parquet list NULL elements are not supported for vector columns"))
		}
		if definitionLevel == mp.listEmptyLevel {
			if len(row) != 0 || rowNull || v.RepetitionLevel() != 0 {
				return rollback(moerr.NewInvalidInput(ctx, "malformed parquet list page: empty row has repeated values"))
			}
			rowEmpty = true
			continue
		}
		if definitionLevel != mp.maxDefinitionLevel {
			return rollback(moerr.NewInvalidInputf(ctx,
				"parquet list value cannot map to vector: definition level %d, expected %d",
				definitionLevel, mp.maxDefinitionLevel))
		}
		if rowNull || rowEmpty {
			return rollback(moerr.NewInvalidInput(ctx, "malformed parquet list page: NULL row has repeated values"))
		}

		val, err := convert(v)
		if err != nil {
			return rollback(wrapParseError(ctx, rowCount, err))
		}
		row = append(row, val)
	}
	if err := flushRow(); err != nil {
		return rollback(err)
	}
	if rowCount != numRows {
		return rollback(moerr.NewInvalidInputf(ctx, "malformed parquet list page: mapped %d rows, expected %d", rowCount, numRows))
	}
	return nil
}

func processParquetValuesToFixed[T any](
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	zeroVal T,
	convert func(parquet.Value) (T, error),
) error {
	nc, err := prepareNullCheck(ctx, mp, page)
	if err != nil {
		return err
	}
	if err := validateParquetDictionaryPage(ctx, page, &nc.actualNonNulls); err != nil {
		return err
	}
	values, err := readParquetPageValues(ctx, page)
	if err != nil {
		return err
	}
	if err := vec.PreExtend(vec.Length()+len(values), mp.outputPool(proc)); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	rollback := func(err error) error {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, len(values)))
		return err
	}
	for i, v := range values {
		if err := validateParquetValueNullness(ctx, nc, i, v); err != nil {
			return rollback(err)
		}
		if parquetValueIsNull(nc, i) {
			if !mp.dstNull {
				return rollback(mp.nullViolation(ctx))
			}
			if err := vector.AppendFixed(vec, zeroVal, true, mp.outputPool(proc)); err != nil {
				return rollback(err)
			}
			continue
		}
		val, err := convert(v)
		if err != nil {
			return rollback(wrapParseError(ctx, i, err))
		}
		if err := vector.AppendFixed(vec, val, false, mp.outputPool(proc)); err != nil {
			return rollback(err)
		}
	}
	return nil
}

func processParquetValuesToBytes(
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	convert func(parquet.Value) ([]byte, error),
) error {
	nc, err := prepareNullCheck(ctx, mp, page)
	if err != nil {
		return err
	}
	if err := validateParquetDictionaryPage(ctx, page, &nc.actualNonNulls); err != nil {
		return err
	}
	values, err := readParquetPageValues(ctx, page)
	if err != nil {
		return err
	}
	if err := vec.PreExtend(vec.Length()+len(values), mp.outputPool(proc)); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	rollback := func(err error) error {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, len(values)))
		return err
	}
	for i, v := range values {
		if err := validateParquetValueNullness(ctx, nc, i, v); err != nil {
			return rollback(err)
		}
		if parquetValueIsNull(nc, i) {
			if !mp.dstNull {
				return rollback(mp.nullViolation(ctx))
			}
			if err := vector.AppendBytes(vec, nil, true, mp.outputPool(proc)); err != nil {
				return rollback(err)
			}
			continue
		}
		val, err := convert(v)
		if err != nil {
			return rollback(wrapParseError(ctx, i, err))
		}
		if err := appendParquetVarlenValue(ctx, vec, val, false, mp.outputPool(proc), *vec.GetType()); err != nil {
			return rollback(err)
		}
	}
	return nil
}

// processParquetValuesToStagingBytes mirrors processParquetValuesToBytes but
// appends into the scan-owned text staging vector with no target-string
// semantics: the staging varchar is an unbounded carrier, and width/padding
// policy belongs to the downstream assignment composition.
func processParquetValuesToStagingBytes(
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	convert func(parquet.Value) ([]byte, error),
) error {
	nc, err := prepareNullCheck(ctx, mp, page)
	if err != nil {
		return err
	}
	if err := validateParquetDictionaryPage(ctx, page, &nc.actualNonNulls); err != nil {
		return err
	}
	values, err := readParquetPageValues(ctx, page)
	if err != nil {
		return err
	}
	if err := vec.PreExtend(vec.Length()+len(values), mp.outputPool(proc)); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	rollback := func(err error) error {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, len(values)))
		return err
	}
	for i, v := range values {
		if err := validateParquetValueNullness(ctx, nc, i, v); err != nil {
			return rollback(err)
		}
		if parquetValueIsNull(nc, i) {
			if !mp.dstNull {
				return rollback(mp.nullViolation(ctx))
			}
			if err := vector.AppendBytes(vec, nil, true, mp.outputPool(proc)); err != nil {
				return rollback(err)
			}
			continue
		}
		val, err := convert(v)
		if err != nil {
			return rollback(wrapParseError(ctx, i, err))
		}
		if err := vector.AppendBytes(vec, val, false, mp.outputPool(proc)); err != nil {
			return rollback(err)
		}
	}
	return nil
}

// parquetGeometryToStorage restores textual geometry while enforcing the
// assignment constraints that a direct target-typed Parquet vector bypasses.
func parquetGeometryToStorage(proc *process.Process, data []byte, typ types.Type) ([]byte, error) {
	text := strings.TrimSpace(util.UnsafeBytesToString(data))
	var srid uint64 // Plain WKT has the same effective SRID 0 as a SQL literal.
	if len(text) >= len("SRID=") && strings.EqualFold(text[:len("SRID=")], "SRID=") {
		id, wkt, ok := strings.Cut(text[len("SRID="):], ";")
		if !ok {
			return nil, moerr.NewInvalidInput(proc.Ctx, "invalid geometry SRID in parquet value")
		}
		var err error
		srid, err = strconv.ParseUint(strings.TrimSpace(id), 10, 32)
		if err != nil || srid > uint64(geo.MaxSRID) {
			return nil, moerr.NewInvalidInput(proc.Ctx, "invalid geometry SRID in parquet value")
		}
		text = strings.TrimSpace(wkt)
		// The shared legacy decoder strips EWKT too. Reject a second prefix
		// before normalization so it cannot bypass this boundary's SRID check.
		if len(text) >= len("SRID=") && strings.EqualFold(text[:len("SRID=")], "SRID=") {
			return nil, moerr.NewInvalidInput(proc.Ctx, "invalid geometry SRID in parquet value")
		}
	}
	if typ.Width > 0 && srid != uint64(typ.Width-1) {
		return nil, moerr.NewInvalidInputf(proc.Ctx,
			"parquet geometry SRID %d does not match column SRID %d", srid, typ.Width-1)
	}
	subtype := ""
	if s := geo.Subtype(typ.Scale); s != geo.GENERIC {
		subtype = strings.ToUpper(s.String())
	}
	return function.NormalizeGeometryForStorage(proc, []byte(text), subtype, typ.Oid == types.T_geometry32)
}

// appendParquetVarlenValue applies the target column's string semantics at the
// Parquet boundary. Parquet readers produce target-typed vectors directly, so
// the assignment cast that normally enforces widths and BINARY padding is not
// involved.
func appendParquetVarlenValue(
	ctx context.Context,
	vec *vector.Vector,
	value []byte,
	isNull bool,
	pool *mpool.MPool,
	typ types.Type,
) error {
	if isNull {
		return vector.AppendBytes(vec, nil, true, pool)
	}

	width := int(typ.Width)
	switch typ.Oid {
	case types.T_char, types.T_varchar:
		// Zero is a declared capacity; only negative internal widths are unbounded.
		if width >= 0 {
			if !utf8.Valid(value) {
				return moerr.NewInvalidInputf(ctx, "invalid UTF-8 value for %s", typ.Oid.String())
			}
			runeCount := utf8.RuneCount(value)
			if runeCount > width {
				return moerr.NewInternalErrorf(ctx, "Src length %d is larger than Dest length %d", runeCount, width)
			}
		}
	case types.T_binary, types.T_varbinary:
		if width > 0 {
			if len(value) > width {
				return moerr.NewInternalErrorf(ctx, "Src length %d is larger than Dest length %d", len(value), width)
			}
			if typ.Oid == types.T_binary && len(value) < width {
				return vector.AppendBytesWithWriter(vec, width, pool, func(dst []byte) error {
					copy(dst, value)
					clear(dst[len(value):])
					return nil
				})
			}
		}
	}
	// A native Unicode column admits only valid text in its charset.
	if err := types.ValidateCollationValue(typ, value); err != nil {
		return err
	}
	return vector.AppendBytes(vec, value, false, pool)
}

func processParquetValuesToJson(
	ctx context.Context,
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	convert func(parquet.Value) (bytejson.ByteJson, error),
) error {
	nc, err := prepareNullCheck(ctx, mp, page)
	if err != nil {
		return err
	}
	if err := validateParquetDictionaryPage(ctx, page, &nc.actualNonNulls); err != nil {
		return err
	}
	values, err := readParquetPageValues(ctx, page)
	if err != nil {
		return err
	}
	if err := vec.PreExtend(vec.Length()+len(values), mp.outputPool(proc)); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	rollback := func(err error) error {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, len(values)))
		return err
	}
	for i, v := range values {
		if err := validateParquetValueNullness(ctx, nc, i, v); err != nil {
			return rollback(err)
		}
		if parquetValueIsNull(nc, i) {
			if !mp.dstNull {
				return rollback(mp.nullViolation(ctx))
			}
			if err := vector.AppendByteJson(vec, bytejson.ByteJson{}, true, mp.outputPool(proc)); err != nil {
				return rollback(err)
			}
			continue
		}
		val, err := convert(v)
		if err != nil {
			return rollback(wrapParseError(ctx, i, err))
		}
		if err := vector.AppendByteJson(vec, val, false, mp.outputPool(proc)); err != nil {
			return rollback(err)
		}
	}
	return nil
}

func parquetValueIsNull(nc nullCheckInfo, row int) bool {
	return !nc.noNulls && nc.levels[row] != nc.maxDefinitionLevel
}

func validateParquetDictionaryPage(ctx context.Context, page parquet.Page, expectedNonNulls *int64) error {
	dict := page.Dictionary()
	if dict == nil {
		return nil
	}
	indexes, err := parquetDictionaryIndexes(ctx, page.Data())
	if err != nil {
		return err
	}
	if expectedNonNulls != nil {
		if err := validateDictionaryIndicesCount(ctx, indexes, *expectedNonNulls); err != nil {
			return err
		}
	}
	return ensureDictionaryIndexes(ctx, dict.Len(), indexes)
}

func validateParquetValueNullness(ctx context.Context, nc nullCheckInfo, row int, value parquet.Value) error {
	expectedDefinitionLevel := int(nc.maxDefinitionLevel)
	if !nc.noNulls {
		expectedDefinitionLevel = int(nc.levels[row])
	}
	if value.DefinitionLevel() != expectedDefinitionLevel {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet page: value definition level %d disagrees with page level %d at row %d",
			value.DefinitionLevel(), expectedDefinitionLevel, row)
	}
	if value.RepetitionLevel() != 0 {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet page: scalar value repetition level %d at row %d",
			value.RepetitionLevel(), row)
	}
	if value.IsNull() != parquetValueIsNull(nc, row) {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet page: value NULL status disagrees with definition level at row %d",
			row)
	}
	return nil
}

func parquetBitWidth(dt plan.Type) int {
	width := int(dt.Width)
	if width <= 0 || width > types.MaxBitLen {
		return types.MaxBitLen
	}
	return width
}

func maxParquetBitValue(width int) uint64 {
	if width >= types.MaxBitLen {
		return math.MaxUint64
	}
	return (uint64(1) << width) - 1
}

func isParquetIntegerSource(st parquet.Type, includeBoolean bool) bool {
	if st.PhysicalType() == nil || isDecimalLogicalType(st.LogicalType()) {
		return false
	}
	lt := st.LogicalType()
	if lt != nil && (lt.Date != nil || lt.Time != nil || lt.Timestamp != nil) {
		return false
	}
	switch st.Kind() {
	case parquet.Boolean:
		return includeBoolean
	case parquet.Int32, parquet.Int64:
		return true
	default:
		return false
	}
}

func isPlainOrSignedIntegerLogical(st parquet.Type) bool {
	lt := st.LogicalType()
	return lt == nil || (lt.Integer != nil && lt.Integer.IsSigned)
}

// parquetLowPrecFloatMapper loads a numeric parquet column into a bf16, float16, float8 or
// float4 column, rounding each value once, with the range and finiteness checks of a SQL cast.
func parquetLowPrecFloatMapper[T types.LowPrecFloat](st parquet.Type, oid types.T, ctor func(float32) T) func(*columnMapper, parquet.Page, *process.Process, *vector.Vector) error {
	return func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error {
		var zero T
		return processParquetValuesToFixed(proc.Ctx, mp, page, proc, vec, zero, func(v parquet.Value) (T, error) {
			f, d, input, err := parquetValueToFloat32RoundToOdd(proc.Ctx, st, v)
			if err != nil {
				return zero, err
			}
			if err := types.RejectNarrowFloatInput(f, oid, d, input); err != nil {
				return zero, err
			}
			return types.CanonicalLowPrecFloat(ctor(f)), nil
		})
	}
}

// parquetValueToFloat32RoundToOdd returns v rounded to odd float32 from its exact source
// value, as the SQL cast to a low-precision float does: integers from their bits, decimals
// from their exact text. d is v as float64 and input is the value for error messages.
func parquetValueToFloat32RoundToOdd(ctx context.Context, st parquet.Type, v parquet.Value) (f float32, d float64, input any, err error) {
	if isDecimalLogicalType(st.LogicalType()) {
		dec, err := parquetValueToDecimal256(ctx, st, v)
		if err != nil {
			return 0, 0, nil, err
		}
		text := dec.Format(parquetDecimalScale(st))
		f, d, err := types.Float32RoundToOddString(text)
		if err != nil {
			return 0, 0, nil, moerr.NewInvalidInputf(ctx, "invalid float value %q", text)
		}
		return f, d, text, nil
	}
	switch st.Kind() {
	case parquet.Int32, parquet.Int64:
		if lt := st.LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			u, err := parquetValueToUint64(ctx, st, v)
			if err != nil {
				return 0, 0, nil, err
			}
			return types.Float32RoundToOddUint(u), float64(u), u, nil
		}
		i, err := parquetValueToInt64(ctx, st, v)
		if err != nil {
			return 0, 0, nil, err
		}
		return types.Float32RoundToOddInt(i), float64(i), i, nil
	}
	d, err = parquetValueToFloat64(ctx, st, v)
	if err != nil {
		return 0, 0, nil, err
	}
	return types.Float32RoundToOdd(d), d, d, nil
}

func isParquetFloatConvertibleSource(st parquet.Type) bool {
	switch st.Kind() {
	case parquet.Int32, parquet.Int64:
		return isParquetIntegerSource(st, false) || isDecimalLogicalType(st.LogicalType())
	case parquet.Float, parquet.Double:
		return true
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return isDecimalLogicalType(st.LogicalType())
	default:
		return false
	}
}

func isParquetScalarBoolConvertibleSource(st parquet.Type) bool {
	if isDecimalLogicalType(st.LogicalType()) {
		return true
	}
	switch st.Kind() {
	case parquet.Int32, parquet.Int64, parquet.Float, parquet.Double:
		return true
	default:
		return false
	}
}

func isParquetRoundedIntegerSource(st parquet.Type) bool {
	if isDecimalLogicalType(st.LogicalType()) {
		return true
	}
	switch st.Kind() {
	case parquet.Float, parquet.Double:
		return true
	default:
		return false
	}
}

func parquetValueToRoundedInt64InRange(ctx context.Context, st parquet.Type, v parquet.Value, minVal, maxVal int64, target string) (int64, error) {
	val, err := parquetValueToRoundedInt64(ctx, st, v)
	if err != nil {
		return 0, err
	}
	if val < minVal || val > maxVal {
		return 0, moerr.NewInvalidInputf(ctx, "parquet value %d overflows %s", val, target)
	}
	return val, nil
}

func parquetValueToRoundedUint64InRange(ctx context.Context, st parquet.Type, v parquet.Value, maxVal uint64, target string) (uint64, error) {
	val, err := parquetValueToRoundedUint64(ctx, st, v)
	if err != nil {
		return 0, err
	}
	if val > maxVal {
		return 0, moerr.NewInvalidInputf(ctx, "parquet value %d overflows %s", val, target)
	}
	return val, nil
}

func isParquetDecimalCastSource(st parquet.Type) bool {
	switch st.Kind() {
	case parquet.Boolean, parquet.Int32, parquet.Int64, parquet.Float, parquet.Double:
		return true
	default:
		return false
	}
}

func canUseRawDecimalMapping(st parquet.Type, precision, scale int32) bool {
	if lt := st.LogicalType(); isDecimalLogicalType(lt) {
		return parquetDecimalScale(st) == scale &&
			(precision == 0 || lt.Decimal.Precision <= precision)
	}
	return useRawIntegerDecimalMapping(st, precision, scale)
}

func useRawIntegerDecimalMapping(st parquet.Type, precision, scale int32) bool {
	if precision != 0 || scale != 0 || isDecimalLogicalType(st.LogicalType()) {
		return false
	}
	switch st.Kind() {
	case parquet.Int32, parquet.Int64:
		return true
	default:
		return false
	}
}

func isParquetValueStringConvertibleSource(st parquet.Type) bool {
	if isDecimalLogicalType(st.LogicalType()) {
		return true
	}
	lt := st.LogicalType()
	if lt != nil && (lt.Date != nil || lt.Time != nil || lt.Timestamp != nil) {
		return true
	}
	switch st.Kind() {
	case parquet.Boolean, parquet.Int32, parquet.Int64, parquet.Float, parquet.Double:
		return true
	default:
		return false
	}
}

func isParquetValueJsonConvertibleSource(st parquet.Type) bool {
	return isParquetValueStringConvertibleSource(st)
}

// parquetUuidBytesToUuid imports the raw 16 UUID bytes written under the
// Parquet UUID logical annotation (LogicalTypes.md#uuid). Compliant writers
// only annotate fixed_len_byte_array(16); any other length is an ordinary
// invalid-input error for the load, rejected before a row reaches the target.
func parquetUuidBytesToUuid(ctx context.Context, data []byte) (types.Uuid, error) {
	if len(data) != 16 {
		return types.Uuid{}, moerr.NewInvalidInputf(ctx, "parquet UUID value must be 16 bytes, got %d", len(data))
	}
	var u types.Uuid
	copy(u[:], data)
	return u, nil
}

func parquetValueToBool(ctx context.Context, st parquet.Type, v parquet.Value) (bool, error) {
	if isDecimalLogicalType(st.LogicalType()) {
		val, err := parquetValueToFloat64(ctx, st, v)
		if err != nil {
			return false, err
		}
		return val != 0, nil
	}
	switch st.Kind() {
	case parquet.Boolean:
		return v.Boolean(), nil
	case parquet.Int32, parquet.Int64:
		// BOOL only asks whether the source value is nonzero. Unsigned
		// annotations must not be narrowed through signed BIGINT: values above
		// INT64_MAX are valid TRUE sources (#31523), matching direct SQL
		// inserts. Signed values keep the plain nonzero test.
		if lt := st.LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			if st.Kind() == parquet.Int32 {
				return v.Uint32() != 0, nil
			}
			return v.Uint64() != 0, nil
		}
		if st.Kind() == parquet.Int32 {
			return v.Int32() != 0, nil
		}
		return v.Int64() != 0, nil
	case parquet.Float:
		return v.Float() != 0, nil
	case parquet.Double:
		return v.Double() != 0, nil
	default:
		return false, moerr.NewInvalidInputf(ctx, "cannot convert parquet %s to bool", st.Kind())
	}
}

func parquetValueToRoundedInt64(ctx context.Context, st parquet.Type, v parquet.Value) (int64, error) {
	if isDecimalLogicalType(st.LogicalType()) {
		return parquetDecimalValueToRoundedInt64(ctx, st, v)
	}
	if st.Kind() == parquet.Float || st.Kind() == parquet.Double {
		val, err := parquetValueToFloat64(ctx, st, v)
		if err != nil {
			return 0, err
		}
		return roundParquetFloatToInt64(ctx, val)
	}
	return parquetValueToInt64(ctx, st, v)
}

func parquetValueToRoundedUint64(ctx context.Context, st parquet.Type, v parquet.Value) (uint64, error) {
	if isDecimalLogicalType(st.LogicalType()) {
		return parquetDecimalValueToRoundedUint64(ctx, st, v)
	}
	if st.Kind() == parquet.Float || st.Kind() == parquet.Double {
		val, err := parquetValueToFloat64(ctx, st, v)
		if err != nil {
			return 0, err
		}
		return roundParquetFloatToUint64(ctx, val)
	}
	return parquetValueToUint64(ctx, st, v)
}

func roundParquetFloatToInt64(ctx context.Context, val float64) (int64, error) {
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return 0, moerr.NewInvalidInputf(ctx, "cannot convert parquet floating point value %v to integer", val)
	}
	rounded := math.Round(val)
	if rounded < float64(math.MinInt64) || rounded >= -float64(math.MinInt64) {
		return 0, moerr.NewInvalidInputf(ctx, "parquet value %v overflows BIGINT", val)
	}
	return int64(rounded), nil
}

func roundParquetFloatToUint64(ctx context.Context, val float64) (uint64, error) {
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return 0, moerr.NewInvalidInputf(ctx, "cannot convert parquet floating point value %v to unsigned integer", val)
	}
	rounded := math.Round(val)
	if rounded < 0 {
		return 0, moerr.NewInvalidInputf(ctx, "negative parquet value %v overflows unsigned integer", val)
	}
	const maxUint64Exclusive = float64(1 << 64)
	if rounded >= maxUint64Exclusive {
		return 0, moerr.NewInvalidInputf(ctx, "parquet value %v overflows BIGINT UNSIGNED", val)
	}
	return uint64(rounded), nil
}

func parquetDecimalValueToRoundedInt64(ctx context.Context, st parquet.Type, v parquet.Value) (int64, error) {
	rounded, err := parquetDecimalValueToRoundedBigInt(ctx, st, v)
	if err != nil {
		return 0, err
	}
	if rounded.Cmp(minInt64Big) < 0 || rounded.Cmp(maxInt64Big) > 0 {
		return 0, moerr.NewInvalidInputf(ctx, "parquet value %s overflows BIGINT", rounded.String())
	}
	return rounded.Int64(), nil
}

func parquetDecimalValueToRoundedUint64(ctx context.Context, st parquet.Type, v parquet.Value) (uint64, error) {
	rounded, err := parquetDecimalValueToRoundedBigInt(ctx, st, v)
	if err != nil {
		return 0, err
	}
	if rounded.Sign() < 0 {
		return 0, moerr.NewInvalidInputf(ctx, "negative parquet value %s overflows unsigned integer", rounded.String())
	}
	if rounded.Cmp(maxUint64Big) > 0 {
		return 0, moerr.NewInvalidInputf(ctx, "parquet value %s overflows BIGINT UNSIGNED", rounded.String())
	}
	return rounded.Uint64(), nil
}

func parquetDecimalValueToRoundedBigInt(ctx context.Context, st parquet.Type, v parquet.Value) (*big.Int, error) {
	unscaled, err := parquetDecimalValueToBigInt(ctx, st, v)
	if err != nil {
		return nil, err
	}
	return roundScaledDecimalBigInt(unscaled, parquetDecimalScale(st)), nil
}

func parquetDecimalValueToBigInt(ctx context.Context, st parquet.Type, v parquet.Value) (*big.Int, error) {
	switch st.Kind() {
	case parquet.Int32:
		return big.NewInt(int64(v.Int32())), nil
	case parquet.Int64:
		return big.NewInt(v.Int64()), nil
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return decimalBytesToBigInt(v.ByteArray()), nil
	default:
		return nil, moerr.NewInvalidInputf(ctx, "unsupported parquet physical type %s for decimal integer conversion", st.Kind())
	}
}

func parquetDecimalValueToTargetBigInt(
	ctx context.Context,
	st parquet.Type,
	v parquet.Value,
	precision int32,
	targetScale int32,
) (*big.Int, error) {
	sourceScale := parquetDecimalScale(st)
	if sourceScale < 0 || targetScale < 0 {
		return nil, moerr.NewInvalidInputf(ctx, "cannot convert parquet decimal scale %d to target scale %d", sourceScale, targetScale)
	}

	unscaled, err := parquetDecimalValueToBigInt(ctx, st, v)
	if err != nil {
		return nil, err
	}

	scaleDiff := int64(targetScale) - int64(sourceScale)
	var targetUnscaled *big.Int
	switch {
	case scaleDiff < 0:
		targetUnscaled = roundScaledDecimalBigInt(unscaled, int32(-scaleDiff))
	case scaleDiff > 0:
		targetUnscaled = new(big.Int).Set(unscaled)
		if targetUnscaled.Sign() != 0 {
			if precision > 0 && int64(decimalBigIntPrecision(targetUnscaled))+scaleDiff > int64(precision) {
				return nil, parquetDecimalPrecisionOverflow(ctx, precision, targetScale)
			}
			factor := new(big.Int).Exp(big.NewInt(10), big.NewInt(scaleDiff), nil)
			targetUnscaled.Mul(targetUnscaled, factor)
		}
	default:
		targetUnscaled = new(big.Int).Set(unscaled)
	}

	if precision > 0 && decimalBigIntPrecision(targetUnscaled) > int(precision) {
		return nil, parquetDecimalPrecisionOverflow(ctx, precision, targetScale)
	}
	return targetUnscaled, nil
}

func parquetDecimalValueToDecimal64(
	ctx context.Context,
	st parquet.Type,
	v parquet.Value,
	precision int32,
	scale int32,
) (types.Decimal64, error) {
	value, err := parquetDecimalValueToTargetBigInt(ctx, st, v, precision, scale)
	if err != nil {
		return 0, err
	}
	if value.Cmp(minInt64Big) < 0 || value.Cmp(maxInt64Big) > 0 {
		return 0, parquetDecimalPrecisionOverflow(ctx, precision, scale)
	}
	return types.Decimal64(value.Int64()), nil
}

func parquetDecimalValueToDecimal128(
	ctx context.Context,
	st parquet.Type,
	v parquet.Value,
	precision int32,
	scale int32,
) (types.Decimal128, error) {
	value, err := parquetDecimalValueToTargetBigInt(ctx, st, v, precision, scale)
	if err != nil {
		return types.Decimal128{}, err
	}
	if value.Cmp(minInt128Big) < 0 || value.Cmp(maxInt128Big) > 0 {
		return types.Decimal128{}, parquetDecimalPrecisionOverflow(ctx, precision, scale)
	}
	buf, err := bigIntToTwosComplementBytes(ctx, value, 16)
	if err != nil {
		return types.Decimal128{}, err
	}
	return types.Decimal128{
		B0_63:   binary.BigEndian.Uint64(buf[8:]),
		B64_127: binary.BigEndian.Uint64(buf[:8]),
	}, nil
}

func parquetDecimalValueToDecimal256(
	ctx context.Context,
	st parquet.Type,
	v parquet.Value,
	precision int32,
	scale int32,
) (types.Decimal256, error) {
	value, err := parquetDecimalValueToTargetBigInt(ctx, st, v, precision, scale)
	if err != nil {
		return types.Decimal256{}, err
	}
	if value.Cmp(minInt256Big) < 0 || value.Cmp(maxInt256Big) > 0 {
		return types.Decimal256{}, parquetDecimalPrecisionOverflow(ctx, precision, scale)
	}
	buf, err := bigIntToTwosComplementBytes(ctx, value, 32)
	if err != nil {
		return types.Decimal256{}, err
	}
	return types.Decimal256{
		B0_63:    binary.BigEndian.Uint64(buf[24:]),
		B64_127:  binary.BigEndian.Uint64(buf[16:24]),
		B128_191: binary.BigEndian.Uint64(buf[8:16]),
		B192_255: binary.BigEndian.Uint64(buf[:8]),
	}, nil
}

func decimalBigIntPrecision(value *big.Int) int {
	return len(new(big.Int).Abs(value).Text(10))
}

func parquetDecimalPrecisionOverflow(ctx context.Context, precision, scale int32) error {
	return moerr.NewInvalidInputf(ctx, "parquet decimal value overflows DECIMAL(%d,%d)", precision, scale)
}

func roundScaledDecimalBigInt(unscaled *big.Int, scale int32) *big.Int {
	if scale <= 0 {
		return new(big.Int).Set(unscaled)
	}

	abs := new(big.Int).Abs(unscaled)
	if int(scale) > len(abs.Text(10)) {
		return big.NewInt(0)
	}

	divisor := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
	quotient, remainder := new(big.Int).QuoRem(abs, divisor, new(big.Int))

	if new(big.Int).Mul(remainder, big.NewInt(2)).Cmp(divisor) >= 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if unscaled.Sign() < 0 {
		quotient.Neg(quotient)
	}
	return quotient
}

func parquetValueToDecimalString(ctx context.Context, st parquet.Type, v parquet.Value) (string, error) {
	if isDecimalLogicalType(st.LogicalType()) {
		dec, err := parquetValueToDecimal256(ctx, st, v)
		if err != nil {
			return "", err
		}
		return dec.Format(parquetDecimalScale(st)), nil
	}
	switch st.Kind() {
	case parquet.Boolean:
		if v.Boolean() {
			return "1", nil
		}
		return "0", nil
	case parquet.Int32, parquet.Int64:
		if lt := st.LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			val, err := parquetValueToUint64(ctx, st, v)
			if err != nil {
				return "", err
			}
			return strconv.FormatUint(val, 10), nil
		}
		val, err := parquetValueToInt64(ctx, st, v)
		if err != nil {
			return "", err
		}
		return strconv.FormatInt(val, 10), nil
	case parquet.Float:
		return strconv.FormatFloat(float64(v.Float()), 'g', -1, 32), nil
	case parquet.Double:
		return strconv.FormatFloat(v.Double(), 'g', -1, 64), nil
	}
	return "", moerr.NewInvalidInputf(ctx, "cannot convert parquet %s to decimal", st.Kind())
}

func parquetValueToByteJson(ctx context.Context, st parquet.Type, v parquet.Value) (bytejson.ByteJson, error) {
	lt := st.LogicalType()
	if lt != nil && (lt.Date != nil || lt.Time != nil || lt.Timestamp != nil) {
		val, err := parquetValueToString(ctx, st, v)
		if err != nil {
			return bytejson.ByteJson{}, err
		}
		return bytejson.CreateByteJSON(val)
	}
	val, err := parquetValueToString(ctx, st, v)
	if err != nil {
		return bytejson.ByteJson{}, err
	}
	return types.ParseStringToByteJson(val)
}

func parquetValueToInt64(ctx context.Context, st parquet.Type, v parquet.Value) (int64, error) {
	switch st.Kind() {
	case parquet.Boolean:
		if v.Boolean() {
			return 1, nil
		}
		return 0, nil
	case parquet.Int32:
		if lt := st.LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			return int64(v.Uint32()), nil
		}
		return int64(v.Int32()), nil
	case parquet.Int64:
		if lt := st.LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			val := v.Uint64()
			if val > uint64(math.MaxInt64) {
				return 0, moerr.NewInvalidInputf(ctx, "parquet value %d overflows BIGINT", val)
			}
			return int64(val), nil
		}
		return v.Int64(), nil
	default:
		return 0, moerr.NewInvalidInputf(ctx, "cannot convert parquet %s to integer", st.Kind())
	}
}

func parquetValueToUint64(ctx context.Context, st parquet.Type, v parquet.Value) (uint64, error) {
	switch st.Kind() {
	case parquet.Boolean:
		if v.Boolean() {
			return 1, nil
		}
		return 0, nil
	case parquet.Int32:
		if lt := st.LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			return uint64(v.Uint32()), nil
		}
		val := v.Int32()
		if val < 0 {
			return 0, moerr.NewInvalidInputf(ctx, "negative parquet value %d overflows unsigned integer", val)
		}
		return uint64(val), nil
	case parquet.Int64:
		if lt := st.LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			return v.Uint64(), nil
		}
		val := v.Int64()
		if val < 0 {
			return 0, moerr.NewInvalidInputf(ctx, "negative parquet value %d overflows unsigned integer", val)
		}
		return uint64(val), nil
	default:
		return 0, moerr.NewInvalidInputf(ctx, "cannot convert parquet %s to unsigned integer", st.Kind())
	}
}

func parquetValueToFloat64(ctx context.Context, st parquet.Type, v parquet.Value) (float64, error) {
	if isDecimalLogicalType(st.LogicalType()) {
		dec, err := parquetValueToDecimal256(ctx, st, v)
		if err != nil {
			return 0, err
		}
		return types.Decimal256ToFloat64(dec, parquetDecimalScale(st)), nil
	}
	switch st.Kind() {
	case parquet.Boolean:
		if v.Boolean() {
			return 1, nil
		}
		return 0, nil
	case parquet.Int32, parquet.Int64:
		if lt := st.LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			val, err := parquetValueToUint64(ctx, st, v)
			if err != nil {
				return 0, err
			}
			return float64(val), nil
		}
		val, err := parquetValueToInt64(ctx, st, v)
		if err != nil {
			return 0, err
		}
		return float64(val), nil
	case parquet.Float:
		return float64(v.Float()), nil
	case parquet.Double:
		return v.Double(), nil
	default:
		return 0, moerr.NewInvalidInputf(ctx, "cannot convert parquet %s to floating point", st.Kind())
	}
}

func parquetValueToFloat32(ctx context.Context, st parquet.Type, v parquet.Value) (float32, error) {
	val, err := parquetValueToFloat64(ctx, st, v)
	if err != nil {
		return 0, err
	}
	return parquetFloat64ToFloat32(ctx, val)
}

// parquetVectorElemFinite rejects NaN and ±Inf vector elements, matching the
// vector column's SQL input check ("vector element cannot be NaN or Inf").
func parquetVectorElemFinite(ctx context.Context, f float64) error {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return moerr.NewInvalidInputf(ctx, "vector element cannot be NaN or Inf: %v", f)
	}
	return nil
}

func parquetFloat64ToFloat32(ctx context.Context, val float64) (float32, error) {
	if !math.IsNaN(val) && !math.IsInf(val, 0) && (val > math.MaxFloat32 || val < -math.MaxFloat32) {
		return 0, moerr.NewInvalidInputf(ctx, "parquet value %v overflows FLOAT", val)
	}
	return float32(val), nil
}

func parquetValueToString(ctx context.Context, st parquet.Type, v parquet.Value) (string, error) {
	lt := st.LogicalType()
	if isDecimalLogicalType(lt) {
		dec, err := parquetValueToDecimal256(ctx, st, v)
		if err != nil {
			return "", err
		}
		return dec.Format(parquetDecimalScale(st)), nil
	}
	if lt != nil {
		switch {
		case lt.Date != nil:
			return types.DaysFromUnixEpochToDate(v.Int32()).String(), nil
		case lt.Time != nil:
			return parquetTimeValueToString(v, lt), nil
		case lt.Timestamp != nil:
			return parquetTimestampValueToString(ctx, v, lt)
		}
	}
	switch st.Kind() {
	case parquet.Boolean:
		return strconv.FormatBool(v.Boolean()), nil
	case parquet.Int32, parquet.Int64:
		if lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			val, err := parquetValueToUint64(ctx, st, v)
			if err != nil {
				return "", err
			}
			return strconv.FormatUint(val, 10), nil
		}
		val, err := parquetValueToInt64(ctx, st, v)
		if err != nil {
			return "", err
		}
		return strconv.FormatInt(val, 10), nil
	case parquet.Float:
		return strconv.FormatFloat(float64(v.Float()), 'g', -1, 32), nil
	case parquet.Double:
		return strconv.FormatFloat(v.Double(), 'g', -1, 64), nil
	default:
		return "", moerr.NewInvalidInputf(ctx, "cannot convert parquet %s to string", st.Kind())
	}
}

func parquetTimeValueToString(v parquet.Value, lt *format.LogicalType) string {
	switch {
	case lt.Time.Unit.Nanos != nil:
		return types.Time(v.Int64() / 1000).String()
	case lt.Time.Unit.Micros != nil:
		return types.Time(v.Int64()).String()
	default:
		return (types.Time(v.Int32()) * 1000).String()
	}
}

func parquetTimeValueToTime(ctx context.Context, v parquet.Value, lt *format.LogicalType) (types.Time, error) {
	if lt == nil || lt.Time == nil {
		return 0, moerr.NewInvalidInput(ctx, "missing parquet time unit")
	}
	switch {
	case lt.Time.Unit.Nanos != nil:
		return types.Time(v.Int64() / 1000), nil
	case lt.Time.Unit.Micros != nil:
		return types.Time(v.Int64()), nil
	case lt.Time.Unit.Millis != nil:
		return types.Time(v.Int32()) * 1000, nil
	}
	return 0, moerr.NewInvalidInput(ctx, "missing parquet time unit")
}

func parquetTimestampValueToString(ctx context.Context, v parquet.Value, lt *format.LogicalType) (string, error) {
	micros, err := parquetTimestampValueToMicros(ctx, v, lt)
	if err != nil {
		return "", err
	}
	if lt.Timestamp.IsAdjustedToUTC {
		return types.UnixMicroToTimestamp(micros).String(), nil
	}
	return types.Datetime(types.UnixMicroToTimestamp(micros)).String(), nil
}

func parquetTimestampValueToDatetime(ctx context.Context, st parquet.Type, v parquet.Value, loc *time.Location) (types.Datetime, error) {
	lt := st.LogicalType()
	micros, err := parquetTimestampValueToMicros(ctx, v, lt)
	if err != nil {
		return 0, err
	}
	ts := types.UnixMicroToTimestamp(micros)
	if lt.Timestamp.IsAdjustedToUTC {
		return ts.ToDatetime(loc), nil
	}
	return types.Datetime(ts), nil
}

func parquetTimestampValueToMicros(ctx context.Context, v parquet.Value, lt *format.LogicalType) (int64, error) {
	if lt == nil || lt.Timestamp == nil {
		return 0, moerr.NewInvalidInput(ctx, "missing parquet timestamp unit")
	}
	switch {
	case lt.Timestamp.Unit.Nanos != nil:
		return v.Int64() / 1000, nil
	case lt.Timestamp.Unit.Micros != nil:
		return v.Int64(), nil
	case lt.Timestamp.Unit.Millis != nil:
		return parquetTimestampMillisToMicros(ctx, v.Int64())
	}
	return 0, moerr.NewInvalidInput(ctx, "missing parquet timestamp unit")
}

func parquetTimestampMillisToMicros(ctx context.Context, millis int64) (int64, error) {
	if millis > math.MaxInt64/1000 || millis < math.MinInt64/1000 {
		return 0, moerr.NewInvalidInputf(ctx,
			"parquet timestamp %d milliseconds overflows microseconds", millis)
	}
	return millis * 1000, nil
}

func parquetSessionLocation(proc *process.Process) *time.Location {
	loc := proc.Base.SessionInfo.TimeZone
	if loc == nil {
		return time.Local
	}
	return loc
}

// parquetLocalTimestampMicrosToTimestamp interprets micros as a local wall-clock
// timestamp encoded relative to the UTC epoch, as required by isAdjustedToUTC=false.
func parquetLocalTimestampMicrosToTimestamp(micros int64, loc *time.Location) types.Timestamp {
	wallClock := time.UnixMicro(micros).UTC()
	return types.UnixMicroToTimestamp(time.Date(
		wallClock.Year(), wallClock.Month(), wallClock.Day(),
		wallClock.Hour(), wallClock.Minute(), wallClock.Second(), wallClock.Nanosecond(),
		loc,
	).UnixMicro())
}

func parquetValueToDecimal256(ctx context.Context, st parquet.Type, v parquet.Value) (types.Decimal256, error) {
	switch st.Kind() {
	case parquet.Int32:
		return decimal256FromInt64(int64(v.Int32())), nil
	case parquet.Int64:
		return decimal256FromInt64(v.Int64()), nil
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return decimalBytesToDecimal256(ctx, v.ByteArray())
	default:
		return types.Decimal256{}, moerr.NewInvalidInputf(ctx, "unsupported parquet physical type %s for decimal", st.Kind())
	}
}

type strLoader struct {
	buf      []byte
	offsets  []uint32
	size     int
	fixedLen bool
	next     int
}

func (ld *strLoader) init(data encoding.Values) {
	*ld = strLoader{}
	switch data.Kind() {
	case encoding.ByteArray:
		ld.buf, ld.offsets = data.ByteArray()
	case encoding.FixedLenByteArray:
		ld.buf, ld.size = data.FixedLenByteArray()
		ld.fixedLen = true
	default:
		panic("not supported kind " + data.Kind().String())
	}
}

func (ld *strLoader) initChecked(ctx context.Context, data encoding.Values) error {
	if data.Kind() != encoding.ByteArray && data.Kind() != encoding.FixedLenByteArray {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet string values with type %s", data.Kind())
	}
	ld.init(data)
	return nil
}

func (ld *strLoader) loadNext() []byte {
	if ld.fixedLen {
		start := int(ld.next) * ld.size
		end := start + ld.size
		ld.next++
		return ld.buf[start:end]
	}

	start := ld.offsets[ld.next]
	end := ld.offsets[ld.next+1]
	ld.next++
	return ld.buf[start:end]
}

func (ld *strLoader) loadAt(i int32) []byte {
	if ld.fixedLen {
		start := int(i) * ld.size
		end := start + ld.size
		return ld.buf[start:end]
	}

	start := ld.offsets[i]
	end := ld.offsets[i+1]
	return ld.buf[start:end]
}

func copyPageToVec[T any](mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector, data []T) error {
	return copyPageToVecMap(mp, page, proc, vec, data, func(v T) T { return v })
}

func preExtendParquetFixedVector(
	vec *vector.Vector,
	rows int,
	pool *mpool.MPool,
	needNulls bool,
) error {
	if err := vec.PreExtend(rows, pool); err != nil {
		return err
	}
	if needNulls {
		return vec.PreExtendNulls(rows, pool)
	}
	return nil
}

func copyPageToVecMap[T, U any](mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector, data []T, itee func(t T) U) error {
	nc, err := prepareNullCheck(proc.Ctx, mp, page)
	if err != nil {
		return err
	}
	n, err := parquetPageCount(proc.Ctx, "NumRows()", page.NumRows())
	if err != nil {
		return err
	}
	noNulls := nc.noNulls
	expectedDataCount := nc.actualNonNulls
	if int64(len(data)) != expectedDataCount {
		return moerr.NewInvalidInputf(proc.Ctx,
			"malformed page: expected %d non-null values, but data contains %d",
			expectedDataCount, len(data))
	}
	levels := nc.levels

	length := vec.Length()
	if err := preExtendParquetFixedVector(vec, n+length, mp.outputPool(proc), !noNulls); err != nil {
		return err
	}
	vec.SetLength(n + length)
	ret := vector.MustFixedColWithTypeCheck[U](vec)
	if !noNulls {
		if err := nulls.TryExpand(vec.GetNulls(), n+length); err != nil {
			return err
		}
	}
	j := 0
	for i := 0; i < n; i++ {
		if !noNulls && levels[i] != mp.maxDefinitionLevel {
			vec.GetNulls().Add(uint64(i + length))
		} else {
			ret[i+length] = itee(data[j])
			j++
		}
	}
	return nil
}

func ensureDictionaryIndexes(ctx context.Context, dictLen int, indexes []int32) error {
	if dictLen < 0 {
		return moerr.NewInvalidInputf(ctx, "parquet dictionary length %d is invalid", dictLen)
	}
	if dictLen >= 0 && uint64(dictLen) <= uint64(^uint32(0)) {
		limit := uint32(dictLen)
		for _, idx := range indexes {
			if uint32(idx) >= limit {
				return moerr.NewInvalidInputf(ctx, "parquet dictionary index %d out of range %d", idx, dictLen)
			}
		}
		return nil
	}
	for _, idx := range indexes {
		if idx < 0 || int(idx) >= dictLen {
			return moerr.NewInvalidInputf(ctx, "parquet dictionary index %d out of range %d", idx, dictLen)
		}
	}
	return nil
}

func parquetDictionaryIndexes(ctx context.Context, data encoding.Values) ([]int32, error) {
	if data.Kind() != encoding.Int32 {
		return nil, moerr.NewInvalidInputf(ctx,
			"malformed parquet dictionary indexes with type %s", data.Kind())
	}
	return data.Int32(), nil
}

func parquetDictionaryValues(
	ctx context.Context,
	dict parquet.Dictionary,
	expected encoding.Kind,
) (encoding.Values, error) {
	data := dict.Page().Data()
	if data.Kind() != expected {
		return encoding.Values{}, moerr.NewInvalidInputf(ctx,
			"malformed parquet dictionary values with type %s, expected %s",
			data.Kind(), expected)
	}
	return data, nil
}

func copyDictPageToVec[T any](mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector, dictLen int, indexes []int32, convert func(idx int32) T) error {
	nc, err := prepareNullCheck(proc.Ctx, mp, page)
	if err != nil {
		return err
	}
	if err := validateDictionaryIndicesCount(proc.Ctx, indexes, nc.actualNonNulls); err != nil {
		return err
	}
	if err := ensureDictionaryIndexes(proc.Ctx, dictLen, indexes); err != nil {
		return err
	}
	if nc.noNulls {
		n, err := parquetPageCount(proc.Ctx, "NumRows()", page.NumRows())
		if err != nil {
			return err
		}
		length := vec.Length()
		if err := vec.PreExtend(n+length, mp.outputPool(proc)); err != nil {
			return err
		}
		vec.SetLength(n + length)
		ret := vector.MustFixedColWithTypeCheck[T](vec)
		for i := 0; i < n; i++ {
			ret[length+i] = convert(indexes[i])
		}
		return nil
	}
	return copyPageToVecMap(mp, page, proc, vec, indexes, convert)
}

func copyPlainBoolPageToVec(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector, nc nullCheckInfo) error {
	numRows64 := page.NumRows()
	numValues64 := page.NumValues()
	numRows, err := parquetPageCount(proc.Ctx, "NumRows()", numRows64)
	if err != nil {
		return err
	}
	numValues, err := parquetPageCount(proc.Ctx, "NumValues()", numValues64)
	if err != nil {
		return err
	}
	if numValues != numRows {
		return moerr.NewInvalidInputf(proc.Ctx,
			"malformed BOOLEAN page: NumValues() %d does not match NumRows() %d",
			numValues64, numRows64)
	}
	n := numValues
	length := vec.Length()
	if err := preExtendParquetFixedVector(vec, n+length, mp.outputPool(proc), !nc.noNulls); err != nil {
		return err
	}
	checkpoint := vec.MakeAppendCheckpoint()
	vec.SetLength(n + length)
	ret := vector.MustFixedColWithTypeCheck[bool](vec)
	reader := page.Values()
	rollback := func(err error) error {
		err = vector.JoinAppendRollbackError(err, vec.RollbackAppend(checkpoint, n))
		return err
	}
	if !nc.noNulls {
		if err := nulls.TryExpand(vec.GetNulls(), n+length); err != nil {
			return rollback(err)
		}
	}

	// Required BOOLEAN pages expose a typed reader. Decode directly into the
	// vector to avoid constructing one parquet.Value per row and appending each
	// row through the vector metadata path.
	if nc.noNulls {
		if booleanReader, ok := reader.(parquet.BooleanReader); ok {
			read, err := booleanReader.ReadBooleans(ret[length : length+n])
			if err != nil && !errors.Is(err, io.EOF) {
				return rollback(moerr.ConvertGoError(proc.Ctx, err))
			}
			if read != n {
				return rollback(moerr.NewInternalError(proc.Ctx, "short read bool"))
			}
			return nil
		}
	}

	// Optional BOOLEAN pages need definition levels interleaved with the
	// physical values. Read in bounded chunks so a large page does not require
	// a temporary parquet.Value for every row.
	const valueChunkSize = 256
	var values [valueChunkSize]parquet.Value
	readRows := 0
	for readRows < n {
		want := n - readRows
		if want > len(values) {
			want = len(values)
		}
		read, err := reader.ReadValues(values[:want])
		if err != nil && !errors.Is(err, io.EOF) {
			return rollback(moerr.ConvertGoError(proc.Ctx, err))
		}
		if read != want {
			return rollback(moerr.NewInternalError(proc.Ctx, "short read bool"))
		}
		for i := 0; i < read; i++ {
			v := values[i]
			rowIndex := readRows + i
			row := length + rowIndex
			if err := validateParquetValueNullness(proc.Ctx, nc, rowIndex, v); err != nil {
				return rollback(err)
			}
			isNull := v.IsNull()
			if isNull {
				if nc.noNulls {
					return rollback(moerr.NewInvalidInput(proc.Ctx,
						"malformed BOOLEAN page: reader returned NULL value"))
				}
				ret[row] = false
				vec.GetNulls().Add(uint64(row))
			} else {
				if v.Kind() != parquet.Boolean {
					return rollback(moerr.NewInvalidInputf(proc.Ctx,
						"malformed BOOLEAN page: reader returned %s value",
						v.Kind()))
				}
				ret[row] = v.Boolean()
			}
		}
		readRows += read
	}
	return nil
}

func copyBoolDictPageToVec(
	mp *columnMapper,
	page parquet.Page,
	proc *process.Process,
	vec *vector.Vector,
	dict parquet.Dictionary,
	indices []int32,
	nc nullCheckInfo,
) error {
	if dict.Type().Kind() != parquet.Boolean {
		return moerr.NewInvalidInputf(proc.Ctx,
			"malformed BOOLEAN dictionary with type %s", dict.Type().Kind())
	}
	dictLen := dict.Len()
	if dictLen < 0 || dictLen > 2 {
		return moerr.NewInvalidInputf(proc.Ctx,
			"malformed BOOLEAN dictionary with %d values", dictLen)
	}
	if err := ensureDictionaryIndexes(proc.Ctx, dictLen, indices); err != nil {
		return err
	}

	var values [2]bool
	for i := 0; i < dictLen; i++ {
		values[i] = dict.Index(int32(i)).Boolean()
	}

	n, err := parquetPageCount(proc.Ctx, "NumRows()", page.NumRows())
	if err != nil {
		return err
	}
	length := vec.Length()
	if err := preExtendParquetFixedVector(vec, n+length, mp.outputPool(proc), !nc.noNulls); err != nil {
		return err
	}
	vec.SetLength(n + length)
	ret := vector.MustFixedColWithTypeCheck[bool](vec)
	if nc.noNulls {
		for i := 0; i < n; i++ {
			ret[i+length] = values[indices[i]]
		}
		return nil
	}

	if err := nulls.TryExpand(vec.GetNulls(), n+length); err != nil {
		return err
	}
	levels := nc.levels
	maxDefinitionLevel := nc.maxDefinitionLevel
	j := 0
	for i := 0; i < n; i++ {
		if levels[i] != maxDefinitionLevel {
			ret[i+length] = false
			vec.GetNulls().Add(uint64(i + length))
			continue
		}
		ret[i+length] = values[indices[j]]
		j++
	}
	return nil
}

var (
	maxInt64Big  = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 63), big.NewInt(1))
	minInt64Big  = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 63))
	maxUint64Big = new(big.Int).SetUint64(math.MaxUint64)
	maxInt128Big = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1))
	minInt128Big = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 127))
	maxInt256Big = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 255), big.NewInt(1))
	minInt256Big = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 255))
)

func validateParquetValuesKind(ctx context.Context, kind parquet.Kind, data encoding.Values) error {
	expected := parquetEncodingKind(kind)
	if data.Kind() != expected {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet values with type %s, expected %s",
			data.Kind(), expected)
	}
	return nil
}

func parquetEncodingKind(kind parquet.Kind) encoding.Kind {
	switch kind {
	case parquet.Boolean:
		return encoding.Boolean
	case parquet.Int32:
		return encoding.Int32
	case parquet.Int64:
		return encoding.Int64
	case parquet.Int96:
		return encoding.Int96
	case parquet.Float:
		return encoding.Float
	case parquet.Double:
		return encoding.Double
	case parquet.ByteArray:
		return encoding.ByteArray
	case parquet.FixedLenByteArray:
		return encoding.FixedLenByteArray
	default:
		return encoding.Undefined
	}
}

func decodeDecimal64Values(ctx context.Context, kind parquet.Kind, data encoding.Values) ([]types.Decimal64, error) {
	if err := validateParquetValuesKind(ctx, kind, data); err != nil {
		return nil, err
	}
	switch kind {
	case parquet.Int32:
		src := data.Int32()
		dst := make([]types.Decimal64, len(src))
		for i, v := range src {
			dst[i] = types.Decimal64(int64(v))
		}
		return dst, nil
	case parquet.Int64:
		src := data.Int64()
		dst := make([]types.Decimal64, len(src))
		for i, v := range src {
			dst[i] = types.Decimal64(v)
		}
		return dst, nil
	case parquet.ByteArray:
		buf, offsets := data.ByteArray()
		if err := validateParquetByteArrayOffsets(ctx, buf, offsets); err != nil {
			return nil, err
		}
		if len(offsets) == 0 {
			return nil, nil
		}
		dst := make([]types.Decimal64, len(offsets)-1)
		for i := 0; i < len(dst); i++ {
			dec, err := decimalBytesToDecimal64(ctx, buf[offsets[i]:offsets[i+1]])
			if err != nil {
				return nil, err
			}
			dst[i] = dec
		}
		return dst, nil
	case parquet.FixedLenByteArray:
		buf, size := data.FixedLenByteArray()
		if size <= 0 {
			return nil, moerr.NewInvalidInputf(ctx, "invalid fixed length %d for decimal64", size)
		}
		if len(buf)%size != 0 {
			return nil, moerr.NewInvalidInputf(ctx, "malformed fixed-len decimal64 data")
		}
		count := len(buf) / size
		dst := make([]types.Decimal64, count)
		for i := 0; i < count; i++ {
			dec, err := decimalBytesToDecimal64(ctx, buf[i*size:(i+1)*size])
			if err != nil {
				return nil, err
			}
			dst[i] = dec
		}
		return dst, nil
	default:
		return nil, moerr.NewInvalidInputf(ctx, "unsupported parquet physical type %s for decimal64", kind)
	}
}

func decodeDecimal128Values(ctx context.Context, kind parquet.Kind, data encoding.Values) ([]types.Decimal128, error) {
	if err := validateParquetValuesKind(ctx, kind, data); err != nil {
		return nil, err
	}
	switch kind {
	case parquet.Int32:
		src := data.Int32()
		dst := make([]types.Decimal128, len(src))
		for i, v := range src {
			dst[i] = decimal128FromInt64(int64(v))
		}
		return dst, nil
	case parquet.Int64:
		src := data.Int64()
		dst := make([]types.Decimal128, len(src))
		for i, v := range src {
			dst[i] = decimal128FromInt64(v)
		}
		return dst, nil
	case parquet.ByteArray:
		buf, offsets := data.ByteArray()
		if err := validateParquetByteArrayOffsets(ctx, buf, offsets); err != nil {
			return nil, err
		}
		if len(offsets) == 0 {
			return nil, nil
		}
		dst := make([]types.Decimal128, len(offsets)-1)
		for i := 0; i < len(dst); i++ {
			dec, err := decimalBytesToDecimal128(ctx, buf[offsets[i]:offsets[i+1]])
			if err != nil {
				return nil, err
			}
			dst[i] = dec
		}
		return dst, nil
	case parquet.FixedLenByteArray:
		buf, size := data.FixedLenByteArray()
		if size <= 0 {
			return nil, moerr.NewInvalidInputf(ctx, "invalid fixed length %d for decimal128", size)
		}
		if len(buf)%size != 0 {
			return nil, moerr.NewInvalidInputf(ctx, "malformed fixed-len decimal128 data")
		}
		count := len(buf) / size
		dst := make([]types.Decimal128, count)
		for i := 0; i < count; i++ {
			dec, err := decimalBytesToDecimal128(ctx, buf[i*size:(i+1)*size])
			if err != nil {
				return nil, err
			}
			dst[i] = dec
		}
		return dst, nil
	default:
		return nil, moerr.NewInvalidInputf(ctx, "unsupported parquet physical type %s for decimal128", kind)
	}
}

func decodeDecimal256Values(ctx context.Context, kind parquet.Kind, data encoding.Values) ([]types.Decimal256, error) {
	if err := validateParquetValuesKind(ctx, kind, data); err != nil {
		return nil, err
	}
	switch kind {
	case parquet.Int32:
		src := data.Int32()
		dst := make([]types.Decimal256, len(src))
		for i, v := range src {
			dst[i] = decimal256FromInt64(int64(v))
		}
		return dst, nil
	case parquet.Int64:
		src := data.Int64()
		dst := make([]types.Decimal256, len(src))
		for i, v := range src {
			dst[i] = decimal256FromInt64(v)
		}
		return dst, nil
	case parquet.ByteArray:
		buf, offsets := data.ByteArray()
		if err := validateParquetByteArrayOffsets(ctx, buf, offsets); err != nil {
			return nil, err
		}
		if len(offsets) == 0 {
			return nil, nil
		}
		dst := make([]types.Decimal256, len(offsets)-1)
		for i := 0; i < len(dst); i++ {
			dec, err := decimalBytesToDecimal256(ctx, buf[offsets[i]:offsets[i+1]])
			if err != nil {
				return nil, err
			}
			dst[i] = dec
		}
		return dst, nil
	case parquet.FixedLenByteArray:
		buf, size := data.FixedLenByteArray()
		if size <= 0 {
			return nil, moerr.NewInvalidInputf(ctx, "invalid fixed length %d for decimal256", size)
		}
		if len(buf)%size != 0 {
			return nil, moerr.NewInvalidInputf(ctx, "malformed fixed-len decimal256 data")
		}
		count := len(buf) / size
		dst := make([]types.Decimal256, count)
		for i := 0; i < count; i++ {
			dec, err := decimalBytesToDecimal256(ctx, buf[i*size:(i+1)*size])
			if err != nil {
				return nil, err
			}
			dst[i] = dec
		}
		return dst, nil
	default:
		return nil, moerr.NewInvalidInputf(ctx, "unsupported parquet physical type %s for decimal256", kind)
	}
}

func isDecimalLogicalType(lt *format.LogicalType) bool {
	return lt != nil && lt.Decimal != nil
}

func isPlainStringLikeType(st parquet.Type) bool {
	if st.Kind() != parquet.ByteArray && st.Kind() != parquet.FixedLenByteArray {
		return false
	}
	lt := st.LogicalType()
	return lt == nil || lt.UTF8 != nil || lt.Json != nil
}

func parquetDecimalScale(st parquet.Type) int32 {
	if lt := st.LogicalType(); lt != nil && lt.Decimal != nil {
		return lt.Decimal.Scale
	}
	return 0
}

func decimalBytesToDecimal64(ctx context.Context, b []byte) (types.Decimal64, error) {
	if len(b) == 0 {
		return 0, nil
	}
	bi := decimalBytesToBigInt(b)
	if bi.Cmp(minInt64Big) < 0 || bi.Cmp(maxInt64Big) > 0 {
		return 0, moerr.NewInvalidInputf(ctx, "decimal64 overflow for value %x", b)
	}
	return types.Decimal64(bi.Int64()), nil
}

func decimalBytesToDecimal128(ctx context.Context, b []byte) (types.Decimal128, error) {
	if len(b) == 0 {
		return types.Decimal128{}, nil
	}
	bi := decimalBytesToBigInt(b)
	if bi.Cmp(minInt128Big) < 0 || bi.Cmp(maxInt128Big) > 0 {
		return types.Decimal128{}, moerr.NewInvalidInputf(ctx, "decimal128 overflow for value %x", b)
	}
	buf, err := bigIntToTwosComplementBytes(ctx, bi, 16)
	if err != nil {
		return types.Decimal128{}, err
	}
	return types.Decimal128{
		B0_63:   binary.BigEndian.Uint64(buf[8:]),
		B64_127: binary.BigEndian.Uint64(buf[:8]),
	}, nil
}

func decimalBytesToDecimal256(ctx context.Context, b []byte) (types.Decimal256, error) {
	if len(b) == 0 {
		return types.Decimal256{}, nil
	}
	bi := decimalBytesToBigInt(b)
	if bi.Cmp(minInt256Big) < 0 || bi.Cmp(maxInt256Big) > 0 {
		return types.Decimal256{}, moerr.NewInvalidInputf(ctx, "decimal256 overflow for value %x", b)
	}
	buf, err := bigIntToTwosComplementBytes(ctx, bi, 32)
	if err != nil {
		return types.Decimal256{}, err
	}
	return types.Decimal256{
		B0_63:    binary.BigEndian.Uint64(buf[24:]),
		B64_127:  binary.BigEndian.Uint64(buf[16:24]),
		B128_191: binary.BigEndian.Uint64(buf[8:16]),
		B192_255: binary.BigEndian.Uint64(buf[:8]),
	}, nil
}

func decimal128FromInt64(v int64) types.Decimal128 {
	var hi uint64
	if v < 0 {
		hi = ^uint64(0)
	}
	return types.Decimal128{
		B0_63:   uint64(v),
		B64_127: hi,
	}
}

func decimal256FromInt64(v int64) types.Decimal256 {
	var hi uint64
	if v < 0 {
		hi = ^uint64(0)
	}
	return types.Decimal256{
		B0_63:    uint64(v),
		B64_127:  hi,
		B128_191: hi,
		B192_255: hi,
	}
}

func decimalBytesToBigInt(b []byte) *big.Int {
	if len(b) == 0 {
		return big.NewInt(0)
	}
	bi := new(big.Int).SetBytes(b)
	if b[0]&0x80 != 0 {
		mod := new(big.Int).Lsh(big.NewInt(1), uint(len(b))*8)
		bi.Sub(bi, mod)
	}
	return bi
}

func bigIntToTwosComplementBytes(ctx context.Context, bi *big.Int, size int) ([]byte, error) {
	buf := make([]byte, size)
	if bi.Sign() >= 0 {
		tmp := bi.Bytes()
		if len(tmp) > size {
			return nil, moerr.NewInvalidInputf(ctx, "value does not fit in %d bytes", size)
		}
		copy(buf[size-len(tmp):], tmp)
		return buf, nil
	}
	mod := new(big.Int).Lsh(big.NewInt(1), uint(size*8))
	tmp := new(big.Int).Add(bi, mod)
	if tmp.Sign() <= 0 {
		return nil, moerr.NewInvalidInputf(ctx, "negative value out of range for %d bytes", size)
	}
	tbytes := tmp.Bytes()
	if len(tbytes) > size {
		return nil, moerr.NewInvalidInputf(ctx, "value does not fit in %d bytes", size)
	}
	copy(buf[size-len(tbytes):], tbytes)
	return buf, nil
}

func (h *ParquetHandler) getData(bat *batch.Batch, param *ExternalParam, proc *process.Process) error {
	var err error
	if h.rowCountOnly {
		err = h.getDataRowCountOnly(bat, param)
	} else if h.hasNestedCols {
		if len(h.dataColIndices) == 0 {
			err = h.getDataByRow(bat, param, proc)
		} else {
			err = h.getDataByRowAndPage(bat, param, proc)
		}
	} else {
		err = h.getDataByPage(bat, param, proc)
	}
	if err != nil {
		return err
	}
	return h.fillMissingNullColumns(bat, proc)
}

func (h *ParquetHandler) isFinished() bool {
	return h == nil || h.offset >= h.rowGroupRows
}

func (h *ParquetHandler) closePages(ctx context.Context) error {
	var firstErr error
	for i, pages := range h.pages {
		if pages != nil {
			if err := pages.Close(); err != nil && firstErr == nil {
				firstErr = moerr.ConvertGoError(ctx, err)
			}
		}
		h.pages[i] = nil
		h.currentPage[i] = nil
		h.pageOffset[i] = 0
	}
	return firstErr
}

func (h *ParquetHandler) closePagesOnError(ctx context.Context, err error) error {
	if closeErr := h.closePages(ctx); closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return err
}

func (h *ParquetHandler) getDataRowCountOnly(bat *batch.Batch, param *ExternalParam) error {
	batchLimit := int(h.batchCnt)
	if batchLimit <= 0 {
		bat.SetRowCount(0)
		return nil
	}
	rowCount := 0

	if h.rowCountRemaining > 0 {
		maxRows := min(h.rowCountRemaining, int64(batchLimit))
		rowCount = h.rowsToGeneratedByteBudget(int(maxRows), param)
		h.rowCountRemaining -= int64(rowCount)
	} else {
		if h.currentRowGroup >= len(h.rowGroups) {
			bat.SetRowCount(0)
			return nil
		}
		rowGroup := h.rowGroups[h.currentRowGroup]
		if rowGroup == nil {
			return moerr.NewInvalidInput(param.Ctx, "parquet row group is nil")
		}
		total := rowGroup.NumRows()
		if total < 0 {
			return moerr.NewInvalidInputf(param.Ctx,
				"malformed parquet row group: NumRows() %d is negative", total)
		}
		h.currentRowGroup++
		maxRows := min(total, int64(batchLimit))
		rowCount = h.rowsToGeneratedByteBudget(int(maxRows), param)
		h.rowCountRemaining = total - int64(rowCount)
	}

	h.offset += int64(rowCount)
	bat.SetRowCount(rowCount)
	return nil
}

func (h *ParquetHandler) fillMissingNullColumns(bat *batch.Batch, proc *process.Process) error {
	rowCount := bat.RowCount()
	if rowCount == 0 || len(h.missingColumnNullFill) == 0 {
		return nil
	}
	for colIdx, fillNull := range h.missingColumnNullFill {
		if !fillNull {
			continue
		}
		if colIdx < 0 || colIdx >= len(bat.Vecs) || bat.Vecs[colIdx] == nil {
			continue
		}
		vec := bat.Vecs[colIdx]
		for vec.Length() < rowCount {
			if err := vector.AppendNull(vec, h.outputPool(proc)); err != nil {
				return err
			}
		}
		if vec.Length() != rowCount {
			return moerr.NewInternalErrorf(proc.Ctx,
				"parquet null-fill column %d length mismatch: vector length %d, row count %d",
				colIdx, vec.Length(), rowCount)
		}
	}
	return nil
}

func (h *ParquetHandler) fillIcebergDMLMetadataColumns(
	bat *batch.Batch,
	param *ExternalParam,
	proc *process.Process,
	startRowOrdinal int64,
) error {
	if h == nil || bat == nil || param == nil || proc == nil || bat.RowCount() == 0 {
		return nil
	}
	rowCount := bat.RowCount()
	if h.icebergDMLDataFilePathColIndex >= 0 {
		if param.Fileparam == nil {
			return moerr.NewInternalError(proc.Ctx, "iceberg DML data-file metadata requires current file path")
		}
		idx := h.icebergDMLDataFilePathColIndex
		if idx >= len(bat.Vecs) || bat.Vecs[idx] == nil {
			return moerr.NewInternalErrorf(proc.Ctx,
				"iceberg DML data-file metadata column %d is not allocated", idx)
		}
		vec := bat.Vecs[idx]
		for vec.Length() < rowCount {
			if err := vector.AppendBytes(vec, []byte(param.Fileparam.Filepath), false, param.outputPool(proc)); err != nil {
				return err
			}
		}
		if vec.Length() != rowCount {
			return moerr.NewInternalErrorf(proc.Ctx,
				"iceberg DML data-file metadata column %d length mismatch: vector length %d, row count %d",
				idx, vec.Length(), rowCount)
		}
	}
	if h.icebergDMLRowOrdinalColIndex >= 0 {
		idx := h.icebergDMLRowOrdinalColIndex
		if idx >= len(bat.Vecs) || bat.Vecs[idx] == nil {
			return moerr.NewInternalErrorf(proc.Ctx,
				"iceberg DML row-ordinal metadata column %d is not allocated", idx)
		}
		vec := bat.Vecs[idx]
		for vec.Length() < rowCount {
			ordinal := startRowOrdinal + int64(vec.Length())
			if err := vector.AppendFixed(vec, ordinal, false, param.outputPool(proc)); err != nil {
				return err
			}
		}
		if vec.Length() != rowCount {
			return moerr.NewInternalErrorf(proc.Ctx,
				"iceberg DML row-ordinal metadata column %d length mismatch: vector length %d, row count %d",
				idx, vec.Length(), rowCount)
		}
	}
	return nil
}

// Parquet TIME assignment emits diagnostics while mapping a candidate page
// slice. Keep them local until the same slice passes byte-budget admission.
// The accumulator bounds retained payload while preserving count-only warnings.
type parquetAssignmentWarnings struct {
	process.WarningAccumulator
}

func (w *parquetAssignmentWarnings) AppendWarningDiagnostic(code uint16, message string) {
	w.Add(code, message)
}

func (w *parquetAssignmentWarnings) mappingProcess(proc *process.Process) *process.Process {
	w.SetWarningRetentionForProcess(proc)
	// Borrow immutable execution state without replacing the caller's attempt
	// sink or creating a new context/cancellation owner.
	child := proc.NewNoContextChildProc(0)
	child.Ctx = proc.Ctx
	child.WarningSink = w
	return child
}

func (h *ParquetHandler) getDataByPage(bat *batch.Batch, param *ExternalParam, proc *process.Process) error {
	length := 0
	finish := false
	batchLimit := int(h.batchCnt)
	if batchLimit <= 0 {
		bat.SetRowCount(0)
		return nil
	}
	if len(h.dataColIndices) == 0 {
		return moerr.NewInternalError(param.Ctx, "parquet page mode has no physical data columns")
	}
	var warnings parquetAssignmentWarnings
	mappingProc := proc
	if h.timeAssignment {
		mappingProc = warnings.mappingProcess(proc)
		defer warnings.Reset()
	}

	for length < batchLimit && !h.parquetBatchAtByteBudget(bat, length, param) {
		available := int64(batchLimit - length)
		for _, colIdx := range h.dataColIndices {
			eof, err := h.ensureCurrentPage(colIdx, param)
			if err != nil {
				return err
			}
			if eof {
				if err := validateParquetPageModeEOF(param.Ctx, h.offset+int64(length), h.rowGroupRows); err != nil {
					return h.closePagesOnError(param.Ctx, err)
				}
				finish = true
				available = 0
				break
			}
			page := h.currentPage[colIdx]
			if err := validateParquetPageRows(param.Ctx, page.NumRows(), h.pageOffset[colIdx],
				h.offset+int64(length), h.rowGroupRows); err != nil {
				return h.closePagesOnError(param.Ctx, err)
			}
			if len(page.RepetitionLevels()) != 0 && !h.mappers[colIdx].allowRepetition {
				err := moerr.NewNYI(param.Ctx, "page has repetition")
				return h.closePagesOnError(param.Ctx, err)
			}
			available = min(available, page.NumRows()-h.pageOffset[colIdx])
		}
		if available <= 0 {
			break
		}

		toRead := int64(nextParquetBatchRows(length, int(available), h.estimatedBatchSize(bat, length, param), param.maxBatchSize))
		if length > 0 && param.maxBatchSize > 0 && len(h.budgetColIndices) > 0 {
			remainingBudget := parquetRemainingBudget(h.estimatedBatchSize(bat, length, param), param.maxBatchSize)
			toRead = min(toRead, h.rowsToSourceBudget(toRead, remainingBudget))
		}

		batchBytesBefore := h.physicalBatchSize(bat)
		checkpoints, err := h.mapCurrentPageRows(bat, param, mappingProc, toRead)
		if err != nil {
			return h.closePagesOnError(param.Ctx, err)
		}
		accepted := toRead
		if h.parquetBatchAtByteBudget(bat, length+int(toRead), param) {
			acceptedRows := h.parquetRowsToByteBudget(
				bat, length, length+int(toRead), batchBytesBefore, param)
			accepted = int64(acceptedRows - length)
			if accepted < toRead {
				if rollbackErr := h.rollbackPageAppend(bat, checkpoints, int(toRead)); rollbackErr != nil {
					return rollbackErr
				}
				warnings.Reset()
				if accepted == 0 {
					break
				}
				if _, err = h.mapCurrentPageRows(bat, param, mappingProc, accepted); err != nil {
					return h.closePagesOnError(param.Ctx, err)
				}
			}
		}

		h.advanceCurrentPages(accepted)
		length += int(accepted)
		warnings.Flush(proc)
	}

	bat.SetRowCount(length)
	h.offset += int64(length)
	if h.isFinished() {
		finish = true
	}
	if finish {
		if err := h.closePages(param.Ctx); err != nil {
			return err
		}
		// File completion (FileFin/End) is now handled by Call's finishCurrentFile
	}
	return nil
}

func validateParquetPageModeEOF(ctx context.Context, rowsRead, expectedRows int64) error {
	if expectedRows < 0 {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet row group: NumRows() %d is negative", expectedRows)
	}
	if rowsRead != expectedRows {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet row group: page columns ended after %d rows, expected %d",
			rowsRead, expectedRows)
	}
	return nil
}

func validateParquetRowModeEOF(ctx context.Context, rowsRead, expectedRows int64) error {
	if expectedRows < 0 {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet row group: NumRows() %d is negative", expectedRows)
	}
	if rowsRead < 0 || rowsRead > expectedRows {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet row reader position %d for %d rows",
			rowsRead, expectedRows)
	}
	if rowsRead != expectedRows {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet row reader ended after %d rows, expected %d",
			rowsRead, expectedRows)
	}
	return nil
}

func validateParquetPageRows(ctx context.Context, pageRows, pageOffset, rowsRead, expectedRows int64) error {
	if pageRows < 0 {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet page: NumRows() %d is negative", pageRows)
	}
	if pageOffset < 0 || pageOffset > pageRows {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet page offset %d for %d rows", pageOffset, pageRows)
	}
	if expectedRows < 0 {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet row group: NumRows() %d is negative", expectedRows)
	}
	if rowsRead < 0 || rowsRead > expectedRows {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet row position %d for %d rows", rowsRead, expectedRows)
	}
	if pageRows-pageOffset > expectedRows-rowsRead {
		return moerr.NewInvalidInputf(ctx,
			"malformed parquet page: %d rows remain after row %d, but row group has %d rows",
			pageRows-pageOffset, rowsRead, expectedRows)
	}
	return nil
}

func (h *ParquetHandler) ensureCurrentPage(colIdx int, param *ExternalParam) (bool, error) {
	for {
		page := h.currentPage[colIdx]
		if page == nil {
			readStart := time.Now()
			var err error
			page, err = h.pages[colIdx].ReadPage()
			param.addParquetProfile(process.ParquetProfileStats{
				ReadPageTime: time.Since(readStart).Nanoseconds(),
			})
			switch {
			case errors.Is(err, io.EOF):
				return true, nil
			case err != nil:
				return false, h.closePagesOnError(param.Ctx, moerr.ConvertGoError(param.Ctx, err))
			}
			h.currentPage[colIdx] = page
			h.pageOffset[colIdx] = 0
		}
		if page == nil {
			return false, h.closePagesOnError(param.Ctx,
				moerr.NewInvalidInput(param.Ctx, "parquet page reader returned a nil page without an error"))
		}
		numRows, err := parquetPageCount(param.Ctx, "NumRows()", page.NumRows())
		if err != nil {
			return false, h.closePagesOnError(param.Ctx, err)
		}
		if h.pageOffset[colIdx] < int64(numRows) {
			return false, nil
		}
		h.currentPage[colIdx] = nil
		h.pageOffset[colIdx] = 0
	}
}

func (h *ParquetHandler) mapCurrentPageRows(
	bat *batch.Batch,
	param *ExternalParam,
	proc *process.Process,
	rows int64,
) ([]vector.AppendCheckpoint, error) {
	checkpoints := make([]vector.AppendCheckpoint, len(h.dataColIndices))
	for i, colIdx := range h.dataColIndices {
		vec := bat.Vecs[colIdx]
		if vec == nil {
			return nil, vector.JoinAppendRollbackError(moerr.NewInternalErrorf(param.Ctx, "parquet output column %d is not allocated", colIdx), h.rollbackPageAppend(bat, checkpoints[:i], int(rows)))
		}
		checkpoints[i] = vec.MakeAppendCheckpoint()
		startLength := vec.Length()
		pageOff := h.pageOffset[colIdx]
		page := h.currentPage[colIdx].Slice(pageOff, pageOff+rows)
		mapStart := time.Now()
		err := h.mappers[colIdx].mapping(page, proc, vec)
		param.addParquetProfile(process.ParquetProfileStats{
			MapTime: time.Since(mapStart).Nanoseconds(),
		})
		if err != nil {
			return nil, vector.JoinAppendRollbackError(err, h.rollbackPageAppend(bat, checkpoints[:i+1], int(rows)))
		}
		if vec.Length() != startLength+int(rows) {
			return nil, vector.JoinAppendRollbackError(moerr.NewInternalErrorf(param.Ctx,
				"parquet column %d appended %d rows, expected %d",
				colIdx, vec.Length()-startLength, rows), h.rollbackPageAppend(bat, checkpoints[:i+1], int(rows)))
		}
	}
	return checkpoints, nil
}

func (h *ParquetHandler) rollbackPageAppend(
	bat *batch.Batch,
	checkpoints []vector.AppendCheckpoint,
	attemptedRows int,
) (err error) {
	for i, checkpoint := range checkpoints {
		err = vector.JoinAppendRollbackError(err, bat.Vecs[h.dataColIndices[i]].RollbackAppend(checkpoint, attemptedRows))
	}
	return err
}

func (h *ParquetHandler) advanceCurrentPages(rows int64) {
	for _, colIdx := range h.dataColIndices {
		h.pageOffset[colIdx] += rows
		if h.pageOffset[colIdx] >= h.currentPage[colIdx].NumRows() {
			h.currentPage[colIdx] = nil
			h.pageOffset[colIdx] = 0
		}
	}
}

func (h *ParquetHandler) rowsToSourceBudget(maxRows int64, budget uint64) int64 {
	if maxRows <= 1 || budget == 0 {
		return min(maxRows, 1)
	}

	// The decoded size of a page prefix is monotonic in the number of rows,
	// including dictionary-backed pages. Using the same binary search for both
	// page kinds avoids repeatedly slicing every single dictionary row (which
	// makes parquet-go rescan definition levels for each one-row slice).
	sizeAt := func(rows int64) uint64 {
		var size uint64
		for _, colIdx := range h.budgetColIndices {
			pageOff := h.pageOffset[colIdx]
			size = addParquetBytes(size,
				parquetDecodedPageSize(h.currentPage[colIdx].Slice(pageOff, pageOff+rows)))
		}
		return size
	}
	if sizeAt(maxRows) < budget {
		return maxRows
	}
	low, high := int64(1), maxRows
	for low < high {
		mid := low + (high-low)/2
		if sizeAt(mid) >= budget {
			high = mid
		} else {
			low = mid + 1
		}
	}
	return low
}

func parquetDecodedPageSize(page parquet.Page) uint64 {
	dict := page.Dictionary()
	if dict == nil {
		if page.Size() <= 0 {
			return 0
		}
		return uint64(page.Size())
	}
	size := uint64(len(page.DefinitionLevels()) + len(page.RepetitionLevels()))
	data := page.Data()
	fallback := func() uint64 {
		return addParquetBytes(size, uint64(max(page.Size(), 0)))
	}
	if data.Kind() != encoding.Int32 {
		return fallback()
	}
	dictData := dict.Page().Data()
	switch dictData.Kind() {
	case encoding.ByteArray:
		buf, offsets := dictData.ByteArray()
		for _, idx := range data.Int32() {
			if idx < 0 || int(idx)+1 >= len(offsets) {
				return fallback()
			}
			start, end := offsets[idx], offsets[idx+1]
			if start > end || uint64(end) > uint64(len(buf)) {
				return fallback()
			}
			size = addParquetBytes(size, uint64(end-start))
		}
		return size
	case encoding.FixedLenByteArray:
		buf, width := dictData.FixedLenByteArray()
		if width <= 0 || len(buf)%width != 0 {
			return fallback()
		}
		for _, idx := range data.Int32() {
			if idx < 0 || int(idx) >= len(buf)/width {
				return fallback()
			}
			size = addParquetBytes(size, uint64(width))
		}
		return size
	}
	indices := data.Int32()
	dictLen := dict.Len()
	if dictLen < 0 {
		return fallback()
	}
	for _, idx := range indices {
		if idx < 0 || int64(idx) >= int64(dictLen) {
			return fallback()
		}
	}
	var width uint64
	switch dictData.Kind() {
	case encoding.Boolean:
		width = 1
	case encoding.Int32, encoding.Float:
		width = 4
	case encoding.Int64, encoding.Double:
		width = 8
	case encoding.Int96:
		width = 12
	default:
		for _, idx := range indices {
			size = addParquetBytes(size, uint64(len(dict.Index(idx).Bytes())))
		}
		return size
	}
	count := uint64(len(indices))
	if width != 0 && count > ^uint64(0)/width {
		return ^uint64(0)
	}
	return addParquetBytes(size, count*width)
}

func nextParquetBatchRows(currentRows, maxRows, currentBytes int, budget uint64) int {
	if maxRows <= 0 {
		return 0
	}
	if budget == 0 {
		return maxRows
	}
	if currentRows == 0 {
		return 1
	}
	remaining := parquetRemainingBudget(currentBytes, budget)
	if remaining == 0 {
		return 1
	}
	average := (uint64(currentBytes) + uint64(currentRows) - 1) / uint64(currentRows)
	if average == 0 {
		average = 1
	}
	rows := (remaining + average - 1) / average
	if rows == 0 {
		rows = 1
	}
	if rows > uint64(maxRows) {
		return maxRows
	}
	return int(rows)
}

func parquetRemainingBudget(currentBytes int, budget uint64) uint64 {
	if budget == 0 {
		return ^uint64(0)
	}
	if currentBytes < 0 || uint64(currentBytes) >= budget {
		return 0
	}
	return budget - uint64(currentBytes)
}

// generatedBatchBytes accounts for columns populated after parquet decoding.
// They still belong to the returned batch, so admission reserves their logical
// vector slots before source progress is published. Varlena payloads are
// deliberately charged even when they fit inline: a smaller batch is safe,
// while under-admitting can cross the configured byte boundary.
func (h *ParquetHandler) generatedBatchBytes(rows int, param *ExternalParam) uint64 {
	if rows <= 0 || param == nil {
		return 0
	}
	var size uint64
	addColumn := func(colIdx, valueBytes int, perRowValue bool) {
		if colIdx < 0 || colIdx >= len(param.Cols) || param.Cols[colIdx] == nil {
			return
		}
		typ := types.T(param.Cols[colIdx].Typ.Id).ToType()
		size = addParquetBytes(size, uint64(rows)*uint64(typ.TypeSize()))
		if typ.IsVarlen() && valueBytes > 0 {
			payload := uint64(valueBytes)
			if perRowValue {
				payload *= uint64(rows)
			}
			size = addParquetBytes(size, payload)
		}
	}
	if h.filepathColIndex >= 0 && param.Fileparam != nil {
		addColumn(h.filepathColIndex, len(param.Fileparam.Filepath), false)
	}
	for _, colIdx := range h.partitionColIndices {
		if colIdx < 0 || colIdx >= len(param.Cols) || param.Cols[colIdx] == nil {
			continue
		}
		value := ""
		if param.currentPartValues != nil {
			value = param.currentPartValues[strings.ToLower(param.Cols[colIdx].Name)]
		}
		addColumn(colIdx, len(value), false)
	}
	if h.icebergDMLDataFilePathColIndex >= 0 && param.Fileparam != nil {
		addColumn(h.icebergDMLDataFilePathColIndex, len(param.Fileparam.Filepath), true)
	}
	if h.icebergDMLRowOrdinalColIndex >= 0 {
		addColumn(h.icebergDMLRowOrdinalColIndex, 0, false)
	}
	for colIdx, fillNull := range h.missingColumnNullFill {
		if fillNull {
			addColumn(colIdx, 0, false)
		}
	}
	return size
}

func (h *ParquetHandler) estimatedBatchSize(bat *batch.Batch, rows int, param *ExternalParam) int {
	// Virtual and generated columns are filled after parquet decoding. A reused
	// batch may retain their logical vector length after CleanOnlyData (const
	// NULL vectors have no data buffer to clear), so bat.Size() is not a safe
	// source-size baseline here. Account only for decoded parquet columns and
	// reserve generated output separately below.
	base := h.physicalBatchSize(bat)
	if base < 0 {
		base = 0
	}
	generated := h.generatedBatchBytes(rows, param)
	maxInt := int(^uint(0) >> 1)
	if generated > uint64(maxInt-base) {
		return maxInt
	}
	return base + int(generated)
}

func (h *ParquetHandler) physicalBatchSize(bat *batch.Batch) int {
	if h == nil || bat == nil {
		return 0
	}
	var size int
	for colIdx, col := range h.cols {
		if col == nil || colIdx >= len(bat.Vecs) || bat.Vecs[colIdx] == nil {
			continue
		}
		size += bat.Vecs[colIdx].Size()
	}
	return size
}

func (h *ParquetHandler) parquetBatchAtByteBudget(bat *batch.Batch, rows int, param *ExternalParam) bool {
	return rows > 0 && param.maxBatchSize > 0 && uint64(h.estimatedBatchSize(bat, rows, param)) >= param.maxBatchSize
}

func (h *ParquetHandler) rowsToGeneratedByteBudget(maxRows int, param *ExternalParam) int {
	if maxRows <= 0 || param.maxBatchSize == 0 {
		return maxRows
	}
	if h.generatedBatchBytes(1, param) > param.maxBatchSize {
		return 1
	}
	if h.generatedBatchBytes(maxRows, param) <= param.maxBatchSize {
		return maxRows
	}

	// generatedBatchBytes is monotonic in rows. Keep the count-only path
	// constant time when no generated column is projected, and logarithmic when
	// generated output must be admitted against the byte budget.
	low, high := 1, maxRows
	for low+1 < high {
		mid := low + (high-low)/2
		if h.generatedBatchBytes(mid, param) > param.maxBatchSize {
			high = mid
		} else {
			low = mid
		}
	}
	return low
}

type parquetVarlenaRange struct {
	offset uint32
	length uint32
}

func (h *ParquetHandler) parquetRowsToByteBudget(
	bat *batch.Batch,
	startRow int,
	maxRows int,
	baseBytes int,
	param *ExternalParam,
) int {
	if maxRows <= startRow || param.maxBatchSize == 0 {
		return maxRows
	}
	size := addParquetBytes(uint64(max(baseBytes, 0)), h.generatedBatchBytes(startRow, param))
	seenRanges := make([]map[parquetVarlenaRange]struct{}, len(bat.Vecs))
	for row := startRow; row < maxRows; row++ {
		for colIdx, col := range h.cols {
			if col == nil || colIdx >= len(bat.Vecs) {
				continue
			}
			vec := bat.Vecs[colIdx]
			if vec == nil || row >= vec.Length() {
				continue
			}
			size = addParquetBytes(size, uint64(vec.GetType().TypeSize()))
			if vec.GetType().IsVarlen() && !vec.IsNull(uint64(row)) {
				value := vector.GetFixedAtNoTypeCheck[types.Varlena](vec, row)
				if !value.IsSmall() {
					offset, length := value.OffsetLen()
					key := parquetVarlenaRange{offset: offset, length: length}
					if seenRanges[colIdx] == nil {
						seenRanges[colIdx] = make(map[parquetVarlenaRange]struct{})
					}
					if _, ok := seenRanges[colIdx][key]; !ok {
						seenRanges[colIdx][key] = struct{}{}
						size = addParquetBytes(size, uint64(length))
					}
				}
			}
		}
		size = addParquetBytes(size,
			h.generatedBatchBytes(row+1, param)-h.generatedBatchBytes(row, param))
		if size > param.maxBatchSize {
			if startRow == 0 && row == 0 {
				return 1
			}
			return row
		}
	}
	return maxRows
}

func addParquetBytes(a, b uint64) uint64 {
	if ^uint64(0)-a < b {
		return ^uint64(0)
	}
	return a + b
}

// outputPool returns the pool the mapper's output vector allocates from: the
// External OutputAllocation view when one is bound, otherwise proc's pool.
func (mp *columnMapper) outputPool(proc *process.Process) *mpool.MPool {
	if mp != nil && mp.pool != nil {
		return mp.pool
	}
	return proc.Mp()
}

// stagingMapper returns a copy of mp that fills unaccounted transient staging
// vectors from proc's pool; only the published output vector is charged.
func (mp *columnMapper) stagingMapper() *columnMapper {
	if mp == nil || mp.pool == nil {
		return mp
	}
	staging := *mp
	staging.pool = nil
	return &staging
}

// outputPool returns the pool the handler's output vectors allocate from.
func (h *ParquetHandler) outputPool(proc *process.Process) *mpool.MPool {
	if h != nil && h.outputMP != nil {
		return h.outputMP
	}
	return proc.Mp()
}

func (mp *columnMapper) mapping(page parquet.Page, proc *process.Process, vec *vector.Vector) error {
	return mp.mapper(mp, page, proc, vec)
}

type fsReaderAt struct {
	versioned io.ReaderAt
	fs        fileservice.ETLFileService
	readPath  string
	ctx       context.Context
	param     *ExternalParam
}

// parquetRangeReadAheadReaderAt coalesces adjacent small ReaderAt calls into a
// single bounded fetch. Each miss reads at most 1 MiB and at most 4x the
// requested bytes; one window is retained per active Parquet shard.
type parquetRangeReadAheadReaderAt struct {
	mu           sync.Mutex
	reader       io.ReaderAt
	fileSize     int64
	windowOffset int64
	window       []byte
}

func (r *parquetRangeReadAheadReaderAt) ReadAt(p []byte, off int64) (n int, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if len(p) == 0 {
		return 0, nil
	}
	requestSize := int64(len(p))
	if off < 0 || off > r.fileSize || requestSize > r.fileSize-off ||
		requestSize > parquetRangeReadAheadMaxRequest {
		return readParquetReaderAt(r.reader, p, off)
	}

	if off >= r.windowOffset {
		windowStart := off - r.windowOffset
		if windowStart <= int64(len(r.window)) && requestSize <= int64(len(r.window))-windowStart {
			copy(p, r.window[windowStart:windowStart+requestSize])
			return len(p), nil
		}
	}

	fetchSize := min(
		r.fileSize-off,
		min(parquetRangeReadAheadMaxBytes, requestSize*parquetRangeReadAheadAmplification),
	)
	if fetchSize <= requestSize {
		return readParquetReaderAt(r.reader, p, off)
	}
	if int64(cap(r.window)) < fetchSize {
		r.window = make([]byte, fetchSize)
	} else {
		r.window = r.window[:fetchSize]
	}

	n, err = readParquetReaderAt(r.reader, r.window, off)
	if err != nil && !errors.Is(err, io.EOF) {
		copy(p, r.window[:min(n, len(p))])
		r.window = r.window[:0]
		return min(n, len(p)), err
	}
	if n < len(p) {
		copy(p, r.window[:n])
		r.window = r.window[:0]
		if err == nil {
			err = io.EOF
		}
		return n, err
	}
	r.windowOffset = off
	r.window = r.window[:n]
	copy(p, r.window[:len(p)])
	return len(p), nil
}

func readParquetReaderAt(reader io.ReaderAt, p []byte, off int64) (int, error) {
	n, err := reader.ReadAt(p, off)
	if n < 0 || n > len(p) {
		return 0, moerr.NewInternalErrorNoCtx("underlying parquet reader returned an invalid byte count")
	}
	return n, err
}

func (r *fsReaderAt) ReadAt(p []byte, off int64) (n int, err error) {
	if len(p) == 0 {
		return 0, nil
	}
	if off < 0 {
		return 0, moerr.NewInternalError(r.ctx, "parquet reader received a negative offset")
	}
	if off > math.MaxInt64-int64(len(p)) {
		return 0, moerr.NewInternalError(r.ctx, "parquet reader offset overflows int64")
	}
	if r.fs == nil {
		return 0, moerr.NewInternalError(r.ctx, "parquet reader has no file service")
	}
	if r.versioned != nil {
		n, err = r.versioned.ReadAt(p, off)
		if n > 0 && r.param != nil {
			r.param.addParquetProfile(process.ParquetProfileStats{BytesRead: int64(n)})
		}
		return n, err
	}
	vec := fileservice.IOVector{
		FilePath: r.readPath,
		Policy:   fileservice.SkipFullFilePreloads,
		Entries: []fileservice.IOEntry{
			0: {
				Offset: off,
				Size:   int64(len(p)),
				Data:   p,
			},
		},
	}

	err = r.fs.Read(r.ctx, &vec)
	if err != nil {
		return 0, err
	}
	readSize := vec.Entries[0].Size
	if readSize < 0 || readSize > int64(len(p)) {
		return 0, moerr.NewInternalError(r.ctx, "file service returned an invalid parquet read size")
	}
	n = int(readSize)
	if n > 0 && r.param != nil {
		r.param.addParquetProfile(process.ParquetProfileStats{BytesRead: int64(n)})
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// parseStringToDecimal64 converts a string to DECIMAL64 with given precision and scale.
// It supports:
// - Normal decimal numbers: "123.45"
// - Scientific notation: "1.23e10", "1E5", "1.23E10" (both lowercase e and uppercase E)
// - Negative numbers: "-123.45"
// - Positive sign: "+123.45"
// - Leading zeros: "0123.45"
// The string should already be trimmed of whitespace.
func parseStringToDecimal64(s string, precision, scale int32) (types.Decimal64, error) {
	if s == "" {
		return 0, moerr.NewInvalidInputNoCtx("empty string cannot be converted to DECIMAL")
	}

	// Normalize the string to be more user-friendly:
	// 1. Convert uppercase E to lowercase e (for scientific notation)
	// 2. Remove leading positive sign (ParseDecimal64 doesn't support it)
	s = normalizeDecimalString(s)

	// Use existing ParseDecimal64 which handles:
	// - Scientific notation (lowercase e only)
	// - Normal decimals
	// - Precision and scale validation
	result, err := types.ParseDecimal64(s, precision, scale)
	if err != nil {
		return 0, err
	}

	return result, nil
}

// normalizeDecimalString normalizes a decimal string to match ParseDecimal expectations.
// This allows us to support more user-friendly formats (like uppercase E and positive sign)
// while using the existing ParseDecimal functions.
func normalizeDecimalString(s string) string {
	// Convert uppercase E to lowercase e (for scientific notation like "1E5" → "1e5")
	// This makes us compatible with PostgreSQL, MySQL, SQL Server, Oracle
	s = strings.ReplaceAll(s, "E", "e")

	// Remove leading positive sign ("+123.45" → "123.45")
	// ParseDecimal doesn't support it, but all major databases do
	if len(s) > 0 && s[0] == '+' {
		s = s[1:]
	}

	return s
}

// parseStringToDecimal128 converts a string to DECIMAL128 with given precision and scale.
// It supports the same formats as parseStringToDecimal64.
func parseStringToDecimal128(s string, precision, scale int32) (types.Decimal128, error) {
	if s == "" {
		return types.Decimal128{}, moerr.NewInvalidInputNoCtx("empty string cannot be converted to DECIMAL")
	}

	// Normalize the string (same as DECIMAL64)
	s = normalizeDecimalString(s)

	// Use existing ParseDecimal128
	result, err := types.ParseDecimal128(s, precision, scale)
	if err != nil {
		return types.Decimal128{}, err
	}

	return result, nil
}

// parseStringToDecimal256 converts a string to DECIMAL256 with given precision and scale.
func parseStringToDecimal256(s string, precision, scale int32) (types.Decimal256, error) {
	if s == "" {
		return types.Decimal256{}, moerr.NewInvalidInputNoCtx("empty string cannot be converted to DECIMAL")
	}
	s = normalizeDecimalString(s)
	return types.ParseDecimal256(s, precision, scale)
}

// getParquetExpectedColCnt calculates the expected column count for parquet loading.
// It excludes external hidden columns like __mo_filepath.
func getParquetExpectedColCnt(param *ExternalParam) int {
	cnt := 0
	for _, attr := range param.Attrs {
		if catalog.ContainExternalHidenCol(attr.ColName) {
			continue
		}
		if param.isHivePartitionCol(attr.ColName) {
			continue
		}
		cnt++
	}
	return cnt
}
