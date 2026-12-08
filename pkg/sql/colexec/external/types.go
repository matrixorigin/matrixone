// Copyright 2021 Matrix Origin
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
	"io"
	"strings"

	"github.com/parquet-go/parquet-go"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	icebergio "github.com/matrixorigin/matrixone/pkg/iceberg/io"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/icebergdelete"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(External)

const (
	ColumnCntLargerErrorInfo = "the table column is larger than input data column"

	// IcebergDMLDataFilePathAttr and IcebergDMLRowOrdinalAttr are internal
	// scan-only columns used by Iceberg row-level DML collectors. They are
	// materialized from the Parquet reader side channel and must never be
	// exposed by ordinary SELECT projection.
	IcebergDMLDataFilePathAttr = api.DMLDataFilePathColumnName
	IcebergDMLRowOrdinalAttr   = api.DMLRowOrdinalColumnName
)

// Use for External table scan param
type ExternalParam struct {
	// Externally passed parameters that will not change
	ExParamConst
	// Inner parameters
	ExParam
}

type ExParamConst struct {
	// JSONLineReaders admits the full-file strict JSONLINE LOAD reader on the
	// local coordinating scope. Zero uses the existing reader and offsets.
	JSONLineReaders        int
	JSONLineCandidates     int
	ParallelLoad           bool
	LoadEmptyNumericAsZero bool
	StrictSqlMode          bool
	Close                  byte
	maxBatchSize           uint64
	Idx                    int
	ColumnListLen          int32 // load ...  (col1, col2 , col3), ColumnListLen is 3
	CreateSql              string
	// ArrowExecutionScope is positive authorization emitted only by compile.
	// The zero value must fail closed before Arrow I/O.
	ArrowExecutionScope        pipeline.ArrowExecutionScope
	ArrowObjectIdentities      []*pipeline.ArrowObjectIdentity
	ArrowRecordBatchShards     []*pipeline.ArrowRecordBatchShard
	ArrowSchemaFingerprint     []byte
	ArrowConversionPlanVersion uint32
	// ArrowForceMaterialize is the compile-time rollout snapshot propagated to
	// every local or remote External scope. It is not a per-batch heuristic.
	ArrowForceMaterialize bool
	// ArrowDistributedExecution records that this scope was created by Arrow
	// fanout. It intentionally differs from Extern.Parallel: shard scopes clear
	// the user request after planning but still require worker-side opt-in.
	ArrowDistributedExecution bool

	// letter case: origin
	Attrs           []plan.ExternAttr
	Cols            []*plan.ColDef
	FileList        []string
	FileSize        []int64
	FileOffset      []int64
	FileOffsetTotal []*pipeline.FileOffset
	// Optional Parquet row group shards. Empty means whole-file scan.
	ParquetRowGroupShards []*pipeline.ParquetRowGroupShard
	// ParquetWholeFileFanout is set only on an admitted Parquet LOAD scope
	// created by the compiler's whole-file fanout path. It is distinct from a
	// requested-but-serial LOAD, which must retain the regular S3 prefetch path.
	ParquetWholeFileFanout      bool
	IcebergDataTasks            []*pipeline.IcebergDataFileTask
	IcebergDeleteTasks          []*pipeline.IcebergDeleteFileTask
	IcebergColumns              []*pipeline.IcebergColumnMapping
	IcebergSnapshot             *pipeline.IcebergSnapshotRuntime
	IcebergObjectIORef          string
	IcebergHiddenReadCols       []int32
	IcebergPlanningStats        process.ParquetProfileStats
	NeedRowOrdinal              bool
	IcebergDeleteMaxMemoryBytes int64
	IcebergDeleteSpillEnabled   bool
	// DatastreamScan marks this scan as a datastream external table read and
	// carries the gRPC endpoint plus the pushed-down filter text.
	DatastreamScan *plan.DataStreamScan
	// ForeignScan marks this scan as an ESQL/SQL foreign external table read
	// and carries the connection config reference and default query.
	ForeignScan *plan.ForeignScan
	// KafkaScan marks this scan as a Kafka external table read and carries
	// the broker/topic/partition plus the compile-resolved read controls.
	KafkaScan *plan.KafkaScan
	// ESQLTemporalUTC marks a scan whose CSV source renders temporal values as
	// ISO 8601 UTC (ES|QL); getColData then rewrites them as session-zone wall
	// clock, preserving the instant. Set for ESQL foreign tables (Prepare) and
	// schema-mode esql_tvf (BuildForeignTVFExternParam).
	ESQLTemporalUTC bool
	Ctx             context.Context
	Extern          *tree.ExternParam
	ClusterTable    *plan.ClusterTable
}

// ExternalErrorMode carries the per-scan state behind the error-mode columns
// (issue #27517). Tolerate is resolved ONCE from the pruned attribute list, so
// a scan that never mentions the error columns pays only this bool test.
type ExternalErrorMode struct {
	// Tolerate is true when the query kept __mo_error_message or
	// __mo_error_text. Keeping only __mo_file_line does NOT set it: that column
	// is position metadata, and asking for it must not change whether a bad
	// record fails the query.
	Tolerate bool
	// WantLine is true when __mo_file_line survived pruning.
	WantLine bool
	// RawText overrides the reconstructed record text for __mo_error_text.
	// The JSONLINE reader sets it to the source line, which is the record as
	// written; the CSV reader leaves it empty and the fields are re-joined.
	RawText string

	// RecordLine is the physical line the record being materialized starts on,
	// refreshed per record by the reader. Readers with no file (Kafka,
	// datastream) use the record ordinal of the current read instead.
	RecordLine int64
	// rowLens is scratch reused across rows to snapshot the batch's vector
	// lengths, so rolling a failed row back costs no allocation per record.
	rowLens []int
}

type ExParam struct {
	// ErrorMode is resolved in Prepare from the pruned attributes.
	ErrorMode ExternalErrorMode
	// colLoaders are the loaders of Attrs for the batch colLoadersBat (see
	// columnLoaders); Prepare clears them.
	colLoaders      []*columnLoader
	colLoadersBat   *batch.Batch
	colLoadersAttrs *plan.ExternAttr
	Fileparam       *ExFileparam
	// KafkaMeta carries the per-message metadata FIFO of a running Kafka
	// scan (set by KafkaReader.Open, consumed row-by-row in makeBatchRows).
	KafkaMeta *KafkaMetaState
	// KafkaPending is the deferred progress of a DRAINED Kafka scan: the
	// reader hands it off at source EOF, and External.Reset publishes it
	// only when the whole statement succeeded (discarding it on failure or
	// cancel), so an aborted statement never advances session/broker progress.
	KafkaPending                *KafkaPendingProgress
	Filter                      *FilterParam
	currentPartValues           map[string]string
	parquetProfile              process.ParquetProfileStats
	icebergDeleteStates         map[string]*icebergdelete.ApplyState
	icebergDeleteLoaded         bool
	IcebergBatchDataFile        string
	IcebergBatchStartRowOrdinal int64
	// outputMP is the External operator's OutputAllocation view (nil when
	// unaccounted). Readers allocate output-batch vectors through it.
	outputMP *mpool.MPool
}

// outputPool returns the pool output-batch vectors allocate from: the
// operator's OutputAllocation view when one is bound, otherwise proc's pool.
func (param *ExternalParam) outputPool(proc *process.Process) *mpool.MPool {
	if param != nil && param.outputMP != nil {
		return param.outputMP
	}
	return proc.Mp()
}

type ExFileparam struct {
	End       bool
	FileCnt   int
	FileFin   int
	FileIndex int
	Filepath  string
}

type ZonemapFileparam struct {
	bs     []objectio.BlockObject
	offset int
}

type FilterParam struct {
	zonemappable bool
	columnMap    map[int]int
	FilterExpr   *plan.Expr
	AuxIdCnt     int32 // saved from AssignAuxIdForExpr in Prepare, reused at runtime
}

// ExternalFileReader is the unified interface for reading external files.
// Each format (CSV/Parquet/ZoneMap) implements this interface independently.
//
// Lifecycle: NewXxxReader() → Open() → ReadBatch()* → Close() → Open() → ...
// Reader saves param reference in Open, subsequent methods access it via r.param.
type ExternalFileReader interface {
	// Open opens a file and initializes internal state.
	// fileEmpty=true means the file is empty (e.g. 0-row Parquet),
	// Call should Close then finishCurrentFile and continue to next file.
	Open(param *ExternalParam, proc *process.Process) (fileEmpty bool, err error)

	// ReadBatch reads one batch of data into buf.
	// Returns true when the current file is fully read.
	ReadBatch(ctx context.Context, buf *batch.Batch, proc *process.Process, analyzer process.Analyzer) (fileFinished bool, err error)

	// Close closes the current file and releases resources.
	Close() error
}

// BatchPublisher is an ExternalFileReader that owns the batches it reads (the
// zero-copy Arrow conversions). PublishBatch replaces ReadBatch: it returns a
// batch owned by the reader, valid until the next PublishBatch or
// ReleaseBatch. The External operator outputs it as is and never frees or
// modifies its vectors; the reader never touches the operator's buffer.
type BatchPublisher interface {
	PublishBatch(ctx context.Context, proc *process.Process, analyzer process.Analyzer) (*batch.Batch, bool, error)
	// ReleaseBatch frees the last published batch once nothing reads it.
	ReleaseBatch()
}

// releaseReader releases a publishing reader's last batch and closes the
// reader. It runs only once the operator's last output was consumed.
func (external *External) releaseReader() error {
	if publisher, ok := external.reader.(BatchPublisher); ok {
		publisher.ReleaseBatch()
	}
	return external.reader.Close()
}

type container struct {
	maxAllocSize int
	buf          *batch.Batch
}

type External struct {
	// Immutable local placement decision. Neither field crosses the wire.
	HiveRuntimeProbe   *planpb.RuntimeFilterSpec
	HiveRuntimeEnabled bool
	hiveRuntime        hiveRuntimeFilterState

	// OutputAllocation belongs to the coordinator source owner. Reader-specific
	// scratch retains its native allocation provenance.
	// It is an accounted view of the process pool (nil = unaccounted).
	OutputAllocation  *mpool.MPool
	ctr               container
	Es                *ExternalParam
	reader            ExternalFileReader // unified file reader
	fileOpened        bool               // whether a file is currently active
	allocationAccount *mpool.AllocationAccount

	vm.OperatorBase
	colexec.Projection
}

func (external *External) GetOperatorBase() *vm.OperatorBase {
	return &external.OperatorBase
}

func init() {
	reuse.CreatePool(
		func() *External {
			return &External{}
		},
		func(a *External) {
			*a = External{}
		},
		reuse.DefaultOptions[External]().
			WithEnableChecker(),
	)
}

func (external External) TypeName() string {
	return opName
}

func NewArgument() *External {
	return reuse.Alloc[External](nil)
}

func (external *External) SetAllocationAccount(account *mpool.AllocationAccount) error {
	if account == nil || account.Handle() == 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if external.allocationAccount != nil && external.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	external.allocationAccount = account
	return nil
}

func (external *External) ActivatesAllocationAccountLifecycle() bool {
	return external != nil && external.Es != nil &&
		external.Es.ArrowExecutionScope == pipeline.ArrowExecutionScope_ArrowLoadData
}

func (external *External) ClearAllocationAccount(account *mpool.AllocationAccount) error {
	if external.allocationAccount == nil {
		return nil
	}
	if external.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if external.reader != nil || external.fileOpened || external.ctr.buf != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	external.allocationAccount = nil
	return nil
}

func (param *ExternalParam) addParquetProfile(stats process.ParquetProfileStats) {
	if param == nil || param.Extern == nil || !strings.EqualFold(param.Extern.Format, tree.PARQUET) || stats.Empty() {
		return
	}
	param.parquetProfile.Add(stats)
}

func (param *ExternalParam) takeParquetProfile() process.ParquetProfileStats {
	if param == nil {
		return process.ParquetProfileStats{}
	}
	stats := param.parquetProfile
	param.parquetProfile = process.ParquetProfileStats{}
	return stats
}

func (param *ExternalParam) flushParquetProfile(analyzer process.Analyzer) {
	if analyzer == nil {
		return
	}
	stats := param.takeParquetProfile()
	if !stats.Empty() {
		analyzer.AddParquetProfile(stats)
	}
}

func icebergParquetProfileStats(param *ExternalParam) process.ParquetProfileStats {
	if param == nil || !isIcebergParquetScan(param) {
		return process.ParquetProfileStats{}
	}
	var stats process.ParquetProfileStats
	stats.Add(param.IcebergPlanningStats)
	for _, col := range param.Cols {
		if col != nil && !col.Hidden {
			stats.TotalColumns++
		}
	}
	for _, mapping := range param.IcebergColumns {
		if mapping != nil && !mapping.IsHidden && !mapping.DefaultNullFill {
			stats.ProjectedColumns++
		}
	}
	if stats.ProjectedColumns == 0 && len(param.Attrs) > 0 {
		stats.ProjectedColumns = int64(len(param.Attrs))
	}
	if len(param.IcebergDataTasks) > 0 {
		stats.SelectedFiles = int64(len(param.IcebergDataTasks))
		for _, task := range param.IcebergDataTasks {
			if task != nil && task.FileSize > 0 {
				stats.SelectedFileBytes += task.FileSize
			}
		}
		return stats
	}
	stats.SelectedFiles = int64(len(param.FileList))
	for _, size := range param.FileSize {
		if size > 0 {
			stats.SelectedFileBytes += size
		}
	}
	return stats
}

func (external *External) WithEs(es *ExternalParam) *External {
	external.Es = es
	return external
}

func (external *External) Release() {
	if external != nil {
		reuse.Free(external, nil)
	}
}

// CloseReader lets a synchronous owner preserve a terminal reader error before
// Reset publishes deferred source progress. It is safe after EOF and partial
// Prepare and does not destroy the output batch borrowed by the caller.
func (external *External) CloseReader() error {
	if external.reader == nil {
		return nil
	}
	err := external.reader.Close()
	external.reader = nil
	external.fileOpened = false
	return err
}

func (external *External) Reset(proc *process.Process, pipelineFailed bool, err error) {
	external.hiveRuntime = hiveRuntimeFilterState{}
	if external.Es != nil && external.Es.KafkaPending != nil {
		pending := external.Es.KafkaPending
		external.Es.KafkaPending = nil
		if pipelineFailed || err != nil {
			pending.Finalize(proc, false)
		} else if ses, ok := proc.GetSession().(process.KafkaSessionState); ok {
			// SOURCE-pipeline success is not STATEMENT success: on split
			// scopes this Reset runs before downstream pipelines consume the
			// final batch. Defer publication to the statement terminal.
			pendingProc := proc
			ses.EnqueueKafkaProgress(func(publish bool) {
				pending.Finalize(pendingProc, publish)
			})
		} else {
			// no statement coordinator (internal executor): best effort
			pending.Finalize(proc, true)
		}
	}
	if external.reader != nil {
		if closeErr := external.releaseReader(); closeErr != nil {
			logutil.Debugf("external reader close on reset: %v", closeErr)
		}
		external.reader = nil
		external.fileOpened = false
	}
	if external.ctr.buf != nil {
		external.ctr.buf.CleanOnlyData()
	}
	if external.Es != nil {
		// Release Iceberg-only execution state without changing External's legacy
		// terminal file cursor contract. Cached prepared Iceberg scans are rejected
		// at the compile-cache boundary and receive a freshly planned operator.
		external.Es.currentPartValues = nil
		external.Es.icebergDeleteStates = nil
		external.Es.icebergDeleteLoaded = false
		external.Es.IcebergBatchDataFile = ""
		external.Es.IcebergBatchStartRowOrdinal = 0
		external.Es.parquetProfile = process.ParquetProfileStats{}
	}

	allocSize := int64(external.ctr.maxAllocSize)
	if external.ProjectList != nil {
		allocSize += external.ProjectAllocSize
		external.ResetProjection(proc)
	}

	if external.OpAnalyzer != nil {
		external.OpAnalyzer.Alloc(allocSize)
	}
	external.ctr.maxAllocSize = 0
}

func (external *External) Free(proc *process.Process, pipelineFailed bool, err error) {
	external.hiveRuntime = hiveRuntimeFilterState{}
	if external.Es != nil && external.Es.KafkaPending != nil {
		// Free without a prior Reset means the statement did not complete
		// normally: discard, never publish (replay is safe, skipping is not)
		external.Es.KafkaPending.Finalize(proc, false)
		external.Es.KafkaPending = nil
	}
	if external.reader != nil {
		external.releaseReader()
		external.reader = nil
		external.fileOpened = false
	}
	if external.Es != nil {
		external.Es.releaseIcebergObjectIORef()
	}
	if external.ctr.buf != nil {
		// buf holds only the operator's own vectors (a publishing reader's
		// batches are never installed in it).
		external.ctr.buf.Clean(external.Es.outputPool(proc))
		external.ctr.buf = nil
	}
	external.FreeProjection(proc)
}

func (param *ExternalParam) releaseIcebergObjectIORef() {
	if param == nil {
		return
	}
	ref := strings.TrimSpace(param.IcebergObjectIORef)
	if ref == "" {
		return
	}
	icebergio.ReleaseObjectIORef(ref)
	param.IcebergObjectIORef = ""
}

func (external *External) ExecProjection(proc *process.Process, input *batch.Batch) (*batch.Batch, error) {
	batch := input
	var err error
	if external.ProjectList != nil {
		batch, err = external.EvalProjection(input, proc)
	} else if external.Es != nil {
		maskIcebergHiddenReadColumns(external.Es, batch)
	}
	return batch, err
}

type ParseLineHandler struct {
	csvReader *csvparser.CSVParser
}

// newCSVParserFromReader is a stateless pure function that creates a CSV parser.
// It only depends on config and io.Reader, not on ExParam.
// Used by both CsvReader.Open and getTailSizeStrict.
func newCSVParserFromReader(extern *tree.ExternParam, r io.Reader) (*csvparser.CSVParser, error) {
	return newCSVParserFromReaderWithBlockSize(extern, r, csvparser.ReadBlockSize)
}

func newCSVParserFromReaderWithBlockSize(extern *tree.ExternParam, r io.Reader, blockSize int64) (*csvparser.CSVParser, error) {
	return csvparser.NewCSVParser(CSVConfigForLoad(extern), bufio.NewReader(r), blockSize, false)
}

// CSVConfigForLoad shares the LOAD parser grammar with prescan and export validation.
func CSVConfigForLoad(extern *tree.ExternParam) *csvparser.CSVConfig {
	return plan.CSVConfigForLoad(extern)
}

type ParquetHandler struct {
	hivePagePrefix int64
	hiveDataReader *hiveParquetDataReader
	// ownedFS is the file service openFile created for the file, closed by closeFS.
	ownedFS fileservice.FileService
	// LOAD owns a subsequent assignment projection; foreign reads retain their
	// existing target-scale conversion policy.
	timeAssignment bool
	file           *parquet.File
	rowGroup       parquet.RowGroup
	rowGroups      []parquet.RowGroup
	rowGroupRows   int64
	rowOrdinalBase int64
	offset         int64
	batchCnt       int64
	cols           []*parquet.Column
	mappers        []*columnMapper
	pages          []parquet.Pages // cached pages iterators for each column
	currentPage    []parquet.Page  // cached current page for each column
	pageOffset     []int64         // current offset within each cached page
	// dataColIndices are the physical leaf columns advanced together by page
	// mode. budgetColIndices is the subset whose source or target is variable
	// width and therefore participates in source-prefix sizing.
	dataColIndices   []int
	budgetColIndices []int
	// Iceberg optional columns added after an older data file was written are
	// materialized as NULL when the file has no matching field id.
	missingColumnNullFill []bool

	// for nested types support
	hasNestedCols    bool
	nestedColIndices []int
	rowReader        parquet.Rows

	// virtual column support (hive partitions + __mo_filepath)
	partitionColIndices            []int
	filepathColIndex               int // -1 = not projected
	icebergDMLDataFilePathColIndex int // -1 = not projected
	icebergDMLRowOrdinalColIndex   int // -1 = not projected
	hasPhysicalCol                 bool
	rowCountOnly                   bool
	currentRowGroup                int
	rowCountRemaining              int64
	// outputMP is the External OutputAllocation view, nil when unaccounted.
	outputMP *mpool.MPool
}

type columnMapper struct {
	loadTargetColumn   string // Set for LOAD DATA to preserve the target column in bad-null diagnostics.
	srcNull, dstNull   bool
	maxDefinitionLevel byte
	maxRepetitionLevel byte
	allowRepetition    bool
	listCanBeNull      bool
	listNullLevel      byte
	listEmptyLevel     byte
	listElemCanBeNull  bool
	listElemNullLevel  byte

	mapper           func(mp *columnMapper, page parquet.Page, proc *process.Process, vec *vector.Vector) error
	listValuesMapper func(mp *columnMapper, values []parquet.Value, numRows int, proc *process.Process, vec *vector.Vector) error
	rowBuffer        *parquet.Buffer
	// pool is the External OutputAllocation view, nil when unaccounted.
	pool *mpool.MPool
}
