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

package disttae

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/trace"
	"github.com/matrixorigin/matrixone/pkg/udf"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/panjf2000/ants/v2"
	"github.com/tidwall/btree"
	"go.uber.org/zap"
)

const (
	PREFETCH_THRESHOLD  = 256
	PREFETCH_ROUNDS     = 24
	SMALLSCAN_THRESHOLD = 150
	LARGESCAN_THRESHOLD = 1500
)

const (
	INSERT = iota
	DELETE
	ALTER              // alter command for TN. Update batches for mo_tables and mo_columns will fall into the category of INSERT and DELETE.
	SOFT_DELETE_OBJECT // soft delete object command for TN
)

type NoteLevel string

const (
	DATABASE NoteLevel = "database"
	TABLE    NoteLevel = "table"
	COLUMN   NoteLevel = "column"
)

var (
	typesNames = map[int]string{
		INSERT:             "insert",
		DELETE:             "delete",
		ALTER:              "alter",
		SOFT_DELETE_OBJECT: "soft_delete_object",
	}
)

// softDeleteObjectPrefix is used to encode soft-delete intent in the fileName field
// of a write entry, since there is no dedicated field for this purpose.
// Format: "soft_delete_object:<is_tombstone>"
const softDeleteObjectPrefix = "soft_delete_object:"

// makeSoftDeleteFileName encodes a soft-delete object intent into a fileName string.
func makeSoftDeleteFileName(isTombstone bool) string {
	return fmt.Sprintf("%s%v", softDeleteObjectPrefix, isTombstone)
}

func noteForCreate(id uint64, name string) string {
	return fmt.Sprintf("create-%v-%v", id, name)
}

func noteForDrop(id uint64, name string) string {
	return fmt.Sprintf("drop-%v-%v", id, name)
}

func noteForAlterDel(tid uint64, name string) string {
	return fmt.Sprintf("alter-d-%v-%v", tid, name)
}

func noteForAlterIns(tid uint64, name string) string {
	return fmt.Sprintf("alter-i-%v-%v", tid, name)
}

func noteSplitAlter(note string) (bool, int, uint64, string) {
	if len(note) < 6 || note[:5] != "alter" {
		return false, 0, 0, ""
	}
	typ := INSERT
	if note[6] == 'd' {
		typ = DELETE
	}
	for i := 8; i < len(note); i++ {
		if note[i] == '-' {
			id, _ := strconv.ParseUint(note[8:i], 10, 64)
			return true, typ, id, note[i+1:]
		}
	}
	panic("bad format of alter note")
}

const (
	MO_DATABASE_ID_NAME_IDX       = 1
	MO_DATABASE_ID_ACCOUNT_IDX    = 2
	MO_DATABASE_LIST_ACCOUNT_IDX  = 1
	MO_TABLE_ID_NAME_IDX          = 1
	MO_TABLE_ID_DATABASE_ID_IDX   = 2
	MO_TABLE_ID_ACCOUNT_IDX       = 3
	MO_TABLE_LIST_DATABASE_ID_IDX = 1
	MO_TABLE_LIST_ACCOUNT_IDX     = 2
	MO_PRIMARY_OFF                = 2
	INIT_ROWID_OFFSET             = math.MaxUint32
)

const (
	CommitWorkspaceThreshold       uint64 = 1 * mpool.MB
	WriteWorkspaceThreshold        uint64 = 5 * mpool.MB
	ExtraWorkspaceThreshold        uint64 = 500 * mpool.MB
	InsertEntryThreshold                  = 5000
	GCBatchOfFileCount             int    = 1000
	GCPoolSize                     int    = 5
	CNTransferTxnLifespanThreshold        = time.Second * 5
)

var (
	_ client.Workspace = (*Transaction)(nil)
)

var (
	GcCycle = 10 * time.Second
)

type DNStore = metadata.TNService

type IDGenerator interface {
	AllocateID(ctx context.Context) (uint64, error)
	// AllocateIDByKey allocate a globally unique ID by key.
	AllocateIDByKey(ctx context.Context, key string) (uint64, error)
}

type EngineOptions func(*Engine)

// WithWorkspaceAccountingChecksForTest enables workspace invariant checks
// independently of the process logger. It is intended for test engines only.
func WithWorkspaceAccountingChecksForTest() EngineOptions {
	return func(e *Engine) {
		e.config.checkWorkspaceAccounting = true
	}
}

func WithCommitWorkspaceThreshold(th uint64) EngineOptions {
	return func(e *Engine) {
		e.config.commitWorkspaceThreshold = th
	}
}

func WithWriteWorkspaceThreshold(th uint64) EngineOptions {
	return func(e *Engine) {
		e.config.writeWorkspaceThreshold = th
	}
}

func WithExtraWorkspaceThresholdQuota(quota uint64) EngineOptions {
	return func(e *Engine) {
		e.config.quota.Store(quota)
	}
}

func WithExtraWorkspaceThreshold(th uint64) EngineOptions {
	return func(e *Engine) {
		e.config.extraWorkspaceThreshold = th
	}
}

func WithInsertEntryMaxCount(th int) EngineOptions {
	return func(e *Engine) {
		e.config.insertEntryMaxCount = th
	}
}

func WithCNTransferTxnLifespanThreshold(th time.Duration) EngineOptions {
	return func(e *Engine) {
		e.config.cnTransferTxnLifespanThreshold = th
	}
}

func WithPrefetchOnSubscribed(th []string) EngineOptions {
	return func(e *Engine) {
		var (
			err error
		)

		for i := range th {
			r, err2 := regexp.Compile(th[i])
			if err2 != nil {
				err = errors.Join(err, err2)
				continue
			}
			e.config.prefetchOnSubscribed = append(e.config.prefetchOnSubscribed, r)
		}

		logutil.Info("Set-Prefetch-On-Subscribed-By-TOML",
			zap.Strings("patterns", th),
			zap.Error(err),
		)
	}
}

func WithSQLExecFunc(f func() ie.InternalExecutor) EngineOptions {
	return func(e *Engine) {
		e.config.ieFactory = f
	}
}

func WithSchemaCache(cfg cache.SchemaCacheConfig) EngineOptions {
	return func(e *Engine) { e.config.schemaCache = cfg }
}

func WithMoTableStatsConf(conf MoTableStatsConfig) EngineOptions {
	return func(e *Engine) {
		e.config.statsConf = conf
	}
}

func WithMoServerStateChecker(checker func() bool) EngineOptions {
	return func(e *Engine) {
		e.config.moServerStateChecker = checker
	}
}

type Engine struct {
	sync.RWMutex
	service  string
	mp       *mpool.MPool
	fs       fileservice.FileService
	ls       lockservice.LockService
	qc       qclient.QueryClient
	hakeeper logservice.CNHAKeeperClient
	us       udf.Service
	cli      client.TxnClient
	idGen    IDGenerator
	tnID     string

	localInsertObjects *colexec.LocalInsertObjectRegistry

	config struct {
		schemaCache              cache.SchemaCacheConfig
		checkWorkspaceAccounting bool
		insertEntryMaxCount      int
		commitWorkspaceThreshold uint64
		writeWorkspaceThreshold  uint64
		extraWorkspaceThreshold  uint64
		quota                    atomic.Uint64

		memThrottler rscthrottler.RSCThrottler

		prefetchOnSubscribed           []*regexp.Regexp
		cnTransferTxnLifespanThreshold time.Duration

		ieFactory            func() ie.InternalExecutor
		statsConf            MoTableStatsConfig
		moServerStateChecker func() bool
	}

	//latest catalog will be loaded from TN when engine is initialized.
	catalog atomic.Pointer[cache.CatalogCache]
	//latest partitions which be protected by e.Lock().
	partitions map[[2]uint64]*logtailreplay.Partition

	//snapshot partitions manager
	snapshotMgr *SnapshotManager

	packerPool *fileservice.Pool[*types.Packer]

	gcPool      *ants.Pool
	gcCloseOnce sync.Once
	gcCloseErr  error
	// Failed deletion of a statement-pinned object remains engine-owned and
	// quota-charged after its transaction and last reader have closed.
	statementGC statementObjectGC

	// XXX related to cn push model
	pClient PushClient

	// globalStats is the global stats information, which is updated
	// from logtail updates.
	globalStats *GlobalStats

	//for message on multiCN, use uuid to get the messageBoard
	messageCenter *message.MessageCenter

	timeFixed bool
	// sysTablesCreatedTime stores the created_time vectors for system tables.
	// Index mapping:
	//   0 - mo_catalog (database)
	//   1 - mo_database (table in mo_tables)
	//   2 - mo_tables (table in mo_tables)
	//   3 - mo_columns (table in mo_tables)
	//   4 - __mo_index_unique_mo_tables_logical_id (index table in mo_tables)
	sysTablesCreatedTime []*vector.Vector

	dynamicCtx
	// for test only.
	skipConsume bool

	cloneTxnCache *CloneTxnCache

	// ccprTxnCache tracks CCPR objects and their associated transactions
	ccprTxnCache *CCPRTxnCache
}

func (e *Engine) getPrefetchOnSubscribed() []*regexp.Regexp {
	if overridden, regs := engine.GetPrefetchOnSubscribed(); overridden {
		return regs
	}
	return e.config.prefetchOnSubscribed
}

func (e *Engine) SetService(svr string) {
	e.service = svr
}

func (e *Engine) ResetGCWorkerPool(pool *ants.Pool) {
	e.gcPool.Release()
	e.gcPool = pool
}

// GetCCPRTxnCache returns the CCPR transaction cache
func (e *Engine) GetCCPRTxnCache() *CCPRTxnCache {
	return e.ccprTxnCache
}

func (txn *Transaction) String() string {
	return fmt.Sprintf("writes %v", txn.writes)
}

type statementTransferState struct {
	lastTransferred types.TS
	pendingTransfer bool
}

// Transaction represents a transaction
type Transaction struct {
	sync.Mutex
	engine *Engine
	// readOnly default value is true, once a write happen, then set to false
	readOnly atomic.Bool
	// db       *DB
	// blockId starts at 0 and keeps incrementing,
	// this is used to name the file on s3 and then give it to tae to use
	// not-used now
	// blockId uint64
	op       client.TxnOperator
	sqlCount atomic.Uint64

	// writes cache stores any writes done by txn
	writes []Entry
	// txn workspace size, includes in memory entries and persisted entries.
	workspaceSize uint64
	// the approximation of total size for insert entries
	approximateInMemInsertSize uint64
	// the approximation of total row count for insert entries
	approximateInMemInsertCnt int
	// the approximation of total row count for delete entries
	approximateInMemDeleteCnt int
	// snapshotWriteOffset is the statement boundary of txn.writes: readers of
	// this transaction iterate the [0, snapshotWriteOffset) prefix. It is
	// advanced under txn.Lock at statement boundaries only (a new compile of
	// a user statement), never by internal SQL, and mid-statement dumps only
	// compact entries at or after the boundary; reading it is lock-free.
	snapshotWriteOffset atomic.Int64
	// the earliest write offset that Adjust must still consider for the current SQL
	// after in-place workspace compaction shifts surviving writes to the left.
	adjustWriteOffset int

	tnStores []DNStore
	proc     *process.Process

	idGen IDGenerator

	currentRowId types.Rowid

	// use to cache opened snapshot tables by current txn.
	tableCache *sync.Map

	// used to keep updated tables in the current txn
	tableOps            *tableOpsChain
	databaseOps         *dbOpsChain
	restoreTxnTableFunc []func()

	// record the table dropped in the txn,
	// for filtering effortless inserts and deletes before committing.
	// tableid -> statementId
	tablesInVain map[uint64]int

	//deletes for uncommitted blocks generated by CN writing S3.
	deletedBlocks *deletedBlocks
	// A partially maintained workspace can only be fully rolled back.
	compactionErr error // guarded by txn.Lock()

	// Transaction-local clones may share physical objects, but each table owns its metadata.
	// Guarded by txn.Lock().
	cnObjsSummary     map[uint64]map[types.Objectid]Summary
	flushedTombstones workspaceFlushedTombstones

	// Select list for raw batches in txn.writes.
	batchSelectList map[*batch.Batch][]int64

	statementKeyPins atomic.Pointer[statementKeyPins]

	rollbackCount int
	//current statement id
	statementID int
	// Statement-owned non-workspace state. Independent of txn.Lock so
	// registrations and undo never acquire cache locks under txn.Lock.
	statementRollbackMu   sync.Mutex
	statementRollbackKeys map[any]struct{}
	statementRollback     []func()
	//offsets of the txn.writes for statements in a txn.
	offsets    []int
	savepoints []workspaceSavepoint
	// A failed rollback to a known marker must survive marker release or reuse.
	savepointRollbackFailed atomic.Bool

	transfer struct {
		lastTransferred types.TS
		statements      []statementTransferState
		pendingTransfer bool
	}
	// Query registration needs TN to validate against the snapshot at which
	// all source definitions and logical-ID writes were proved. Guarded by txn.Lock.
	queryPublicationSnapshot timestamp.Timestamp
	// Optimistic RC publisher writes preserve their original conflict horizon
	// even when a later statement follows account tombstones across a flush.
	queryPublicationPublisherWrites []queryPublicationPublisherWrite

	compactWorker *ants.Pool

	//the start time of first statement in a txn.
	start time.Time

	hasS3Op              atomic.Bool
	removed              bool
	startStatementCalled bool
	incrStatementCalled  bool
	pkCount              int

	adjustCount int

	haveDDL             atomic.Bool
	isCloneTxn          atomic.Bool
	loadFiles           map[int]map[string]struct{}
	loadCleanupTimeout  time.Duration
	isCCPRTxn           bool
	ccprTaskID          string
	syncProtectionJobID string

	writeWorkspaceThreshold      uint64
	commitWorkspaceThreshold     uint64
	extraWriteWorkspaceThreshold uint64 // acquired from engine quota
}

func (txn *Transaction) SetCloneTxn(snapshot int64) {
	txn.Lock()
	defer txn.Unlock()
	txn.engine.cloneTxnCache.AddTxn(txn.op.Txn().ID, snapshot)
	txn.isCloneTxn.Store(true)
}

// ProtectCloneFiles records pre-existing objects reused by a clone-like write.
// Objects already referenced by this transaction remain txn-local: statement
// rollback must preserve them for earlier statements, while transaction
// rollback must still delete them. Other objects are owned by committed state
// outside this transaction and must never be deleted by clone rollback.
func (txn *Transaction) ProtectCloneFiles(names ...string) {
	txn.Lock()
	defer txn.Unlock()
	txnID := txn.op.Txn().ID
	liveNames := make(map[string]struct{}, len(names))
	for _, entry := range txn.writes {
		for _, stats := range collectObjectStatsFromEntry(entry) {
			liveNames[stats.ObjectName().String()] = struct{}{}
		}
	}
	for _, name := range names {
		if _, ok := liveNames[name]; ok {
			txn.engine.cloneTxnCache.AddTxnLocalSharedFile(txnID, name)
		} else {
			txn.engine.cloneTxnCache.AddSharedFile(txnID, name)
		}
	}
}

// TrackLoadFiles records object files physically created by LOAD TABLE. They
// are protected from generic clone GC. Until workspace preparation succeeds,
// rollback can remove these files synchronously under the LOAD install lock.
func (txn *Transaction) TrackLoadFiles(names ...string) {
	txn.Lock()
	defer txn.Unlock()
	if txn.loadFiles == nil {
		txn.loadFiles = make(map[int]map[string]struct{})
	}
	files := txn.loadFiles[txn.statementID]
	if files == nil {
		files = make(map[string]struct{})
		txn.loadFiles[txn.statementID] = files
	}
	txnID := txn.op.Txn().ID
	for _, name := range names {
		files[name] = struct{}{}
		txn.engine.cloneTxnCache.AddSharedFile(txnID, name)
	}
}

const (
	defaultLoadFileCleanupTimeout = 2 * time.Minute
	loadFileCleanupRetryAttempts  = 128
)

// deleteLoadFiles attempts physical cleanup after statement execution has
// stopped. It never holds the transaction mutex across file-service I/O.
// Retryable failures are retried within one bounded cleanup deadline while
// LOAD's install lock still prevents another transaction from reusing a name.
// Successfully deleted names are returned with their clone-GC protection still
// installed; the caller removes that protection only after ordinary workspace
// GC has inspected the same generation.
func (txn *Transaction) deleteLoadFiles(
	ctx context.Context,
	statementID *int,
) (deleted []string, err error) {
	txn.Lock()
	if len(txn.loadFiles) == 0 {
		txn.Unlock()
		return nil, nil
	}
	selectedIDs := make([]int, 0, len(txn.loadFiles))
	nameSet := make(map[string]struct{})
	for id, files := range txn.loadFiles {
		if statementID != nil && id != *statementID {
			continue
		}
		selectedIDs = append(selectedIDs, id)
		for name := range files {
			nameSet[name] = struct{}{}
		}
	}
	txn.Unlock()

	names := make([]string, 0, len(nameSet))
	for name := range nameSet {
		names = append(names, name)
	}
	slices.Sort(names)
	// Rollback commonly runs after its request context has been canceled. Keep
	// cleanup independent from that cancellation, but bounded so a failed file
	// service cannot hold transaction locks forever.
	timeout := txn.loadCleanupTimeout
	if timeout <= 0 {
		timeout = defaultLoadFileCleanupTimeout
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err = txn.quiesceStatementViewsForLoad(names); err != nil {
		return nil, err
	}
	if err = context.Cause(cleanupCtx); err != nil {
		return nil, err
	}
	for start := 0; start < len(names); start += GCBatchOfFileCount {
		end := min(start+GCBatchOfFileCount, len(names))
		_, err := fileservice.DoWithRetryContext(
			cleanupCtx,
			"delete LOAD TABLE objects",
			func() (struct{}, error) {
				return struct{}{}, txn.engine.fs.Delete(cleanupCtx, names[start:end]...)
			},
			loadFileCleanupRetryAttempts,
			fileservice.IsRetryableError,
		)
		if err != nil {
			return deleted, err
		}
		deleted = append(deleted, names[start:end]...)
		txn.Lock()
		for _, id := range selectedIDs {
			files := txn.loadFiles[id]
			for _, name := range names[start:end] {
				delete(files, name)
			}
			if len(files) == 0 {
				delete(txn.loadFiles, id)
			}
		}
		txn.Unlock()
	}
	return deleted, nil
}

func (txn *Transaction) removeLoadFileProtectionsLocked(names []string) {
	txnID := txn.op.Txn().ID
	for _, name := range names {
		stillTracked := false
		for _, files := range txn.loadFiles {
			if _, ok := files[name]; ok {
				stillTracked = true
				break
			}
		}
		if !stillTracked {
			txn.engine.cloneTxnCache.RemoveSharedFile(txnID, name)
		}
	}
}

// SetCCPRTxn marks this transaction as a CCPR transaction.
// CCPR transactions will call CCPRTxnCache.OnTxnCommit/OnTxnRollback when committing/rolling back.
func (txn *Transaction) SetCCPRTxn() {
	txn.isCCPRTxn = true
}

// IsCCPRTxn returns true if this transaction is a CCPR transaction.
func (txn *Transaction) IsCCPRTxn() bool {
	return txn.isCCPRTxn
}

// SetCCPRTaskID sets the CCPR task ID for this transaction.
// When a CCPR task ID is set, the transaction can bypass shared object read-only checks.
func (txn *Transaction) SetCCPRTaskID(taskID string) {
	txn.ccprTaskID = taskID
}

// GetCCPRTaskID returns the CCPR task ID for this transaction.
// Returns empty string if no task ID is set.
func (txn *Transaction) GetCCPRTaskID() string {
	return txn.ccprTaskID
}

// SetSyncProtectionJobID sets the sync protection job ID for this transaction.
// This is used to pass the job ID to TN for commit-time validation.
func (txn *Transaction) SetSyncProtectionJobID(jobID string) {
	txn.syncProtectionJobID = jobID
}

// GetSyncProtectionJobID returns the sync protection job ID for this transaction.
// Returns empty string if no job ID is set.
func (txn *Transaction) GetSyncProtectionJobID() string {
	return txn.syncProtectionJobID
}

// cnObjectKey preserves logical table ownership for a physical CN object.
type cnObjectKey struct {
	objectID types.Objectid
	tableID  uint64
}

type Summary struct {
	objBat             *batch.Batch
	accountId          uint32
	tbName             string
	dbName             string
	autoIncrEpoch      uint32
	autoIncrEpochKnown bool
}

// deletedBlockKey keeps deletes for shared CN blocks scoped to their logical table.
type deletedBlockKey struct {
	blockID types.Blockid
	tableID uint64
}

// FIXME: The map inside this one will be accessed concurrently, using
// a mutex, not sure if there will be performance issues
type deletedBlocks struct {
	sync.RWMutex

	// Logical table ID => physical block ID => deleted row offsets. Keeping
	// tables in separate maps preserves clone ownership without hashing the
	// table ID into every block lookup.
	offsets map[uint64]map[types.Blockid][]int64
}

func (b *deletedBlocks) size() int {
	if b == nil {
		return 0
	}
	b.RLock()
	defer b.RUnlock()
	size := 0
	for _, blocks := range b.offsets {
		size += len(blocks)
	}
	return size
}

func (b *deletedBlocks) addDeletedBlocks(tableID uint64, blockID *types.Blockid, offsets []int64) {
	b.Lock()
	defer b.Unlock()
	blocks := b.offsets[tableID]
	if blocks == nil {
		blocks = make(map[types.Blockid][]int64)
		b.offsets[tableID] = blocks
	}
	blocks[*blockID] = append(blocks[*blockID], offsets...)
}

func (b *deletedBlocks) getDeletedRowIDs(tableID uint64, appendTo func(row types.Rowid)) {
	b.RLock()
	defer b.RUnlock()
	for blockID, offsets := range b.offsets[tableID] {
		for _, offset := range offsets {
			rowID := types.NewRowid(&blockID, uint32(offset))
			appendTo(rowID)
		}
	}
}

func (b *deletedBlocks) clean() {
	b.Lock()
	defer b.Unlock()
	b.offsets = make(map[uint64]map[types.Blockid][]int64)
}

func (b *deletedBlocks) iter(fn func(deletedBlockKey, []int64) bool) {
	b.RLock()
	defer b.RUnlock()
	for tableID, blocks := range b.offsets {
		for blockID, offsets := range blocks {
			if !fn(deletedBlockKey{blockID: blockID, tableID: tableID}, offsets) {
				return
			}
		}
	}
}

func (b *deletedBlocks) iterTable(tableID uint64, fn func(types.Blockid, []int64) bool) {
	b.RLock()
	defer b.RUnlock()
	for blockID, offsets := range b.offsets[tableID] {
		if !fn(blockID, offsets) {
			return
		}
	}
}

func NewTxnWorkSpace(eng *Engine, proc *process.Process) *Transaction {
	txn := &Transaction{
		proc:         proc,
		engine:       eng,
		idGen:        eng.idGen,
		tnStores:     eng.GetTNServices(),
		tableCache:   new(sync.Map),
		databaseOps:  newDbOps(),
		tableOps:     newTableOps(),
		tablesInVain: make(map[uint64]int),
		deletedBlocks: &deletedBlocks{
			offsets: map[uint64]map[types.Blockid][]int64{},
		},
		cnObjsSummary:   map[uint64]map[types.Objectid]Summary{},
		batchSelectList: make(map[*batch.Batch][]int64),

		commitWorkspaceThreshold: eng.config.commitWorkspaceThreshold,
		writeWorkspaceThreshold:  eng.config.writeWorkspaceThreshold,
	}

	txn.readOnly.Store(true)
	txn.currentRowId.SetSegment(colexec.TxnWorkspaceSegment)

	return txn
}

// SupportsAutoIncrEpochFence reports the capability of the exact TN snapshot
// captured by this transaction. Missing or legacy targets fail closed. The
// V7-only terminal commit remains the authoritative mixed-version boundary.
func (txn *Transaction) SupportsAutoIncrEpochFence() bool {
	if len(txn.tnStores) == 0 {
		return false
	}
	for _, store := range txn.tnStores {
		if !store.AutoIncrEpochFenceSupported {
			return false
		}
	}
	return true
}

// Flushed workspace tombstones can reference data blocks shared by several
// clone tables. Count live entries so transfers and rollback preserve any
// remaining registration for the logical table.
type workspaceFlushedTombstones struct {
	mu     sync.RWMutex
	tables map[uint64]map[objectio.ObjectStats]int
}

func (t *workspaceFlushedTombstones) adjust(tableID uint64, stats *vector.Vector, delta int) {
	if stats.Length() == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	objects := t.tables[tableID]
	if delta > 0 && objects == nil {
		if t.tables == nil {
			t.tables = make(map[uint64]map[objectio.ObjectStats]int)
		}
		objects = make(map[objectio.ObjectStats]int, stats.Length())
		t.tables[tableID] = objects
	}
	for i := range stats.Length() {
		key := objectio.ObjectStats(stats.GetBytesAt(i))
		count := objects[key] + delta
		if count <= 0 {
			delete(objects, key)
		} else {
			objects[key] = count
		}
	}
	if len(objects) == 0 {
		delete(t.tables, tableID)
	}
}

func (t *workspaceFlushedTombstones) forEach(tableID uint64, fn func(objectio.ObjectStats)) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for stats := range t.tables[tableID] {
		fn(stats)
	}
}

func (txn *Transaction) Readonly() bool {
	return txn.readOnly.Load()
}

func (txn *Transaction) PPString() string {

	writesString := stringifySlice(txn.writes, func(a any) string {
		ent := a.(Entry)
		return ent.String()
	})
	buf := &bytes.Buffer{}

	stringifySyncMap := func(m *sync.Map) string {
		buf.Reset()
		i := 0
		buf.WriteRune('{')
		m.Range(func(key, _ interface{}) bool {
			if i > 0 {
				buf.WriteString(",")
			}
			k := key.(tableKey)
			buf.WriteString(k.String())
			i++
			return true
		})
		buf.WriteRune('}')
		buf.WriteString(fmt.Sprintf("[%d]", i))
		return buf.String()
	}

	return fmt.Sprintf("Transaction{writes: %v, batchSelectList: %v, tableOps:%v, tablesInVain: %v,  tableCache: %v, insertCount: %v, snapshotWriteOffset: %v, rollbackCount: %v, statementID: %v, offsets: %v, transferStatements: %v}",
		writesString,
		stringifyMap(txn.batchSelectList, func(k, v any) string {
			return fmt.Sprintf("%p:%v", k, len(v.([]int64)))
		}),
		txn.tableOps.string(),
		stringifyMap(txn.tablesInVain, func(k, v any) string {
			return fmt.Sprintf("%v:%v", k.(uint64), v.(int))
		}),
		stringifySyncMap(txn.tableCache),
		txn.approximateInMemInsertCnt,
		txn.snapshotWriteOffset.Load(),
		txn.rollbackCount,
		txn.statementID,
		stringifySlice(txn.offsets, func(a any) string { return fmt.Sprintf("%v", a) }),
		stringifySlice(txn.transfer.statements, func(a any) string { return fmt.Sprintf("%+v", a) }))
}

// Capture under a separate lock to deduplicate concurrent operators without
// nesting the workspace write lock with any of their cache locks.
func (txn *Transaction) RegisterStatementRollback(key any, capture func() func()) {
	txn.statementRollbackMu.Lock()
	defer txn.statementRollbackMu.Unlock()
	if txn.statementRollbackKeys == nil {
		txn.statementRollbackKeys = make(map[any]struct{})
	}
	if _, exists := txn.statementRollbackKeys[key]; !exists {
		undo := capture()
		txn.statementRollbackKeys[key] = struct{}{}
		txn.statementRollback = append(txn.statementRollback, undo)
	}
}

func (txn *Transaction) takeStatementRollback() []func() {
	txn.statementRollbackMu.Lock()
	defer txn.statementRollbackMu.Unlock()
	callbacks := txn.statementRollback
	txn.statementRollback = nil
	txn.statementRollbackKeys = nil
	return callbacks
}

func (txn *Transaction) StartStatement() {
	if txn.startStatementCalled {
		logutil.Fatal("BUG: StartStatement called twice")
	}
	txn.startStatementCalled = true
	txn.incrStatementCalled = false
}

func (txn *Transaction) EndStatement() {
	if !txn.startStatementCalled {
		logutil.Fatal("BUG: StartStatement not called")
	}

	txn.startStatementCalled = false
	txn.incrStatementCalled = false
}

func (txn *Transaction) IncrStatementID(ctx context.Context, commit bool) error {
	txn.op.EnterIncrStmt()
	defer txn.op.ExitIncrStmt()
	// Only a successfully established boundary supersedes the preceding
	// statement checkpoint. Release it outside the workspace lock.
	advanced := false
	defer func() {
		if advanced {
			txn.takeStatementRollback()
		}
	}()
	if !commit {
		if !txn.startStatementCalled {
			logutil.Fatal("BUG: StartStatement not called")
		}
		if txn.incrStatementCalled {
			logutil.Fatal("BUG: IncrStatementID called twice")
		}
		txn.incrStatementCalled = true
	}

	txn.Lock()
	defer txn.Unlock()
	//merge writes for the last statement
	if err := txn.mergeTxnWorkspaceLocked(ctx); err != nil {
		return err
	}
	// dump batch to s3, starting from 0 (begining of the workspace)
	if err := txn.dumpBatchLocked(ctx, 0); err != nil {
		return err
	}
	txn.offsets = append(txn.offsets, len(txn.writes))

	txn.statementID++
	advanced = true

	if txn.op.Txn().IsRCIsolation() {
		if txn.transfer.lastTransferred.IsEmpty() {
			txn.start = time.Now()
			txn.transfer.lastTransferred = types.TimestampToTS(txn.op.SnapshotTS())
		}
		// Save the transfer state paired with this statement's write offset,
		// before advancing the snapshot or appending replacement tombstones.
		txn.transfer.statements = append(txn.transfer.statements, statementTransferState{
			lastTransferred: txn.transfer.lastTransferred,
			pendingTransfer: txn.transfer.pendingTransfer,
		})

		updated, err := txn.handleRCSnapshot(ctx, commit)
		if err != nil {
			return err
		}

		return txn.transferTombstonesByStatement(ctx, updated, commit)
	}

	return nil
}

func (txn *Transaction) AdvanceSnapshot(ctx context.Context, ts timestamp.Timestamp) error {
	txn.op.EnterIncrStmt()
	defer txn.op.ExitIncrStmt()

	txn.Lock()
	defer txn.Unlock()

	if !txn.op.Txn().IsRCIsolation() {
		return txn.advanceSnapshot(ctx, ts)
	}

	if txn.transfer.lastTransferred.IsEmpty() {
		txn.start = time.Now()
		txn.transfer.lastTransferred = types.TimestampToTS(txn.op.SnapshotTS())
	}

	if err := txn.advanceSnapshot(ctx, ts); err != nil {
		return err
	}

	return txn.transferTombstones(ctx)
}

// writeOffset returns the offset of the first write in the workspace
func (txn *Transaction) WriteOffset() uint64 {
	txn.Lock()
	defer txn.Unlock()
	return uint64(len(txn.writes))
}

// Adjust adjust writes order after the current statement finished.
func (txn *Transaction) Adjust(writeOffset uint64) error {
	start := time.Now()
	seq := txn.op.NextSequence()
	trace.GetService(txn.proc.GetService()).AddTxnDurationAction(
		txn.op,
		client.WorkspaceAdjustEvent,
		seq,
		0,
		0,
		nil)
	defer func() {
		trace.GetService(txn.proc.GetService()).AddTxnDurationAction(
			txn.op,
			client.WorkspaceAdjustEvent,
			seq,
			0,
			time.Since(start),
			nil)
	}()

	txn.Lock()
	defer txn.Unlock()
	if err := txn.adjustUpdateOrderLocked(writeOffset); err != nil {
		return err
	}

	// DO NOT merge workspace here, branch-out internal sql, like ones reading mo-tables,
	// have not rights to confirm the status of the workspace.
	// if err := txn.mergeTxnWorkspaceLocked(); err != nil {
	// 	return err
	// }

	txn.traceWorkspaceLocked(false)
	return nil
}

func (txn *Transaction) traceWorkspaceLocked(commit bool) {
	index := txn.adjustCount
	if commit {
		index = -1
	}
	idx := 0
	trace.GetService(txn.proc.GetService()).TxnAdjustWorkspace(
		txn.op,
		index,
		func() (tableID uint64, typ string, bat *batch.Batch, more bool) {
			if idx == len(txn.writes) {
				return 0, "", nil, false
			}
			e := txn.writes[idx]
			idx++
			return e.tableId, typesNames[e.typ], e.bat, true
		})
	txn.adjustCount++
}

// The current implementation, update's delete and insert are executed concurrently, inside workspace it
// may be the order of insert+delete that needs to be adjusted.
func (txn *Transaction) adjustUpdateOrderLocked(writeOffset uint64) error {

	if txn.statementID > 0 {
		if txn.adjustWriteOffset < int(writeOffset) {
			writeOffset = uint64(txn.adjustWriteOffset)
		}
		if writeOffset > uint64(len(txn.writes)) {
			writeOffset = uint64(len(txn.writes))
		}
		slices.SortStableFunc(txn.writes[writeOffset:], func(a, b Entry) int {
			// expected in descending order

			aIsCatalog := a.isCatalog()
			bIsCatalog := b.isCatalog()

			// INSERT < DELETE < ALTER

			if aIsCatalog && !bIsCatalog {
				// a > b
				return -1
			}

			if !aIsCatalog && bIsCatalog {
				// a < b
				return 1
			}
			// A clone's row deletes address the imported source objects. Admit
			// those objects before deletes, while retaining the usual rule that
			// deletes precede newly inserted rows. Ordinary DML is unchanged.
			if !aIsCatalog && txn.isCloneTxn.Load() && a.typ <= DELETE && b.typ <= DELETE {
				aShared, bShared := a.cloneSourceObjects, b.cloneSourceObjects
				if aShared != bShared {
					if aShared {
						return -1
					}
					return 1
				}
			}

			// (!aIsCatalog && !bIsCatalog) or (aIsCatalog && bIsCatalog)
			if a.typ == b.typ {
				return 0
			}

			return b.typ - a.typ
		})
	}

	return nil

	//	// old logic
	//	if txn.statementID > 0 {
	//		writes := make([]Entry, 0, len(txn.writes[writeOffset:]))
	//		for i := writeOffset; i < uint64(len(txn.writes)); i++ {
	//			if !txn.writes[i].isCatalog() && txn.writes[i].typ == DELETE {
	//				writes = append(writes, txn.writes[i])
	//			}
	//		}
	//		for i := writeOffset; i < uint64(len(txn.writes)); i++ {
	//			if txn.writes[i].isCatalog() || txn.writes[i].typ != DELETE {
	//				writes = append(writes, txn.writes[i])
	//			}
	//		}
	//		txn.writes = append(txn.writes[:writeOffset], writes...)
	//	}
	//
	//	return nil
}

type cloneCommitRelationKey struct {
	account uint32
	db      uint64
	table   uint64
}

func cloneCommitKey(e Entry) cloneCommitRelationKey {
	return cloneCommitRelationKey{e.accountId, e.databaseId, e.tableId}
}

// moveCloneCommitEntriesLocked moves selected entries to the beginning of a
// dependency position, while retaining the original order of every remaining
// entry and of entries moved to the same position.
func (txn *Transaction) moveCloneCommitEntriesLocked(moves map[int]int) {
	if len(moves) == 0 {
		return
	}
	before := make(map[int][]Entry)
	for i, e := range txn.writes {
		if j, ok := moves[i]; ok {
			before[j] = append(before[j], e)
		}
	}
	ordered := make([]Entry, 0, len(txn.writes))
	for i, e := range txn.writes {
		ordered = append(ordered, before[i]...)
		if _, ok := moves[i]; !ok {
			ordered = append(ordered, e)
		}
	}
	copy(txn.writes, ordered)
}

// orderCloneCommitSpilledDeletesLocked restores delete-before-new-insert
// ordering after a terminal delete spill, without sorting the transaction's
// catalog history or moving raw old-schema writes across an ALTER. The
// spill publishes new file deletes at the suffix; previous file deletes
// and all unspilled entries already have their statement order.
func (txn *Transaction) orderCloneCommitSpilledDeletesLocked(oldDeletes map[*batch.Batch]struct{}) {
	start := len(txn.writes)
	for start > 0 {
		e := txn.writes[start-1]
		if e.bat == nil || e.bat.IsEmpty() || e.typ != DELETE || e.fileName == "" {
			break
		}
		if _, ok := oldDeletes[e.bat]; ok {
			break
		}
		start--
	}
	if start == len(txn.writes) {
		return
	}

	// Spilled tombstones are materialized with the final relation definition.
	// They must not jump before an earlier ALTER of that relation. An INSERT
	// in that earlier schema is not the new row of the final-schema UPDATE.
	firstInsert := make(map[cloneCommitRelationKey]int)
	for i, e := range txn.writes[:start] {
		if e.bat == nil || e.bat.IsEmpty() || e.isCatalog() {
			continue
		}
		k := cloneCommitKey(e)
		if e.typ == ALTER {
			delete(firstInsert, k)
		} else if e.typ == INSERT && !e.cloneSourceObjects {
			if _, ok := firstInsert[k]; !ok {
				firstInsert[k] = i
			}
		}
	}
	moves := make(map[int]int)
	for i := start; i < len(txn.writes); i++ {
		if j, ok := firstInsert[cloneCommitKey(txn.writes[i])]; ok {
			moves[i] = j
		}
	}
	txn.moveCloneCommitEntriesLocked(moves)
}

// orderCloneCommitAttachmentsLocked satisfies the imported-object dependency
// after compaction without applying the per-statement UPDATE ordering to
// every statement in the transaction. In particular, catalog name reuse and
// pre-ALTER row writes must stay in their original statement order.
//
// Only late imported attachments are moved, before the first DELETE of their
// own physical relation. All other entries keep their original relative order.
// The caller holds the transaction lock. Retired nil or zero-row slots produce no commit request and are ignored.
func (txn *Transaction) orderCloneCommitAttachmentsLocked() {
	firstDelete := make(map[cloneCommitRelationKey]int)
	for i, e := range txn.writes {
		if e.bat != nil && !e.bat.IsEmpty() && e.typ == DELETE && !e.isCatalog() {
			k := cloneCommitKey(e)
			if _, ok := firstDelete[k]; !ok {
				firstDelete[k] = i
			}
		}
	}
	if len(firstDelete) == 0 {
		return
	}
	moves := make(map[int]int)
	for i, e := range txn.writes {
		if e.bat == nil || e.bat.IsEmpty() || e.typ != INSERT || !e.cloneSourceObjects || e.isCatalog() {
			continue
		}
		if j, ok := firstDelete[cloneCommitKey(e)]; ok && i > j {
			moves[i] = j
		}
	}
	txn.moveCloneCommitEntriesLocked(moves)
}

type cloneGCScope int

const (
	// Intermediate GC happens while the clone transaction is still alive, for
	// example when replacing an earlier ALTER workspace with a later one. It
	// must keep txn-local objects that a later clone/ALTER now references.
	cloneGCIntermediate cloneGCScope = iota
	// Transaction rollback is the final cleanup of the clone transaction. Only
	// source files owned by committed state are protected; txn-local files must
	// be removed because no committed table can reference them after rollback.
	cloneGCTxnRollback
)

func gcFiles(txn *Transaction, scope cloneGCScope, names ...string) error {
	if txn.engine.cloneTxnCache != nil {
		names = readutil.RemoveIf(names, func(name string) bool {
			txnID := txn.op.Txn().ID
			// TrackLoadFiles owns the same protection even when no other
			// clone operation has marked this transaction as a clone.
			if txn.engine.cloneTxnCache.IsSharedFile(txnID, name) {
				return true
			}
			return txn.isCloneTxn.Load() && scope == cloneGCIntermediate &&
				txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txnID, name)
		})
	}

	names = txn.deferPinnedObjectGC(names)
	return gcUnpinnedFiles(txn, names...)
}

// Called only after clone protection and statement-view pins relinquish ownership.
func gcUnpinnedFiles(txn *Transaction, names ...string) error {

	if len(names) == 0 {
		return nil
	}

	//getCaller := func(depth int) (str []string) {
	//	pc := make([]uintptr, depth)
	//	n := runtime.Callers(2, pc)
	//	frames := runtime.CallersFrames(pc[:n])
	//
	//	i := 0
	//	for {
	//		frame, more := frames.Next()
	//		funcName := filepath.Base(frame.Function)
	//		str = append(str, funcName)
	//		i++
	//		if !more || i >= depth {
	//			break
	//		}
	//	}
	//	return
	//}

	logutil.Info("GC-WORKSPACE-FILES",
		zap.Strings("names", names),
		zap.String("txn-info", txn.op.Txn().DebugString()),
		//zap.String("stack", strings.Join(getCaller(5), "<-")),
	)

	//gc the objects asynchronously.
	//TODO:: to handle the failure when CN is down.
	step := GCBatchOfFileCount
	if len(names) > 0 && len(names) < step {
		if err := txn.engine.gcPool.Submit(func() {
			if err := txn.engine.fs.Delete(context.Background(), names...); err != nil {
				logutil.Warnf("failed to delete objects:%v, err:%v", names, err)
			}
		}); err != nil {
			return err
		}

		return nil
	}

	for i := 0; i < len(names); i += step {
		if i+step > len(names) {
			step = len(names) - i
		}
		start := i
		end := i + step
		if err := txn.engine.gcPool.Submit(func() {
			//notice that the closure can't capture the loop variable i, so we need to use start and end.
			if err := txn.engine.fs.Delete(context.Background(), names[start:end]...); err != nil {
				logutil.Warnf("failed to delete objects:%v, err:%v", names[i:i+step], err)
			}
		}); err != nil {
			return err
		}
	}

	return nil

}

func (txn *Transaction) GCObjsByStats(sl ...objectio.ObjectStats) (err error) {
	names := make([]string, 0, len(sl))

	defer func() {
		if err != nil {
			logutil.Warn("gc objects by stats list failed",
				zap.String("txn", txn.op.Txn().DebugString()),
				zap.Strings("names", names),
				zap.Error(err),
			)
		}
	}()

	for _, stats := range sl {
		names = append(names, stats.ObjectName().String())
	}

	return gcFiles(txn, cloneGCIntermediate, names...)
}

// [start, end]
func (txn *Transaction) GCObjsByIdxRange(start, end int) (err error) {
	return txn.gcObjsByIdxRange(start, end, cloneGCIntermediate)
}

func (txn *Transaction) gcObjsByIdxRange(start, end int, scope cloneGCScope) error {
	return txn.gcRecordedWorkspaceObjects(scope, txn.recordedWorkspaceNames(start, end))
}

func (txn *Transaction) recordedWorkspaceNames(start, end int) []string {
	var objsName []string

	for i := start; i <= end; i++ {
		if txn.writes[i].bat == nil ||
			txn.writes[i].bat.RowCount() == 0 {
			continue
		}
		//1. Remove blocks from txn.cnObjsSummary lazily till txn commits or rollback.
		//2. Remove the segments generated by this statement lazily till txn commits or rollback.
		//3. Now, GC the s3 objects(data objects and tombstone objects) asynchronously.
		if txn.writes[i].fileName != "" && txn.writes[i].typ != SOFT_DELETE_OBJECT {
			var vec *vector.Vector
			//  [object_stats, pk]
			if txn.writes[i].typ == DELETE {
				vec = txn.writes[i].bat.Vecs[0]
			} else {
				// [%!%mo__meta_loc, object_stats]
				vec = txn.writes[i].bat.Vecs[1]
			}

			for j := range vec.Length() {
				ss := objectio.ObjectStats(vec.GetBytesAt(j))
				objsName = append(objsName, ss.ObjectName().String())
			}
		}
	}

	return objsName
}

func (txn *Transaction) gcRecordedWorkspaceObjects(scope cloneGCScope, objsName []string) (err error) {
	defer func() {
		if err != nil {
			logutil.Warn("gc objects by index range failed",
				zap.String("txn", txn.op.Txn().DebugString()),
				zap.Strings("names", objsName),
				zap.Error(err),
			)
		}
	}()
	return gcFiles(txn, scope, objsName...)
}

func (txn *Transaction) rolledBackWorkspaceObjectNames(start, end int) []string {
	objsName := txn.recordedWorkspaceNames(start, end)
	if start > 0 && len(objsName) > 0 && len(txn.restoreTxnTableFunc) > 0 {
		// An ALTER can append multiple metadata copies of the same object.
		// Preserve files referenced by surviving writes and collect each orphan once.
		seen := make(map[string]struct{})
		for _, name := range txn.recordedWorkspaceNames(0, start-1) {
			seen[name] = struct{}{}
		}
		objsName = slices.DeleteFunc(objsName, func(name string) bool {
			_, skip := seen[name]
			seen[name] = struct{}{}
			return skip
		})
	}
	return objsName
}

func (txn *Transaction) RollbackLastStatement(ctx context.Context) error {
	txn.op.EnterRollbackStmt()
	defer txn.op.ExitRollbackStmt()
	// Restore allocator state only after workspace rollback and after
	// releasing txn.Lock. Callbacks cannot invert workspace/cache locks.
	rolledBack := false
	defer func() {
		if rolledBack {
			for _, undo := range slices.Backward(txn.takeStatementRollback()) {
				if undo != nil {
					undo()
				}
			}
		}
	}()
	v2.TxnRollbackLastStatementCounter.Inc()
	txn.Lock()
	txn.invalidateStatementKeyViewsLocked()
	txn.Unlock()

	var (
		beforeEntries int
		afterEntries  int
	)
	defer func() {
		common.DoIfDebugEnabled(func() {
			logutil.Debug(
				"RollbackLastStatement",
				zap.String("txn", txn.op.Txn().DebugString()),
				zap.Int("before", beforeEntries),
				zap.Int("after", afterEntries),
			)
		})
	}()
	txn.Lock()
	compactionErr := txn.compactionErr
	txn.Unlock()
	if compactionErr != nil {
		// The frontend escalates a failed statement rollback to full rollback.
		return compactionErr
	}
	deletedLoadFiles, loadCleanupErr := txn.deleteLoadFiles(ctx, &txn.statementID)

	txn.Lock()
	defer txn.Unlock()

	beforeEntries = len(txn.writes)

	txn.rollbackCount++
	if txn.statementID > 0 {
		txn.clearTableCache()
		txn.rollbackTableOpLocked()

		txn.statementID--
		for len(txn.queryPublicationPublisherWrites) > 0 &&
			txn.queryPublicationPublisherWrites[len(txn.queryPublicationPublisherWrites)-1].statement > txn.statementID {
			txn.queryPublicationPublisherWrites = txn.queryPublicationPublisherWrites[:len(txn.queryPublicationPublisherWrites)-1]
		}
		end := txn.offsets[txn.statementID]
		// Skip GC for CCPR transactions - CCPRTxnCache handles GC to avoid deleting shared objects
		if !txn.isCCPRTxn {
			if err := txn.gcRecordedWorkspaceObjects(cloneGCIntermediate, txn.rolledBackWorkspaceObjectNames(end, len(txn.writes)-1)); err != nil {
				panic("to gc objects generated by CN failed")
			}
		}
		for i := end; i < len(txn.writes); i++ {
			if txn.writes[i].bat == nil {
				continue
			}
			txn.releaseWorkspaceEntryBatchLocked(i)
		}
		txn.writes = txn.writes[:end]
		txn.offsets = txn.offsets[:txn.statementID]

		// transfer stuff
		if txn.op.Txn().IsRCIsolation() {
			entry := txn.transfer.statements[txn.statementID]
			txn.transfer.statements = txn.transfer.statements[:txn.statementID]
			txn.transfer.lastTransferred = entry.lastTransferred
			// SnapshotTS does not rewind. Removed replacements must be recovered
			// even when a young transaction would otherwise skip commit transfer.
			snapshot := types.TimestampToTS(txn.op.SnapshotTS())
			txn.transfer.pendingTransfer = entry.pendingTransfer || entry.lastTransferred.LT(&snapshot)
		}
	}
	txn.assertWorkspaceAccountingLocked()
	// rollback current statement's writes info
	for b := range txn.batchSelectList {
		delete(txn.batchSelectList, b)
	}

	afterEntries = len(txn.writes)

	for i := len(txn.restoreTxnTableFunc) - 1; i >= 0; i-- {
		txn.restoreTxnTableFunc[i]()
	}
	clear(txn.restoreTxnTableFunc)
	txn.restoreTxnTableFunc = txn.restoreTxnTableFunc[:0]
	//rollback the deleted blocks for the current statement.
	txn.deletedBlocks.clean()

	// current statement has been rolled back, make can call IncrStatementID again.
	txn.incrStatementCalled = false
	txn.removeLoadFileProtectionsLocked(deletedLoadFiles)
	rolledBack = true
	return loadCleanupErr
}

func (txn *Transaction) IncrSQLCount() {
	n := txn.sqlCount.Add(1)
	v2.TxnLifeCycleStatementsTotalHistogram.Observe(float64(n))
}

func (txn *Transaction) GetProc() *process.Process {
	return txn.proc
}

func (txn *Transaction) GetSQLCount() uint64 {
	return txn.sqlCount.Load()
}

func (txn *Transaction) advanceSnapshot(
	ctx context.Context,
	minTS timestamp.Timestamp) error {

	if err := txn.op.UpdateSnapshot(ctx, minTS); err != nil {
		return err
	}

	return nil
}

// For RC isolation, update the snapshot TS for every statement execution.
// RC should observe the latest committed schema/data at statement start,
// including the first statement in an explicit transaction.
func (txn *Transaction) handleRCSnapshot(ctx context.Context, commit bool) (bool, error) {
	// Skip only automatic refreshes between statements. Lock conflict
	// retries and commit-time tombstone transfers advance independently.
	if rr, ok := txn.op.(interface{ RepeatableReads() bool }); ok && rr.RepeatableReads() && txn.statementID > 1 {
		return false, nil
	}
	if !commit {
		trace.GetService(txn.proc.GetService()).TxnUpdateSnapshot(
			txn.op, 0, "before execute")

		return true, txn.advanceSnapshot(ctx, timestamp.Timestamp{})
	}

	return false, nil
}

// Entry represents a delete/insert
type Entry struct {
	typ          int
	note         string // debug friendly note
	tableName    string
	databaseName string

	//the tenant owns the tableId and databaseId
	accountId  uint32
	tableId    uint64
	databaseId uint64

	// blockName for s3 file
	fileName string
	// cloneSourceObjects freezes the source-attachment fact when its file entry
	// is admitted. Later clones can share more names while another worker sorts
	// writes; the comparator must not consult that changing cache. This is only
	// transaction-local ordering metadata, never a wire or persisted field.
	cloneSourceObjects bool
	//tuples would be applied to the table which belongs to the tenant(accountId)
	bat *batch.Batch
	// accountedSize is the batch size currently included in workspaceSize.
	// Keeping it on the entry lets in-place mutations remove the old
	// contribution before accounting for the batch's new state.
	accountedSize uint64
	tnStore       DNStore
	pkChkByTN     int8
	// autoIncrEpoch is the allocator epoch used to plan this user-table write.
	// autoIncrEpochKnown distinguishes a valid initial zero epoch from an
	// old CN that did not send the dependency.
	autoIncrEpoch      uint32
	autoIncrEpochKnown bool

	// skipTransfer indicates this entry should skip transfer processing
	// Used by CCPR to avoid transfer errors for cross-cluster tombstones
	skipTransfer bool

	// pkCheckPos is the primary-key vector position resolved at write time.
	// pkCheckReady indicates whether write-time resolution was reliable.
	// When it is false, duplicate checks must fall back to legacy table-def lookup.
	pkCheckPos   int
	pkCheckReady bool
}

func (e *Entry) String() string {
	batinfo := "nil"
	if e.bat != nil {
		batinfo = fmt.Sprintf("{rows:%v, cols:%v, ptr:%p}", e.bat.RowCount(), len(e.bat.Vecs), e.bat)
	}
	return fmt.Sprintf("Entry{type:%v, note:%v, table:%v, db:%v, account:%v, tableId:%v, dbId:%v, bat:%v, fileName:%v}",
		typesNames[e.typ], e.note, e.tableName, e.databaseName, e.accountId, e.tableId, e.databaseId, batinfo, e.fileName)
}

func (e *Entry) DatabaseId() uint64 {
	return e.databaseId
}

func (e *Entry) TableId() uint64 {
	return e.tableId
}

func (e *Entry) Type() int         { return e.typ }
func (e *Entry) FileName() string  { return e.fileName }
func (e *Entry) Bat() *batch.Batch { return e.bat }

// isCatalog denotes the entry is apply the tree tables
func (e *Entry) isCatalog() bool {
	return e.tableId == catalog.MO_TABLES_ID ||
		e.tableId == catalog.MO_COLUMNS_ID ||
		e.tableId == catalog.MO_DATABASE_ID
}

// txnDatabase represents an opened database in a transaction
type txnDatabase struct {
	accountId         uint32
	databaseId        uint64
	databaseName      string
	databaseType      string
	databaseCreateSql string
	//txn               *Transaction
	op client.TxnOperator
}

type tableKey struct {
	accountId  uint32
	databaseId uint64
	dbName     string
	name       string
}

// workspaceTableKey keeps batches planned against different table definitions
// from being coalesced when the CN workspace is flushed to S3.
type workspaceTableKey struct {
	tableKey
	autoIncrEpoch      uint32
	autoIncrEpochKnown bool
}

func (k tableKey) String() string {
	return fmt.Sprintf("%v-%v-%v-%v", k.accountId, k.databaseId, k.dbName, k.name)
}

type tableOp struct {
	kind        int
	tableId     uint64
	statementId int
	payload     *txnTable
}

type tableOpsChain struct {
	sync.RWMutex
	names       map[tableKey][]tableOp
	creatdInTxn map[uint64]int // tableId -> statementId
}

type dbOp struct {
	kind        int
	databaseId  uint64
	statementId int
	payload     *txnDatabase
}

type databaseKey struct {
	accountId uint32
	name      string
}

type dbOpsChain struct {
	sync.RWMutex
	names map[databaseKey][]dbOp
}

// txnTable represents an opened table in a transaction
type txnTable struct {
	sync.Mutex

	accountId uint32
	owner     uint32
	tableId   uint64
	version   uint32
	tableName string
	db        *txnDatabase
	//	insertExpr *plan.Expr
	source        cache.SchemaSource
	defs          []engine.TableDef
	tableDef      *plan.TableDef
	seqnums       []uint16
	typs          []types.Type
	primaryIdx    int // -1 means no primary key
	primarySeqnum int // -1 means no primary key
	clusterByIdx  int // -1 means no clusterBy key
	viewdef       string
	comment       string
	partitioned   int8   //1 : the table has partitions ; 0 : no partition
	partition     string // the info about partitions when the table has partitions
	relKind       string
	createSql     string
	constraint    []byte
	extraInfo     *api.SchemaExtra
	logicalId     uint64

	// timestamp of the last operation on this table
	lastTS timestamp.Timestamp

	// process for statement
	//proc *process.Process
	proc atomic.Pointer[process.Process]

	enableLogFilterExpr atomic.Bool

	remoteWorkspace bool
	createdInTxn    bool
	eng             engine.Engine

	fake bool
}

// FIXME: no pointer here
type blockSortHelper struct {
	blk *objectio.BlockInfo
	zm  index.ZM
}

type CloneTxnCache struct {
	items *btree.BTreeG[cloneTxnItem]
}

func newCloneTxnCache() *CloneTxnCache {
	return &CloneTxnCache{
		items: btree.NewBTreeG(cloneTxnItem.Less),
	}
}

func (ctc CloneTxnCache) IsSharedFile(txnId []byte, name string) bool {
	item, exist := ctc.items.Get(cloneTxnItem{txnID: txnId})
	if !exist {
		return false
	}

	_, exist = item.sharedFiles.Get(name)
	return exist
}

func (ctc CloneTxnCache) IsTxnLocalSharedFile(txnId []byte, name string) bool {
	item, exist := ctc.items.Get(cloneTxnItem{txnID: txnId})
	if !exist {
		return false
	}

	_, exist = item.txnLocalSharedFiles.Get(name)
	return exist
}

func (ctc CloneTxnCache) DeleteTxn(txnId []byte) {
	ctc.items.Delete(cloneTxnItem{txnID: txnId})
}

func (ctc CloneTxnCache) AddSharedFile(txnId []byte, name string) {
	item, exist := ctc.items.Get(cloneTxnItem{txnID: txnId})
	if !exist {
		return
	}

	item.sharedFiles.Set(name)
	ctc.items.Set(item)
}

func (ctc CloneTxnCache) RemoveSharedFile(txnId []byte, name string) {
	item, exist := ctc.items.Get(cloneTxnItem{txnID: txnId})
	if !exist {
		return
	}

	item.sharedFiles.Delete(name)
	ctc.items.Set(item)
}

func (ctc CloneTxnCache) AddTxnLocalSharedFile(txnId []byte, name string) {
	item, exist := ctc.items.Get(cloneTxnItem{txnID: txnId})
	if !exist {
		return
	}

	item.txnLocalSharedFiles.Set(name)
	ctc.items.Set(item)
}

func (ctc CloneTxnCache) RemoveTxnLocalSharedFile(txnId []byte, name string) {
	item, exist := ctc.items.Get(cloneTxnItem{txnID: txnId})
	if !exist {
		return
	}

	item.txnLocalSharedFiles.Delete(name)
	ctc.items.Set(item)
}

func (ctc CloneTxnCache) AddTxn(txnId []byte, snapshot int64) {
	item, exist := ctc.items.Get(cloneTxnItem{txnID: txnId})
	if exist {
		if item.snapTS > snapshot {
			item.snapTS = snapshot
			ctc.items.Set(item)
		}
		return
	}

	item = cloneTxnItem{
		txnID:               txnId,
		snapTS:              snapshot,
		sharedFiles:         btree.NewBTreeG(func(a, b string) bool { return a < b }),
		txnLocalSharedFiles: btree.NewBTreeG(func(a, b string) bool { return a < b }),
	}

	ctc.items.Set(item)
}

type cloneTxnItem struct {
	txnID  []byte
	snapTS int64
	// sharedFiles are cloned from committed pState and are owned outside this
	// transaction, so clone GC must never delete them.
	sharedFiles *btree.BTreeG[string]
	// txnLocalSharedFiles are produced by this transaction and later reused by
	// another clone/ALTER step in the same transaction. They are protected from
	// intermediate cleanup, but rollback must still delete them.
	txnLocalSharedFiles *btree.BTreeG[string]
}

func (cti cloneTxnItem) Less(other cloneTxnItem) bool {
	return types.Uuid(cti.txnID).Lt(types.Uuid(other.txnID))
}
