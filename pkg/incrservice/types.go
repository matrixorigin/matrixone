// Copyright 2023 Matrix Origin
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

package incrservice

import (
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

// GetAutoIncrementService get increment service from process level runtime
func GetAutoIncrementService(sid string) AutoIncrementService {
	v, ok := runtime.ServiceRuntime(sid).GetGlobalVariables(runtime.AutoIncrementService)
	if !ok {
		return nil
	}
	return v.(AutoIncrementService)

}

// SetAutoIncrementServiceByID set auto increment service instance into process level runtime.
func SetAutoIncrementServiceByID(
	service string,
	v AutoIncrementService,
) {
	runtime.ServiceRuntime(service).SetGlobalVariables(runtime.AutoIncrementService, v)
}

// GeneratedIDs describes the generated values in the first user-visible
// auto-increment column that generated any values in a batch.
// Both IDs are zero when the batch generated none.
type GeneratedIDs struct {
	First uint64
	Last  uint64
	// AllocationTimestamps records the oldest reservation used by each
	// generated column (zero-based vector index). Missing means unknown.
	AllocationTimestamps map[int]timestamp.Timestamp
}

func (g *GeneratedIDs) recordAllocation(index int, ts timestamp.Timestamp) {
	if !ts.IsEmpty() {
		if g.AllocationTimestamps == nil {
			g.AllocationTimestamps = make(map[int]timestamp.Timestamp)
		}
		g.AllocationTimestamps[index] = ts
	}
}

// AutoIncrementService provides data service for the columns of auto-increment.
// Each CN contains a service instance. Whenever a table containing an auto-increment
// column is created, the service internally creates a data cache for the auto-increment
// column to avoid updating the sequence values of these auto-increment columns each
// time data is inserted.
type AutoIncrementService interface {
	// UUID returns the uuid of this increment service, which comes from CN service.
	UUID() string
	// Create a separate transaction is used to create the cache service and insert records
	// into catalog.AutoIncrTableName before the transaction that created the table is committed.
	// When the transaction that created the table is rolled back, the corresponding records in
	// catalog.AutoIncrTableName are deleted.
	Create(ctx context.Context, tableID uint64, caches []AutoColumn, txn client.TxnOperator) error
	// Reset consists of delete+create, if keep is true, then the new self-incrementing column cache
	// will retain the value of the old cache
	Reset(ctx context.Context, oldTableID, newTableID uint64, keep bool, txn client.TxnOperator) error
	// Delete until the delete table transaction is committed, no operation is performed, only the
	// records to be deleted are recorded. When the delete table transaction is committed, the
	// delete operation is triggered.
	Delete(ctx context.Context, tableID uint64, txn client.TxnOperator) error
	// InsertValues inserts auto-column values, using a reset cache owned by txn when present.
	InsertValues(ctx context.Context, tableID uint64, autoIncrEpoch uint32, txn client.TxnOperator, vecs []*vector.Vector, rows int, estimate int64) (GeneratedIDs, error)
	// CurrentValue return current incr column value.
	CurrentValue(ctx context.Context, tableID uint64, col string) (uint64, error)
	// CurrentValueByIndex uses the ordinal from the caller's table definition,
	// which remains stable across INPLACE column renames.
	CurrentValueByIndex(ctx context.Context, tableID uint64, colIndex int) (uint64, error)
	// Reload reload auto increment cache.
	Reload(ctx context.Context, tableID uint64) error
	// SetOffset sets the offset of an auto-increment column and refreshes local cache.
	SetOffset(ctx context.Context, tableID uint64, colName string, offset uint64, txn client.TxnOperator) error
	// DiscardOffsetReset synchronously retires a transaction-private reset cache.
	DiscardOffsetReset(ctx context.Context, tableID uint64, txn client.TxnOperator) error
	// Close close the auto increment service
	Close()
	// GetLastAllocateTS gets the oldest allocation timestamp that can still
	// issue a value from the transaction-private or committed column cache.
	GetLastAllocateTS(ctx context.Context, tableID uint64, autoIncrEpoch uint32, txn client.TxnOperator, colName string) (timestamp.Timestamp, error)
}

// AutoColumnOffset is one transaction-owned reset. SetOffsets applies all
// offsets under one DDL transaction and publishes one replacement cache.
type AutoColumnOffset struct {
	ColName string
	Offset  uint64
}

func SupportsBatch(svc AutoIncrementService) bool {
	_, ok := svc.(interface {
		SetOffsets(context.Context, uint64, []AutoColumnOffset, client.TxnOperator) error
	})
	return ok
}

// SetOffsets uses the batch owner when available and retains compatibility
// with older service implementations and generated test doubles.
func SetOffsets(
	ctx context.Context,
	svc AutoIncrementService,
	tableID uint64,
	offsets []AutoColumnOffset,
	txn client.TxnOperator,
) error {
	if batch, ok := svc.(interface {
		SetOffsets(context.Context, uint64, []AutoColumnOffset, client.TxnOperator) error
	}); ok {
		return batch.SetOffsets(ctx, tableID, offsets, txn)
	}
	for _, offset := range offsets {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if err := svc.SetOffset(ctx, tableID, offset.ColName, offset.Offset, txn); err != nil {
			return err
		}
	}
	return nil
}

// RenameColumn reconciles the allocator identity for a rename when the
// concrete service supports it. The optional shape keeps planner test doubles
// source compatible while the production service performs the transactionally
// keyed update.
func RenameColumn(
	ctx context.Context,
	svc AutoIncrementService,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	txn client.TxnOperator,
) error {
	if renamer, ok := svc.(interface {
		RenameColumn(context.Context, uint64, string, string, int, client.TxnOperator) error
	}); ok {
		return renamer.RenameColumn(ctx, tableID, oldName, newName, colIndex, txn)
	}
	return nil
}

// CommitOffsetReset ends statement-level restore history when the concrete
// service supports generations. Older implementations remain source compatible.
func CommitOffsetReset(
	ctx context.Context,
	svc AutoIncrementService,
	tableID uint64,
	txn client.TxnOperator,
) error {
	if committer, ok := svc.(interface {
		CommitOffsetReset(context.Context, uint64, client.TxnOperator) error
	}); ok {
		return committer.CommitOffsetReset(ctx, tableID, txn)
	}
	return nil
}

// incrTableCache a cache containing auto-incremented columns of a table, an incrCache may
// contain multiple cacheItem, each cacheItem corresponds to a auto-incremented column.
//
// The cache of each column's auto-incrementing column is updated independently, without
// interfering with each other.
//
// The incrCache is created at table creation time and, by design, will be initialized by
// inserting multiple rows to catalog.AutoIncrTableName in the same transaction.
//
// A cacheItem will appear on any CN whenever a CN needs to insert a auto-incrementing
// value. The cacheItem on each CN uses its own independent transaction to modify the
// record corresponding to catalog.AutoIncrTableName to pre-apply a Range cache locally.
// Most of the values for each request for a auto-incrementing column on CN are allocated
// on the local cache until the local cache is allocated.
//
// Once the local cache has been allocated, a transaction needs to be started to go to
// the corresponding record of catalog.AutoIncrTableName and continue to allocate the next
// Range. we certainly don't want this to happen when the value actually needs to be allocated,
// as this would affect write performance.
//
// Each CacheItem will have a low-water alert, and when the margin of the locally cached Range
// falls below this realm, an asynchronous task will be started to advance the allocation of
// the next Range.
//
// In addition to passively assigning the next Range in advance, we are going to need to have
// the ability to actively assign it in advance. Each allocated Range has a size, if the
// allocated Range is not enough to meet the demand of one write, it will cause a delayed
// wait for a write process that needs to go to allocate multiple Ranges. So when the amount
// of data written at one time is particularly large, such as load, you need to actively tell
// the cacheItem the approximate amount of data to be written, to avoid the scenario of multiple
// allocations for one write.
type incrTableCache interface {
	table() uint64
	epoch() uint32
	acquire()
	release()
	retire()
	commit()
	columns() []AutoColumn
	insertAutoValues(ctx context.Context, tableID uint64, vecs []*vector.Vector, rows int, estimate int64) (GeneratedIDs, error)
	currentValue(ctx context.Context, tableID uint64, col string) (uint64, error)
	getLastAllocateTS(ctx context.Context, colName string) (timestamp.Timestamp, error)
	adjust(ctx context.Context, cols []AutoColumn) error
	close() error
}

type valueAllocator interface {
	allocate(ctx context.Context, tableID uint64, col string, count int, txnOp client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error)
	asyncAllocate(ctx context.Context, tableID uint64, col string, count int, txnOp client.TxnOperator, cb func(uint64, uint64, timestamp.Timestamp, error)) error
	allocateBatch(ctx context.Context, tableID uint64, col string, plan func(uint64, uint64) (uint64, error), txnOp client.TxnOperator) (timestamp.Timestamp, error)
	retainTable(tableID uint64)
	releaseTable(tableID uint64)
	tableBusy(tableID uint64) bool
	updateMinValue(ctx context.Context, tableID uint64, col string, minValue uint64, txnOp client.TxnOperator) error
	forceSetOffset(ctx context.Context, tableID uint64, col string, offset uint64, txnOp client.TxnOperator) error
	close()
}

// IncrValueStore is used to add and delete metadata records for auto-increment columns.
type IncrValueStore interface {
	// GetColumns return auto columns of table.
	GetColumns(ctx context.Context, tableID uint64, txnOp client.TxnOperator) ([]AutoColumn, error)
	// Create add metadata records into catalog.AutoIncrTableName.
	Create(ctx context.Context, tableID uint64, cols []AutoColumn, txnOp client.TxnOperator) error
	// Allocate reserves a range for the physical table ID. Like AllocateBatch
	// and UpdateMinValue, it must either operate on the counter before Delete
	// or return ErrTxnNeedRetryWithDefChanged when that generation is gone.
	Allocate(ctx context.Context, tableID uint64, col string, count int, txnOp client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error)
	// AllocateBatch computes and persists the final offset while holding the
	// same counter lock as Allocate. The planner receives the durable offset
	// and step and may be called again on transaction retry.
	AllocateBatch(ctx context.Context, tableID uint64, col string, plan func(uint64, uint64) (uint64, error), txnOp client.TxnOperator) (timestamp.Timestamp, error)
	// UpdateMinValue update auto column min value to specified value.
	UpdateMinValue(ctx context.Context, tableID uint64, col string, minValue uint64, txnOp client.TxnOperator) error
	// SetOffset updates the offset of an auto-increment column, only raising it when the new
	// value exceeds the current. If the current offset is already >= the new offset, this is a no-op.
	SetOffset(ctx context.Context, tableID uint64, colName string, offset uint64, txnOp client.TxnOperator) error
	// ForceSetOffset sets the offset of an auto-increment column to any value, bypassing
	// the monotonic guard. Only called during ALTER TABLE AUTO_INCREMENT which holds an
	// exclusive DDL lock, ensuring no concurrent inserts.
	ForceSetOffset(ctx context.Context, tableID uint64, colName string, offset uint64, txnOp client.TxnOperator) error
	// Delete removes metadata and waits for local visibility. A nonempty
	// timestamp on error identifies a committed delete; retry only its wait.
	Delete(ctx context.Context, tableID uint64, commitTS timestamp.Timestamp) (timestamp.Timestamp, error)
	// Close the store
	Close()
}

type autoColumnRenamer interface {
	RenameColumn(context.Context, uint64, string, string, int, client.TxnOperator) error
}

// AutoColumn model
type AutoColumn struct {
	TableID  uint64
	ColName  string
	ColIndex int
	// catalogName is the current SQL name when an INPLACE rename has left
	// the durable allocator key (ColName) unchanged.
	catalogName string
	Offset      uint64
	Step        uint64
	// epoch identifies the catalog generation that owns the range.
	// The SQL store validates it against mo_tables.extra_info.
	epoch uint32
	// isInternal is authoritative hidden fake-PK ownership from the table
	// definition, not inferred from a name supplied by a SQL-visible column.
	// A column named __mo_fake_pk_col that is user-visible is NOT internal.
	isInternal bool
	// Narrow integer columns reserve only generated values requested by an insert.
	onDemand bool
}

func (c AutoColumn) sqlName() string {
	if c.catalogName != "" {
		return c.catalogName
	}
	return c.ColName
}

// ValidateAutoColumnOffset rejects allocator offsets that cannot be represented
// by the destination AUTO_INCREMENT column type.
func ValidateAutoColumnOffset(ctx context.Context, typ types.T, offset uint64) error {
	var limit uint64
	switch typ {
	case types.T_uint8:
		limit = math.MaxUint8
	case types.T_uint16:
		limit = math.MaxUint16
	case types.T_uint32:
		limit = math.MaxUint32
	case types.T_uint64:
		return nil
	case types.T_int8:
		limit = math.MaxInt8
	case types.T_int16:
		limit = math.MaxInt16
	case types.T_int32:
		limit = math.MaxInt32
	case types.T_int64:
		limit = math.MaxInt64
	default:
		return nil
	}
	if offset <= limit {
		return nil
	}
	return moerr.NewOutOfRangef(
		ctx,
		typ.ToType().String(),
		"AUTO_INCREMENT value %d",
		offset,
	)
}

// GetAutoColumnFromDef gets all allocator-owned columns from a table definition,
// including internal hidden columns such as __mo_fake_pk_col.
func GetAutoColumnFromDef(def *plan.TableDef) []AutoColumn {
	return getAutoColumnsFromDef(def, func(*plan.ColDef) bool { return true })
}

// GetUserAutoColumnFromDef gets only SQL-visible AUTO_INCREMENT columns.
func GetUserAutoColumnFromDef(def *plan.TableDef) []AutoColumn {
	return getAutoColumnsFromDef(def, func(col *plan.ColDef) bool { return !col.Hidden })
}

// GetInternalAutoColumnFromDef gets allocator-owned hidden columns. User offset
// requests must not change these columns.
func GetInternalAutoColumnFromDef(def *plan.TableDef) []AutoColumn {
	return getAutoColumnsFromDef(def, func(col *plan.ColDef) bool { return col.Hidden })
}

func narrowAutoColumn(typ types.T) bool {
	switch typ {
	case types.T_int8, types.T_uint8, types.T_int16, types.T_uint16:
		return true
	default:
		return false
	}
}

func getAutoColumnsFromDef(def *plan.TableDef, include func(*plan.ColDef) bool) []AutoColumn {
	var cols []AutoColumn
	for i, col := range def.Cols {
		if col.Typ.AutoIncr && include(col) {
			cols = append(cols, AutoColumn{
				ColName:    sqlcompat.ToLower(col.Name),
				TableID:    def.TblId,
				Step:       1,
				Offset:     def.AutoIncrOffset,
				ColIndex:   i,
				isInternal: col.Hidden && col.Name == catalog.FakePrimaryKeyColName,
				onDemand:   narrowAutoColumn(types.T(col.Typ.Id)),
			})
		}
	}
	return cols
}
