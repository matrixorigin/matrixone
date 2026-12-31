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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

// AutoIncrementOptions are the statement-scoped AUTO_INCREMENT controls.
//
// The allocator owns globally disjoint ranges of the underlying unit-step
// sequence.  These options only select the values in that range which belong
// to the current session's series; they must never mutate AutoColumn.Step or
// any shared cache state.
type AutoIncrementOptions struct {
	Increment uint64
	Offset    uint64
}

func (o AutoIncrementOptions) isDefault() bool {
	return o.Increment == 1 && o.Offset == 1
}

// IsDefault reports whether the normalized options select the ordinary
// unit-step series. It is exported for remote-protocol compatibility checks;
// callers should normalize values before relying on the result.
func (o AutoIncrementOptions) IsDefault() bool {
	return o.isDefault()
}

// NormalizeAutoIncrementOptions applies the same safe defaults used by the
// frontend variables.  A zero value can occur for old remote process payloads
// and background processes which have no session resolver.  MySQL ignores an
// offset greater than the increment, so use the default residue in that case.
func NormalizeAutoIncrementOptions(increment, offset uint64) AutoIncrementOptions {
	if increment == 0 {
		increment = 1
	}
	if offset == 0 || offset > increment {
		offset = 1
	}
	return AutoIncrementOptions{Increment: increment, Offset: offset}
}

type autoIncrementOptionsKey struct{}

// WithAutoIncrementOptions attaches statement-scoped AUTO_INCREMENT
// semantics to the execution context.  Keeping this state in context avoids
// widening the public service interface and therefore keeps existing remote
// and test implementations source-compatible.
func WithAutoIncrementOptions(ctx context.Context, increment, offset uint64) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, autoIncrementOptionsKey{}, NormalizeAutoIncrementOptions(increment, offset))
}

func AutoIncrementOptionsFromContext(ctx context.Context) AutoIncrementOptions {
	if ctx != nil {
		if options, ok := ctx.Value(autoIncrementOptionsKey{}).(AutoIncrementOptions); ok {
			return NormalizeAutoIncrementOptions(options.Increment, options.Offset)
		}
	}
	return NormalizeAutoIncrementOptions(1, 1)
}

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
	InsertValues(ctx context.Context, tableID uint64, autoIncrEpoch uint32, txn client.TxnOperator, vecs []*vector.Vector, rows int, estimate int64) (uint64, error)
	// CurrentValue return current incr column value.
	CurrentValue(ctx context.Context, tableID uint64, colIndex int) (uint64, error)
	// Reload reload auto increment cache.
	Reload(ctx context.Context, tableID uint64) error
	// SetOffset sets the offset of an auto-increment column identified by its stable
	// ordinal and refreshes local cache. colName is for diagnostics.
	SetOffset(ctx context.Context, tableID uint64, colIndex int, colName string, offset uint64, txn client.TxnOperator) error
	// DiscardOffsetReset synchronously retires a transaction-private reset cache.
	DiscardOffsetReset(ctx context.Context, tableID uint64, txn client.TxnOperator) error
	// Close close the auto increment service
	Close()
	// ReloadForPKRetry invalidates only the expected committed allocation
	// generation. False preserves transaction-private CREATE/ALTER state unchanged.
	ReloadForPKRetry(ctx context.Context, tableID uint64, expectedEpoch uint32, txn client.TxnOperator) (bool, error)
	// GetLastAllocateTS gets the oldest allocation timestamp that can still
	// issue a value from the transaction-private or committed column cache.
	GetLastAllocateTS(ctx context.Context, tableID uint64, autoIncrEpoch uint32, txn client.TxnOperator, colIndex int) (timestamp.Timestamp, error)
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
// Planner estimates can trigger one configured cache range in advance, but cannot
// determine the size of a durable reservation. Actual batch demand can request a
// larger range through the existing column-cache allocation path.
type incrTableCache interface {
	table() uint64
	epoch() uint32
	acquire()
	release()
	retire()
	commit()
	columns() []AutoColumn
	insertAutoValues(ctx context.Context, tableID uint64, vecs []*vector.Vector, rows int, estimate int64) (uint64, error)
	currentValue(ctx context.Context, tableID uint64, colIndex int, store IncrValueStore) (uint64, error)
	getLastAllocateTS(ctx context.Context, colIndex int) (timestamp.Timestamp, error)
	adjust(ctx context.Context, cols []AutoColumn) error
	close() error
}

// offsetPlan computes a nondecreasing durable watermark while the store owns
// the allocator row lock. Implementations may retry the plan.
type offsetPlan = func(current, step uint64) (uint64, error)

type valueAllocator interface {
	allocatePlanned(ctx context.Context, tableID uint64, col string, plan offsetPlan, txnOp client.TxnOperator) error
	allocate(ctx context.Context, tableID uint64, col string, count int, txnOp client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error)
	asyncAllocate(ctx context.Context, tableID uint64, col string, count int, txnOp client.TxnOperator, cb func(uint64, uint64, timestamp.Timestamp, error)) error
	updateMinValue(ctx context.Context, tableID uint64, col string, minValue uint64, txnOp client.TxnOperator) error
	forceSetOffset(ctx context.Context, tableID uint64, colIndex int, colName string, offset uint64, txnOp client.TxnOperator) error
	close()
}

// IncrValueStore is used to add and delete metadata records for auto-increment columns.
type IncrValueStore interface {
	// GetColumns return auto columns of table.
	GetColumns(ctx context.Context, tableID uint64, txnOp client.TxnOperator) ([]AutoColumn, error)
	// GetColumnValue observes fresh offset/step without reserving IDs or reading table policy.
	GetColumnValue(ctx context.Context, tableID uint64, colName string, txnOp client.TxnOperator) (uint64, uint64, error)
	// Create add metadata records into catalog.AutoIncrTableName.
	Create(ctx context.Context, tableID uint64, cols []AutoColumn, txnOp client.TxnOperator) error
	// Allocate reserves a range [from, to) for an auto-increment column.
	// A wrapped upper bound includes the final value (to minus the column
	// step in uint64 arithmetic). A successful result with both bounds equal
	// to MaxUint64 means the store was already exhausted.
	Allocate(ctx context.Context, tableID uint64, col string, count int, txnOp client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error)
	// AllocatePlanned advances the allocator atomically after computing its next
	// watermark from the locked current offset, without a speculative suffix.
	AllocatePlanned(ctx context.Context, tableID uint64, col string, plan offsetPlan, txnOp client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error)
	// UpdateMinValue update auto column min value to specified value.
	UpdateMinValue(ctx context.Context, tableID uint64, col string, minValue uint64, txnOp client.TxnOperator) error
	// SetOffset updates the offset of an auto-increment column, only raising it when the new
	// value exceeds the current. If the current offset is already >= the new offset, this is a no-op.
	SetOffset(ctx context.Context, tableID uint64, colName string, offset uint64, txnOp client.TxnOperator) error
	// ForceSetOffset sets the offset of an auto-increment column to any
	// value, bypassing the monotonic guard. Only called during ALTER TABLE AUTO_INCREMENT
	// which holds an exclusive DDL lock, ensuring no concurrent inserts.
	ForceSetOffset(ctx context.Context, tableID uint64, colIndex int, colName string, offset uint64, txnOp client.TxnOperator) error
	// Delete remove metadata records from catalog.AutoIncrTableName.
	Delete(ctx context.Context, tableID uint64) error
	// Close the store
	Close()
}

// AutoColumn model
type AutoColumn struct {
	TableID  uint64
	ColName  string
	ColIndex int
	Offset   uint64
	Step     uint64
	// CacheSize is projected from the table's SchemaExtra, not stored in the allocator row.
	CacheSize uint64
	// isInternal is authoritative hidden fake-PK ownership from the table
	// definition, not inferred from a name supplied by a SQL-visible column.
	isInternal bool
	// narrow identifies user-visible TINYINT/SMALLINT allocator columns.
	// Their default reservation is demand-only, not a 10000-ID block.
	narrow bool
	// reserved has the values that an earlier cache of the column reserved and did
	// not use, or is nil.
	reserved *ranges
}

// ValidateAutoColumnOffset rejects allocator offsets that cannot be represented
// by the destination AUTO_INCREMENT column type.
func ValidateAutoColumnOffset(ctx context.Context, typ types.Type, offset uint64) error {
	var limit uint64
	switch typ.Oid {
	case types.T_uint8:
		limit = math.MaxUint8
	case types.T_uint16:
		limit = math.MaxUint16
	case types.T_uint32:
		limit = math.MaxUint32
		if typ.IsMediumInt() {
			limit = 1<<24 - 1
		}
	case types.T_uint64:
		return nil
	case types.T_int8:
		limit = math.MaxInt8
	case types.T_int16:
		limit = math.MaxInt16
	case types.T_int32:
		limit = math.MaxInt32
		if typ.IsMediumInt() {
			limit = 1<<23 - 1
		}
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
		typ.String(),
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

func (c AutoColumn) demandOnly() bool {
	return c.CacheSize == 1 || c.defaultNarrowDemand()
}

func (c AutoColumn) defaultNarrowDemand() bool {
	return c.CacheSize == 0 && c.narrow && !c.isInternal
}

func narrowAutoColumn(oid types.T) bool {
	switch oid {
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
				ColName:    col.Name,
				TableID:    def.TblId,
				Step:       1,
				Offset:     def.AutoIncrOffset,
				ColIndex:   i,
				CacheSize:  def.AutoIdCache,
				isInternal: col.Hidden && col.Name == catalog.FakePrimaryKeyColName,
				narrow:     !col.Hidden && narrowAutoColumn(types.T(col.Typ.Id)),
			})
		}
	}
	return cols
}
