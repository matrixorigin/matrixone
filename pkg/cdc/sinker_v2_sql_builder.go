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

package cdc

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/changebatch"
)

// CDCStatementBuilder constructs SQL statements for CDC sink operations.
//
// Design Principles:
// - Stateless: Statements and target session decisions are scoped to each batch
// - Reusable: Can be shared across multiple sinkers
// - Testable: Easy to unit test in isolation
// - Efficient: Minimizes allocations through buffer reuse
//
// The builder handles:
// - INSERT statements from snapshot/tail data
// - DELETE statements with single or composite primary keys
// - SQL size limits (splits large statements into multiple)
// - All MatrixOne data types serialization
type CDCStatementBuilder struct {
	// Column types of the columns replicated by INSERT/REPLACE statements
	// (excluding internal columns like __mo_rowid and generated columns,
	// which the target computes from the replicated base columns).
	insertColTypes []*types.Type
	// Non-finite FLOAT/DOUBLE are admitted only for MatrixOne non-key
	// inserts in generated-source mappings. These slots share the projected statement column order.
	insertAllowNonFinite []bool
	enumColumns          []cdcEnumColumn
	enumZeroDonor        string

	// insertColSrcIdx maps each replicated column slot to its vector position
	// in a source ChangesHandle data batch (where non-__mo_rowid hidden columns
	// such as __mo_cpkey_col remain in tableDef.Cols order and __mo_rowid is
	// stripped). Rows are extracted through this projection, so hidden and
	// omitted generated columns occupy batch positions without being decoded:
	// some admissible generated payloads (geometry) have no extractor case, and
	// their values never reach the SQL anyway.
	insertColSrcIdx []int

	// Primary key information
	pkColTypes []*types.Type
	isSinglePK bool

	// Immutable statement fragments. The timestamp comment is call-local.
	insertStem   []byte
	insertSuffix []byte
	deleteStem   []byte

	// Only the MatrixOne upsert path needs a physical float correction.
	// These positions refer to the projected INSERT row, never the source layout.
	exactFloatSlots []int
	exactPKSlots    []int
	exactColumns    []string
	exactTable      string
	exactKeyColumns string

	// SQL size limit
	maxSQLSize uint64
}

type cdcEnumColumn struct {
	index int
	count int
}

// cdcTargetInsertUsesReplace is shared by guarded admission and the SQL
// builder so a newly admitted generated target cannot reach a destructive
// REPLACE path. A fully writable target keeps the original index policy.
func cdcTargetInsertUsesReplace(tableDef *plan.TableDef, copyColumns []bool) (bool, error) {
	useReplace := false
	for i, indexDef := range tableDef.Indexes {
		if indexDef == nil {
			return false, moerr.NewInternalErrorNoCtx(fmt.Sprintf("index %d is nil", i))
		}
		useReplace = useReplace || indexDef.Unique
	}
	if useReplace && slices.Contains(copyColumns, false) {
		return false, moerr.NewNotSupportedNoCtx("CDC cannot safely replay generated target columns with REPLACE; pre-create an ordinary writable target")
	}
	return useReplace, nil
}

// NewCDCStatementBuilder creates a new SQL statement builder for a specific table
func NewCDCStatementBuilder(
	dbName, tableName string,
	tableDef *plan.TableDef,
	maxSQLSize uint64,
	isMO bool,
	contract *CDCTargetGenerationContract,
) (*CDCStatementBuilder, error) {
	if tableDef == nil {
		return nil, moerr.NewInternalErrorNoCtx("tableDef is required")
	}
	if contract == nil {
		return nil, moerr.NewInternalErrorNoCtx("generation contract is required: run the target admission verify first")
	}
	b := &CDCStatementBuilder{
		maxSQLSize: maxSQLSize,
	}
	qualifiedTable := quoteSQLIdentifier(dbName) + "." + quoteSQLIdentifier(tableName)
	insertColNames := make([]string, 0, len(tableDef.Cols))
	visibleCols := 0
	batchIdx := 0

	// Extract column types (excluding internal/hidden columns). The admission-
	// captured generation contract owns the per-visible-column fate: a
	// contract-copied column is replicated with its source materialized value
	// (an ordinary writable target, including a source-generated slot whose
	// value the sinker must keep), while a contract-omitted column is a proven
	// compatible generated target column computed by the target and never named
	// in INSERT or the upsert assignments, and its batch vector is never
	// decoded either. Track batchIdx separately from visibleCols because
	// ChangesHandle strips __mo_rowid while keeping non-rowid hidden columns
	// (e.g. __mo_cpkey_col before newly added tail columns) in batch.Vecs.
	for i, col := range tableDef.Cols {
		if col == nil {
			return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf("column %d is nil", i))
		}
		if col.Name == "" {
			return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf("column %d has an empty name", i))
		}
		if changebatch.IsRowID(col) {
			continue
		}
		srcBatchIdx := batchIdx
		batchIdx++
		if _, ok := catalog.InternalColumns[col.Name]; ok || col.Hidden {
			continue
		}
		visibleIdx := visibleCols
		if visibleIdx >= len(contract.Copy) {
			return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf(
				"generation contract has %d columns for table %q; expected at least %d",
				len(contract.Copy), tableName, visibleIdx+1))
		}
		visibleCols++
		if !contract.Copy[visibleIdx] {
			continue
		}
		if types.T(col.Typ.Id) == types.T_enum {
			if err := col.Typ.ValidateCollation(); err != nil {
				return nil, err
			}
			members, err := types.DecodeEnumMembers(col.Typ.Enumvalues, col.Typ.GetEnumEncoding())
			if err != nil {
				return nil, err
			}
			b.enumColumns = append(b.enumColumns, cdcEnumColumn{index: len(b.insertColTypes), count: len(members)})
		}
		b.insertColTypes = append(b.insertColTypes, &types.Type{
			Oid:   types.T(col.Typ.Id),
			Width: col.Typ.Width,
			Scale: col.Typ.Scale,
		})
		b.insertColSrcIdx = append(b.insertColSrcIdx, srcBatchIdx)
		insertColNames = append(insertColNames, col.Name)
	}
	if visibleCols == 0 {
		return nil, moerr.NewInternalErrorNoCtx("tableDef has no visible columns")
	}
	if len(b.insertColTypes) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("tableDef has no insertable columns: every visible column is generated")
	}
	if len(b.enumColumns) > 0 {
		donor := "__mo_cdc_enum_zero"
		if strings.EqualFold(tableName, donor) {
			donor += "_1"
		}
		b.enumZeroDonor = quoteSQLIdentifier(dbName) + "." + quoteSQLIdentifier(donor)
	}

	// Extract primary key information
	if tableDef.Pkey == nil || len(tableDef.Pkey.Names) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("primary key metadata is required")
	}
	pkColNames := make([]string, 0, len(tableDef.Pkey.Names))
	for _, pkName := range tableDef.Pkey.Names {
		if pkName == "" {
			return nil, moerr.NewInternalErrorNoCtx("primary key column name is empty")
		}
		idx, ok := tableDef.Name2ColIndex[pkName]
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf("primary key column %q has no column mapping", pkName))
		}
		if idx < 0 || int64(idx) >= int64(len(tableDef.Cols)) {
			return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf("primary key column %q has invalid column index %d", pkName, idx))
		}
		col := tableDef.Cols[int(idx)]
		if col == nil || col.Name != pkName {
			return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf("primary key column %q mapping does not match column metadata", pkName))
		}
		if _, internal := catalog.InternalColumns[col.Name]; internal {
			// __mo_fake_pk_col is an engine-only placeholder for tables without a
			// user-visible row identity. It is omitted from sink INSERT values and
			// cannot safely support DELETE predicates or idempotent snapshot replay,
			// so fail closed instead of emitting SQL that can lose or duplicate rows.
			return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf("primary key column %q is internal", pkName))
		}
		pkColNames = append(pkColNames, pkName)
		b.pkColTypes = append(b.pkColTypes, &types.Type{
			Oid:   types.T(col.Typ.Id),
			Width: col.Typ.Width,
			Scale: col.Typ.Scale,
		})
	}
	b.isSinglePK = len(pkColNames) == 1

	// Replaying a recomputed primary key through REPLACE is not safe:
	// its delete side can cascade to target-only children, while ODKU
	// cannot assign dependencies of the generated key. Fail closed until
	// a non-destructive upsert contract is supported. A copied generated
	// source key remains an ordinary writable key on the target.
	for _, name := range pkColNames {
		if !slices.Contains(insertColNames, name) {
			return nil, moerr.NewNotSupportedNoCtxf("CDC cannot safely replay generated target primary key %q; pre-create an ordinary writable primary key", name)
		}
	}

	useReplace, err := cdcTargetInsertUsesReplace(tableDef, contract.Copy[:visibleCols])
	if err != nil {
		return nil, err
	}
	keyColumns := make(map[string]struct{}, len(pkColNames))
	for _, name := range pkColNames {
		keyColumns[name] = struct{}{}
	}
	for _, indexDef := range tableDef.Indexes {
		if indexDef.Unique {
			for _, name := range indexDef.Parts {
				keyColumns[catalog.ResolveAlias(name)] = struct{}{}
			}
		}
	}

	quotedColumns := make([]string, len(insertColNames))
	hasGeneratedSource := CDCSourceHasGeneratedColumn(tableDef.Cols)
	b.insertAllowNonFinite = make([]bool, len(insertColNames))
	for i, name := range insertColNames {
		quotedColumns[i] = quoteSQLIdentifier(name)
		_, isKey := keyColumns[name]
		b.insertAllowNonFinite[i] = isMO && hasGeneratedSource && !isKey
	}
	columnList := " (" + strings.Join(quotedColumns, ",") + ") VALUES "
	if useReplace {
		b.insertStem = []byte("REPLACE INTO " + qualifiedTable + columnList)
		b.insertSuffix = []byte(";")
	} else {
		b.insertStem = []byte("INSERT INTO " + qualifiedTable + columnList)
		b.insertSuffix = buildUpsertSuffix(insertColNames)
		if isMO && hasGeneratedSource {
			for i, typ := range b.insertColTypes {
				if b.insertAllowNonFinite[i] && typ.Oid.IsFloat() && !typ.Oid.IsLowPrecisionFloat() {
					b.exactFloatSlots = append(b.exactFloatSlots, i)
				}
			}
			if len(b.exactFloatSlots) != 0 {
				b.exactTable = qualifiedTable
				b.exactColumns = quotedColumns
				b.exactKeyColumns = buildPKColumnList(pkColNames)
				for _, name := range pkColNames {
					for i, insertName := range insertColNames {
						if insertName == name {
							b.exactPKSlots = append(b.exactPKSlots, i)
							break
						}
					}
				}
				if len(b.exactPKSlots) != len(pkColNames) {
					return nil, moerr.NewInternalErrorNoCtx("CDC upsert lacks a projected primary key")
				}
			}
		}
	}
	b.deleteStem = []byte("DELETE FROM " + qualifiedTable + " WHERE " + buildPKColumnList(pkColNames) + " IN (")

	return b, nil
}

func quoteSQLIdentifier(raw string) string {
	return "`" + strings.ReplaceAll(raw, "`", "``") + "`"
}

func buildUpsertSuffix(colNames []string) []byte {
	suffix := make([]byte, 0, 32*len(colNames)+len(" ON DUPLICATE KEY UPDATE ")+1)
	suffix = append(suffix, " ON DUPLICATE KEY UPDATE "...)
	for i, name := range colNames {
		if i > 0 {
			suffix = append(suffix, ',')
		}
		quoted := quoteSQLIdentifier(name)
		suffix = append(suffix, quoted...)
		suffix = append(suffix, "=VALUES("...)
		suffix = append(suffix, quoted...)
		suffix = append(suffix, ')')
	}
	return append(suffix, ';')
}

func buildPKColumnList(names []string) string {
	if len(names) == 1 {
		return quoteSQLIdentifier(names[0])
	}
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = quoteSQLIdentifier(name)
	}
	return "(" + strings.Join(quoted, ",") + ")"
}

type statementAssembler struct {
	ctx       context.Context
	prefix    []byte
	separator []byte
	suffix    []byte
	limit     uint64
	current   []byte
	completed [][]byte
	hasRows   bool
}

// A small payload-sized floor avoids repeated slice growth for statements near
// the common small limit without returning to maxSQLSize-sized allocations.
const initialStatementCapacity = 256

func newStatementAssembler(ctx context.Context, prefix, suffix []byte, limit uint64) *statementAssembler {
	return &statementAssembler{ctx: ctx, prefix: prefix, separator: []byte(","), suffix: suffix, limit: limit}
}

func fitsWithin(limit uint64, lengths ...int) bool {
	remaining := limit
	for _, length := range lengths {
		if length < 0 || uint64(length) > remaining {
			return false
		}
		remaining -= uint64(length)
	}
	return true
}

func checkedTotalLength(lengths ...int) (int, bool) {
	total := 0
	for _, length := range lengths {
		if length < 0 || length > int(^uint(0)>>1)-total {
			return 0, false
		}
		total += length
	}
	return total, true
}

func (a *statementAssembler) appendRow(rowSQL []byte) error {
	// A row must fit in a fresh complete statement independently of preceding rows.
	if !fitsWithin(a.limit, v2SQLBufReserved, len(a.prefix), len(rowSQL), len(a.suffix)) {
		return moerr.NewInternalError(a.ctx,
			fmt.Sprintf("single row too large for max SQL size: row=%d bytes, max=%d bytes", len(rowSQL), a.limit))
	}

	if a.hasRows && !fitsWithin(a.limit, len(a.current), len(a.separator), len(rowSQL), len(a.suffix)) {
		a.flush()
	}
	if !a.hasRows {
		capacity, ok := checkedTotalLength(v2SQLBufReserved, len(a.prefix), len(rowSQL), len(a.suffix))
		if !ok {
			return moerr.NewInternalError(a.ctx, "SQL statement length exceeds platform capacity")
		}
		if capacity < initialStatementCapacity && a.limit >= initialStatementCapacity {
			capacity = initialStatementCapacity
		}
		a.current = make([]byte, v2SQLBufReserved, capacity)
		a.current = append(a.current, a.prefix...)
	} else {
		a.current = append(a.current, a.separator...)
	}
	a.current = append(a.current, rowSQL...)
	a.hasRows = true
	return nil
}

func (a *statementAssembler) flush() {
	if !a.hasRows {
		return
	}
	a.current = append(a.current, a.suffix...)
	a.completed = append(a.completed, a.current)
	a.current = nil
	a.hasRows = false
}

func (a *statementAssembler) finish() [][]byte {
	a.flush()
	return a.completed
}

// BuildInsertSQL constructs INSERT SQL statements from a batch
//
// Returns multiple SQL statements if the batch is too large to fit in one statement.
// Each returned []byte has 5-byte header reserved for mysql driver.
//
// Format:
//
//	/* [fromTs, toTs) */ INSERT INTO `db`.`table` VALUES (row1),(row2),...
//	ON DUPLICATE KEY UPDATE `col1`=VALUES(`col1`),...;
func (b *CDCStatementBuilder) BuildInsertSQL(
	ctx context.Context,
	bat *batch.Batch,
	fromTs, toTs types.TS,
	strictEnumZero func(context.Context) (bool, error),
) ([][]byte, error) {
	if bat == nil || bat.RowCount() == 0 {
		return nil, nil
	}
	return b.buildInsertSQL(ctx, newBatchRowIterator(bat, b.insertColSrcIdx), fromTs, toTs, strictEnumZero)
}

// buildAtomicInsertSQL constructs bounded INSERT statements from the ordered,
// deduplicated rows in an AtomicBatch. It intentionally does not iterate
// AtomicBatch.Batches: a tail range can contain one source batch per commit
// timestamp, and processing those independently would turn one sink command
// back into one SQL statement per timestamp.
func (b *CDCStatementBuilder) buildAtomicInsertSQL(
	ctx context.Context,
	bat *AtomicBatch,
	fromTs, toTs types.TS,
	strictEnumZero func(context.Context) (bool, error),
) ([][]byte, error) {
	if bat == nil || bat.RowCount() == 0 {
		return nil, nil
	}
	return b.buildInsertSQL(ctx, bat.GetProjectedRowIterator(b.insertColSrcIdx), fromTs, toTs, strictEnumZero)
}

func (b *CDCStatementBuilder) buildInsertSQL(
	ctx context.Context,
	iter RowIterator,
	fromTs, toTs types.TS,
	strictEnumZero func(context.Context) (bool, error),
) ([][]byte, error) {
	defer iter.Close()

	prefix := b.buildInsertPrefix(fromTs, toTs)
	assembler := newStatementAssembler(ctx, prefix, b.insertSuffix, b.maxSQLSize)
	var donorAssembler *statementAssembler
	finishDonor := func() {
		if donorAssembler != nil {
			assembler.completed = append(assembler.completed, donorAssembler.finish()...)
			donorAssembler = nil
		}
	}

	// One correction UPDATE covers a bounded ordered group, rather than
	// fragmenting every insert row. The group includes later non-sensitive
	// rows so repeated keys cannot revive an earlier physical value.
	var repairs []cdcFloatRepairRow
	var repairBytes uint64
	fixedRepairBytes := b.exactFloatRepairFixedSize()
	fitsRepair := func(cost uint64) bool {
		remaining := b.maxSQLSize
		for _, n := range []uint64{v2SQLBufReserved, fixedRepairBytes, repairBytes, cost} {
			if n > remaining {
				return false
			}
			remaining -= n
		}
		return true
	}
	flushRepairs := func() error {
		if len(repairs) == 0 {
			return nil
		}
		// All owning upserts, including strict ENUM donors, must execute
		// before the correction and before any later input row.
		finishDonor()
		assembler.flush()
		correction := newStatementAssembler(ctx, nil, nil, b.maxSQLSize)
		if err := correction.appendRow(b.renderExactFloatRepair(repairs)); err != nil {
			return err
		}
		assembler.completed = append(assembler.completed, correction.finish()...)
		clear(repairs)
		repairs = repairs[:0]
		repairBytes = 0
		return nil
	}

	// Rows are extracted through the column projection, so only replicated
	// slots are decoded and dropped generated payloads are never touched.
	row := make([]any, len(b.insertColTypes))
	modeKnown, useDonor := false, false
	for iter.Next() {
		if err := iter.Row(ctx, row); err != nil {
			return nil, err
		}

		zero := false
		for _, col := range b.enumColumns {
			if row[col.index] == nil {
				continue
			}
			ordinal, ok := row[col.index].(types.Enum)
			if !ok || int(ordinal) > col.count {
				return nil, moerr.NewInvalidInputf(ctx, "invalid stored ENUM ordinal in column %d", col.index)
			}
			zero = zero || ordinal == 0
		}
		if zero && !modeKnown {
			if strictEnumZero == nil {
				return nil, moerr.NewInternalError(ctx, "target SQL mode is required for ENUM zero")
			}
			var err error
			useDonor, err = strictEnumZero(ctx)
			if err != nil {
				return nil, err
			}
			modeKnown = true
		}
		zero = zero && useDonor
		rowSQL, err := b.formatInsertRow(ctx, row, zero)
		if err != nil {
			return nil, err
		}
		repair, err := b.makeExactFloatRepairRow(ctx, row, len(repairs) > 0)
		if err != nil {
			return nil, err
		}
		if repair != nil {
			if len(repairs) >= cdcFloatRepairMaxRows || !fitsRepair(repair.size) {
				if err = flushRepairs(); err != nil {
					return nil, err
				}
				// A non-sensitive row only matters as a last-write
				// blocker for an earlier correction in the same group.
				if !repair.sensitive {
					repair = nil
				}
			}
			if repair != nil && !fitsRepair(repair.size) {
				return nil, moerr.NewInternalError(ctx, "CDC float correction row exceeds max SQL size")
			}
		}
		if zero {
			// MySQL strict mode rejects a literal zero. A typed temporary
			// donor keeps the stored error member without relaxing the target
			// session's validation for other columns. Execute all operations on
			// the same connection and within the current sink transaction.
			assembler.flush()
			donor := b.enumZeroDonor
			if donorAssembler == nil {
				donorPrefix := []byte("DROP TEMPORARY TABLE IF EXISTS " + donor + ";CREATE TEMPORARY TABLE " + donor +
					" (id INT PRIMARY KEY,v ENUM('sentinel') NOT NULL);INSERT IGNORE INTO " + donor + " VALUES (1,0);")
				donorAssembler = newStatementAssembler(ctx, donorPrefix, []byte("DROP TEMPORARY TABLE "+donor+";"), b.maxSQLSize)
				donorAssembler.separator = nil
			}
			statement := append([]byte(nil), bytes.TrimSuffix(prefix, []byte("VALUES "))...)
			statement = append(statement, "SELECT "...)
			statement = append(statement, rowSQL...)
			statement = append(statement, " FROM "...)
			statement = append(statement, donor...)
			statement = append(statement, " WHERE 1=1"...)
			statement = append(statement, b.insertSuffix...)
			if err = donorAssembler.appendRow(statement); err != nil {
				return nil, err
			}
		} else {
			finishDonor()
			if err = assembler.appendRow(rowSQL); err != nil {
				return nil, err
			}
		}
		if repair != nil {
			repairs = append(repairs, *repair)
			repairBytes += repair.size
		}
	}
	if err := flushRepairs(); err != nil {
		return nil, err
	}
	finishDonor()
	return assembler.finish(), nil
}

// exactFloatLiteral returns a typed representation only where SQL equality
// can conflate physically distinct stored values. Ordinary ODKU semantics are
// deliberately unchanged (signed zeros/NaNs and scaled FLOAT compare equal).
func exactFloatLiteral(value any, typ *types.Type) string {
	switch v := value.(type) {
	case float32:
		if v == 0 || math.IsNaN(float64(v)) || typ.Scale > 0 {
			return fmt.Sprintf("bit_cast(unhex('%x') AS FLOAT)", types.EncodeFloat32(&v))
		}
	case float64:
		if v == 0 || math.IsNaN(v) {
			return fmt.Sprintf("bit_cast(unhex('%x') AS DOUBLE)", types.EncodeFloat64(&v))
		}
	}
	return ""
}

// Bound both packet size and the number of CASE branches independently.
// This is a work-count bound, not a required number of rows per statement.
const cdcFloatRepairMaxRows = 256

type cdcFloatRepairRow struct {
	key       string
	keyTuple  string
	literals  []string // aligned with exactFloatSlots; empty retains target value
	guard     string
	size      uint64
	sensitive bool
}

// makeExactFloatRepairRow materializes only owned SQL text. Before the first
// sensitive row there is no correction to block. After it, include later
// ordinary rows so the last SQL-equal primary key wins even across source
// commit timestamps, collation aliases and packet splits.
func (b *CDCStatementBuilder) makeExactFloatRepairRow(ctx context.Context, row []any, includeOrdinary bool) (*cdcFloatRepairRow, error) {
	if len(b.exactFloatSlots) == 0 {
		return nil, nil
	}
	r := &cdcFloatRepairRow{literals: make([]string, len(b.exactFloatSlots))}
	var guard strings.Builder
	for i, slot := range b.exactFloatSlots {
		lit := exactFloatLiteral(row[slot], b.insertColTypes[slot])
		r.literals[i] = lit
		if lit == "" {
			continue
		}
		if r.sensitive {
			guard.WriteString(" OR ")
		}
		r.sensitive = true
		guard.WriteString("NOT (SERIAL(" + b.exactColumns[slot] + ") <=> SERIAL(" + lit + "))")
	}
	if !r.sensitive && !includeOrdinary {
		return nil, nil
	}
	if r.sensitive {
		r.guard = "(" + guard.String() + ")"
	} else {
		r.guard = "FALSE"
	}

	// Use the same ordered composite-key literal and SQL predicate as the
	// existing CDC DELETE. No omitted generated columns are decoded.
	var key strings.Builder
	key.WriteByte('(')
	for i, slot := range b.exactPKSlots {
		if i != 0 {
			key.WriteByte(',')
		}
		value, err := convertColIntoSql(ctx, row[slot], b.insertColTypes[slot], nil, false)
		if err != nil {
			return nil, err
		}
		key.Write(value)
	}
	key.WriteByte(')')
	r.keyTuple = key.String()
	r.key = b.exactKeyColumns + " IN (" + r.keyTuple + ")"

	arm := uint64(len(" WHEN ") + len(r.key) + len(" THEN "))
	r.size = arm + uint64(len(r.guard))
	if r.sensitive {
		r.size += uint64(len(r.keyTuple) + 1) // include a conservative separator
	}
	for i, slot := range b.exactFloatSlots {
		value := r.literals[i]
		if value == "" {
			value = b.exactColumns[slot]
		}
		r.size += arm + uint64(len(value))
	}
	return r, nil
}

// exactFloatRepairFixedSize accounts for all non-row SQL fragments. Row
// contributions include every CASE arm and the WHERE guard. Both this bound
// and statementAssembler's final actual packet check are applied.
func (b *CDCStatementBuilder) exactFloatRepairFixedSize() uint64 {
	n := uint64(len("UPDATE ") + len(b.exactTable) + len(" SET ") + len(" WHERE ") + len(b.exactKeyColumns) + len(" IN () AND CASE ELSE FALSE END;"))
	f := 0
	for i, name := range b.exactColumns {
		if i > 0 {
			n++
		}
		n += uint64(len(name) + 1)
		if f < len(b.exactFloatSlots) && b.exactFloatSlots[f] == i {
			n += uint64(len("CASE ELSE ") + len(name) + len(" END"))
			f++
		} else {
			n += uint64(len(name))
		}
	}
	return n
}

// renderExactFloatRepair updates the final row image after successful upserts.
// CASE arms run in reverse input order, including ordinary rows as blockers;
// the last SQL-equal key wins even when encoded key spellings differ. The
// WHERE selects only final rows whose physical SERIAL values differ. Explicit
// self-assignments retain all other copied columns (notably destination-only
// ON UPDATE timestamps). Omitted generated columns are never named.
func (b *CDCStatementBuilder) renderExactFloatRepair(rows []cdcFloatRepairRow) []byte {
	var sql strings.Builder
	sql.WriteString("UPDATE " + b.exactTable + " SET ")
	f := 0
	for i, name := range b.exactColumns {
		if i != 0 {
			sql.WriteByte(',')
		}
		sql.WriteString(name + "=")
		if f >= len(b.exactFloatSlots) || b.exactFloatSlots[f] != i {
			sql.WriteString(name)
			continue
		}
		sql.WriteString("CASE")
		for j := len(rows) - 1; j >= 0; j-- {
			value := rows[j].literals[f]
			if value == "" {
				value = name
			}
			sql.WriteString(" WHEN " + rows[j].key + " THEN " + value)
		}
		sql.WriteString(" ELSE " + name + " END")
		f++
	}
	// A standalone primary-key IN predicate preserves the existing
	// point/range pruning opportunity even when the row-specific guard
	// contains CASE branches.
	sql.WriteString(" WHERE " + b.exactKeyColumns + " IN (")
	first := true
	for _, row := range rows {
		if !row.sensitive {
			continue
		}
		if !first {
			sql.WriteByte(',')
		}
		first = false
		sql.WriteString(row.keyTuple)
	}
	sql.WriteString(") AND CASE")
	for j := len(rows) - 1; j >= 0; j-- {
		sql.WriteString(" WHEN " + rows[j].key + " THEN " + rows[j].guard)
	}
	sql.WriteString(" ELSE FALSE END;")
	return []byte(sql.String())
}

// batchRowIterator walks a snapshot batch through the builder's column
// projection: srcIdx maps each replicated row slot to its source vector, so
// generated columns are skipped without ever being decoded.
type batchRowIterator struct {
	bat    *batch.Batch
	offset int
	srcIdx []int
}

func newBatchRowIterator(bat *batch.Batch, srcIdx []int) *batchRowIterator {
	// A snapshot always requires an explicit mapping, even when it is empty.
	if srcIdx == nil {
		srcIdx = []int{}
	}
	return &batchRowIterator{bat: bat, offset: -1, srcIdx: srcIdx}
}

func (iter *batchRowIterator) Next() bool {
	iter.offset++
	return iter.offset < iter.bat.RowCount()
}

func (iter *batchRowIterator) Row(ctx context.Context, row []any) error {
	return changebatch.ReadRow(ctx, iter.bat, iter.offset, row, iter.srcIdx)
}

func (iter *batchRowIterator) Close() {}

// BuildDeleteSQL constructs DELETE SQL statements from atomic batches
//
// Returns multiple SQL statements if the batch is too large.
// Single and composite keys use the same row-value IN syntax on both sinks.
func (b *CDCStatementBuilder) BuildDeleteSQL(
	ctx context.Context,
	atmBatch *AtomicBatch,
	fromTs, toTs types.TS,
) ([][]byte, error) {
	if atmBatch == nil || atmBatch.RowCount() == 0 {
		return nil, nil
	}

	prefix := b.buildDeletePrefix(fromTs, toTs)
	assembler := newStatementAssembler(ctx, prefix, []byte(");"), b.maxSQLSize)

	// Get row iterator
	iter := atmBatch.GetRowIterator()
	defer iter.Close()

	pkRow := make([]any, 1) // AtomicBatch stores PK as one scalar or packed tuple.
	for iter.Next() {
		if err := iter.Row(ctx, pkRow); err != nil {
			return nil, err
		}

		// Convert PK to SQL format
		rowSQL, err := b.formatDeleteRow(ctx, pkRow[0])
		if err != nil {
			return nil, err
		}

		if err = assembler.appendRow(rowSQL); err != nil {
			return nil, err
		}
	}
	return assembler.finish(), nil
}

// buildInsertPrefix builds the INSERT statement prefix with timestamp comment
func (b *CDCStatementBuilder) buildInsertPrefix(fromTs, toTs types.TS) []byte {
	tsComment := fmt.Sprintf("/* [%s, %s) */ ", fromTs.ToString(), toTs.ToString())
	prefix := make([]byte, 0, len(tsComment)+len(b.insertStem))
	prefix = append(prefix, tsComment...)
	return append(prefix, b.insertStem...)
}

// buildDeletePrefix builds the DELETE statement prefix with timestamp comment
func (b *CDCStatementBuilder) buildDeletePrefix(fromTs, toTs types.TS) []byte {
	tsComment := fmt.Sprintf("/* [%s, %s) */ ", fromTs.ToString(), toTs.ToString())
	prefix := make([]byte, 0, len(tsComment)+len(b.deleteStem))
	prefix = append(prefix, tsComment...)
	return append(prefix, b.deleteStem...)
}

// formatInsertRow formats a row for INSERT statement: (val1,val2,...)
// row already carries only the replicated slots, in statement column order:
// the projection has dropped generated columns at extraction time.
func (b *CDCStatementBuilder) formatInsertRow(ctx context.Context, row []any, zeroDonor bool) ([]byte, error) {
	buf := make([]byte, 0, 256) // Estimated row size
	if !zeroDonor {
		buf = append(buf, '(')
	}

	for i, val := range row {
		if i > 0 {
			buf = append(buf, ',')
		}

		if zeroDonor && b.insertColTypes[i].Oid == types.T_enum && val != nil && val.(types.Enum) == 0 {
			buf = append(buf, 'v')
			continue
		}
		var err error
		buf, err = convertColIntoSql(ctx, val, b.insertColTypes[i], buf, b.insertAllowNonFinite[i])
		if err != nil {
			return nil, err
		}
	}

	if !zeroDonor {
		buf = append(buf, ')')
	}
	return buf, nil
}

// formatDeleteRow formats a primary key value for DELETE statement
//
// For single PK: (val)
// For composite PK: (val1,val2,...)
func (b *CDCStatementBuilder) formatDeleteRow(ctx context.Context, pkValue any) ([]byte, error) {
	buf := make([]byte, 0, 128)

	if b.isSinglePK {
		// Single PK: (value)
		buf = append(buf, '(')
		var err error
		buf, err = convertColIntoSql(ctx, pkValue, b.pkColTypes[0], buf, false)
		if err != nil {
			return nil, err
		}
		buf = append(buf, ')')
		return buf, nil
	}

	// Composite PK: unpack tuple
	pkBytes, ok := pkValue.([]byte)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf("composite PK must be []byte, got %T", pkValue))
	}

	pkTuple, _, err := types.UnpackWithSchema(pkBytes)
	if err != nil {
		return nil, err
	}

	if len(pkTuple) != len(b.pkColTypes) {
		return nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf("PK tuple length mismatch: expected %d, got %d",
			len(b.pkColTypes), len(pkTuple)))
	}

	buf = append(buf, '(')
	for i, val := range pkTuple {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf, err = convertColIntoSql(ctx, val, b.pkColTypes[i], buf, false)
		if err != nil {
			return nil, err
		}
	}
	buf = append(buf, ')')

	return buf, nil
}

// EstimateInsertRowSize estimates the SQL size needed for one row
// Used to determine batch sizing
func (b *CDCStatementBuilder) EstimateInsertRowSize() int {
	// Conservative estimate: 50 bytes per column on average
	return len(b.insertColTypes) * 50
}

// EstimateDeleteRowSize estimates the SQL size needed for one delete condition
func (b *CDCStatementBuilder) EstimateDeleteRowSize() int {
	if b.isSinglePK {
		return 50 // (value)
	}
	// (val1,val2,...)
	return len(b.pkColTypes) * 50
}
