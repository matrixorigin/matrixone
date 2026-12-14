// Copyright 2026 Matrix Origin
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

package iscp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	metricv2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

const (
	// Keep enough rows in one delta statement to amortize parsing, planning and
	// target-table joins. The SQL-size guard below remains the hard safety bound
	// for wide rows.
	materializedViewDeltaBatchRows = 32768
	materializedViewDeltaMaxSQL    = 8 << 20
)

var errMaterializedViewDeltaSQLTooLarge = moerr.NewInternalErrorNoCtx("materialized view delta SQL is too large")

func execMaterializedViewDeltaSQL(
	ctx context.Context,
	sql string,
	service string,
	txn client.TxnOperator,
) (executor.Result, error) {
	v, ok := moruntime.ServiceRuntime(service).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		panic("missing internal SQL executor")
	}

	// Every delta DML is a real statement in the refresh transaction. Advancing
	// the statement lifecycle merges the preceding DML's workspace writes before
	// the next UPDATE/INSERT scans the target. The generic ISCP executor keeps all
	// calls in one logical parent statement, which is only valid for sub-SQL and
	// can make successive missing-group inserts create duplicate target rows.
	opts := materializedViewDeltaExecOptions(txn)
	return v.(executor.SQLExecutor).Exec(ctx, sql, opts)
}

func materializedViewDeltaExecOptions(txn client.TxnOperator) executor.Options {
	return executor.Options{}.WithTxn(txn)
}

func decodeIncrementalDescription(encoded string) (*incrementalDescription, error) {
	return mvdefinition.DecodeIncremental(encoded)
}

func (c *MaterializedViewConsumer) consumeIncremental(ctx context.Context, r DataRetriever) (drained bool, err error) {
	desc, err := decodeIncrementalDescription(c.info.IncrementalSpec)
	if err != nil {
		return false, err
	}
	from, ok := r.(materializedViewFromBoundaryRetriever)
	if !ok {
		return false, moerr.NewInternalErrorNoCtx("materialized view retriever does not expose from boundary")
	}
	var insertRows, deleteRows int
	var operationErr error
	err = runTxnWithSqlContext(ctx, c.cnEngine, c.cnTxnClient, c.cnUUID,
		r.GetAccountID(), time.Hour, nil, nil,
		func(sqlproc *sqlexec.SqlProcess, _ any) (callbackErr error) {
			defer func() { operationErr = callbackErr }()
			sqlctx := sqlproc.SqlCtx
			d, loadErr := LoadMaterializedViewDefinition(sqlproc.GetContext(), c.cnEngine, sqlctx.GetService(), sqlctx.Txn(), c.info, true)
			if loadErr != nil {
				return loadErr
			}
			refreshCtx := mvdefinition.WithAuthority(sqlproc.GetContext(), d)
			runtimes, byTableID, err := c.materializedViewIncrementalRuntimes(refreshCtx, sqlctx.Txn(), desc)
			if err != nil {
				return err
			}
			// Markers are created and consumed in this transaction. All UNION
			// branches share the same state table and carry their branch ID in
			// the group key, so the boundary query runs at most once.
			var rebuild bool
			apply := func(runtime materializedViewIncrementalRuntime, rows []materializedViewChangeRow, deleting bool) error {
				rebuild = rebuild || runtime.desc.RebuildGroups(deleting)
				return applyMaterializedViewDeltaRows(refreshCtx, sqlctx.GetService(), sqlctx.Txn(), c.info, runtime.desc, runtime.sourceTypes, rows, deleting)
			}

			for {
				data := r.Next()
				if data == nil {
					break
				}
				if data.err != nil {
					drained = data.noMoreData
					data.Done()
					return data.err
				}
				if data.noMoreData && data.insertBatch == nil && data.deleteBatch == nil {
					drained = true
					data.Done()
					break
				}
				done := data.noMoreData
				processErr := func() error {
					defer data.Done()
					selected := runtimes
					if desc.Strategy == "union-all" {
						selected = byTableID[data.SourceTableID]
						if data.SourceTableID == 0 || len(selected) == 0 {
							return moerr.NewInternalErrorNoCtxf("materialized view UNION ALL received unknown source table %d", data.SourceTableID)
						}
					}
					columns := make(map[string]bool)
					for _, runtime := range selected {
						for _, column := range runtime.desc.SourceColumns {
							columns[strings.ToLower(column)] = true
						}
					}
					if err := visitMaterializedViewRows(refreshCtx, data.insertBatch, true, columns, materializedViewDeltaBatchRows, materializedViewDeltaMaxSQL, func(inserts []materializedViewChangeRow) error {
						insertRows += len(inserts)
						for _, runtime := range selected {
							if err := apply(runtime, inserts, false); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						return err
					}
					return visitMaterializedViewRows(refreshCtx, data.deleteBatch, false, nil, materializedViewDeltaBatchRows, materializedViewDeltaMaxSQL, func(deletes []materializedViewChangeRow) error {
						deleteRows += len(deletes)
						for _, runtime := range selected {
							if err := visitMaterializedViewDeletedRows(refreshCtx, runtime.reader, deletes, from.GetFromTS(), runtime.desc.SourceColumns,
								func(rows []materializedViewChangeRow) error { return apply(runtime, rows, true) }); err != nil {
								return err
							}
						}
						return nil
					})
				}()
				if processErr != nil {
					return processErr
				}
				if done {
					drained = true
					break
				}
			}
			boundary, ok := r.(iterationBoundaryRetriever)
			if !ok {
				return moerr.NewInternalErrorNoCtx("materialized view retriever does not expose iteration boundary")
			}
			if rebuild {
				if err = recomputeMaterializedViewAffectedGroups(refreshCtx, sqlctx.GetService(), sqlctx.Txn(), c.info, desc, boundary.GetToTS()); err != nil {
					return err
				}
			}
			return r.UpdateWatermark(refreshCtx, sqlctx.GetService(), sqlctx.Txn())
		})
	if err != nil {
		// A successful callback followed by a commit error has unknown publication
		// outcome. A failed rollback cannot authorize FORCE fallback either.
		joined, ok := err.(interface{ Unwrap() []error })
		if operationErr == nil || !errors.Is(err, operationErr) || ok && len(joined.Unwrap()) != 1 {
			err = &materializedViewNoFallback{error: err}
		}
	}
	if err == nil {
		metricv2.ISCPMaterializedViewRows.WithLabelValues("insert").Add(float64(insertRows))
		metricv2.ISCPMaterializedViewRows.WithLabelValues("delete").Add(float64(deleteRows))
	}
	return drained, err
}

type materializedViewIncrementalRuntime struct {
	desc        *incrementalDescription
	reader      engine.RowIDReader
	sourceTypes []*types.Type
}

func (c *MaterializedViewConsumer) materializedViewIncrementalRuntimes(
	ctx context.Context,
	txn client.TxnOperator,
	desc *incrementalDescription,
) ([]materializedViewIncrementalRuntime, map[uint64][]materializedViewIncrementalRuntime, error) {
	descriptions := materializedViewLeafDescriptions(desc)
	isUnion := desc != nil && desc.Strategy == "union-all"
	runtimes := make([]materializedViewIncrementalRuntime, 0, len(descriptions))
	byTableID := make(map[uint64][]materializedViewIncrementalRuntime)
	for _, branch := range descriptions {
		db, err := c.cnEngine.Database(ctx, branch.SourceDatabase, txn)
		if err != nil {
			return nil, nil, err
		}
		rel, err := db.Relation(ctx, branch.SourceTable, nil)
		if err != nil {
			return nil, nil, err
		}
		factory, ok := rel.(engine.RowIDReaderFactory)
		if !ok {
			return nil, nil, moerr.NewInternalErrorNoCtx("source relation does not support rowid lookup")
		}
		tableDef := rel.GetTableDef(ctx)
		if tableDef == nil {
			return nil, nil, moerr.NewInternalErrorNoCtx("source relation has no table definition")
		}
		sourceTypes, err := materializedViewSourceColumnTypes(tableDef, branch.SourceColumns)
		if err != nil {
			return nil, nil, err
		}
		runtime := materializedViewIncrementalRuntime{desc: branch, sourceTypes: sourceTypes}
		if isUnion {
			tableID := rel.GetTableID(ctx)
			// Repeated branches of a UNION read the same source history.
			if existing := byTableID[tableID]; len(existing) != 0 {
				runtime.reader = existing[0].reader
			} else {
				runtime.reader = factory.NewRowIDReader()
			}
			byTableID[tableID] = append(byTableID[tableID], runtime)
		} else {
			runtime.reader = factory.NewRowIDReader()
		}
		runtimes = append(runtimes, runtime)
	}
	return runtimes, byTableID, nil
}

// readMaterializedViewDeletedRows reads each row immediately before its own
// tombstone commit. Reading every delete at the iteration's fromTS is invalid
// when a row was inserted (or updated more than once) inside the same tail
// interval, because that row did not exist at fromTS yet.
func readMaterializedViewDeletedRows(
	ctx context.Context,
	reader engine.RowIDReader,
	deletes []materializedViewChangeRow,
	from types.TS,
	columns []string,
) ([][]any, error) {
	type snapshotGroup struct {
		indices []int
		rowids  []types.Rowid
	}
	groups := make(map[types.TS]*snapshotGroup)
	order := make([]types.TS, 0)
	for i := range deletes {
		snapshot := from
		if !deletes[i].CommitTS.IsEmpty() {
			snapshot = deletes[i].CommitTS.Prev()
		}
		group := groups[snapshot]
		if group == nil {
			group = &snapshotGroup{}
			groups[snapshot] = group
			order = append(order, snapshot)
		}
		group.indices = append(group.indices, i)
		group.rowids = append(group.rowids, deletes[i].RowID)
	}
	if len(deletes) > engine.MaxRowIDReadRows {
		return nil, engine.ErrRowIDReadLimit
	}
	budget := &engine.RowIDReadBudget{RemainingBytes: engine.MaxRowIDReadBytes}
	result := make([][]any, len(deletes))
	for _, snapshot := range order {
		group := groups[snapshot]
		rows, err := reader.ReadRowsByRowID(ctx, group.rowids, snapshot, columns, nil, budget)
		if err != nil {
			return nil, err
		}
		if len(rows) != len(group.indices) {
			return nil, moerr.NewInternalErrorNoCtxf("rowid lookup returned %d rows for %d deletes", len(rows), len(group.indices))
		}
		for i := range rows {
			result[group.indices[i]] = rows[i]
		}
	}
	return result, nil
}

// visitMaterializedViewDeletedRows applies each owned before-image chunk before
// reading the next one. Tombstone batches contain only row IDs and timestamps,
// so their size cannot predict how much historical payload a lookup will copy.
// Retry a budget-limited lookup with smaller chunks; a single oversized row
// remains a terminal error.
func visitMaterializedViewDeletedRows(
	ctx context.Context,
	reader engine.RowIDReader,
	deletes []materializedViewChangeRow,
	from types.TS,
	columns []string,
	visit func([]materializedViewChangeRow) error,
) error {
	if len(deletes) == 0 {
		return nil
	}
	oldRows, err := readMaterializedViewDeletedRows(ctx, reader, deletes, from, columns)
	if errors.Is(err, engine.ErrRowIDReadLimit) && len(deletes) > 1 {
		middle := len(deletes) / 2
		if err := visitMaterializedViewDeletedRows(ctx, reader, deletes[:middle], from, columns, visit); err != nil {
			return err
		}
		return visitMaterializedViewDeletedRows(ctx, reader, deletes[middle:], from, columns, visit)
	}
	if err != nil {
		return err
	}
	rows := make([]materializedViewChangeRow, len(oldRows))
	for i, old := range oldRows {
		if len(old) != len(columns) {
			return moerr.NewInternalErrorNoCtx("historical row column count changed")
		}
		values := make(map[string]any, len(old))
		for j, column := range columns {
			values[strings.ToLower(column)] = old[j]
		}
		rows[i].Values = values
	}
	return visit(rows)
}

func materializedViewSourceColumnTypes(tableDef *planpb.TableDef, columns []string) ([]*types.Type, error) {
	byName := make(map[string]*types.Type, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		if col.Hidden || strings.EqualFold(col.Name, catalog.Row_ID) {
			continue
		}
		typ := &types.Type{Oid: types.T(col.Typ.Id), Width: col.Typ.Width, Scale: col.Typ.Scale}
		// Delta rows carry the already-stored temporal value. Preserve its full
		// internal microsecond precision in the generated VALUES CTE even when a
		// relation or change-batch descriptor reports a lower scale. Casting a
		// value such as 12:34:59.9 to DATETIME(0) rounds it into the next minute
		// and makes date_trunc grouping diverge from a scan of the source table.
		// Values from genuinely lower-scale columns have already been rounded at
		// source-table write time, so widening this transport type is lossless.
		// typeswitch:partial DATE and YEAR have no fractional precision to widen.
		switch typ.Oid {
		case types.T_time, types.T_datetime, types.T_timestamp:
			typ.Scale = 6
		}
		byName[strings.ToLower(col.Name)] = typ
	}
	result := make([]*types.Type, len(columns))
	for i, column := range columns {
		result[i] = byName[strings.ToLower(column)]
		if result[i] == nil {
			return nil, moerr.NewInternalErrorNoCtxf("incremental expression references unknown column %q", column)
		}
	}
	return result, nil
}

// The change stream delivers inserts and before-images separately. Aggregate
// each batch in its native SQL type and apply the direction to the accumulated
// state. Negating a source value can overflow even when the final sum fits.
func applyMaterializedViewDeltaRows(
	ctx context.Context,
	service string,
	txn client.TxnOperator,
	info *ConsumerInfo,
	desc *incrementalDescription,
	sourceTypes []*types.Type,
	rows []materializedViewChangeRow,
	deleting bool,
) error {
	if len(rows) == 0 {
		return nil
	}
	source, err := materializedViewDeltaSourceCTE(ctx, desc, sourceTypes, rows)
	if err != nil && !errors.Is(err, errMaterializedViewDeltaSQLTooLarge) {
		return err
	}
	target := sqlquote.QualifiedIdent(info.DBName, info.TableName)
	state := sqlquote.QualifiedIdent(info.DBName, desc.StateTable)
	// Build only the small, source-independent SQL fragments up front.
	// Split before the first write, including DISTINCT and marker statements.
	var statements []string
	rebuild := desc.RebuildGroups(deleting)
	if rebuild {
		statements = append(statements, materializedViewAffectedGroupsSQL(desc, state))
	} else {
		statements = append(statements, materializedViewDeltaUpsertSQL(desc, target, deleting))
	}
	for _, agg := range desc.Aggregates {
		if agg.StateIndex > 0 {
			statements = append(statements, materializedViewDistinctDeltaStatements(desc, agg, state, target, deleting)...)
		}
	}
	for _, sql := range statements {
		if err == nil && len("WITH ")+len(source)+len(sql) <= materializedViewDeltaMaxSQL {
			continue
		}
		if len(rows) == 1 {
			return errMaterializedViewDeltaSQLTooLarge
		}
		middle := len(rows) / 2
		if err := applyMaterializedViewDeltaRows(ctx, service, txn, info, desc, sourceTypes, rows[:middle], deleting); err != nil {
			return err
		}
		return applyMaterializedViewDeltaRows(ctx, service, txn, info, desc, sourceTypes, rows[middle:], deleting)
	}
	for _, sql := range statements {
		if err := execMaterializedViewDeltaAndClose(ctx, "WITH "+source+sql, service, txn); err != nil {
			return err
		}
	}
	if !deleting {
		return nil
	}
	if materializedViewHasDistinctState(desc) {
		if err := execMaterializedViewDeltaAndClose(ctx, "DELETE FROM "+state+" WHERE ref_count <= 0", service, txn); err != nil {
			return err
		}
	}
	if rebuild {
		return nil
	}
	return execMaterializedViewDeltaAndClose(ctx, fmt.Sprintf("DELETE FROM %s WHERE %s <= 0", target, sqlquote.Ident(desc.RowCountColumn)), service, txn)
}

func materializedViewDeltaOperator(deleting bool) string {
	if deleting {
		return " - "
	}
	return " + "
}

// SUM and AVG (including DISTINCT) share the same accumulator semantics.
// Compute the visible value from the next sum and non-NULL count, never from
// a previously rounded average.
func materializedViewSumSets(agg incrementalAggregate, prefix, sumDelta, countDelta, op string) []string {
	sum := prefix + sqlquote.Ident(agg.StateSumColumn)
	count := prefix + sqlquote.Ident(agg.StateCountColumn)
	nextSum := "coalesce(" + sum + ",0)" + op + "coalesce(" + sumDelta + ",0)"
	nextCount := count + op + countDelta
	value := nextSum
	if agg.Kind == "avg" || agg.Kind == "avg_distinct" {
		value = "(" + nextSum + ") / (" + nextCount + ")"
	}
	return []string{
		prefix + sqlquote.Ident(agg.OutputColumn) + " = CASE WHEN " + nextCount + " = 0 THEN NULL ELSE " + value + " END",
		sum + " = " + nextSum,
		count + " = " + nextCount,
	}
}

func materializedViewDeltaUpsertSets(desc *incrementalDescription, deleting bool) []string {
	op := materializedViewDeltaOperator(deleting)
	sets := make([]string, 0, len(desc.Aggregates)*3+1)
	value := func(column string) string { return "VALUES(" + sqlquote.Ident(column) + ")" }
	for _, agg := range desc.Aggregates {
		out := sqlquote.Ident(agg.OutputColumn)
		switch agg.Kind {
		case "count_star", "count_column":
			sets = append(sets, out+" = "+out+op+value(agg.OutputColumn))
		case "sum", "avg":
			sets = append(sets, materializedViewSumSets(agg, "", value(agg.StateSumColumn), value(agg.StateCountColumn), op)...)
		case "min", "max":
			fn := "least"
			if agg.Kind == "max" {
				fn = "greatest"
			}
			sets = append(sets, fmt.Sprintf("%[1]s = CASE WHEN %[1]s IS NULL THEN %[2]s WHEN %[2]s IS NULL THEN %[1]s ELSE %[3]s(%[1]s,%[2]s) END", out, value(agg.OutputColumn), fn))
		}
	}
	rowCount := sqlquote.Ident(desc.RowCountColumn)
	return append(sets, rowCount+" = "+rowCount+op+value(desc.RowCountColumn))
}

func materializedViewHasDistinctState(desc *incrementalDescription) bool {
	if desc == nil || desc.StateTable == "" {
		return false
	}
	for _, leaf := range materializedViewLeafDescriptions(desc) {
		for _, agg := range leaf.Aggregates {
			if agg.StateIndex > 0 {
				return true
			}
		}
	}
	return false
}

func materializedViewLeafDescriptions(desc *incrementalDescription) []*incrementalDescription {
	if desc == nil {
		return nil
	}
	if desc.Strategy != "union-all" {
		return []*incrementalDescription{desc}
	}
	result := make([]*incrementalDescription, 0, len(desc.Branches))
	for _, branch := range desc.Branches {
		if branch.Description != nil {
			result = append(result, branch.Description)
		}
	}
	return result
}

func materializedViewSourceForBranch(info *ConsumerInfo, desc *incrementalDescription) ([]TableInfo, bool) {
	if info == nil || desc == nil {
		return nil, false
	}
	for _, source := range info.SourceTableInfos() {
		if strings.EqualFold(source.DBName, desc.SourceDatabase) && strings.EqualFold(source.TableName, desc.SourceTable) {
			return []TableInfo{source}, true
		}
	}
	return nil, false
}

func materializedViewGroupExpressions(desc *incrementalDescription) []string {
	groups := make([]string, len(desc.Groups))
	for i := range desc.Groups {
		groups[i] = desc.Groups[i].Expression
	}
	return groups
}

func materializedViewAffectedGroupsSQL(desc *incrementalDescription, state string) string {
	groups := materializedViewGroupExpressions(desc)
	where := ""
	if desc.Filter != "" {
		where = " WHERE (" + desc.Filter + ")"
	}
	return fmt.Sprintf(
		" INSERT INTO %s (aggregate_index,group_key,value_key,ref_count) SELECT 0,CAST(serial_full(%s) AS VARBINARY(65535)),CAST('' AS VARBINARY(65535)),1 FROM src AS %s%s GROUP BY %s ON DUPLICATE KEY UPDATE ref_count = ref_count",
		state, strings.Join(materializedViewGroupKeySQL(desc, groups), ","), sqlquote.Ident(desc.SourceAlias), where, strings.Join(groups, ","))
}

func recomputeMaterializedViewAffectedGroups(
	ctx context.Context,
	service string,
	txn client.TxnOperator,
	info *ConsumerInfo,
	desc *incrementalDescription,
	boundary types.TS,
) error {
	state := sqlquote.QualifiedIdent(info.DBName, desc.StateTable)
	target := sqlquote.QualifiedIdent(info.DBName, info.TableName)
	if err := execMaterializedViewDeltaAndClose(ctx,
		fmt.Sprintf("DELETE t FROM %s AS t JOIN %s AS s ON t.%s = s.group_key WHERE s.aggregate_index = 0",
			target, state, sqlquote.Ident(desc.GroupKeyColumn)), service, txn); err != nil {
		return err
	}
	refreshSQL, err := materializedViewRefreshAtSources(info.RefreshSQL, info.SourceTableInfos(), boundary)
	if err != nil {
		return err
	}
	targetColumns := append(append([]string(nil), info.Columns...), desc.StateColumns...)
	quoted := make([]string, len(targetColumns))
	selected := make([]string, len(targetColumns))
	for i := range targetColumns {
		quoted[i] = sqlquote.Ident(targetColumns[i])
		selected[i] = "r." + quoted[i]
	}
	insert := fmt.Sprintf(
		"INSERT INTO %s (%s) SELECT %s FROM (%s) AS r (%s) JOIN %s AS s ON r.%s = s.group_key WHERE s.aggregate_index = 0",
		target, strings.Join(quoted, ","), strings.Join(selected, ","), refreshSQL, strings.Join(quoted, ","), state, sqlquote.Ident(desc.GroupKeyColumn))
	if err = execMaterializedViewDeltaAndClose(ctx, insert, service, txn); err != nil {
		return err
	}
	return execMaterializedViewDeltaAndClose(ctx, "DELETE FROM "+state+" WHERE aggregate_index = 0", service, txn)
}

func materializedViewDistinctDeltaCTE(desc *incrementalDescription, agg incrementalAggregate) string {
	groups := materializedViewGroupExpressions(desc)
	where := fmt.Sprintf("(%s) IS NOT NULL", agg.InputExpression)
	if desc.Filter != "" {
		where = "(" + desc.Filter + ") AND " + where
	}
	return fmt.Sprintf(
		", distinct_delta AS (SELECT %d AS aggregate_index, CAST(serial_full(%s) AS VARBINARY(65535)) AS group_key, CAST(serial_full(%s) AS VARBINARY(65535)) AS value_key, min(%s) AS value_value, count(*) AS ref_delta FROM src AS %s WHERE %s GROUP BY %s,%s)",
		agg.StateIndex, strings.Join(materializedViewGroupKeySQL(desc, groups), ","), agg.InputExpression, agg.InputExpression,
		sqlquote.Ident(desc.SourceAlias), where, strings.Join(groups, ","), agg.InputExpression)
}

func materializedViewDistinctDeltaStatements(
	desc *incrementalDescription, agg incrementalAggregate, state, target string, deleting bool,
) []string {
	cte := materializedViewDistinctDeltaCTE(desc, agg)
	join := "s.aggregate_index = d.aggregate_index AND s.group_key = d.group_key AND s.value_key = d.value_key"
	var statements []string
	// Only transitions between zero and nonzero multiplicity affect the
	// visible aggregate. Evaluate them before updating the reference counts.
	if !desc.RebuildGroups(deleting) {
		transition := "s.aggregate_index IS NULL"
		if deleting {
			transition = "s.ref_count = d.ref_delta"
		}
		op := materializedViewDeltaOperator(deleting)
		out := "t." + sqlquote.Ident(agg.OutputColumn)
		sets := out + " = " + out + op + "d.value_delta"
		projection := "count(*) AS value_delta"
		if agg.Kind != "count_distinct" {
			projection += ", sum(d.value_value) AS value_sum_delta"
			sets = strings.Join(materializedViewSumSets(agg, "t.", "d.value_sum_delta", "d.value_delta", op), ",")
		}
		statements = append(statements, fmt.Sprintf(
			"%s, visible_delta AS (SELECT d.group_key, %s FROM distinct_delta AS d LEFT JOIN %s AS s ON %s WHERE %s GROUP BY d.group_key) UPDATE %s AS t JOIN visible_delta AS d ON t.%s = d.group_key SET %s",
			cte, projection, state, join, transition, target, sqlquote.Ident(desc.GroupKeyColumn), sets))
	}
	if deleting {
		return append(statements, fmt.Sprintf("%s UPDATE %s AS s JOIN distinct_delta AS d ON %s SET s.ref_count = s.ref_count - d.ref_delta", cte, state, join))
	}
	return append(statements, fmt.Sprintf(
		"%s INSERT INTO %s (aggregate_index,group_key,value_key,ref_count) SELECT aggregate_index,group_key,value_key,ref_delta FROM distinct_delta ON DUPLICATE KEY UPDATE ref_count = ref_count + VALUES(ref_count)",
		cte, state))
}

func rebuildMaterializedViewDistinctState(
	ctx context.Context,
	service string,
	txn client.TxnOperator,
	info *ConsumerInfo,
	desc *incrementalDescription,
	boundary types.TS,
) error {
	if !materializedViewHasDistinctState(desc) {
		return nil
	}
	state := sqlquote.QualifiedIdent(info.DBName, desc.StateTable)
	if err := execMaterializedViewDeltaAndClose(ctx, "DELETE FROM "+state+" WHERE aggregate_index > 0", service, txn); err != nil {
		return err
	}
	for _, leaf := range materializedViewLeafDescriptions(desc) {
		sources, found := materializedViewSourceForBranch(info, leaf)
		if !found {
			return mvdefinition.Invalid("materialized view source %s.%s is missing", leaf.SourceDatabase, leaf.SourceTable)
		}
		groups := materializedViewGroupExpressions(leaf)
		groupKey := materializedViewGroupKeySQL(leaf, groups)
		sourceSQL := sqlquote.QualifiedIdent(leaf.SourceDatabase, leaf.SourceTable)
		for _, agg := range leaf.Aggregates {
			if agg.StateIndex == 0 {
				continue
			}
			where := fmt.Sprintf("(%s) IS NOT NULL", agg.InputExpression)
			if leaf.Filter != "" {
				where = "(" + leaf.Filter + ") AND " + where
			}
			query := fmt.Sprintf(
				"SELECT %d, CAST(serial_full(%s) AS VARBINARY(65535)), CAST(serial_full(%s) AS VARBINARY(65535)), count(*) FROM %s AS %s WHERE %s GROUP BY %s,%s",
				agg.StateIndex,
				strings.Join(groupKey, ","),
				agg.InputExpression,
				sourceSQL,
				sqlquote.Ident(leaf.SourceAlias),
				where,
				strings.Join(groups, ","),
				agg.InputExpression,
			)
			atBoundary, err := materializedViewRefreshAtSources(query, sources, boundary)
			if err != nil {
				return err
			}
			insert := fmt.Sprintf("INSERT INTO %s (aggregate_index,group_key,value_key,ref_count) %s", state, atBoundary)
			if err = execMaterializedViewDeltaAndClose(ctx, insert, service, txn); err != nil {
				return err
			}
		}
	}
	return nil
}

func execMaterializedViewDeltaAndClose(
	ctx context.Context,
	sql string,
	service string,
	txn client.TxnOperator,
) error {
	res, err := execMaterializedViewDeltaSQL(ctx, sql, service, txn)
	if err == nil {
		res.Close()
	}
	return err
}

func materializedViewDeltaUpsertSQL(desc *incrementalDescription, target string, deleting bool) string {
	projection := make([]string, 0, len(desc.Groups)+len(desc.Aggregates)*2+1)
	groups := materializedViewGroupExpressions(desc)
	for i, group := range groups {
		projection = append(projection, group+" AS "+materializedViewDeltaGroupAlias(i))
	}
	projection = append(projection, "count(*) AS __mo_row_delta")
	for i, agg := range desc.Aggregates {
		countAlias := materializedViewDeltaCountAlias(i)
		sumAlias := materializedViewDeltaSumAlias(i)
		switch agg.Kind {
		case "count_star":
			projection = append(projection, "count(*) AS "+countAlias)
		case "count_column":
			projection = append(projection, "count("+agg.InputExpression+") AS "+countAlias)
		case "sum", "avg":
			projection = append(projection, "sum("+agg.InputExpression+") AS "+sumAlias, "count("+agg.InputExpression+") AS "+countAlias)
		case "min", "max":
			projection = append(projection, agg.Kind+"("+agg.InputExpression+") AS "+sumAlias)
		}
	}
	where := ""
	if desc.Filter != "" {
		where = " WHERE (" + desc.Filter + ")"
	}
	columns, values := materializedViewDeltaInsertProjection(desc, "d")
	return fmt.Sprintf(", delta AS (SELECT %s FROM src AS %s%s GROUP BY %s) INSERT INTO %s (%s) SELECT %s FROM delta AS d ON DUPLICATE KEY UPDATE %s",
		strings.Join(projection, ","), sqlquote.Ident(desc.SourceAlias), where, strings.Join(groups, ","),
		target, strings.Join(columns, ","), strings.Join(values, ","), strings.Join(materializedViewDeltaUpsertSets(desc, deleting), ","))
}

func materializedViewDeltaSourceCTE(
	ctx context.Context,
	desc *incrementalDescription,
	sourceTypes []*types.Type,
	rows []materializedViewChangeRow,
) (string, error) {
	values := make([]byte, 0, len(rows)*128)
	for i, row := range rows {
		if i > 0 {
			values = append(values, ',')
		}
		values = append(values, "ROW("...)
		for colIdx, column := range desc.SourceColumns {
			if colIdx > 0 {
				values = append(values, ',')
			}
			value, exists := row.Values[strings.ToLower(column)]
			if !exists {
				return "", moerr.NewInternalErrorNoCtxf("incremental row is missing column %q", column)
			}
			// VALUES determines a common column type before the outer SELECT is
			// evaluated. In particular, mixing an integral-looking float literal
			// with a typed NULL can corrupt the inferred value. Cast every cell at
			// the VALUES boundary so delta arithmetic sees the source type.
			values = append(values, "CAST("...)
			var err error
			values, err = convertColIntoSql(ctx, value, sourceTypes[colIdx], values)
			if err != nil {
				return "", err
			}
			values = append(values, " AS "...)
			values = append(values, materializedViewDeltaSQLType(sourceTypes[colIdx])...)
			values = append(values, ')')
		}
		values = append(values, ')')
	}
	columns := make([]string, 0, len(desc.SourceColumns))
	for i, column := range desc.SourceColumns {
		columns = append(columns, fmt.Sprintf("CAST(column_%d AS %s) AS %s", i, materializedViewDeltaSQLType(sourceTypes[i]), sqlquote.Ident(column)))
	}
	cte := fmt.Sprintf("src AS (SELECT %s FROM (VALUES %s) AS __mo_mv_values)", strings.Join(columns, ","), string(values))
	if len(cte) > materializedViewDeltaMaxSQL {
		return "", errMaterializedViewDeltaSQLTooLarge
	}
	return cte, nil
}

func materializedViewDeltaSQLType(typ *types.Type) string {
	// typeswitch:partial DATE and YEAR need no scale suffix; DescString handles them.
	switch typ.Oid {
	case types.T_time, types.T_datetime, types.T_timestamp:
		return fmt.Sprintf("%s(%d)", typ.Oid.String(), typ.Scale)
	default:
		return typ.DescString()
	}
}

func materializedViewDeltaGroupAlias(i int) string { return fmt.Sprintf("__mo_g_%d", i) }
func materializedViewDeltaCountAlias(i int) string { return fmt.Sprintf("__mo_a_%d_count", i) }
func materializedViewDeltaSumAlias(i int) string   { return fmt.Sprintf("__mo_a_%d_sum", i) }

func materializedViewDeltaInsertProjection(desc *incrementalDescription, deltaAlias string) ([]string, []string) {
	columns := make([]string, 0, len(desc.Groups)+len(desc.Aggregates)*3+1)
	values := make([]string, 0, cap(columns))
	for i, group := range desc.Groups {
		columns = append(columns, sqlquote.Ident(group.OutputColumn))
		values = append(values, deltaAlias+"."+materializedViewDeltaGroupAlias(i))
	}
	groupArgs := make([]string, len(desc.Groups))
	for i := range desc.Groups {
		groupArgs[i] = deltaAlias + "." + materializedViewDeltaGroupAlias(i)
	}
	columns = append(columns, sqlquote.Ident(desc.GroupKeyColumn))
	groupArgs = materializedViewGroupKeySQL(desc, groupArgs)
	values = append(values, "serial_full("+strings.Join(groupArgs, ",")+")")
	for i, agg := range desc.Aggregates {
		countDelta := deltaAlias + "." + materializedViewDeltaCountAlias(i)
		sumDelta := deltaAlias + "." + materializedViewDeltaSumAlias(i)
		columns = append(columns, sqlquote.Ident(agg.OutputColumn))
		switch agg.Kind {
		case "count_star", "count_column":
			values = append(values, countDelta)
		case "sum", "avg":
			value := sumDelta
			if agg.Kind == "avg" {
				value = fmt.Sprintf("CASE WHEN %s = 0 THEN NULL ELSE %s / %s END", countDelta, sumDelta, countDelta)
			}
			columns = append(columns, sqlquote.Ident(agg.StateSumColumn), sqlquote.Ident(agg.StateCountColumn))
			values = append(values, value, sumDelta, countDelta)
		case "min", "max":
			values = append(values, sumDelta)
		case "count_distinct":
			values = append(values, "CAST(0 AS BIGINT)")
		case "sum_distinct", "avg_distinct":
			// The exact visible delta is applied after the ordinary group
			// upsert. New groups therefore start with neutral hidden state;
			// applying the 0-to-1 transitions below initializes the output
			// without double-counting the batch.
			values = append(values, "NULL")
			columns = append(columns, sqlquote.Ident(agg.StateSumColumn), sqlquote.Ident(agg.StateCountColumn))
			values = append(values, "NULL", "CAST(0 AS BIGINT)")
		}
	}
	columns = append(columns, sqlquote.Ident(desc.RowCountColumn))
	values = append(values, deltaAlias+".__mo_row_delta")
	return columns, values
}

func materializedViewGroupKeySQL(desc *incrementalDescription, groups []string) []string {
	result := make([]string, 0, len(groups)+1)
	if desc != nil && desc.BranchID > 0 {
		result = append(result, fmt.Sprint(desc.BranchID))
	}
	return append(result, groups...)
}
