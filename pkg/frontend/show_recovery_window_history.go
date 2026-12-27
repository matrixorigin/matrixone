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

package frontend

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
)

type recoveryPolicy struct {
	tableRecoveryWindow
	start, end int64
	objects    map[uint64]bool
}

type recoveryTableName struct {
	account   uint32
	db, table string
}

type recoveryTableIdentity struct {
	database, physical, logical uint64
}

type recoveryTableChange struct {
	at    types.TS
	table recoveryTableIdentity // a zero identity denotes a delete
}

func searchPitrTableWindows(
	ctx context.Context, ses *Session, bh BackgroundExec,
	accountName, dbName, tableName string, opAccount uint32, records []tableRecoveryWindow,
) (map[[3]string][]pitrItem, error) {
	op := backgroundExecTxnOperator(bh)
	if op == nil {
		return nil, moerr.NewInternalError(ctx, "recovery window requires a catalog transaction")
	}
	asOf := min(time.Now().UnixNano(), op.SnapshotTS().PhysicalTime-1)
	now := time.Unix(0, asOf).UTC()
	policies := make(map[uint32][]recoveryPolicy)
	earliest := asOf
	byID := make(map[string]map[uint64]bool)

	for _, record := range records {
		if accountName == ses.GetTenantName() && record.accountID != opAccount {
			continue
		}
		lower, err := databranchutils.PitrRetentionLowerBound(now, int(record.pitrValue), record.pitrUnit)
		if err != nil {
			return nil, err
		}
		start := max(lower, record.createTime+1)
		end := asOf
		if record.pitrStatus == 0 {
			end = min(end, record.pitrStatusChangedTime)
		}
		if start > end {
			continue
		}
		policy := recoveryPolicy{tableRecoveryWindow: record, start: start, end: end}
		if record.level == "database" || record.level == "table" {
			policy.objects = make(map[uint64]bool)
			byID[record.policyID] = policy.objects
		}
		policies[record.accountID] = append(policies[record.accountID], policy)
		earliest = min(earliest, start)
	}
	if len(policies) == 0 {
		return nil, nil
	}

	ctx = defines.AttachAccountId(ctx, sysAccountID)
	accounts := make([]string, 0, len(policies))
	for id := range policies {
		accounts = append(accounts, strconv.FormatUint(uint64(id), 10))
	}
	seed, err := seedRecoveryTables(ctx, bh, earliest, accounts, dbName, tableName)
	if err != nil {
		return nil, err
	}
	changes := make(map[recoveryTableName][]recoveryTableChange)
	if earliest < asOf {
		storage := ses.GetTxnHandler().GetStorage()
		_, _, rel, err := storage.GetRelationById(ctx, op, catalog.MO_TABLES_ID)
		if err != nil {
			return nil, err
		}
		excludedKinds := append(hiddenIndexTableKinds(), catalog.SystemPartitionRel, catalog.SystemGraphRel)
		err = visitRecoveryChanges(ctx, ses, rel, earliest, asOf, func(data, deletes *batch.Batch) error {
			return appendRecoveryTableChanges(ctx, changes, data, deletes, policies, dbName, tableName, excludedKinds)
		})
		if err != nil {
			return nil, err
		}
	}

	if len(changes) > 0 && len(byID) > 0 {
		if err := collectRecoveryBindings(ctx, ses, bh, earliest, asOf, accounts, byID); err != nil {
			return nil, err
		}
	}

	return buildRecoveryWindows(ses, accountName, earliest, asOf, policies, seed, changes), nil
}

func visitRecoveryChanges(ctx context.Context, ses *Session, rel engine.Relation, earliest, asOf int64, visit func(data, deletes *batch.Batch) error) error {
	if earliest < asOf {
		ctx = engine.WithCollectChangesPreserveAllVersions(ctx)
		ctx = engine.WithCollectChangesDebugLabel(ctx, "show-recovery-window")
		start := types.BuildTS(earliest, 0)
		mp := ses.GetMemPool()
		handle, err := rel.CollectChanges(ctx, start.Next(), types.BuildTS(asOf, 0), false, mp)
		if err != nil {
			return err
		}
		if handle != nil {
			defer handle.Close()
			for {
				data, deletes, _, err := handle.Next(ctx, mp)
				if err == nil && data == nil && deletes == nil {
					break
				}
				if err == nil {
					err = visit(data, deletes)
				}
				if data != nil {
					data.Clean(mp)
				}
				if deletes != nil {
					deletes.Clean(mp)
				}
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func buildRecoveryWindows(
	ses *Session, accountName string, earliest, asOf int64, policies map[uint32][]recoveryPolicy,
	seed map[recoveryTableName]recoveryTableIdentity, changes map[recoveryTableName][]recoveryTableChange,
) map[[3]string][]pitrItem {
	result := make(map[[3]string][]pitrItem)
	for name := range seed {
		if _, ok := changes[name]; !ok {
			changes[name] = nil
		}
	}
	for name, events := range changes {
		key := [3]string{accountName, name.db, name.table}
		active, start := seed[name], earliest
		for _, event := range groupRecoveryTableChanges(events) {
			if event.table == active {
				continue
			}
			// RESTORE uses a physical timestamp with logical component zero.
			// A commit at (n, L>0) becomes visible at physical n+1.
			next := event.at.Physical()
			if event.at.Logical() != 0 {
				next++
			}
			result[key] = appendRecoveryPolicyWindows(result[key], name, active, start, next-1, policies[name.account], ses.GetTimeZone())
			active, start = event.table, next
		}
		result[key] = appendRecoveryPolicyWindows(result[key], name, active, start, asOf, policies[name.account], ses.GetTimeZone())
		if len(result[key]) == 0 {
			delete(result, key)
		}
	}
	return result
}

// A replacement changes the current obj_id but not the policy UUID. Seed
// bindings at the same lower bound as mo_tables and include every subsequent
// physical generation. Explicit DROP/recreate never shares a policy UUID.
func collectRecoveryBindings(ctx context.Context, ses *Session, bh BackgroundExec, start, end int64, accounts []string, byID map[string]map[uint64]bool) error {
	rows, err := getStringColsList(ctx, bh, fmt.Sprintf(
		"select pitr_id, cast(obj_id as varchar(20)) from mo_catalog.mo_pitr {MO_TS = %d} where account_id in (%s) and level in ('database','table')", start, strings.Join(accounts, ",")), 0, 1)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if objects := byID[row[0]]; objects != nil {
			obj, err := strconv.ParseUint(row[1], 10, 64)
			if err != nil {
				return err
			}
			objects[obj] = true
		}
	}
	return collectPitrVersions(ctx, ses, bh, start, end, byID)
}

func collectPitrVersions(ctx context.Context, ses *Session, bh BackgroundExec, start, end int64, byID map[string]map[uint64]bool) error {
	rel, err := colexec.GetNewRelation(ses.GetTxnHandler().GetStorage(), catalog.MO_CATALOG, catalog.MO_PITR, backgroundExecTxnOperator(bh), ctx)
	if err != nil {
		return err
	}
	return visitRecoveryChanges(ctx, ses, rel, start, end, func(data, _ *batch.Batch) error {
		if data != nil {
			ids := vector.MustFixedColWithTypeCheck[types.Uuid](data.Vecs[logtail.ColPitrId])
			objects := vector.MustFixedColWithTypeCheck[uint64](data.Vecs[logtail.ColPitrObjId])
			for i, id := range ids {
				if bindings := byID[id.String()]; bindings != nil {
					bindings[objects[i]] = true
				}
			}
		}
		return nil
	})
}

func seedRecoveryTables(
	ctx context.Context, bh BackgroundExec, earliest int64, accounts []string, dbName, tableName string,
) (map[recoveryTableName]recoveryTableIdentity, error) {
	query := fmt.Sprintf("select account_id, reldatabase, relname, reldatabase_id, rel_id, rel_logical_id "+
		"from mo_catalog.mo_tables {MO_TS = %d} where account_id in (%s) and %s",
		earliest, strings.Join(accounts, ","), restoreTableEligibilitySQL())
	if dbName != "" {
		query += " and reldatabase = '" + sqlquote.EscapeString(dbName) + "'"
	}
	if tableName != "" {
		query += " and relname = '" + sqlquote.EscapeString(tableName) + "'"
	}

	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, query); err != nil {
		return nil, err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	seed := make(map[recoveryTableName]recoveryTableIdentity)
	if !execResultArrayHasData(results) {
		return seed, nil
	}
	rows := results[0]
	for i := uint64(0); i < rows.GetRowCount(); i++ {
		account, err := rows.GetUint64(ctx, i, 0)
		if err != nil {
			return nil, err
		}
		db, err := rows.GetString(ctx, i, 1)
		if err != nil {
			return nil, err
		}
		if needSkipDb(db) {
			continue
		}
		table, err := rows.GetString(ctx, i, 2)
		if err != nil {
			return nil, err
		}
		dbID, err := rows.GetUint64(ctx, i, 3)
		if err != nil {
			return nil, err
		}
		id, err := rows.GetUint64(ctx, i, 4)
		if err != nil {
			return nil, err
		}
		logical, err := rows.GetUint64(ctx, i, 5)
		if err != nil {
			return nil, err
		}
		seed[recoveryTableName{uint32(account), db, table}] = recoveryTableIdentity{dbID, id, logical}
	}
	return seed, nil
}

func appendRecoveryTableChanges(
	ctx context.Context, changes map[recoveryTableName][]recoveryTableChange, data, deletes *batch.Batch,
	policies map[uint32][]recoveryPolicy, dbName, tableName string, excludedKinds []string,
) error {
	inScope := func(name recoveryTableName) bool {
		return len(policies[name.account]) != 0 && !needSkipDb(name.db) &&
			(dbName == "" || name.db == dbName) && (tableName == "" || name.table == tableName)
	}
	if data != nil {
		accounts := vector.MustFixedColWithTypeCheck[uint32](data.Vecs[catalog.MO_TABLES_ACCOUNT_ID_IDX])
		dbIDs := vector.MustFixedColWithTypeCheck[uint64](data.Vecs[catalog.MO_TABLES_RELDATABASE_ID_IDX])
		ids := vector.MustFixedColWithTypeCheck[uint64](data.Vecs[catalog.MO_TABLES_REL_ID_IDX])
		logicals := vector.MustFixedColWithTypeCheck[uint64](data.Vecs[catalog.MO_TABLES_LOGICAL_ID_IDX])
		times := vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[len(data.Vecs)-1])
		for i, account := range accounts {
			name := recoveryTableName{account, data.Vecs[catalog.MO_TABLES_RELDATABASE_IDX].GetStringAt(i), data.Vecs[catalog.MO_TABLES_REL_NAME_IDX].GetStringAt(i)}
			if !inScope(name) {
				continue
			}
			kind := data.Vecs[catalog.MO_TABLES_RELKIND_IDX].UnsafeGetStringAt(i)
			if kind == catalog.SystemTemporaryTable || slices.Contains(excludedKinds, kind) {
				continue
			}
			if defines.IsTempTableName(name.table) &&
				(catalog.IsLegacyTemporaryDerivedRelation(kind, name.table) ||
					function.IsLegacyTemporaryTable(ctx, kind, name.table, name.db,
						data.Vecs[catalog.MO_TABLES_REL_CREATESQL_IDX].UnsafeGetStringAt(i),
						data.Vecs[catalog.MO_TABLES_EXTRA_INFO_IDX].UnsafeGetStringAt(i))) {
				continue
			}
			identity := recoveryTableIdentity{dbIDs[i], ids[i], logicals[i]}
			changes[name] = append(changes[name], recoveryTableChange{times[i], identity})
		}
	}
	if deletes != nil {
		// The first returned tombstone column is the packed mo_tables primary key.
		times := vector.MustFixedColWithTypeCheck[types.TS](deletes.Vecs[len(deletes.Vecs)-1])
		for i, at := range times {
			key, err := types.Unpack(deletes.Vecs[0].GetBytesAt(i))
			if err != nil {
				return err
			}
			if len(key) != 3 {
				return moerr.NewInternalError(ctx, "unexpected mo_tables tombstone key")
			}
			account, accountOK := key[0].(uint32)
			db, dbOK := key[1].([]byte)
			table, tableOK := key[2].([]byte)
			if !accountOK || !dbOK || !tableOK {
				return moerr.NewInternalError(ctx, "unexpected mo_tables tombstone key types")
			}
			name := recoveryTableName{account, string(db), string(table)}
			if inScope(name) {
				changes[name] = append(changes[name], recoveryTableChange{at: at})
			}
		}
	}
	return nil
}

// An in-place catalog update can delete the prior row and insert the new one
// at the same commit. Only the final identity is visible at that commit.
func groupRecoveryTableChanges(events []recoveryTableChange) []recoveryTableChange {
	slices.SortStableFunc(events, func(a, b recoveryTableChange) int { return a.at.Compare(&b.at) })
	out := events[:0]
	for _, event := range events {
		if len(out) == 0 || out[len(out)-1].at != event.at {
			out = append(out, event)
		} else if event.table.physical != 0 {
			out[len(out)-1] = event
		}
	}
	return out
}

func appendRecoveryPolicyWindows(items []pitrItem, name recoveryTableName, table recoveryTableIdentity, start, end int64, policies []recoveryPolicy, loc *time.Location) []pitrItem {
	if table.physical == 0 || start > end {
		return items
	}
	for _, policy := range policies {
		switch policy.level {
		case "account":
		case "database":
			if table.database != policy.objectID && !policy.objects[table.database] {
				continue
			}
		case "table":
			// RESTORE requires the bound names even if a rename preserves the IDs.
			if name.db != policy.databaseName || name.table != policy.tableName {
				continue
			}
			if table.physical != policy.objectID && table.logical != policy.objectID && !policy.objects[table.physical] && !policy.objects[table.logical] {
				continue
			}
		default:
			continue
		}
		from, to := max(start, policy.start), min(end, policy.end)
		if from <= to {
			items = append(items, pitrItem{
				start: formatRecoveryWindowTimestamp(from, loc),
				end:   formatRecoveryWindowTimestamp(to, loc),
				name:  policy.pitrName,
			})
		}
	}
	return items
}

func formatRecoveryWindowTimestamp(ts int64, loc *time.Location) string {
	t := time.Unix(0, ts).In(loc)
	if isAmbiguousRecoveryWindowTimestamp(t, loc) {
		return t.Format(nsTimeFormat + " -07:00")
	}
	return t.Format(nsTimeFormat)
}

func isAmbiguousRecoveryWindowTimestamp(t time.Time, loc *time.Location) bool {
	if loc == nil {
		return false
	}

	_, currentOffset := t.Zone()
	offsets := map[int]struct{}{currentOffset: {}}
	for _, delta := range []time.Duration{
		-48 * time.Hour, -36 * time.Hour, -24 * time.Hour, -12 * time.Hour,
		-6 * time.Hour, -3 * time.Hour, -time.Hour, time.Hour, 3 * time.Hour,
		6 * time.Hour, 12 * time.Hour, 24 * time.Hour, 36 * time.Hour, 48 * time.Hour,
	} {
		_, offset := t.Add(delta).In(loc).Zone()
		offsets[offset] = struct{}{}
	}

	wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
	for offset := range offsets {
		candidate := wall.Add(-time.Duration(offset) * time.Second)
		if candidate.Equal(t.UTC()) {
			continue
		}
		local := candidate.In(loc)
		if local.Year() == t.Year() && local.Month() == t.Month() && local.Day() == t.Day() &&
			local.Hour() == t.Hour() && local.Minute() == t.Minute() && local.Second() == t.Second() &&
			local.Nanosecond() == t.Nanosecond() {
			return true
		}
	}
	return false
}

type restorePolicySource struct {
	name              recoveryTableName
	physical, logical uint64
}

// A clone gets a new logical ID. For snapshots older than CREATE PITR,
// bridge a previous physical replacement through the retained mo_tables
// version of the exact object bound to this policy UUID.
func verifyRestoreSources(ctx context.Context, ses *Session, bh BackgroundExec, start, end int64, sources map[string]restorePolicySource, versions map[string]map[uint64]bool) (map[string]bool, error) {
	verified := make(map[string]bool, len(sources))
	pending := make(map[uint64][]string)
	for policy, source := range sources {
		objects := versions[policy]
		verified[policy] = objects[source.physical] || (source.logical != 0 && objects[source.logical])
		if verified[policy] || source.name.table == "" {
			continue
		}
		for id := range objects {
			pending[id] = append(pending[id], policy)
		}
	}
	if len(pending) == 0 {
		return verified, nil
	}
	_, _, rel, err := ses.GetTxnHandler().GetStorage().GetRelationById(ctx, backgroundExecTxnOperator(bh), catalog.MO_TABLES_ID)
	if err != nil {
		return nil, err
	}
	err = visitRecoveryChanges(ctx, ses, rel, start, end, func(data, _ *batch.Batch) error {
		if data == nil {
			return nil
		}
		ids := vector.MustFixedColWithTypeCheck[uint64](data.Vecs[catalog.MO_TABLES_REL_ID_IDX])
		accounts := vector.MustFixedColWithTypeCheck[uint32](data.Vecs[catalog.MO_TABLES_ACCOUNT_ID_IDX])
		logicals := vector.MustFixedColWithTypeCheck[uint64](data.Vecs[catalog.MO_TABLES_LOGICAL_ID_IDX])
		for i, id := range ids {
			for _, policy := range pending[id] {
				source := sources[policy]
				if logicals[i] != 0 && (logicals[i] == source.physical || logicals[i] == source.logical) &&
					accounts[i] == source.name.account && data.Vecs[catalog.MO_TABLES_RELDATABASE_IDX].UnsafeGetStringAt(i) == source.name.db &&
					data.Vecs[catalog.MO_TABLES_REL_NAME_IDX].UnsafeGetStringAt(i) == source.name.table {
					verified[policy] = true
				}
			}
		}
		return nil
	})
	return verified, err
}
