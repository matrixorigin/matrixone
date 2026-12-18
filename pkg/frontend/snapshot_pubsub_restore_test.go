// Copyright 2026 Matrix Origin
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
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

type subscriptionRestoreExec struct {
	*backgroundExecTest
	accounts []uint32
	create   func(context.Context, string) error
}

func (b *subscriptionRestoreExec) Exec(ctx context.Context, sql string) error {
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	b.accounts = append(b.accounts, account)
	if err := b.backgroundExecTest.Exec(ctx, sql); err != nil {
		return err
	}
	if b.create != nil && strings.HasPrefix(sql, "create database ") {
		return b.create(ctx, sql)
	}
	return nil
}

func TestRestoreSubscriptionPropagatesErrors(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 10)
	accountSQL, err := getSqlForAccountIdAndStatus(ctx, "publisher", true)
	require.NoError(t, err)
	queries := []string{
		fmt.Sprintf(getSubsSqlFmt, "{MO_TS = 42}") + " and sub_account_id = 10 and sub_name = 'subdb'",
		accountSQL,
		"select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'",
		fmt.Sprintf(getPubInfoSql, 30) + " and pub_name = 'p'",
		getAllPubInfoSql + " {MO_TS = 42} where account_id = 1 and pub_name = 'p'",
		"select datname, '', cast(creator as char), cast(owner as char) from mo_catalog.mo_database {MO_TS = 42} where account_id = 10",
		"select reldatabase, relname, cast(creator as char), cast(owner as char), relkind from mo_catalog.mo_tables {MO_TS = 42} where account_id = 10",
		"create database subdb from publisher publication p",
	}
	fixture := func() *subscriptionRestoreExec {
		bh := &backgroundExecTest{}
		bh.init()
		rows := [][][]interface{}{
			{{int64(10), "subscriber", "subdb", "", int64(1), "publisher", "p", "app", "*", "", "", int64(0)}},
			{{int64(30), "open", uint64(0)}},
			{{int64(1)}},
			{{int64(30), "publisher", "p", "app", uint64(300), "*", "subscriber", "", nil, uint64(2), uint64(0), ""}},
			{{int64(1), "publisher", "p", "app", uint64(200), "*", "subscriber", "", nil, uint64(2), uint64(0), ""}},
			{{"subdb", "", "2", "2"}},
			{{"subdb", "t", "2", "2", "r"}},
		}
		for i, row := range rows {
			names := make([]string, len(row[0]))
			bh.sql2result[queries[i]] = newMrsForRestoreStringRows(names, row)
		}
		return &subscriptionRestoreExec{backgroundExecTest: bh}
	}
	record := NewSubDbRestoreRecord("subdb", 10, 20, queries[7], 42)
	t.Run("source metadata and target creation", func(t *testing.T) {
		bh := fixture()
		require.NoError(t, restoreToSubDb(ctx, "", bh, "s", record))
		require.Equal(t, queries, bh.executedSQLs)
		require.Equal(t, []uint32{0, 0, 0, 0, 0, 20}, bh.accounts)
	})
	for _, failure := range []error{errors.New("catalog read failed"), context.Canceled, context.DeadlineExceeded} {
		for i, query := range queries {
			t.Run(fmt.Sprintf("step %d %v", i, failure), func(t *testing.T) {
				bh := fixture()
				bh.sql2err[query] = failure
				require.ErrorIs(t, restoreToSubDb(ctx, "", bh, "s", record), failure)
				require.Equal(t, queries[:i+1], bh.executedSQLs)
			})
		}
	}
	for _, i := range []int{1, 3} {
		t.Run(fmt.Sprintf("missing publication dependency %d", i), func(t *testing.T) {
			bh := fixture()
			bh.sql2result[queries[i]] = newMrsForRestoreStringRows(nil, nil)
			publication, err := lookupSubscriptionPublication(ctx, "", bh, "publisher", "p")
			require.NoError(t, err)
			require.Nil(t, publication)
			bh.executedSQLs = nil
			require.NoError(t, restoreToSubDb(ctx, "", bh, "s", record))
			require.NotContains(t, bh.executedSQLs, queries[7])
		})
	}
	t.Run("inactive TABLE alias still follows existing creation path", func(t *testing.T) {
		bh := fixture()
		row := bh.sql2result[queries[0]].(*MysqlResultSet).Data[0]
		row[11] = int64(pubsub.SubStatusNotAuthorized)
		failure := errors.New("subscription creation rejected")
		bh.sql2err[queries[7]] = failure
		require.ErrorIs(t, restoreToSubDb(ctx, "", bh, "s", record), failure)
		require.Equal(t, queries, bh.executedSQLs)
	})
	t.Run("missing snapshot subscription metadata is not absent publication", func(t *testing.T) {
		bh := fixture()
		bh.sql2result[queries[0]] = newMrsForRestoreStringRows(nil, nil)
		require.ErrorContains(t, restoreToSubDb(ctx, "", bh, "s", record), "there is no subscription")
		require.Equal(t, queries[:1], bh.executedSQLs)
	})
}

func TestRestoreQuerySubscriptionReplay(t *testing.T) {
	const (
		snapshotDB = "historical_alias"
		sourceID   = uint32(10)
	)
	ctx := defines.AttachAccountId(t.Context(), 0)
	accountSQL, err := getSqlForAccountIdAndStatus(ctx, "publisher", true)
	require.NoError(t, err)
	for _, tc := range []struct {
		name              string
		entry             string
		table             string
		unavailable       bool
		status            pubsub.SubStatus
		alias             string
		targets           string
		conflict          bool
		system            bool
		revokeOnDDL       bool
		historicalTables  bool
		historicalAbsent  bool
		historicalInvalid bool
		currentTables     bool
		newDefinition     bool
		replaceOnDDL      bool
		skip              bool
		wantError         string
	}{
		{name: "healthy", alias: snapshotDB, targets: "subscriber"},
		{name: "healthy replacement QUERY", alias: snapshotDB, targets: "subscriber", newDefinition: true},
		{name: "unavailable replacement QUERY", alias: snapshotDB, targets: "subscriber", unavailable: true, newDefinition: true, skip: true},
		{name: "CREATE must match the unavailable QUERY definition", alias: snapshotDB, targets: "subscriber", unavailable: true, replaceOnDDL: true, wantError: "publication export is unavailable"},
		{name: "skip physical replaced by unavailable QUERY", alias: snapshotDB, targets: "subscriber", historicalTables: true, unavailable: true, skip: true},
		{name: "physical replaced by healthy QUERY", alias: snapshotDB, targets: "subscriber", historicalTables: true},
		{name: "skip unavailable QUERY when historical publication is missing", alias: snapshotDB, targets: "subscriber", historicalAbsent: true, unavailable: true, skip: true},
		{name: "missing historical publication for deleted alias", alias: snapshotDB, targets: "subscriber", historicalAbsent: true, status: pubsub.SubStatusDeleted, skip: true},
		{name: "invalid historical catalog projection", alias: snapshotDB, targets: "subscriber", historicalInvalid: true, currentTables: true, wantError: "historical publication export is unavailable"},
		{name: "QUERY replaced by unauthorized TABLE by named snapshot", entry: "snapshot", alias: snapshotDB, targets: "other", currentTables: true, skip: true},
		{name: "QUERY replaced by unauthorized TABLE by PITR", entry: "pitr", alias: snapshotDB, targets: "other", currentTables: true, skip: true},
		{name: "QUERY replaced by authorized TABLE", alias: snapshotDB, targets: "subscriber", currentTables: true, system: true},
		{name: "QUERY replaced by authorized TABLE by PITR", entry: "pitr", alias: snapshotDB, targets: "subscriber", currentTables: true},
		{name: "PITR rejects table restore in a subscription database", entry: "pitr", table: "t", alias: snapshotDB, targets: "subscriber", wantError: "can't restore to table for sub db"},
		{name: "QUERY replaced by authorized TABLE with authorization revoked at CREATE", alias: snapshotDB, targets: "subscriber", currentTables: true, system: true, revokeOnDDL: true, wantError: "is not allowed to subscribe"},
		{name: "inactive historical QUERY replaced by authorized TABLE", alias: snapshotDB, targets: "subscriber", currentTables: true, status: pubsub.SubStatusNotAuthorized, skip: true},
		{name: "unavailable historical alias", unavailable: true, alias: snapshotDB, targets: "subscriber"},
		{name: "unavailable historical alias by named snapshot", entry: "snapshot", unavailable: true, alias: snapshotDB, targets: "subscriber"},
		{name: "unavailable historical alias by timestamp", entry: "timestamp", unavailable: true, alias: snapshotDB, targets: "subscriber"},
		{name: "unavailable historical alias by PITR", entry: "pitr", unavailable: true, alias: snapshotDB, targets: "subscriber"},
		{name: "another alias", unavailable: true, alias: "other_alias", targets: "subscriber", wantError: "publication export is unavailable"},
		{name: "revoked unavailable alias", unavailable: true, status: pubsub.SubStatusNotAuthorized, alias: snapshotDB, targets: "other", skip: true},
		{name: "revoked healthy alias", status: pubsub.SubStatusNotAuthorized, alias: snapshotDB, targets: "other", skip: true},
		{name: "revoked invalid scope", unavailable: true, status: pubsub.SubStatusNotAuthorized, alias: snapshotDB, targets: "subscriber", conflict: true, wantError: "publication export is unavailable"},
		{name: "target subscriber checked for system caller", unavailable: true, alias: snapshotDB, targets: "subscriber", system: true},
		{name: "target revoked despite historical subscriber still authorized", unavailable: true, alias: snapshotDB, targets: "historical_subscriber", system: true, skip: true},
		{name: "active alias revoked for named snapshot", entry: "snapshot", alias: snapshotDB, targets: "other", skip: true},
		{name: "active alias revoked for timestamp", entry: "timestamp", unavailable: true, alias: snapshotDB, targets: "other", skip: true},
		{name: "active alias revoked for PITR", entry: "pitr", alias: snapshotDB, targets: "other", skip: true},
		{name: "CREATE rechecks authorization", unavailable: true, alias: snapshotDB, targets: "subscriber", system: true, revokeOnDDL: true, wantError: "is not allowed to subscribe"},
		{name: "CREATE rechecks authorization by PITR", entry: "pitr", unavailable: true, alias: snapshotDB, targets: "subscriber", revokeOnDDL: true, wantError: "is not allowed to subscribe"},
		{name: "invalid query scope", unavailable: true, alias: snapshotDB, targets: "subscriber", conflict: true, wantError: "publication export is unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			targetID := sourceID
			historicalSubscriber := "subscriber"
			if tc.entry == "" {
				targetID = 20
				historicalSubscriber = "historical_subscriber"
			}
			definition := pubsub.QueryPublicationDefinition{
				Version:     pubsub.QueryPublicationVersion,
				ID:          "fddc9123-3f05-4c09-a397-39dfa4413731",
				SQL:         "select a from t",
				Sources:     []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 1, PhysicalID: 300}},
				Columns:     []pubsub.QueryPublicationColumn{{Name: "a"}},
				Unavailable: tc.unavailable,
			}
			historicalDef := definition
			historicalDef.Unavailable = false
			historicalDef.Sources = []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 1, PhysicalID: 100}}
			historicalEncoded, err := json.Marshal(historicalDef)
			require.NoError(t, err)
			if tc.newDefinition {
				definition.ID = "ddb48e34-2a48-4695-a057-4ca6aba77891"
			}
			encoded, err := json.Marshal(definition)
			require.NoError(t, err)
			bh := &subscriptionRestoreExec{backgroundExecTest: &backgroundExecTest{}}
			bh.init()
			setRow := func(sql string, row ...any) {
				bh.sql2result[sql] = newMrsForRestoreStringRows(make([]string, len(row)), [][]any{row})
			}
			setRow(fmt.Sprintf(getSubsSqlFmt, "{MO_TS = 42}")+" and sub_account_id = 10 and sub_name = 'historical_alias'",
				int64(sourceID), historicalSubscriber, snapshotDB, "", int64(1), "publisher", "export", "app", "", "", "", int64(tc.status))
			setRow(accountSQL, int64(30), "open", uint64(0))
			setRow("select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'", int64(1))
			historicalSQL := getAllPubInfoSql + " {MO_TS = 42} where account_id = 1 and pub_name = 'export'"
			switch {
			case tc.historicalAbsent:
				bh.sql2result[historicalSQL] = newMrsForRestoreStringRows(nil, nil)
			case tc.historicalInvalid:
				setRow(historicalSQL, int64(1), "publisher", "export", "app", uint64(100),
					"", historicalSubscriber, "", nil, uint64(2), uint64(0), "", false, uint64(255), nil)
			case tc.historicalTables:
				setRow(historicalSQL, int64(1), "publisher", "export", "app", uint64(100),
					"*", historicalSubscriber, "", nil, uint64(2), uint64(0), "")
			default:
				setRow(historicalSQL, int64(1), "publisher", "export", "app", uint64(100),
					"", historicalSubscriber, "", nil, uint64(2), uint64(0), "", false, pubsub.PublicationScopeQuery, string(historicalEncoded))
			}
			publicationSQL := fmt.Sprintf(getPubInfoSql, 30) + " and pub_name = 'export'"
			setPublication := func(targets string) {
				if tc.currentTables {
					setRow(publicationSQL, int64(30), "publisher", "export", "app", uint64(0),
						"*", targets, "", nil, uint64(2), uint64(0), "", true, pubsub.PublicationScopeTables, nil)
					return
				}
				setRow(publicationSQL, int64(30), "publisher", "export", "app", uint64(300),
					"", targets, "", nil, uint64(2), uint64(0), "", tc.conflict, pubsub.PublicationScopeQuery, string(encoded))
			}
			setPublication(tc.targets)
			targetSQL := fmt.Sprintf("select account_name from mo_catalog.mo_account where account_id = %d", targetID)
			setRow(targetSQL, "subscriber")
			setRow("select datname, '', cast(creator as char), cast(owner as char) from mo_catalog.mo_database {MO_TS = 42} where account_id = 10", snapshotDB, "", "2", "2")
			setRow("select reldatabase, relname, cast(creator as char), cast(owner as char), relkind from mo_catalog.mo_tables {MO_TS = 42} where account_id = 10", snapshotDB, "t", "2", "2", "r")

			sql := fmt.Sprintf("create database %s from publisher publication export", tc.alias)
			for _, clause := range []string{"{MO_TS = 42}", "{MO_TS = 42 }"} {
				setRow("select datname, dat_createsql, dat_type from mo_catalog.mo_database "+clause+
					" where datname = 'historical_alias' and account_id = 10", snapshotDB, sql, "")
			}
			masterSQL := fmt.Sprintf(checkDatabaseIsMasterFormat, quoteSQLStringLiteral(snapshotDB), quoteSQLStringLiteral(snapshotDB))
			bh.sql2result[masterSQL] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
			bh.sql2result[fmt.Sprintf(getPubInfoSql, targetID)+" and database_name = 'historical_alias'"] =
				newMrsForRestoreStringRows([]string{"account_id"}, nil)

			ses := &backSession{}
			ses.tenant = &TenantInfo{Tenant: "subscriber", TenantID: targetID}
			if tc.unavailable && tc.wantError == "" && !tc.skip {
				targetCtx := defines.AttachAccountId(ctx, targetID)
				_, err := checkSubscriptionValidForCreate(targetCtx, ses, snapshotDB, "publisher", "export", bh)
				require.ErrorContains(t, err, "publication export is unavailable")
			}
			var created string
			bh.create = func(execCtx context.Context, sql string) error {
				account, err := defines.GetAccountId(execCtx)
				require.NoError(t, err)
				require.Equal(t, targetID, account)
				stmt, err := mysql.ParseOne(execCtx, sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				db := stmt.(*tree.CreateDatabase)
				option := db.SubscriptionOption
				createSession := ses
				if tc.system {
					createSession = &backSession{}
					createSession.tenant = &TenantInfo{Tenant: "sys", TenantID: 0}
				}
				if tc.revokeOnDDL {
					setPublication("other")
				}
				if tc.replaceOnDDL {
					definition.ID = "ddb48e34-2a48-4695-a057-4ca6aba77891"
					encoded, err = json.Marshal(definition)
					require.NoError(t, err)
					setPublication(tc.targets)
				}
				meta, err := checkSubscriptionValidForCreate(execCtx, createSession, string(db.Name), string(option.From), string(option.Publication), bh)
				if err != nil {
					return err
				}
				if tc.currentTables {
					require.Empty(t, meta.QueryDefinition)
					require.Equal(t, "*", meta.Tables)
				} else {
					require.Equal(t, string(encoded), meta.QueryDefinition)
					require.Equal(t, uint64(300), meta.QueryDatabaseId)
				}
				created = meta.SubName
				runtimeMeta, readErr := checkSubscriptionValidCommon(execCtx, ses, created, meta.AccountName, meta.Name, bh)
				if tc.unavailable {
					require.ErrorContains(t, readErr, "publication export is unavailable")
					require.Nil(t, runtimeMeta)
				} else {
					require.NoError(t, readErr)
					require.Equal(t, meta, runtimeMeta)
				}
				return nil
			}
			record := NewSubDbRestoreRecord(snapshotDB, sourceID, targetID, sql, 42)
			sourceCtx := defines.AttachAccountId(ctx, sourceID)
			switch tc.entry {
			case "snapshot":
				var recreated bool
				recreated, err = restoreToDatabaseOrTable(sourceCtx, "", bh, "snap", snapshotDB, "", targetID,
					nil, nil, 42, sourceID, false, nil, nil)
				require.NoError(t, err)
				require.Equal(t, !tc.skip, recreated)
			case "timestamp":
				err = restoreDatabaseFromTS(sourceCtx, "", bh, snapshotDB, 42, sourceID, targetID, nil, nil, false, nil)
			case "pitr":
				var recreated bool
				recreated, err = restoreToDatabaseOrTableWithPitr(sourceCtx, "", bh, "pitr", 42, snapshotDB, tc.table, nil, nil, sourceID, nil)
				require.Equal(t, !tc.skip && tc.wantError == "", recreated)
			default:
				err = restoreToSubDb(ctx, "", bh, "cluster_snapshot", record)
			}
			if tc.skip {
				require.NoError(t, err)
				require.Empty(t, created)
				require.NotContains(t, bh.executedSQLs, sql)
				if tc.status != pubsub.SubStatusNormal {
					require.NotContains(t, bh.executedSQLs, targetSQL)
				} else {
					require.Contains(t, bh.executedSQLs, targetSQL)
				}
				if tc.entry == "snapshot" {
					failure := errors.New("target account lookup failed")
					for _, lookupErr := range []error{failure, context.Canceled, context.DeadlineExceeded} {
						bh.executedSQLs = nil
						bh.sql2err[targetSQL] = lookupErr
						recreated, err := restoreSubscriptionDatabase(ctx, "", bh, "snapshot", record, false)
						require.ErrorIs(t, err, lookupErr)
						require.False(t, recreated)
						require.NotContains(t, bh.executedSQLs, sql)
					}
					delete(bh.sql2err, targetSQL)
					bh.executedSQLs = nil
					bh.sql2result[targetSQL] = newMrsForRestoreStringRows(nil, nil)
					recreated, err := restoreSubscriptionDatabase(ctx, "", bh, "snapshot", record, false)
					require.ErrorContains(t, err, fmt.Sprintf("account %d does not exist", targetID))
					require.False(t, recreated)
					require.NotContains(t, bh.executedSQLs, sql)
				}
				failure := errors.New("publication lookup failed")
				bh.sql2err[publicationSQL] = failure
				require.ErrorIs(t, restoreToSubDb(ctx, "", bh, "cluster_snapshot", record), failure)
			} else if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Empty(t, created)
				if tc.revokeOnDDL {
					targetCtx := defines.AttachAccountId(ctx, targetID)
					meta, err := checkSubscriptionValidCommon(targetCtx, ses, snapshotDB, "publisher", "export", bh)
					require.ErrorContains(t, err, "is not allowed to subscribe")
					require.Nil(t, meta)
				}
			} else {
				require.NoError(t, err)
				require.Equal(t, snapshotDB, created)
			}
		})
	}
}

func TestRestorePublicationsRejectsMissingTarget(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[getAccountIdNamesSql] = newMrsForRestoreStringRows(nil, nil)
	pub := &pubsub.PubInfo{PubAccountId: 1, PubAccountName: "publisher", PubName: "p"}
	require.ErrorContains(t, createPubs(t.Context(), "", bh, "s", 42, []*pubsub.PubInfo{pub}, nil), "target account publisher does not exist")
	require.Equal(t, []string{getAccountIdNamesSql}, bh.executedSQLs)
	failure := errors.New("account lookup failed")
	bh.sql2err[getAccountIdNamesSql] = failure
	require.ErrorIs(t, createPubs(t.Context(), "", bh, "s", 42, []*pubsub.PubInfo{pub}, nil), failure)
}

func TestCheckAccountPublicationRestoreGeneration(t *testing.T) {
	const historical = getAllPubInfoSql + " {MO_TS = 42} where account_id = 10 order by pub_name"
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[historical] = newMrsForSqlForGetPubs([][]interface{}{
		{int64(10), "publisher", "p", "app", uint64(300), "*", "subscriber", "", nil, uint64(2), uint64(0), ""},
	})
	ctx := t.Context()
	require.NoError(t, checkAccountPublicationRestoreGeneration(ctx, bh, "publisher", "clone", 10, 20, true, 42))
	require.NoError(t, checkAccountPublicationRestoreGeneration(ctx, bh, "publisher", "publisher", 10, 10, true, 42))
	require.Empty(t, bh.executedSQLs)

	require.ErrorContains(t, checkAccountPublicationRestoreGeneration(ctx, bh, "publisher", "publisher", 10, 20, true, 42),
		"cannot restore publication p: publisher account identity changed")
	require.Equal(t, []string{historical}, bh.executedSQLs)
	require.Equal(t, []uint32{0}, bh.executionAccountIDs)

	bh.sql2result[historical] = newMrsForSqlForGetPubs(nil)
	require.NoError(t, checkAccountPublicationRestoreGeneration(ctx, bh, "publisher", "publisher", 10, 0, false, 42))
	bh.sql2err[historical] = context.Canceled
	require.ErrorIs(t, checkAccountPublicationRestoreGeneration(ctx, bh, "publisher", "publisher", 10, 0, false, 42), context.Canceled)
}

func TestPrepareAccountPublicationRestoreValidatesHistoricalGrant(t *testing.T) {
	const historical = getAllPubInfoSql + " {MO_TS = 42} where account_id = 10 order by pub_name"
	const historicalDB = "select datname from mo_catalog.mo_database {MO_TS = 42} where account_id = 10 and dat_id = 300 and datname = 'app'"
	const historicalSubscriber = "select account_id from mo_catalog.mo_account {MO_TS = 42} where account_name = 'subscriber'"
	const subscriberLock = "select account_id from mo_catalog.mo_account where account_id in (30)"
	current := fmt.Sprintf(getPubInfoSql, 10) + " order by update_time desc, created_time desc"

	for _, tc := range []struct {
		name       string
		scope      string
		dbExists   bool
		subscriber bool
		oldID      int64
		lockErr    error
		wantErr    string
		wantSQL    []string
	}{
		{"all subscribers", pubsub.AccountAll, true, false, 0, nil, "",
			[]string{historical, getAccountIdNamesSql, historicalDB, current}},
		{"matching subscriber", "subscriber", true, true, 30, nil, "",
			[]string{historical, getAccountIdNamesSql, historicalDB, historicalSubscriber, subscriberLock, current}},
		{"database outside publisher", "subscriber", false, true, 30, nil, "historical database is outside the account restore",
			[]string{historical, getAccountIdNamesSql, historicalDB}},
		{"missing subscriber", "subscriber", true, false, 30, nil, "subscriber account subscriber no longer exists",
			[]string{historical, getAccountIdNamesSql, historicalDB}},
		{"recreated subscriber", "subscriber", true, true, 31, nil, "subscriber account subscriber identity changed",
			[]string{historical, getAccountIdNamesSql, historicalDB, historicalSubscriber}},
		{"canceled while locking", "subscriber", true, true, 30, context.Canceled, "",
			[]string{historical, getAccountIdNamesSql, historicalDB, historicalSubscriber, subscriberLock}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[historical] = newMrsForSqlForGetPubs([][]interface{}{
				{int64(10), "publisher", "p", "app", uint64(300), "*", tc.scope, "", nil, uint64(2), uint64(0), ""},
			})
			bh.sql2result[historicalDB] = newMrsForRestoreStringRows(nil, nil)
			bh.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts(nil)
			bh.sql2result[current] = newMrsForSqlForGetPubs(nil)
			if tc.dbExists {
				bh.sql2result[historicalDB] = newMrsForRestoreStringRows([]string{"datname"}, [][]interface{}{{"app"}})
			}
			if tc.subscriber {
				bh.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts([][]interface{}{
					{int64(30), "subscriber", "open", uint64(1), nil},
				})
			}
			bh.sql2result[historicalSubscriber] = newMrsForRestoreStringRows([]string{"account_id"}, [][]interface{}{{tc.oldID}})
			mockPublicationTargetRows(bh, 30)
			bh.sql2err[subscriberLock] = tc.lockErr

			pubs, err := prepareAccountPublicationRestore(t.Context(), bh, 10, 10, 42)
			switch {
			case tc.lockErr != nil:
				require.ErrorIs(t, err, tc.lockErr)
				require.Empty(t, pubs)
			case tc.wantErr != "":
				require.ErrorContains(t, err, tc.wantErr)
				require.Empty(t, pubs)
			default:
				require.NoError(t, err)
				require.Len(t, pubs, 1)
				require.Equal(t, "p", pubs[0].PubName)
				require.Equal(t, tc.scope, pubs[0].SubAccountsStr)
			}
			require.Equal(t, tc.wantSQL, bh.executedSQLs)
		})
	}
}

func TestCreatePubsPreservesEmptyAuthorizationAndTableSets(t *testing.T) {
	for _, tc := range []struct {
		name     string
		accounts string
		tables   string
	}{
		{name: "empty accounts", accounts: "", tables: pubsub.TableAll},
		{name: "empty tables", accounts: pubsub.AccountAll, tables: ""},
		{name: "both empty", accounts: "", tables: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh, ctx, _ := newCreatePublicationIfNotExistsTest(t, false, false)
			bh.sql2result[getSubsSql+" and pub_account_name = 'sys' and pub_name = 'pub1'"] =
				newMrsForSqlForGetSubs(nil)
			for _, query := range []string{
				"select cast(user_id as char), user_name from mo_catalog.mo_user {MO_TS = 42} order by user_id",
				"select cast(user_id as char), user_name from mo_catalog.mo_user order by user_id",
			} {
				bh.sql2result[query] = newMrsForRestoreStringRows(
					[]string{"user_id", "user_name"}, [][]interface{}{{fmt.Sprint(rootID), "root"}})
			}
			for _, query := range []string{
				"select cast(role_id as char), role_name from mo_catalog.mo_role {MO_TS = 42} order by role_id",
				"select cast(role_id as char), role_name from mo_catalog.mo_role order by role_id",
			} {
				bh.sql2result[query] = newMrsForRestoreStringRows(
					[]string{"role_id", "role_name"}, [][]interface{}{{fmt.Sprint(moAdminRoleID), "moadmin"}})
			}
			pub := &pubsub.PubInfo{PubAccountId: sysAccountID, PubAccountName: sysAccountName,
				PubName: "pub1", DbName: "db1", TablesStr: tc.tables, SubAccountsStr: tc.accounts,
				Creator: rootID, Owner: moAdminRoleID}
			err := createPubs(ctx, "", bh, "snapshot", 42, []*pubsub.PubInfo{pub}, nil)
			require.NoError(t, err, "executed SQL: %v", bh.executedSQLs)
			var insert string
			for _, sql := range bh.executedSQLs {
				if strings.HasPrefix(sql, "insert into mo_catalog.mo_pubs") {
					insert = sql
					break
				}
			}
			require.NotEmpty(t, insert)
			require.Contains(t, insert, fmt.Sprintf("'%s', '%s'", tc.tables, tc.accounts))
		})
	}
}

func TestPrepareAccountPublicationRestoreTracksQuerySources(t *testing.T) {
	const historical = getAllPubInfoSql + " {MO_TS = 42} where account_id = 10 order by pub_name"
	const historicalDB = "select datname from mo_catalog.mo_database {MO_TS = 42} where account_id = 10 and dat_id = 300 and datname = 'app'"
	current := fmt.Sprintf(getPubInfoSql, 10) + " order by update_time desc, created_time desc"

	definition := pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion,
		ID:      "fddc9123-3f05-4c09-a397-39dfa4413731",
		SQL:     "select a from t",
		Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 1}},
		Columns: []pubsub.QueryPublicationColumn{{Name: "a"}},
	}
	encoded, err := json.Marshal(definition)
	require.NoError(t, err)
	definition.Unavailable = true
	definition.SQL = "select a from unavailable"
	definition.Sources = []pubsub.QueryPublicationSource{{Name: "unavailable", LogicalID: 2}}
	encodedUnavailable, err := json.Marshal(definition)
	require.NoError(t, err)

	bh := &backgroundExecTest{}
	bh.init()
	rows := [][]any{
		{int64(10), "publisher", "live", "app", uint64(300), "", pubsub.AccountAll, "", nil, uint64(2), uint64(0), "", false, pubsub.PublicationScopeQuery, string(encoded)},
		{int64(10), "publisher", "stale", "app", uint64(300), "", pubsub.AccountAll, "", nil, uint64(2), uint64(0), "", false, pubsub.PublicationScopeQuery, string(encodedUnavailable)},
		{int64(10), "publisher", "tables", "app", uint64(300), "other", pubsub.AccountAll, "", nil, uint64(2), uint64(0), "", false, pubsub.PublicationScopeTables, nil},
	}
	bh.sql2result[historical] = &MysqlResultSet{Columns: make([]Column, len(rows[0])), Data: rows}
	bh.sql2result[historicalDB] = newMrsForRestoreStringRows([]string{"datname"}, [][]any{{"app"}})
	bh.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts(nil)
	bh.sql2result[current] = newMrsForSqlForGetPubs(nil)

	ctx := trackQueryPublicationRestore(t.Context())
	pubs, err := prepareAccountPublicationRestore(ctx, bh, 10, 20, 42)
	require.NoError(t, err)
	require.Empty(t, pubs)
	require.Empty(t, bh.executedSQLs)
	require.Empty(t, queryPublicationRestoreState(ctx).needed)

	pubs, err = prepareAccountPublicationRestore(ctx, bh, 10, 10, 42)
	require.NoError(t, err)
	require.Len(t, pubs, 3)
	require.True(t, pubs[0].IsQuery())
	require.Equal(t, string(encoded), pubs[0].QueryDefinition)
	require.True(t, pubs[1].QueryUnavailable)
	require.Equal(t, "other", pubs[2].TablesStr)
	require.Equal(t, map[queryPublicationRestoreSource]struct{}{{account: 10, db: "app", table: "t"}: {}}, queryPublicationRestoreState(ctx).needed)
}

// Test_recreatePublicationsAfterDbRestoreTS pins #30610: a snapshot-time
// database restore drops the database and its mo_pubs rows; the restore must
// replay the publications so subscribers keep working, and must stay silent
// when the restore crosses accounts (the source account keeps its rows).
func Test_recreatePublicationsAfterDbRestoreTS(t *testing.T) {
	pubTs := time.Now().Add(time.Duration(-2) * time.Hour).UnixNano()

	fixture := func() *backgroundExecTest {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[getPubInfoWithPitr(pubTs, 0, "test")] = newMrsForSqlForGetPubs([][]interface{}{
			{int64(sysAccountID), sysAccountName, "pub01", pubsub.TableAll, uint64(0), pubsub.TableAll, pubsub.AccountAll, "", "", uint64(17), uint64(29), ""},
		})
		bh.sql2result[getAccountIdNamesSql] = newMrsForGetAllAccounts([][]interface{}{
			{int64(sysAccountID), sysAccountName, "open", uint64(1), nil},
			{int64(1), "acc01", "open", uint64(1), nil},
		})
		bh.sql2result[getSubsSql+" and pub_account_name = 'sys' and pub_name = 'pub01'"] =
			newMrsForSqlForGetSubs([][]interface{}{})
		mockPublicationTargetRows(bh, 1)
		return bh
	}
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)

	t.Run("cross-account restore leaves the source publications untouched", func(t *testing.T) {
		bh := fixture()
		require.NoError(t, recreatePublicationsAfterDbRestoreTS(ctx, "", bh, tree.RESTORELEVELDATABASE, "test", 0, 5, pubTs, nil))
		require.Empty(t, bh.executedSQLs)
	})

	t.Run("same-account restore replays the publications with their principals", func(t *testing.T) {
		bh := fixture()
		require.NoError(t, recreatePublicationsAfterDbRestoreTS(ctx, "", bh, tree.RESTORELEVELDATABASE, "test", 0, 0, pubTs, nil))
		var insertSQL string
		for _, s := range bh.executedSQLs {
			if insertSQL == "" && strings.HasPrefix(s, "insert into mo_catalog.mo_pubs") {
				insertSQL = s
			}
		}
		require.Contains(t, insertSQL, "17, 29")
	})

	t.Run("publication read failure aborts the restore", func(t *testing.T) {
		bh := fixture()
		readErr := errors.New("mo_pubs read failed")
		bh.sql2err[getPubInfoWithPitr(pubTs, 0, "test")] = readErr
		require.ErrorIs(t, recreatePublicationsAfterDbRestoreTS(ctx, "", bh, tree.RESTORELEVELDATABASE, "test", 0, 0, pubTs, nil), readErr)
	})

	for _, level := range []tree.RestoreLevel{tree.RESTORELEVELACCOUNT, tree.RESTORELEVELCLUSTER, tree.RESTORELEVELTABLE} {
		t.Run(level.String()+" does not own database publication replay", func(t *testing.T) {
			bh := fixture()
			require.NoError(t, recreatePublicationsAfterDbRestoreTS(ctx, "", bh, level, "test", 0, 0, pubTs, nil))
			require.Empty(t, bh.executedSQLs)
		})
	}
}

func TestSnapshotDatabaseWorkerReportsRecreation(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), uint32(sysAccountID))
	const db, ts = "worker_result", int64(100)
	masterSQL := fmt.Sprintf(checkDatabaseIsMasterFormat, quoteSQLStringLiteral(db), quoteSQLStringLiteral(db))
	failure := errors.New("database recreation failed")
	for _, tc := range []struct {
		name, failSQL string
		externalFK    bool
		bulkRestore   bool
		wantRecreated bool
	}{
		{name: "recreated", wantRecreated: true},
		{name: "explicit_external_fk_rejected", externalFK: true},
		{name: "bulk_external_fk_skipped", externalFK: true, bulkRestore: true},
		{name: "master_check_failed", failSQL: masterSQL},
		{name: "drop_failed", failSQL: dropDatabaseIfExistsSQL(db)},
		{name: "create_failed", failSQL: createDatabaseIfNotExistsSQL(db)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0", ts, db)] =
				newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{db, "create database " + db, ""}})
			bh.sql2result[masterSQL] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
			if tc.externalFK {
				bh.sql2result[masterSQL] = newMrsForRestoreStringRows([]string{"db_name"}, [][]interface{}{{"external"}})
			}
			bh.sql2result[fmt.Sprintf(getPubInfoSql, uint32(sysAccountID))+" and database_name = '"+db+"'"] = newMrsForRestoreStringRows([]string{"account_id"}, nil)
			if tc.failSQL != "" {
				bh.sql2err[tc.failSQL] = failure
			}
			var source *partialRestoreSource
			if !tc.bulkRestore {
				source = newPartialRestoreSource(nil)
			}
			recreated, err := restoreToDatabase(ctx, "", bh, "s", db, 0, map[string]*tableInfo{}, map[string]*tableInfo{}, ts, 0, false, nil, source)
			switch {
			case tc.externalFK && !tc.bulkRestore:
				require.ErrorContains(t, err, "referenced by a foreign key constraint from another database")
			case tc.failSQL != "":
				require.ErrorIs(t, err, failure)
			default:
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantRecreated, recreated)
			if tc.externalFK {
				require.NotContains(t, bh.executedSQLs, dropDatabaseIfExistsSQL(db))
				require.NotContains(t, bh.executedSQLs, createDatabaseIfNotExistsSQL(db))
			}
		})
	}
	bh := &backgroundExecTest{}
	bh.init()
	recreated, err := restoreToDatabase(ctx, "", bh, "s", moCatalog, 0, nil, nil, ts, 0, false, nil, nil)
	require.NoError(t, err)
	require.False(t, recreated)
	require.Empty(t, bh.executedSQLs)
}
