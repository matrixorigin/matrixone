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

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

type subscriptionRestoreExec struct {
	*backgroundExecTest
	accounts []uint32
	native   *backExec
}

func (b *subscriptionRestoreExec) UnwrapBackgroundExec() BackgroundExec {
	if b.native != nil {
		return b.native
	}
	return b.backgroundExecTest
}

func (b *subscriptionRestoreExec) Exec(ctx context.Context, sql string) error {
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	b.accounts = append(b.accounts, account)
	return b.backgroundExecTest.Exec(ctx, sql)
}

func (b *subscriptionRestoreExec) execWithProcessHook(ctx context.Context, sql string, _ backExecProcessHook) error {
	return b.Exec(ctx, sql)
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
		"select datname, '', cast(creator as char), cast(owner as char) from mo_catalog.mo_database {MO_TS = 42} where account_id = 10 and datname = 'subdb'",
		"create database subdb from publisher publication p",
	}
	fixture := func() *subscriptionRestoreExec {
		bh := &backgroundExecTest{}
		bh.init()
		rows := [][][]interface{}{
			{{int64(10), "subscriber", "subdb", "", int64(30), "publisher", "p", "app", "*", "", "", int64(0)}},
			{{int64(30), "open", uint64(0)}},
			{{int64(1)}},
			{{int64(30), "publisher", "p", "app", uint64(300), "*", "subscriber", "", nil, uint64(2), uint64(0), ""}},
			{{"subdb", "", "2", "2"}},
		}
		for i, row := range rows {
			names := make([]string, len(row[0]))
			bh.sql2result[queries[i]] = newMrsForRestoreStringRows(names, row)
		}
		return &subscriptionRestoreExec{backgroundExecTest: bh}
	}
	record := NewSubDbRestoreRecord("subdb", 10, 20, queries[5], 42)
	t.Run("source metadata and target creation", func(t *testing.T) {
		bh := fixture()
		require.NoError(t, restoreToSubDb(ctx, "", bh, "s", record))
		require.Equal(t, queries, bh.executedSQLs)
		require.Equal(t, []uint32{0, 0, 0, 0, 20}, bh.accounts)
	})
	const targetSQL = "select account_name from mo_catalog.mo_account where account_id = 20"
	const grantSQL = "select pub_name from mo_catalog.mo_subs where pub_account_name = 'publisher' and pub_name = 'p' and sub_account_id = 20 and pub_account_id = 30 and status = 0 for update"
	definition, err := pubsub.EncodeQueryPublication(tableQueryPublicationRestoreFixture())
	require.NoError(t, err)
	queryFixture := func(accountList string) *subscriptionRestoreExec {
		bh := fixture()
		pub := [][]interface{}{{
			int64(30), "publisher", "p", "app", uint64(300), "", accountList, "", nil,
			uint64(2), uint64(0), "", int64(0), uint64(pubsub.PublicationScopeQuery), string(definition),
		}}
		bh.sql2result[queries[3]] = newMrsForRestoreStringRows(make([]string, len(pub[0])), pub)
		bh.sql2result[targetSQL] = newMrsForRestoreStringRows([]string{"account_name"}, [][]interface{}{{"current"}})
		bh.sql2result[grantSQL] = newMrsForRestoreStringRows([]string{"pub_name"}, [][]interface{}{{"p"}})
		return bh
	}
	for _, tt := range []struct {
		name, accountList string
		hasACL, hasGrant  bool
	}{
		{name: "historical name alone is insufficient", accountList: "subscriber"},
		{name: "target explicitly granted", accountList: "current", hasACL: true, hasGrant: true},
		{name: "all granted", accountList: pubsub.AccountAll, hasACL: true, hasGrant: true},
		{name: "grant no longer present at locking read", accountList: "current", hasACL: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bh := queryFixture(tt.accountList)
			if !tt.hasGrant {
				bh.sql2result[grantSQL] = newMrsForRestoreStringRows(nil, nil)
			}
			restoreCtx := trackQueryPublicationRestore(ctx)
			require.NoError(t, restoreToSubDb(restoreCtx, "", bh, "s", record))
			wantSQL := append(append([]string(nil), queries[:4]...), targetSQL)
			wantAccounts := []uint32{0, 0, 0, 0, 0}
			if tt.hasACL {
				wantSQL = append(wantSQL, "select 1", grantSQL)
				wantAccounts = append(wantAccounts, 20, 0)
			}
			if tt.hasGrant {
				wantSQL = append(wantSQL, queries[4:]...)
				wantAccounts = append(wantAccounts, 20)
			}
			require.Equal(t, wantSQL, bh.executedSQLs)
			require.Equal(t, wantAccounts, bh.accounts)
			state := queryPublicationRestoreState(restoreCtx)
			alias, tracked := state.subscriptionAliases[queryPublicationRestoreSource{account: 20, db: "subdb"}]
			require.True(t, tracked)
			if tt.hasGrant {
				require.Equal(t, string(definition), alias.meta.GetQueryDefinition())
			} else {
				require.Nil(t, alias.meta)
			}
		})
	}
	for _, sql := range []string{"select 1", grantSQL} {
		t.Run("locking failure "+sql, func(t *testing.T) {
			bh := queryFixture("current")
			bh.sql2err[sql] = context.Canceled
			require.ErrorIs(t, restoreToSubDb(ctx, "", bh, "s", record), context.Canceled)
			require.NotContains(t, bh.executedSQLs, queries[5])
		})
	}
	t.Run("target lookup failure is propagated", func(t *testing.T) {
		bh := queryFixture(pubsub.AccountAll)
		bh.sql2err[targetSQL] = context.DeadlineExceeded
		require.ErrorIs(t, restoreToSubDb(ctx, "", bh, "s", record), context.DeadlineExceeded)
		require.NotContains(t, bh.executedSQLs, queries[5])
	})

	for _, tt := range []struct {
		name                      string
		missing, legacy, remapped bool
	}{
		{name: "dropped publisher", missing: true},
		{name: "same name different publisher id"},
		{name: "cluster re-created the same publisher", remapped: true},
		{name: "legacy catalog without query publications", missing: true, legacy: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txn := mock_frontend.NewMockTxnOperator(ctrl)
			historicalTxn := mock_frontend.NewMockTxnOperator(ctrl)
			storage := mock_frontend.NewMockEngine(ctrl)
			database := mock_frontend.NewMockDatabase(ctrl)
			relation := mock_frontend.NewMockRelation(ctrl)
			scope := &plan.TableDef{Cols: []*plan.ColDef{{Name: "scope_kind"}, {Name: "query_definition"}}}
			if tt.legacy {
				scope = &plan.TableDef{Cols: []*plan.ColDef{{Name: "comment"}}}
			}
			bh := queryFixture("current")
			bh.native = &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
				txnHandler: &TxnHandler{storage: storage, txnOp: txn},
			}}}
			restoreCtx := trackQueryPublicationRestore(defines.AttachAccountId(ctx, 20))
			state := queryPublicationRestoreState(restoreCtx)
			// The historical alias used publisher ID 31. The current account
			// with that name has ID 30.
			historicalRow := []interface{}{
				int64(10), "subscriber", "subdb", "", int64(31), "publisher", "p", "app", "", "", "", int64(0),
			}
			bh.sql2result[queries[0]] = newMrsForRestoreStringRows(make([]string, len(historicalRow)), [][]interface{}{historicalRow})
			if tt.missing {
				bh.sql2result[queries[1]] = newMrsForRestoreStringRows(nil, nil)
			} else {
				projected := strings.Replace(queries[3], "comment from mo_catalog.mo_pubs",
					"comment, all_table, scope_kind, query_definition from mo_catalog.mo_pubs", 1)
				bh.sql2result[projected] = bh.sql2result[queries[3]]
				storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, txn).Return(database, nil)
			}
			const historicalSQL = "select pub_name from mo_catalog.mo_pubs {MO_TS = 42} where account_id = 31 and pub_name = 'p' and scope_kind = 1"
			bh.sql2result[historicalSQL] = newMrsForRestoreStringRows([]string{"pub_name"}, [][]interface{}{{"p"}})
			catalogReads := 0
			if !tt.missing {
				catalogReads++
			}
			if tt.remapped {
				state.replayedPublishers = map[queryPublicationRestoreSource]uint32{{account: 31, table: "p"}: 30}
			} else {
				restoreTS := timestamp.Timestamp{PhysicalTime: 42}
				txn.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 45})
				txn.EXPECT().CloneSnapshotOp(restoreTS).Return(historicalTxn)
				storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, historicalTxn).Return(database, nil)
				catalogReads++
			}
			database.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(relation, nil).Times(catalogReads)
			relation.EXPECT().GetTableDef(gomock.Any()).Return(scope).Times(catalogReads)
			replayable, err := canReplaySubscription(restoreCtx, "", bh, "s", "subdb", 42, 10)
			require.NoError(t, err)
			require.Equal(t, tt.remapped, replayable)
			alias, tracked := state.subscriptionAliases[queryPublicationRestoreSource{account: 20, db: "subdb"}]
			require.Equal(t, !tt.legacy, tracked)
			if tt.remapped {
				require.Equal(t, int32(30), alias.meta.GetAccountId())
				require.NotContains(t, bh.executedSQLs, historicalSQL)
			} else {
				require.Nil(t, alias.meta)
				require.NotContains(t, bh.executedSQLs, grantSQL)
			}
		})
	}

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
			pub, err := readPublicationForSubscriptionRestore(ctx, bh, "publisher", "p")
			require.NoError(t, err)
			require.Nil(t, pub)
			bh.executedSQLs = nil
			require.NoError(t, restoreToSubDb(ctx, "", bh, "s", record))
			require.NotContains(t, bh.executedSQLs, queries[5])
		})
	}
	t.Run("missing snapshot subscription metadata is not absent publication", func(t *testing.T) {
		bh := fixture()
		bh.sql2result[queries[0]] = newMrsForRestoreStringRows(nil, nil)
		require.ErrorContains(t, restoreToSubDb(ctx, "", bh, "s", record), "there is no subscription")
		require.Equal(t, queries[:1], bh.executedSQLs)
	})
}

func TestRestorePublicationsRejectsMissingTarget(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[getAccountIdNamesSql] = newMrsForRestoreStringRows(nil, nil)
	pub := &pubsub.PubInfo{PubAccountId: 1, PubAccountName: "publisher", PubName: "p"}
	require.ErrorContains(t, createPubs(t.Context(), "", bh, "s", []*pubsub.PubInfo{pub}), "target account publisher does not exist")
	require.Equal(t, []string{getAccountIdNamesSql}, bh.executedSQLs)
	failure := errors.New("account lookup failed")
	bh.sql2err[getAccountIdNamesSql] = failure
	require.ErrorIs(t, createPubs(t.Context(), "", bh, "s", []*pubsub.PubInfo{pub}), failure)
}
