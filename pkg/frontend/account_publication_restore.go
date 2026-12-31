// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
)

func accountPublicationsAtTS(ctx context.Context, bh BackgroundExec, accountID uint32, ts int64) ([]*pubsub.PubInfo, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	query, err := historicalPublicationProjection(ctx, bh,
		getAllPubInfoSql+fmt.Sprintf(" {MO_TS = %d} where account_id = %d order by pub_name", ts, accountID), ts)
	if err != nil {
		return nil, err
	}
	bh.ClearExecResultSet()
	if err := bh.Exec(sysCtx, query); err != nil {
		return nil, err
	}
	rows, err := getResultSet(sysCtx, bh)
	if err != nil {
		return nil, err
	}
	pubs, err := extractPubInfosFromExecResult(sysCtx, rows)
	if err != nil {
		return nil, err
	}
	for _, pub := range pubs {
		if pub.InvalidScope {
			return nil, moerr.NewInvalidInputf(ctx, "cannot restore publication %s with invalid scope", pub.PubName)
		}
	}
	return pubs, nil
}

// Single-account restore cannot safely transfer historical subscriber bindings
// to a different generation of the publisher. Check before account creation,
// which can commit independently of the enclosing restore transaction.
func checkAccountPublicationRestoreGeneration(
	ctx context.Context, bh BackgroundExec, sourceName, targetName string, sourceID uint32, ts int64,
) error {
	if targetName != "" && sourceName != targetName {
		return nil
	}
	_, accounts, err := getAccounts(ctx, bh, false)
	if err != nil {
		return err
	}
	if target := accounts[sourceName]; target != nil && uint32(target.Id) == sourceID {
		return nil
	}
	pubs, err := accountPublicationsAtTS(ctx, bh, sourceID, ts)
	if err != nil {
		return err
	}
	if len(pubs) != 0 {
		return moerr.NewInternalErrorf(ctx, "cannot restore publication %s: publisher account identity changed", pubs[0].PubName)
	}
	return nil
}

// Resolve and pin all historical grants before touching the current publications
// or acquiring database locks. QUERY and physical grants use one account-ID
// ordering, including database-wide and account-wide physical grants.
func prepareAccountPublicationRestore(
	ctx context.Context, bh BackgroundExec, sourceID, targetID uint32, ts int64,
) (context.Context, error) {
	if sourceID != targetID {
		// Cross-account clones do not copy publication grants.
		return lockQueryPublicationRestoreTarget(ctx, bh, targetID)
	}
	if queryPublicationRestoreState(ctx) == nil {
		ctx = trackQueryPublicationRestore(ctx)
	}
	state := queryPublicationRestoreState(ctx)
	pubs, err := accountPublicationsAtTS(ctx, bh, sourceID, ts)
	if err != nil {
		return ctx, err
	}
	state.ts = ts
	state.publications = pubs
	for _, pub := range pubs {
		if pub.IsQuery() {
			if err := trackRestoredQueryPublicationSources(state, pub); err != nil {
				return ctx, err
			}
		}
	}
	ctx, err = pinRestorePublicationAccounts(ctx, bh, sourceID, targetID, ts)
	if err != nil {
		return ctx, err
	}

	// Keep existing subscriber databases while replacing the publisher grants,
	// including DATABASE * publications which survive dropping a database.
	publisherCtx := defines.AttachAccountId(ctx, targetID)
	current, err := getPubInfos(publisherCtx, bh, "")
	if err != nil {
		return ctx, err
	}
	for _, pub := range current {
		if err := dropPublication(publisherCtx, bh, true, pub.PubAccountName, pub.PubName); err != nil {
			return ctx, err
		}
	}
	return ctx, nil
}

// Database and account restore both replay snapshot grants. Validate the
// original principals and reserve their account rows before any DROP.
// Database restore must leave publications on other databases untouched.
func pinRestorePublicationAccounts(ctx context.Context, bh BackgroundExec, sourceID, targetID uint32, ts int64) (context.Context, error) {
	state := queryPublicationRestoreState(ctx)
	pubs := state.publications
	publisherCtx := defines.AttachAccountId(ctx, targetID)
	recipients := make(map[int32]*pubsub.AccountInfo)
	if len(pubs) != 0 {
		accountIDs, accounts, err := getAccounts(ctx, bh, false)
		if err != nil {
			return ctx, err
		}
		sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
		checked := make(map[int32]struct{})
		allAccounts := false
		for _, pub := range pubs {
			publisher := accounts[pub.PubAccountName]
			if pub.PubAccountId != sourceID || publisher == nil || uint32(publisher.Id) != targetID {
				return ctx, moerr.NewInternalErrorf(ctx, "cannot restore publication %s: publisher account identity changed", pub.PubName)
			}
			if pub.DbName != pubsub.TableAll {
				query := fmt.Sprintf(
					"select datname from mo_catalog.mo_database {MO_TS = %d} where account_id = %d and dat_id = %d and datname = %s",
					ts, sourceID, pub.DbId, quoteSQLStringLiteral(pub.DbName),
				)
				rows, err := getStringColsListFromTS(publisherCtx, bh, query, sourceID, targetID, 0)
				if err != nil {
					return ctx, err
				}
				if len(rows) != 1 {
					return ctx, moerr.NewInternalErrorf(ctx, "cannot restore publication %s: historical database is outside the account restore", pub.PubName)
				}
			}
			if strings.EqualFold(pub.SubAccountsStr, pubsub.AccountAll) {
				allAccounts = true
				continue
			}
			for _, name := range pub.GetSubAccountNames() {
				account := accounts[name]
				if account == nil {
					return ctx, moerr.NewInternalErrorf(ctx, "cannot restore publication %s: subscriber account %s no longer exists", pub.PubName, name)
				}
				if _, ok := checked[account.Id]; ok {
					continue
				}
				query := fmt.Sprintf("select account_id from mo_catalog.mo_account {MO_TS = %d} where account_name = %s", ts, quoteSQLStringLiteral(name))
				oldID, err := getAccountIdHelper(sysCtx, bh, query, name)
				if err != nil {
					return ctx, err
				}
				if uint32(account.Id) != oldID {
					return ctx, moerr.NewInternalErrorf(ctx, "cannot restore publication %s: subscriber account %s identity changed", pub.PubName, name)
				}
				checked[account.Id] = struct{}{}
				recipients[account.Id] = account
			}
		}
		if allAccounts {
			recipients = accountIDs
		}
		delete(recipients, int32(targetID))
	}
	if err := lockPublicationAccounts(ctx, bh, recipients, false, &targetID); err != nil {
		return ctx, err
	}
	ctx = defines.WithQueryPublicationPublisherLocks(ctx, map[uint32]struct{}{targetID: {}})
	state.accountRecipients = recipients

	return ctx, nil
}

// Physical grants may include restored views. Replay these after the views,
// filtering only tables whose data the bulk restore deliberately omits.
func replayAccountPublications(ctx context.Context, sid string, bh BackgroundExec) error {
	state := queryPublicationRestoreState(ctx)
	if state == nil {
		return nil
	}
	for _, pub := range state.publications {
		if pub.IsQuery() {
			continue
		}
		publisherCtx := defines.AttachAccount(ctx, pub.PubAccountId, pub.Creator, pub.Owner)
		if err := replayAccountPublication(publisherCtx, sid, bh, pub, state.ts); err != nil {
			return err
		}
	}
	return nil
}

func replayAccountPublication(ctx context.Context, sid string, bh BackgroundExec, pub *pubsub.PubInfo, ts int64) error {
	replay := *pub
	allTables := pub.TablesStr == pubsub.TableAll
	if !allTables && pub.TablesStr != "" {
		tables, err := showFullTablesFromTS(ctx, sid, bh, pub.DbName, "", ts, pub.PubAccountId, pub.PubAccountId)
		if err != nil {
			return err
		}
		skipped := make(map[string]struct{})
		for _, table := range tables {
			if shouldSkipRestoreTableInBulk(table) {
				skipped[table.tblName] = struct{}{}
			}
		}
		selected := make([]string, 0)
		for _, name := range strings.Split(pub.TablesStr, pubsub.Sep) {
			if _, omitted := skipped[name]; !omitted {
				selected = append(selected, name)
			}
		}
		replay.TablesStr = strings.Join(selected, pubsub.Sep)
	}

	stmt := publicationStatementForReplay(&replay)
	defer stmt.Free()
	return createPublicationWithTableSelection(ctx, bh, stmt, allTables, publicationRestoreAccount, nil)
}
