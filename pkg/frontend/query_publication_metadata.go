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

package frontend

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

type queryPublicationMetadataRow struct {
	database, publication, definition, sourceDatabase string
	localID, sourceID, publisherID                    uint64
}

type queryPublicationMetadataCursor struct {
	authority, data BackgroundExec
	account         uint32
	protocol        int64
	start           uint64
	lookup          pubsub.QueryPublicationMetadataLookup
}

func (tcc *TxnCompilerContext) CanReadQueryPublicationMetadata() bool {
	return upstreamUserSession(tcc.GetSession()) != nil && !defines.IsInternalExecutor(tcc.GetContext())
}

func (ses *Session) OpenQueryPublicationMetadata(ctx context.Context, lookup pubsub.QueryPublicationMetadataLookup) (pubsub.QueryPublicationMetadataCursor, error) {
	return openQueryPublicationMetadata(ctx, ses, lookup)
}

func (backSes *backSession) OpenQueryPublicationMetadata(ctx context.Context, lookup pubsub.QueryPublicationMetadataLookup) (pubsub.QueryPublicationMetadataCursor, error) {
	return openQueryPublicationMetadata(ctx, backSes, lookup)
}

func openQueryPublicationMetadata(ctx context.Context, ses FeSession, lookup pubsub.QueryPublicationMetadataLookup) (pubsub.QueryPublicationMetadataCursor, error) {
	owner := upstreamUserSession(ses)
	if owner == nil || !owner.GetFromRealUser() || defines.IsInternalExecutor(ctx) {
		return nil, nil
	}
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	if account != owner.GetTenantInfo().GetTenantID() {
		return nil, nil
	}
	snapshot, err := authorizationReadSnapshot(ctx, owner)
	if err != nil {
		return nil, err
	}
	options := &BackgroundExecOption{forcePessimisticRC: true, readSnapshot: snapshot}
	if proc := owner.GetProc(); proc != nil && proc.Base != nil {
		options.currentRoleContext = &proc.Base.SessionInfo.CurrentRoleContext
	}
	auth := owner.GetBackgroundExec(ctx, options)
	if err = auth.Exec(ctx, "begin;"); err != nil {
		auth.Close()
		return nil, err
	}
	data := ses.GetShareTxnBackgroundExec(ctx, false)
	return &queryPublicationMetadataCursor{authority: auth, data: data, account: account, protocol: currentProtocolVersion(owner.GetProc()), lookup: lookup}, nil
}

func (c *queryPublicationMetadataCursor) Close() {
	if c.data != nil {
		c.data.Close()
		c.data = nil
	}
	if c.authority != nil {
		c.authority.Close()
		c.authority = nil
	}
}

func (c *queryPublicationMetadataCursor) Next(ctx context.Context) ([]pubsub.QueryPublicationMetadata, error) {
	if c.authority == nil {
		return nil, nil
	}
	for {
		batch, err := readQueryPublicationMetadata(ctx, c.authority, c.account, c.start, nil, c.lookup)
		if err != nil || len(batch) == 0 {
			return nil, err
		}
		c.start = batch[len(batch)-1].localID
		ids := make([]string, len(batch))
		names := make([]string, len(batch))
		for i, row := range batch {
			ids[i] = strconv.FormatUint(row.localID, 10)
			names[i] = sqlquote.String(row.database)
		}
		visible, err := queryPublicationMetadataVisibility(ctx, c.authority, c.protocol, names)
		if err != nil {
			return nil, err
		}
		if len(visible) == 0 {
			continue
		}
		dataRows, err := readQueryPublicationMetadata(ctx, c.data, c.account, 0, ids, c.lookup)
		if err != nil {
			return nil, err
		}
		observed := make(map[uint64]queryPublicationMetadataRow, len(dataRows))
		for _, row := range dataRows {
			observed[row.localID] = row
		}
		var rows []pubsub.QueryPublicationMetadata
		for _, row := range batch {
			if _, ok := visible[row.database]; !ok {
				continue
			}
			dataRow, ok := observed[row.localID]
			if !ok || dataRow.database != row.database || dataRow.publication != row.publication ||
				dataRow.publisherID != row.publisherID || dataRow.sourceID != row.sourceID ||
				dataRow.sourceDatabase != row.sourceDatabase {
				continue
			}
			historical, current := pubsub.MatchQueryPublicationReadDefinitions(dataRow.definition, row.definition)
			if current == nil {
				continue
			}
			available, err := queryPublicationSourcesAvailable(ctx, c.authority, uint32(row.publisherID), row.sourceDatabase, row.sourceID, current)
			if err != nil {
				return nil, err
			}
			if !available {
				continue
			}
			available, err = queryPublicationSourcesAvailable(ctx, c.data, uint32(dataRow.publisherID), dataRow.sourceDatabase, dataRow.sourceID, historical)
			if err != nil {
				return nil, err
			}
			if !available {
				continue
			}
			rows = append(rows, pubsub.QueryPublicationMetadata{Database: row.database, Name: row.publication, Columns: historical.Columns})
		}
		if len(rows) > 0 {
			return rows, nil
		}
	}
}

func queryPublicationMetadataVisibility(ctx context.Context, bh BackgroundExec, protocol int64, names []string) (map[string]struct{}, error) {
	sql := sysview.SubscriptionMetadataVisibilitySQL(strings.Join(names, ","), protocol)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return nil, err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	allowed := make(map[string]struct{})
	for _, result := range results {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			name, err := result.GetString(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			allowed[name] = struct{}{}
		}
	}
	return allowed, nil
}

func readQueryPublicationMetadata(ctx context.Context, bh BackgroundExec, account uint32, start uint64, ids []string, lookup pubsub.QueryPublicationMetadataLookup) ([]queryPublicationMetadataRow, error) {
	sql := fmt.Sprintf(`select d.datname,p.pub_name,p.query_definition,d.dat_id,p.database_id,p.account_id,p.database_name
 from mo_catalog.mo_subs s
 join mo_catalog.mo_pubs p on p.account_id=s.pub_account_id and p.account_name=s.pub_account_name and p.pub_name=s.pub_name
 join mo_catalog.mo_database d on d.account_id=s.sub_account_id and d.datname=s.sub_name and d.dat_type='subscription'
 join mo_catalog.mo_account a on a.account_id=p.account_id and a.account_name=p.account_name
 join mo_catalog.mo_account sa on sa.account_id=s.sub_account_id and sa.account_name=s.sub_account_name
 where s.sub_account_id=%d and s.pub_account_id<>s.sub_account_id and d.dat_id>%d
 and s.status=%d and s.pub_tables='' and s.pub_database=p.database_name
 and a.status<>'%s' and p.scope_kind=%d and p.database_id<>0 and p.database_name<>'*'
 and p.all_table=false and p.table_list='' and p.query_definition is not null
 and (lower(p.account_list)='all' or find_in_set(sa.account_name,p.account_list)>0)
`, account, start, pubsub.SubStatusNormal, tree.AccountStatusSuspend.String(), pubsub.PublicationScopeQuery)
	if lookup.Database != nil {
		quoted := sqlquote.String(*lookup.Database)
		sql += " and d.datname=" + quoted + " and s.sub_name=" + quoted
	}
	if lookup.Name != nil {
		sql += " and p.pub_name=" + sqlquote.String(*lookup.Name)
	}
	if len(ids) > 0 {
		sql += " and d.dat_id in (" + strings.Join(ids, ",") + ")"
	} else {
		sql += " order by d.dat_id limit 128"
	}
	system := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err := bh.Exec(system, sql); err != nil {
		return nil, err
	}
	results, err := getResultSet(system, bh)
	if err != nil {
		return nil, err
	}
	var rows []queryPublicationMetadataRow
	for _, r := range results {
		for i := uint64(0); i < r.GetRowCount(); i++ {
			database, err := r.GetString(system, i, 0)
			if err != nil {
				return nil, err
			}
			publication, err := r.GetString(system, i, 1)
			if err != nil {
				return nil, err
			}
			definition, err := r.GetString(system, i, 2)
			if err != nil {
				return nil, err
			}
			localID, err := r.GetUint64(system, i, 3)
			if err != nil {
				return nil, err
			}
			sourceID, err := r.GetUint64(system, i, 4)
			if err != nil {
				return nil, err
			}
			publisherID, err := r.GetUint64(system, i, 5)
			if err != nil {
				return nil, err
			}
			sourceDatabase, err := r.GetString(system, i, 6)
			if err != nil {
				return nil, err
			}
			rows = append(rows, queryPublicationMetadataRow{
				database: database, publication: publication, definition: definition, sourceDatabase: sourceDatabase,
				localID: localID, sourceID: sourceID, publisherID: publisherID,
			})
		}
	}
	return rows, nil
}
