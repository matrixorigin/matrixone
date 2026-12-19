// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package v4_0_6

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

type publicationCatalogColumn struct {
	name, definition, columnType, defaultValue string
	nullable                                   bool
	position                                   int32
}

var queryPublicationColumns = []publicationCatalogColumn{
	{name: "scope_kind", definition: "tinyint unsigned not null default 0 after comment", columnType: "tinyint unsigned", defaultValue: "0", position: 14},
	{name: "query_definition", definition: "text default null after scope_kind", columnType: "text", nullable: true, position: 15},
}

func (c publicationCatalogColumn) matches(actual versions.ColumnInfo) bool {
	return strings.EqualFold(actual.ColType, c.columnType) && actual.Nullable == c.nullable &&
		(actual.Default == c.defaultValue || c.nullable && strings.EqualFold(actual.Default, "NULL"))
}

// EnsureQueryPublicationCatalog is called with the upgrade-version lock held.
// A ready catalog created by an earlier build can still lack the two new
// columns when its version and offset are already current.
func EnsureQueryPublicationCatalog(txn executor.TxnExecutor) error {
	const account = catalog.System_Account
	lastLegacy, err := versions.CheckTableColumn(txn, account, catalog.MO_CATALOG, catalog.MO_PUBS, "comment")
	if err != nil {
		return err
	}
	if !lastLegacy.IsExits || lastLegacy.Position != 13 {
		return moerr.NewInternalErrorNoCtx("incompatible legacy mo_pubs column order")
	}

	observed := make([]versions.ColumnInfo, len(queryPublicationColumns))
	var changed bool
	for i, spec := range queryPublicationColumns {
		col, err := versions.CheckTableColumn(txn, account, catalog.MO_CATALOG, catalog.MO_PUBS, spec.name)
		if err != nil {
			return err
		}
		observed[i] = col
		if !col.IsExits {
			changed = true
			continue
		}
		expected := spec.position
		if i == 1 && !observed[0].IsExits {
			expected--
		}
		if !spec.matches(col) || col.Position != expected {
			return moerr.NewInternalErrorNoCtxf("incompatible mo_pubs column %s", spec.name)
		}
	}
	if !changed {
		return nil
	}
	for i, spec := range queryPublicationColumns {
		if observed[i].IsExits {
			continue
		}
		result, err := txn.Exec("alter table mo_catalog.mo_pubs add column "+spec.name+" "+spec.definition,
			executor.StatementOption{}.WithAccountID(account).WithDisableLog())
		if err != nil {
			return err
		}
		result.Close()
	}
	for _, spec := range queryPublicationColumns {
		col, err := versions.CheckTableColumn(txn, account, catalog.MO_CATALOG, catalog.MO_PUBS, spec.name)
		if err != nil {
			return err
		}
		if !col.IsExits || !spec.matches(col) || col.Position != spec.position {
			return moerr.NewInternalErrorNoCtxf("query publication column %s is unavailable after upgrade", spec.name)
		}
	}
	return nil
}

// EnsureQueryPublicationSources creates and backfills the derived directory
// in the version-lock transaction, after the mo_pubs column upgrade. A
// committed directory in the protected task database is the migration
// marker. Fresh bootstrap creates it with mo_pubs in the same transaction.
func EnsureQueryPublicationSources(txn executor.TxnExecutor) error {
	exists, comment, err := versions.CheckTableComment(txn, catalog.System_Account, catalog.MOTaskDB, catalog.MO_QUERY_PUBLICATION_SOURCES)
	if err != nil {
		return err
	}
	if exists {
		if comment != pubsub.QueryPublicationSourceCatalogComment {
			return moerr.NewInternalErrorNoCtx("unexpected object at mo_task.mo_query_publication_sources")
		}
		return nil
	}
	opts := executor.StatementOption{}.WithAccountID(catalog.System_Account).WithDisableLog()
	result, err := txn.Exec(pubsub.QueryPublicationSourceCatalogDDL, opts)
	if err != nil {
		return err
	}
	result.Close()

	const batchSize = 32
	type publication struct {
		account  int32
		name     string
		database uint64
		ids      []uint64
	}
	var next string
	for {
		query := fmt.Sprintf(`select account_id,pub_name,database_id,query_definition from mo_catalog.mo_pubs
where scope_kind=%d and database_id<>0 and database_name<>'*' and all_table=false and table_list=''
and length(query_definition)<=%d%s order by account_id,pub_name limit %d`,
			pubsub.PublicationScopeQuery, pubsub.MaxQueryPublicationDefinitionBytes, next, batchSize)
		result, err := txn.Exec(query, opts)
		if err != nil {
			return err
		}
		batch := make([]publication, 0, batchSize)
		result.ReadRows(func(n int, cols []*vector.Vector) bool {
			for i := 0; i < n; i++ {
				definition, _ := pubsub.DecodeQueryPublication(cols[3].GetStringAt(i))
				batch = append(batch, publication{
					account:  vector.GetFixedAtWithTypeCheck[int32](cols[0], i),
					name:     cols[1].GetStringAt(i),
					database: vector.GetFixedAtWithTypeCheck[uint64](cols[2], i),
					ids:      pubsub.QueryPublicationSourceIDs(definition),
				})
			}
			return true
		})
		result.Close()
		for _, pub := range batch {
			if sql := pubsub.InsertQueryPublicationSourcesSQL(uint32(pub.account), pub.database, pub.name, pub.ids); sql != "" {
				inserted, err := txn.Exec(sql, opts)
				if err != nil {
					return err
				}
				inserted.Close()
			}
		}
		if len(batch) < batchSize {
			return nil
		}
		last := batch[len(batch)-1]
		next = fmt.Sprintf(" and (account_id>%d or (account_id=%d and pub_name>%s))",
			last.account, last.account, sqlquote.String(last.name))
	}
}
