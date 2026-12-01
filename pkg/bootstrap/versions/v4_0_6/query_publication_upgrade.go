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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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
// The ready 4.0.6/5 catalog may predate these additive columns even though its
// version and offset are already current.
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
