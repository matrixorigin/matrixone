// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package v4_0_7

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

const publicationSource = "json_extract(p.extra, '$.source_account_id')"

// Stopped upgrade runs on a full catalog CN. Start from publications, not
// databases: an inner join could report completion for a stale binding.
const pendingPublicationSources = "select cast(p.account_id as char), p.pub_name, cast(d.account_id as char), " +
	"(p.extra is null or json_type(p.extra) = 'OBJECT') " +
	"from mo_catalog.mo_pubs p left join mo_catalog.mo_database d " +
	"on d.dat_id = p.database_id and d.datname = p.database_name and d.dat_id <> 0 " +
	"where p.database_name <> '*' and (d.account_id is null or " +
	"not (json_type(" + publicationSource + ") <=> 'INTEGER') or " +
	"not (json_unquote(" + publicationSource + ") <=> cast(d.account_id as char))) " +
	"order by p.account_id, p.pub_name"

func upgradePublicationSources(tx executor.TxnExecutor) (bool, error) {
	opts := versions.UpgradeStatementOption(catalog.System_Account)
	col, err := versions.CheckTableColumn(tx, catalog.System_Account, catalog.MO_CATALOG, catalog.MO_PUBS, "extra")
	if err != nil {
		return false, err
	}
	if !col.IsExits {
		res, err := tx.Exec("alter table mo_catalog.mo_pubs add column extra json null", opts)
		if err != nil {
			return false, err
		}
		res.Close()
		return true, nil // Commit DDL before planning SQL referencing extra.
	}
	if !strings.EqualFold(col.ColType, versions.T_json) || !col.Nullable {
		return false, &CatalogConflict{"mo_pubs.extra must be nullable JSON"}
	}

	return backfillPublicationSourcePage(tx, opts)
}

func backfillPublicationSourcePage(tx executor.TxnExecutor, opts executor.StatementOption) (bool, error) {
	res, err := tx.Exec(fmt.Sprintf("%s limit %d", pendingPublicationSources, CatalogDataPageSize), opts)
	if err != nil {
		return false, err
	}
	type binding struct{ publisher, publication, source string }
	var page []binding
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			publisher, publication := cols[0].GetStringAt(i), cols[1].GetStringAt(i)
			if cols[2].IsNull(uint64(i)) {
				err = &CatalogConflict{fmt.Sprintf("mo_pubs %s/%q: missing or stale database binding", publisher, publication)}
				return false
			}
			if !vector.GetFixedAtWithTypeCheck[bool](cols[3], i) {
				err = &CatalogConflict{fmt.Sprintf("mo_pubs %s/%q: extra is not a JSON object", publisher, publication)}
				return false
			}
			page = append(page, binding{publisher, publication, cols[2].GetStringAt(i)})
		}
		return true
	})
	res.Close()
	if err != nil {
		return false, err
	}
	const update = "update mo_catalog.mo_pubs set extra = json_set(coalesce(extra, json_object()), " +
		"'$.source_account_id', cast(? as int unsigned)) where account_id = ? and pub_name = ?"
	for _, b := range page {
		res, err := tx.Exec(update, opts.WithParams([]string{b.source, b.publisher, b.publication}))
		if err != nil {
			return false, err
		}
		affected := res.AffectedRows
		res.Close()
		if affected != 1 {
			return false, moerr.NewInvalidStateNoCtxf("publication source backfill for %s/%q updated %d rows", b.publisher, b.publication, affected)
		}
	}
	return len(page) != 0, nil // Only an empty verification page is complete.
}
