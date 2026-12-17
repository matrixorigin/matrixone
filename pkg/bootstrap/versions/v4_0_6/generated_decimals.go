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
	"context"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"go.uber.org/zap"
)

type generatedDecimalRebuild struct {
	table   string
	columns []string
}

// Collect candidates from persisted catalog bytes, before the ordinary
// compiler resolver normalizes them. Close the scan before executing DDL.
func legacyGeneratedDecimalTables(
	ctx context.Context, txn executor.TxnExecutor, accountID uint32,
) ([]generatedDecimalRebuild, error) {
	const sql = `select c.att_database, c.att_relname, c.attname, c.attr_generated
		from mo_catalog.mo_columns c
		join mo_catalog.mo_tables t on c.att_relname_id = t.rel_id and c.account_id = t.account_id
		where c.account_id = %d and c.attr_has_generated = 1 and c.att_is_hidden = 0
		  and t.relkind in ('r', 'cluster')
		order by c.att_database, c.att_relname, c.attname`
	result, err := txn.Exec(fmt.Sprintf(sql, accountID), executor.StatementOption{}.WithAccountID(accountID))
	if err != nil {
		return nil, err
	}
	defer result.Close()

	var tables []generatedDecimalRebuild
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := range rows {
			if err = ctx.Err(); err != nil {
				return false
			}
			table := sqlquote.QualifiedIdent(cols[0].GetStringAt(i), cols[1].GetStringAt(i))
			column := cols[2].GetStringAt(i)
			var generated pbplan.GeneratedCol
			if decodeErr := types.Decode(cols[3].GetBytesAt(i), &generated); decodeErr != nil {
				getLogger(txn.Txn().TxnOptions().CN).Error("decode generated column during decimal upgrade", zap.String("table", table), zap.String("column", column), zap.Error(decodeErr))
				err = decodeErr
				return false
			}
			changed, migrateErr := plan.LegacyCatalogGeneratedExprChanged(ctx, &generated)
			if migrateErr != nil {
				getLogger(txn.Txn().TxnOptions().CN).Error("bind generated column during decimal upgrade", zap.String("table", table), zap.String("column", column), zap.Error(migrateErr))
				err = migrateErr
				return false
			}
			if !changed {
				continue
			}
			if len(tables) == 0 || tables[len(tables)-1].table != table {
				tables = append(tables, generatedDecimalRebuild{table: table})
			}
			rebuild := &tables[len(tables)-1]
			rebuild.columns = append(rebuild.columns, column)
		}
		return true
	})
	return tables, err
}

func reconcileGeneratedDecimals(ctx context.Context, txn executor.TxnExecutor, accountID uint32) error {
	tables, err := legacyGeneratedDecimalTables(ctx, txn, accountID)
	if err != nil {
		return err
	}
	lower := int64(0)
	options := executor.StatementOption{}.WithAccountID(accountID).WithLowerCaseTableNames(&lower)
	for _, rebuild := range tables {
		result, err := txn.Exec("ALTER TABLE "+rebuild.table+" ALGORITHM=COPY",
			options.WithGeneratedDecimalReconcile(rebuild.columns))
		if err != nil {
			getLogger(txn.Txn().TxnOptions().CN).Error("reconcile generated decimals failed; check assignment range, duplicate and foreign keys before retry",
				zap.Uint32("account", accountID), zap.String("table", rebuild.table), zap.Error(err))
			return err
		}
		result.Close()
	}
	return nil
}
