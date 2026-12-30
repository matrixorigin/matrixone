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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/stretchr/testify/require"
)

func TestClusterRestorePublicationTableSelection(t *testing.T) {
	for _, tc := range []struct {
		name    string
		owner   uint32
		missing bool
	}{
		{"publisher database", 4, false},
		{"recipient data branch", 7, false},
		{"missing selected table", 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccount(t.Context(), 4, 2, 3)
			pub := &pubsub.PubInfo{PubAccountId: 4, PubAccountName: "publisher", PubName: "p", DbName: "app", DbId: 11, TablesStr: "sales,stock", SubAccountsStr: "reader"}
			bh := &queryPublicationMetadataTestExec{t: t}
			bh.init()
			dbSQL, err := getSqlForGetDbIdAndType(ctx, "app", true, uint64(tc.owner))
			require.NoError(t, err)
			publisherSQL, err := getSqlForGetDbIdAndType(ctx, "app", true, 4)
			require.NoError(t, err)
			// The restored database has a new ID. A cross-account branch
			// belongs to the recipient even though the publisher owns p.
			members := fmt.Sprintf("select relname from mo_catalog.mo_tables where account_id = %d and reldatabase_id = 91", tc.owner)
			var writes []string
			bh.read = func(ctx context.Context, sql string) (ExecResult, error) {
				switch {
				case sql == getAccountIdNamesSql:
					return newMrsForGetAllAccounts([][]any{{int64(4), "publisher", "open", uint64(1), nil}, {int64(7), "reader", "open", uint64(1), nil}}), nil
				case sql == "select account_id from mo_catalog.mo_account where account_id in (7) for share":
					return newMrsForRestoreStringRows([]string{"account_id"}, [][]any{{int64(7)}}), nil
				case sql == dbSQL:
					typ := ""
					if tc.owner == 7 {
						typ = catalog.SystemDBTypeDataBranch
					}
					return newMrsForRestoreStringRows([]string{"dat_id", "dat_type"}, [][]any{{uint64(91), typ}}), nil
				case sql == publisherSQL, strings.HasPrefix(sql, getSubsSql):
				case sql == members:
					id, err := defines.GetAccountId(ctx)
					require.NoError(t, err)
					require.Equal(t, tc.owner, id)
					rows := [][]any{{"sales"}, {"other"}}
					if !tc.missing {
						rows = append(rows, []any{"stock"})
					}
					return newMrsForRestoreStringRows([]string{"relname"}, rows), nil
				case strings.HasPrefix(sql, "insert into mo_catalog.mo_"):
					writes = append(writes, sql)
				default:
					t.Fatalf("unexpected replay query %q", sql)
				}
				return &MysqlResultSet{}, nil
			}
			err = createPublicationFromRestoreInfo(ctx, bh, pub, 1234)
			require.Contains(t, bh.executedSQLs, members)
			if tc.missing {
				require.ErrorContains(t, err, "table 'stock' not exists")
				require.Empty(t, writes)
				return
			}
			require.NoError(t, err)
			require.Len(t, writes, 2)
			require.Contains(t, writes[0], "(4, 'publisher', 'p', 'app', 91, false, 'sales,stock', 'reader'")
			require.Contains(t, writes[1], "(7, 'reader', 4, 'publisher', 'p'")
		})
	}
}
