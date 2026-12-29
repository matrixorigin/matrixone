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

package disttae

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/stretchr/testify/require"
)

func TestHasUncommittedTableWrites(t *testing.T) {
	for _, account := range []uint32{7, 8} {
		for _, database := range []uint64{11, 12} {
			for _, table := range []uint64{21, 22} {
				for _, typ := range []int{INSERT, DELETE, ALTER, SOFT_DELETE_OBJECT} {
					for _, rows := range []int{-1, 0, 1, 4} {
						for _, file := range []string{"", "file"} {
							t.Run(fmt.Sprintf("%d/%d/%d/%d/%d/%s", account, database, table, typ, rows, file), func(t *testing.T) {
								var b *batch.Batch
								if rows >= 0 {
									b = batch.NewWithSize(0)
									b.SetRowCount(rows)
								}
								txn := &Transaction{writes: []Entry{{accountId: account, databaseId: database, tableId: table, typ: typ, bat: b, fileName: file}}}
								want := account == 7 && database == 11 && table == 21 && (rows > 0 || file != "" || typ == SOFT_DELETE_OBJECT)
								require.Equal(t, want, txn.HasUncommittedTableWrites(7, 11, 21))
								// A rolled-back/remapped entry no longer in the active
								// workspace must not leave a sticky dirty-table flag.
								txn.writes = nil
								require.False(t, txn.HasUncommittedTableWrites(7, 11, 21))
							})
						}
					}
				}
			}
		}
	}
}
