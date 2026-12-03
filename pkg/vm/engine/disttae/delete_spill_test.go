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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/stretchr/testify/require"
)

// Exercise the transaction owner and real file writer together. The old
// implementation either spills both tables or ignores oversized DELETE bytes.
func TestDeleteCommitSpillRetainsSmallTables(t *testing.T) {
	for _, mode := range []string{"row budget", "row boundary", "byte budget", "byte boundary", "under budgets"} {
		t.Run(mode, func(t *testing.T) {
			txn, _, fs, large := newR32MaterializingFixture(t)
			t.Cleanup(func() {
				for i := range txn.writes {
					txn.releaseWorkspaceEntryBatchLocked(i)
				}
				txn.writes = nil
			})
			large.db.accountId = 1
			large.extraInfo = &api.SchemaExtra{}
			small := &txnTable{accountId: 1, tableId: 47, tableName: "small_delete", db: large.db,
				eng: txn.engine, tableDef: large.tableDef, extraInfo: &api.SchemaExtra{}}
			small.proc.Store(txn.proc)
			txn.tableOps.addCreateTable(genTableKey(1, small.tableName, large.db.databaseId, large.db.databaseName), 0, small)
			txn.commitWorkspaceThreshold = 1 << 20
			txn.engine.config.insertEntryMaxCount = 5
			want := map[string][]int64{large.tableName: {10, 20, 30, 40, 50, 60}, small.tableName: {70, 80}}
			if mode != "row budget" {
				want[large.tableName], want[small.tableName] = []int64{10, 20}, []int64{70}
			}
			if mode == "row boundary" {
				txn.engine.config.insertEntryMaxCount = 3
			}
			rowids := map[int64]types.Rowid{}
			for _, table := range []*txnTable{small, large} {
				bat := newDeleteBatchForTest(t, txn.proc, want[table.tableName])
				for i, pk := range want[table.tableName] {
					rowids[pk] = vector.GetFixedAtNoTypeCheck[types.Rowid](bat.Vecs[0], i)
				}
				if table == small && mode == "byte budget" {
					txn.commitWorkspaceThreshold = uint64(bat.Size() + 1)
				}
				appendWorkspaceEntryForTest(t, txn, Entry{typ: DELETE, accountId: 1, databaseId: table.db.databaseId,
					tableId: table.tableId, databaseName: table.db.databaseName, tableName: table.tableName, bat: bat, attrs: []string{objectio.PhysicalAddr_Attr, "a"}})
			}
			if mode == "byte boundary" {
				txn.commitWorkspaceThreshold = txn.scanInMemWriteSize(0, DELETE)
			}
			ctx := defines.AttachAccountId(t.Context(), 1)
			txn.Lock()
			err := txn.dumpBatchLocked(ctx, -1)
			txn.Unlock()
			require.NoError(t, err)
			memory, durable := map[string][]int64{}, map[string][]int64{}
			for _, entry := range txn.writes {
				if entry.fileName == "" {
					memory[entry.tableName] = append(memory[entry.tableName], vector.MustFixedColWithTypeCheck[int64](entry.bat.Vecs[1])...)
					continue
				}
				stat := objectio.ObjectStats(entry.bat.Vecs[0].GetBytesAt(0))
				reader, err := ioutil.NewObjectReader(fs, stat.ObjectLocation())
				require.NoError(t, err)
				func() {
					rows, release, err := reader.LoadColumns(ctx, []uint16{0, 1}, nil, 0, txn.proc.Mp())
					require.NoError(t, err)
					defer release()
					for i, pk := range vector.MustFixedColWithTypeCheck[int64](rows.Vecs[1]) {
						require.Equal(t, rowids[pk], vector.GetFixedAtNoTypeCheck[types.Rowid](rows.Vecs[0], i))
						durable[entry.tableName] = append(durable[entry.tableName], pk)
					}
				}()
			}
			if mode == "under budgets" {
				require.Equal(t, want, memory)
				require.Empty(t, durable)
			} else {
				require.Equal(t, map[string][]int64{small.tableName: want[small.tableName]}, memory)
				require.ElementsMatch(t, want[large.tableName], durable[large.tableName])
				require.NotContains(t, durable, small.tableName)
			}
			require.NoError(t, txn.checkWorkspaceAccountingLocked())
		})
	}
}
