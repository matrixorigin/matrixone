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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

// The readers of one scan get the same key filter: its keys are encoded once,
// however many readers there are.
func TestScanReadersEncodeFilterKeysOnce(t *testing.T) {
	keys := []int64{3, 1, 4, 5, 9}
	for _, num := range []int{1, 4} {
		proc := testutil.NewProcess(t)
		expr := readutil.MakeInExprForTest(
			readutil.MakeColExprForTest(0, types.T_int64, issue26796PKName), keys, types.T_int64, proc.Mp())
		check := func(readers []engine.Reader, err error, encoded uint64) {
			t.Helper()
			require.NoError(t, err)
			require.Len(t, readers, num)
			closeReaders(readers)
			require.Equal(t, uint64(len(keys)), encoded)
		}

		snapshot := timestamp.Timestamp{PhysicalTime: 42}
		txn, _ := newIssue26796TxnAt(t, snapshot)
		txn.engine.fs = proc.GetFileService()
		before := readutil.EncodePKRowsForTest()
		readers, err := txn.engine.BuildBlockReaders(context.Background(), proc, snapshot,
			expr, issue26796TableDef(), partitionTestRanges(1, 2, 3, 4), num)
		check(readers, err, readutil.EncodePKRowsForTest()-before)

		tbl := txn.tableOps.existAndActive(genTableKey(1, issue26796Table, issue26796DBID, issue26796DB))
		require.NotNil(t, tbl)
		tbl.proc.Store(proc)
		op := txn.op.(*mock_frontend.MockTxnOperator)
		op.EXPECT().IsSnapOp().Return(false).AnyTimes()
		require.Equal(t, snapshot, tbl.db.op.SnapshotTS())
		data := readutil.NewBlockListRelationData(0,
			readutil.WithPartitionState(logtailreplay.NewPartitionState("", false, issue26796TblID, false)))
		for id := byte(1); id <= 4; id++ {
			data.AppendBlockInfo(&objectio.BlockInfo{BlockID: types.Blockid{id}})
		}
		before = readutil.EncodePKRowsForTest()
		readers, err = tbl.BuildReaders(context.Background(), proc, expr, data, num, 0, false,
			engine.Policy_CheckAll, engine.FilterHint{})
		check(readers, err, readutil.EncodePKRowsForTest()-before)
	}
}
