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

package dependent

import (
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestSharedSourceConsumesSplitRecordBeforeProducerDemand(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZeroNoFixed())
	const capBytes = 512 * mpool.MB
	budget := process.MustNewExecutionResourceBudget(capBytes, capBytes)
	defer budget.Close()
	require.NoError(t, budget.SetSpillCaps(512*mpool.MB, 4))
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer generation.Close()
	registry, err := mpool.NewAllocationAccountRegistry(1, 256)
	require.NoError(t, err)
	account, err := registry.OpenWithController(capBytes, generation)
	require.NoError(t, err)
	defer func() {
		account.Seal()
		_, err := registry.Finalize(account)
		require.NoError(t, err)
		require.Zero(t, generation.Used())
		require.Zero(t, budget.SpillDiskUsed())
		require.Zero(t, budget.SpillFDUsed())
	}()

	// One producer batch exceeds the actual 64 MiB decoded spill-record
	// limit. The first record would not satisfy a WHEN predicate on the
	// byte value; the second already does. The producer must not be pulled
	// a second time to discover that record.
	q := &plan.Query{StmtType: plan.Query_MERGE,
		Nodes:       []*plan.Node{{NodeType: plan.Node_SINK, StatementSharedCte: true}},
		Steps:       []int32{0},
		Correlation: &plan.CorrelationSpec{StepOwners: []uint32{0}}}
	execution := &Execution{template: &Template{query: q}, account: account}
	main := &region{execution: execution, proc: proc, budget: generation, sources: make([]*sourceEdge, 1)}
	execution.main = main
	edge, err := main.newSource(1)
	require.NoError(t, err)
	defer edge.close()
	main.sources[0] = edge
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer bat.Clean(proc.Mp())
	payload := make([]byte, 33*mpool.MB)
	for _, prefix := range []byte{0, 1} {
		payload[0] = prefix
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], payload, false, proc.Mp()))
	}
	bat.SetRowCount(2)
	require.NoError(t, edge.accept(bat))
	require.Positive(t, budget.SpillDiskUsed())
	// The next producer demand would fail, e.g. a source or spill-budget
	// error in a later batch. This is a deterministic forbidden pull.
	main.failure = errors.New("unexpected demand past buffered split batch")
	dependentRegion := &region{execution: execution}
	reader := &cursor{region: dependentRegion, template: &nodeTemplate{
		node:      &plan.Node{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}},
		readerIDs: []int{0}}}
	defer func() {
		if reader.ownedInput != nil {
			reader.ownedInput.Clean(reader.ownedInputMP)
		}
	}()
	for _, want := range []byte{0, 1} {
		task, err := reader.readSource(context.Background())
		require.NoError(t, err)
		require.Nil(t, task, "buffered readable record requires no producer demand")
		require.NotNil(t, reader.ownedInput)
		require.Equal(t, 1, reader.ownedInput.RowCount())
		require.Equal(t, want, reader.ownedInput.Vecs[0].GetBytesAt(0)[0])
		reader.ownedInput.Clean(reader.ownedInputMP)
		reader.ownedInput = nil
	}
	require.Equal(t, 2, reader.sourcePosition)
}
