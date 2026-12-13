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

package aggexec

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestAnyValueBatchFillReturnsSetRawBytesAtError(t *testing.T) {
	inputMp := mpool.MustNewZero()
	input := vector.NewVec(types.T_varchar.ToType(), inputMp)
	require.NoError(t, vector.AppendBytes(input, make([]byte, 4096), false, inputMp))
	defer input.Free(inputMp)

	exec, limitedMp, filler := newLimitedAnyValueExec(t)
	defer cleanupLimitedAnyValueExec(exec, limitedMp, filler)

	err := exec.BatchFill(0, []uint64{1}, []*vector.Vector{input})
	require.Error(t, err)
	require.True(t, exec.state[0].vecs[0].IsNull(0))
}

func TestAnyValueBatchMergeReturnsSetRawBytesAtError(t *testing.T) {
	inputMp := mpool.MustNewZero()
	input := vector.NewVec(types.T_varchar.ToType(), inputMp)
	require.NoError(t, vector.AppendBytes(input, make([]byte, 4096), false, inputMp))
	defer input.Free(inputMp)

	sourceMp := mpool.MustNewZero()
	source := makeAnyValueExec(sourceMp, 1, types.T_varchar.ToType()).(*groupAggExec)
	require.NoError(t, source.GroupGrow(1))
	require.NoError(t, source.BatchFill(0, []uint64{1}, []*vector.Vector{input}))
	defer source.Free()

	target, limitedMp, filler := newLimitedAnyValueExec(t)
	defer cleanupLimitedAnyValueExec(target, limitedMp, filler)

	err := target.BatchMerge(source, 0, []uint64{1})
	require.Error(t, err)
	require.True(t, target.state[0].vecs[0].IsNull(0))
}

func TestAnyValueIntermediateRoundTripPreservesStringValue(t *testing.T) {
	mp := mpool.MustNewZero()
	typ := types.T_varbinary.ToType()
	input := vector.NewVec(typ, mp)
	require.NoError(t, vector.AppendBytes(input, []byte("binary"), false, mp))
	source := makeAnyValueExec(mp, AggIdOfAny, typ)
	require.NoError(t, source.GroupGrow(1))
	require.NoError(t, source.BulkFill(0, []*vector.Vector{input}))
	var wire bytes.Buffer
	require.NoError(t, source.SaveIntermediateResultOfChunk(0, &wire))

	restored := makeAnyValueExec(mp, AggIdOfAny, typ)
	require.NoError(t, restored.UnmarshalFromReader(bytes.NewReader(wire.Bytes()), mp))
	results, err := restored.Flush()
	require.NoError(t, err)
	require.Equal(t, typ.Oid, results[0].GetType().Oid)
	require.Equal(t, "binary", results[0].GetStringAt(0))

	results[0].Free(results[0].MPool())
	restored.Free()
	source.Free()
	input.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func newLimitedAnyValueExec(t *testing.T) (*groupAggExec, *mpool.MPool, []byte) {
	t.Helper()

	limitedMp, err := mpool.NewMPool("any-value-limited", 1024*1024, mpool.NoFixed)
	require.NoError(t, err)

	exec := makeAnyValueExec(limitedMp, 1, types.T_varchar.ToType()).(*groupAggExec)
	require.NoError(t, exec.GroupGrow(1))

	remaining := 1024*1024 - limitedMp.CurrNB()
	require.Greater(t, remaining, int64(4096))
	filler, err := limitedMp.Alloc(int(remaining-1024), true)
	require.NoError(t, err)

	return exec, limitedMp, filler
}

func cleanupLimitedAnyValueExec(exec *groupAggExec, mp *mpool.MPool, filler []byte) {
	if filler != nil {
		mp.Free(filler)
	}
	exec.Free()
	mpool.DeleteMPool(mp)
}

// makeAnyValueExec builds an ANY_VALUE executor under any aggregate id.
func makeAnyValueExec(mp *mpool.MPool, id int64, param types.Type) AggFuncExec {
	exec, err := newGroupAggExec(mp, id, anyValueDef(param), false)
	if err != nil {
		panic(err)
	}
	return exec
}
