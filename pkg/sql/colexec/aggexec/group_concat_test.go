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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/geo"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type groupConcatWarningSink struct {
	total    uint64
	codes    []uint16
	messages []string
}

type groupConcatWarningCountSink struct {
	total uint64
}

func (s *groupConcatWarningCountSink) AppendWarningCount(total uint64) {
	if ^uint64(0)-s.total < total {
		s.total = ^uint64(0)
	} else {
		s.total += total
	}
}

type cancelAfterGroupConcatWarningContext struct {
	context.Context
	exec *groupAggExec
}

func (c *cancelAfterGroupConcatWarningContext) Err() error {
	if c.exec != nil && groupConcatOf(c.exec).truncationCount > 0 {
		return context.Canceled
	}
	return nil
}

type cancelAfterGroupConcatSortContext struct {
	context.Context
	calls    int
	cancelAt int
}

func (c *cancelAfterGroupConcatSortContext) Err() error {
	c.calls++
	if c.calls >= c.cancelAt {
		return context.Canceled
	}
	return nil
}

func (s *groupConcatWarningSink) AppendWarningDiagnostic(code uint16, msg string) {
	s.AppendWarningBatch(1, []uint16{code}, []string{msg})
}

func (s *groupConcatWarningSink) AppendWarningBatch(
	total uint64,
	codes []uint16,
	messages []string,
) {
	s.total += total
	s.codes = append(s.codes, codes...)
	s.messages = append(s.messages, messages...)
}

func TestGroupConcatH0OrderedSpillAndCancellation(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID: 100,
		argTypes: []types.Type{
			types.T_varchar.ToType(),
			types.T_int64.ToType(),
		},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	newExec := func(ctx context.Context) *groupAggExec {
		exec := newGroupConcatExec(mp, info, ",")
		require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, "|")))
		SyncAggregatorsToChunkSize([]AggFuncExec{exec}, 1)
		require.NoError(t, exec.GroupGrow(1))
		ConfigureGroupConcatH0Spill(exec, 80, ctx, func() (*os.File, error) {
			file, err := os.CreateTemp(t.TempDir(), "group-concat-run-")
			if err == nil {
				err = os.Remove(file.Name())
			}
			return file, err
		}, nil)
		return exec
	}

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"c", "a", "d", "b"})
	orderKey := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(orderKey, []int64{3, 1, 4, 2}, nil, mp))

	exec := newExec(context.Background())
	require.NoError(t, exec.BatchFill(
		0,
		[]uint64{1, 1, 1, 1},
		[]*vector.Vector{values, orderKey},
	))
	result, err := exec.FlushWithContext(context.Background())
	require.NoError(t, err)
	require.Equal(t, "a|b|c|d", string(result[0].GetBytesAt(0)))
	result[0].Free(result[0].MPool())
	exec.Free()

	exec = newExec(context.Background())
	require.NoError(t, exec.BatchFill(
		0,
		[]uint64{1, 1, 1, 1},
		[]*vector.Vector{values, orderKey},
	))
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = exec.FlushWithContext(cancelled)
	require.ErrorIs(t, err, context.Canceled)
	exec.Free()

	values.Free(mp)
	orderKey.Free(mp)
}

func TestGroupConcatGroupedOrderedSpillKeepsGroupAddressing(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID: 100,
		argTypes: []types.Type{
			types.T_varchar.ToType(),
			types.T_int64.ToType(),
		},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
	require.NoError(t, exec.GroupGrow(3))
	ConfigureGroupConcatH0Spill(exec, groupConcatMinRunSize, context.Background(), nil, nil)

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"c", "b", "a", "d"})
	orderKey := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(orderKey, []int64{3, 2, 1, 4}, nil, mp))
	require.NoError(t, exec.BatchFill(
		0,
		[]uint64{1, 2, 1, 2},
		[]*vector.Vector{values, orderKey},
	))
	require.False(t, groupConcatOf(exec).Spilled())

	result, err := exec.FlushWithContext(context.Background())
	require.NoError(t, err)
	require.Equal(t, "a,c", string(result[0].GetBytesAt(0)))
	require.Equal(t, "b,d", string(result[0].GetBytesAt(1)))
	require.True(t, result[0].GetNulls().Contains(2))

	result[0].Free(result[0].MPool())
	values.Free(mp)
	orderKey.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatEnumOrderPayloadUsesFixedWidthStorage(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_enum.ToType(), mp)
	require.NoError(t, vector.AppendFixed(vec, types.Enum(2), false, mp))
	data := groupConcatFieldBytes(vec, 0, types.T_enum.ToType())
	require.Len(t, data, types.T_enum.ToType().TypeSize())
	require.Equal(t, types.Enum(2), types.DecodeEnum(data))
	vec.Free(mp)
}

func TestGroupConcatH0SpillBoundaries(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID: 101,
		argTypes: []types.Type{
			types.T_varchar.ToType(),
			types.T_int64.ToType(),
		},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	newExec := func() *groupAggExec {
		exec := newGroupConcatExec(mp, info, ",")
		require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
		SyncAggregatorsToChunkSize([]AggFuncExec{exec}, 1)
		require.NoError(t, exec.GroupGrow(1))
		return exec
	}

	empty := newExec()
	ConfigureGroupConcatH0Spill(
		empty,
		groupConcatMaxH0RunSize+1,
		nil,
		func() (*os.File, error) {
			return nil, errors.New("must not create a file for empty input")
		},
		nil,
	)
	require.Equal(t, groupConcatMaxH0RunSize, groupConcatOf(empty).h0SpillLimit)
	result, err := empty.FlushWithContext(nil)
	require.NoError(t, err)
	require.True(t, result[0].IsNull(0))
	result[0].Free(result[0].MPool())
	empty.Free()

	createErr := errors.New("create spill run")
	failing := newExec()
	ConfigureGroupConcatH0Spill(
		failing,
		1,
		context.Background(),
		func() (*os.File, error) { return nil, createErr },
		nil,
	)
	value := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"x"})
	key := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(key, int64(1), false, mp))
	err = failing.BatchFill(0, []uint64{1}, []*vector.Vector{value, key})
	require.NoError(t, err)
	err = groupConcatOf(failing).spillOrderedState(context.Background())
	require.ErrorIs(t, err, createErr)
	value.Free(mp)
	key.Free(mp)
	failing.Free()

	count := makeCountStarExec(t, mp, types.T_int64.ToType())
	require.NoError(t, count.GroupGrow(1))
	result, err = FlushWithContext(nil, count)
	require.NoError(t, err)
	require.Equal(t, int64(0), vector.GetFixedAtNoTypeCheck[int64](result[0], 0))
	result[0].Free(result[0].MPool())
	count.Free()
}

func TestGroupConcatAccountedOrderedSpillErrors(t *testing.T) {
	info := multiAggInfo{
		aggID:     104,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	tests := []struct {
		name string
		fill func(*groupAggExec, []*vector.Vector) error
	}{
		{
			name: "bulk fill",
			fill: func(exec *groupAggExec, vectors []*vector.Vector) error {
				return exec.BulkFill(0, vectors)
			},
		},
		{
			name: "batch fill",
			fill: func(exec *groupAggExec, vectors []*vector.Vector) error {
				return exec.BatchFill(0, []uint64{1}, vectors)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			registry, account, allocation := newTestAggregateAllocation(t)
			exec := newGroupConcatExec(mp, info, ",")
			require.NoError(t, exec.SetAllocationAccount(allocation))
			require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
			require.NoError(t, exec.GroupGrow(1))

			createErr := errors.New("create accounted spill run")
			ConfigureGroupConcatH0Spill(
				exec,
				groupConcatMinRunSize,
				context.Background(),
				func() (*os.File, error) { return nil, createErr },
				nil,
			)
			values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{
				strings.Repeat("x", int(groupConcatMinRunSize)),
			})
			keys := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"k"})
			err := tc.fill(exec, []*vector.Vector{values, keys})
			require.ErrorIs(t, err, createErr)

			values.Free(mp)
			keys.Free(mp)
			exec.Free()
			require.NoError(t, exec.ClearAllocationAccount(allocation))
			finishTestAggregateAllocation(t, registry, account)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestGroupConcatOrderedSortCancellationReleasesScratch(t *testing.T) {
	mp := mpool.MustNewZero()
	exec := newGroupConcatExec(mp, multiAggInfo{
		aggID:     105,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
	entries := []groupConcatEntry{{
		concatPayload: appendPayloadField(nil, []byte("value"), false),
		orderPayload:  appendPayloadField(nil, []byte("key"), false),
	}}
	ctx := &cancelAfterGroupConcatSortContext{
		Context:  context.Background(),
		cancelAt: 1,
	}
	_, _, err := groupConcatOf(exec).sortEntries(ctx, entries)
	require.ErrorIs(t, err, context.Canceled)

	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatSpillWatermarkExcludesRunMetadata(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID: 102,
		argTypes: []types.Type{
			types.T_varchar.ToType(),
			types.T_varchar.ToType(),
		},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
	SyncAggregatorsToChunkSize([]AggFuncExec{exec}, 1)
	require.NoError(t, exec.GroupGrow(1))
	fileCreates := 0
	ConfigureGroupConcatH0Spill(exec, groupConcatMinRunSize, context.Background(), func() (*os.File, error) {
		fileCreates++
		return nil, errors.New("run metadata must not trigger an active spill")
	}, nil)

	descriptorCapacity := int(groupConcatMinRunSize/(4*8)) + 1
	groupConcatOf(exec).orderedSpillRuns = [][]groupConcatSpillRun{make([]groupConcatSpillRun, 0, descriptorCapacity)}
	require.GreaterOrEqual(t, exec.Size(), groupConcatMinRunSize)
	require.Less(t, exec.states.savedBytes(), groupConcatMinRunSize)

	value := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"x"})
	key := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"k"})
	require.NoError(t, exec.BatchFill(0, []uint64{1}, []*vector.Vector{value, key}))
	require.Zero(t, fileCreates)
	require.Empty(t, groupConcatOf(exec).orderedSpillRuns[0])

	value.Free(mp)
	key.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatInputSpillBoundsRunsAndWriteAmplification(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID: 103,
		argTypes: []types.Type{
			types.T_varchar.ToType(),
			types.T_varchar.ToType(),
		},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, "")))
	groupConcatOf(exec).maxLen = 4
	SyncAggregatorsToChunkSize([]AggFuncExec{exec}, 1)
	require.NoError(t, exec.GroupGrow(1))

	var peakMemory, spillBytes, spillRows int64
	ConfigureGroupConcatH0Spill(exec, groupConcatMinRunSize, context.Background(), func() (*os.File, error) {
		file, err := os.CreateTemp(t.TempDir(), "group-concat-bounded-runs-")
		if err == nil {
			err = os.Remove(file.Name())
		}
		return file, err
	}, func(bytes, rows, retainedMemory int64) {
		spillBytes += bytes
		spillRows += rows
		peakMemory = max(peakMemory, retainedMemory)
	})

	const (
		rowCount = 160
		keySize  = 20 * 1024
	)
	values := make([]string, rowCount)
	keys := make([]string, rowCount)
	groups := make([]uint64, rowCount)
	for i := range rowCount {
		values[i] = fmt.Sprintf("%04d", i)
		keys[i] = fmt.Sprintf("%06d%s", rowCount-i, strings.Repeat("k", keySize-6))
		groups[i] = 1
	}
	valueVec := buildVarlenVec(t, mp, types.T_varchar.ToType(), values)
	keyVec := buildVarlenVec(t, mp, types.T_varchar.ToType(), keys)
	require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{valueVec, keyVec}))

	require.LessOrEqual(t, len(groupConcatOf(exec).orderedSpillRuns[0]), groupConcatMergeFanIn)
	require.LessOrEqual(t, spillRows, int64(rowCount*2))
	require.Less(t, spillBytes, int64(rowCount*keySize*3))
	require.Less(t, peakMemory, int64(groupConcatMinRunSize*10))

	result, err := exec.FlushWithContext(context.Background())
	require.NoError(t, err)
	require.Len(t, result[0].GetBytesAt(0), int(groupConcatOf(exec).maxLen))
	require.LessOrEqual(t, len(groupConcatOf(exec).orderedSpillRuns[0]), groupConcatMergeFanIn)
	require.LessOrEqual(t, spillRows, int64(rowCount*2))
	require.Less(t, spillBytes, int64(rowCount*keySize*3))

	result[0].Free(result[0].MPool())
	valueVec.Free(mp)
	keyVec.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatGroupedDistinctSpillAndCancellation(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     97,
		distinct:  true,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
	require.NoError(t, exec.GroupGrow(2))
	fileCreates := 0
	ConfigureGroupConcatH0Spill(exec, 1, context.Background(), func() (*os.File, error) {
		fileCreates++
		file, err := os.CreateTemp(t.TempDir(), "group-concat-grouped-")
		if err == nil {
			err = os.Remove(file.Name())
		}
		return file, err
	}, nil)

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"a", "a", "b", "c"})
	keys := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{
		strings.Repeat("b", int(groupConcatMinRunSize)),
		strings.Repeat("a", int(groupConcatMinRunSize)),
		strings.Repeat("c", int(groupConcatMinRunSize)),
		strings.Repeat("a", int(groupConcatMinRunSize)),
	})
	require.NoError(t, exec.BatchFill(
		0,
		[]uint64{1, 1, 1, 2},
		[]*vector.Vector{values, keys},
	))
	require.Equal(t, 1, fileCreates)
	require.NotEmpty(t, groupConcatOf(exec).orderedSpillRuns[0])
	require.NotEmpty(t, groupConcatOf(exec).orderedSpillRuns[1])

	result, err := exec.FlushWithContext(context.Background())
	require.NoError(t, err)
	require.Equal(t, "a,b", string(result[0].GetBytesAt(0)))
	require.Equal(t, "c", string(result[0].GetBytesAt(1)))
	result[0].Free(result[0].MPool())
	values.Free(mp)
	keys.Free(mp)
	exec.Free()

	cancelExec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, cancelExec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
	require.NoError(t, cancelExec.GroupGrow(1))
	value := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"x"})
	key := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"k"})
	require.NoError(t, cancelExec.BatchFill(0, []uint64{1}, []*vector.Vector{value, key}))
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errors.New("cancel grouped ordered flush"))
	_, err = cancelExec.FlushWithContext(ctx)
	require.ErrorContains(t, err, "cancel grouped ordered flush")
	value.Free(mp)
	key.Free(mp)
	cancelExec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatSpillCompactsFanIn(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     98,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
	require.NoError(t, exec.GroupGrow(1))
	fileCreates := 0
	ConfigureGroupConcatH0Spill(exec, 1, context.Background(), func() (*os.File, error) {
		fileCreates++
		file, err := os.CreateTemp(t.TempDir(), "group-concat-fanin-")
		if err == nil {
			err = os.Remove(file.Name())
		}
		return file, err
	}, nil)

	groupConcatOf(exec).orderedSpillRuns = make([][]groupConcatSpillRun, 1)
	want := make([]string, groupConcatMergeFanIn+1)
	for i := range want {
		want[i] = fmt.Sprintf("%02d", i)
		entry := groupConcatEntry{
			concatPayload: appendPayloadField(nil, []byte(want[i]), false),
			orderPayload:  appendPayloadField(nil, []byte(want[i]), false),
		}
		require.NoError(t, groupConcatOf(exec).writeOrderedRun(context.Background(), 0, []groupConcatEntry{entry}))
	}
	require.Len(t, groupConcatOf(exec).orderedSpillRuns[0], groupConcatMergeFanIn+1)
	result, err := exec.FlushWithContext(context.Background())
	require.NoError(t, err)
	require.Equal(t, strings.Join(want, ","), string(result[0].GetBytesAt(0)))
	require.LessOrEqual(t, len(groupConcatOf(exec).orderedSpillRuns[0]), groupConcatMergeFanIn)
	require.Equal(t, 1, fileCreates)
	result[0].Free(result[0].MPool())
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestReadGroupConcatRunEntryRejectsTruncatedData(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "group-concat-corrupt-")
	require.NoError(t, err)
	defer file.Close()

	run := groupConcatSpillRun{}
	_, err = (&groupConcat{h0SpillData: file}).readRunEntry(&run)
	require.NoError(t, err)

	_, err = file.Write([]byte{0, 0})
	require.NoError(t, err)
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)
	run = groupConcatSpillRun{end: 2}
	_, err = (&groupConcat{h0SpillData: file}).readRunEntry(&run)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	require.NoError(t, file.Truncate(0))
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)
	_, err = file.Write([]byte{0, 0, 0, 3, 1, 2, 3})
	require.NoError(t, err)
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)
	run = groupConcatSpillRun{end: 7}
	_, err = (&groupConcat{h0SpillData: file}).readRunEntry(&run)
	require.ErrorContains(t, err, "invalid group_concat entry")
}

func TestGroupConcatDistinctAndHelpers(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     88,
		distinct:  true,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType(), types.T_int64.ToType()}),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.True(t, exec.IsDistinct())
	require.NoError(t, exec.PreAllocateGroups(1))
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.Configure([]byte("|")))

	left := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(left, []byte("a"), false, mp))
	require.NoError(t, vector.AppendBytes(left, []byte("a"), false, mp))
	require.NoError(t, vector.AppendBytes(left, nil, true, mp))
	require.NoError(t, vector.AppendBytes(left, []byte("b"), false, mp))

	right := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(right, []int64{1, 1, 9, 2}, nil, mp))

	require.NoError(t, exec.BatchFill(0, []uint64{1, 1, 1, 1}, []*vector.Vector{left, right}))
	require.Greater(t, exec.Size(), int64(0))

	vecs, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "a1|b2", string(vecs[0].GetBytesAt(0)))

	require.Equal(t, types.T_blob.ToType(), GroupConcatReturnType([]types.Type{types.T_blob.ToType()}))
	require.Equal(t, types.T_text.ToType(), GroupConcatReturnType([]types.Type{types.T_int64.ToType()}))
	nativeText := types.NewWithCharset(types.T_varchar, 64, 0, types.CharsetUTF8MB4UnicodeCI)
	groupConcatType := GroupConcatReturnType([]types.Type{nativeText})
	require.Equal(t, types.CharsetUTF8MB4UnicodeCI, groupConcatType.Charset)
	require.Equal(t, uint8(types.CollationVersionV1), groupConcatType.CollationVersion)
	for _, oid := range []types.T{
		types.T_varchar, types.T_decimal256, types.T_year, types.T_uuid,
		types.T_geometry, types.T_geometry32, types.T_array_uint8,
	} {
		require.Truef(t, IsGroupConcatSupported(oid.ToType()), "supported type %s", oid)
	}
	for _, oid := range []types.T{
		types.T_any, types.T_star, types.T_int128, types.T_uint128,
		types.T_Objectid, types.T_tuple, types.T(255),
	} {
		require.Falsef(t, IsGroupConcatSupported(types.Type{Oid: oid}),
			"unsupported type %d", oid)
	}

	left.Free(mp)
	right.Free(mp)
	vecs[0].Free(vecs[0].MPool())
	exec.Free()
}

func TestGroupConcatGeometryUsesBinaryResult(t *testing.T) {
	geometryType := types.T_geometry.ToType()
	geometry32Type := types.T_geometry32.ToType()
	require.Equal(t, types.T_blob.ToType(), GroupConcatReturnType([]types.Type{geometryType}))
	require.Equal(t, types.T_blob.ToType(), GroupConcatReturnType([]types.Type{
		types.T_varchar.ToType(), geometry32Type,
	}))
	wkb := geo.WriteWKB(geo.Point{X: 1, Y: 2})
	require.Len(t, wkb, 21)
	makeLineWKB := func(pointCount int, float32 bool) []byte {
		points := make([]geo.Coord, pointCount)
		for i := range points {
			points[i] = geo.Coord{X: float64(i), Y: float64(i + 1)}
		}
		line := geo.LineString{Points: points}
		if float32 {
			out, err := geo.WriteWKBFloat32(line)
			require.NoError(t, err)
			return out
		}
		return geo.WriteWKB(line)
	}

	t.Run("geometry WKB max-length boundary", func(t *testing.T) {
		mp := mpool.MustNewZero()
		exec, err := MakeAgg(mp, AggIdOfGroupConcat, false, geometryType)
		require.NoError(t, err)
		defer exec.Free()
		require.NoError(t, exec.GroupGrow(1))
		require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 20)))

		values := vector.NewVec(geometryType, mp)
		defer values.Free(mp)
		require.NoError(t, vector.AppendBytes(values, wkb, false, mp))
		require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))

		results, err := exec.Flush()
		require.NoError(t, err)
		require.Len(t, results, 1)
		defer results[0].Free(results[0].MPool())
		require.Equal(t, types.T_blob.ToType(), *results[0].GetType())
		require.Equal(t, wkb[:20], results[0].GetBytesAt(0))
	})

	t.Run("mixed text and geometry WKB max-length boundary", func(t *testing.T) {
		mp := mpool.MustNewZero()
		exec, err := MakeAgg(
			mp, AggIdOfGroupConcat, false, types.T_varchar.ToType(), geometryType)
		require.NoError(t, err)
		defer exec.Free()
		require.NoError(t, exec.GroupGrow(1))
		require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 20)))

		textValues := vector.NewVec(types.T_varchar.ToType(), mp)
		defer textValues.Free(mp)
		require.NoError(t, vector.AppendBytes(textValues, []byte("x"), false, mp))
		geometryValues := vector.NewVec(geometryType, mp)
		defer geometryValues.Free(mp)
		require.NoError(t, vector.AppendBytes(geometryValues, wkb, false, mp))
		require.NoError(t, exec.BulkFill(0, []*vector.Vector{textValues, geometryValues}))

		results, err := exec.Flush()
		require.NoError(t, err)
		require.Len(t, results, 1)
		defer results[0].Free(results[0].MPool())
		require.Equal(t, types.T_blob.ToType(), *results[0].GetType())
		expected := append([]byte("x"), wkb[:19]...)
		require.Equal(t, expected, results[0].GetBytesAt(0))
	})

	for _, tc := range []struct {
		name string
		typ  types.Type
		wkb  []byte
	}{
		{
			name: "geometry WKB above 64 KiB",
			typ:  geometryType,
			wkb:  makeLineWKB(4096, false),
		},
		{
			name: "geometry32 WKB above 64 KiB",
			typ:  geometry32Type,
			wkb:  makeLineWKB(8192, true),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, 65545, len(tc.wkb))
			mp := mpool.MustNewZero()
			exec, err := MakeAgg(mp, AggIdOfGroupConcat, false, tc.typ)
			require.NoError(t, err)
			defer exec.Free()
			require.NoError(t, exec.GroupGrow(1))
			require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 20)))

			values := vector.NewVec(tc.typ, mp)
			defer values.Free(mp)
			require.NoError(t, vector.AppendBytes(values, tc.wkb, false, mp))
			require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))

			results, err := exec.Flush()
			require.NoError(t, err)
			require.Len(t, results, 1)
			defer results[0].Free(results[0].MPool())
			require.Equal(t, types.T_blob.ToType(), *results[0].GetType())
			require.Equal(t, tc.wkb[:20], results[0].GetBytesAt(0))
		})
	}
}

func TestGroupConcatLargeGeometryAcrossFinalizers(t *testing.T) {
	typ := types.T_geometry.ToType()
	points := make([]geo.Coord, 4096)
	for i := range points {
		points[i] = geo.Coord{X: float64(i), Y: float64(i + 1)}
	}
	wkb := geo.WriteWKB(geo.LineString{Points: points})
	require.Equal(t, 65545, len(wkb))

	tests := []struct {
		name      string
		ordered   bool
		spill     bool
		accounted bool
	}{
		{name: "ordered memory", ordered: true},
		{name: "ordered spill", ordered: true, spill: true},
		{name: "accounted input order", accounted: true},
		{name: "accounted ordered spill", ordered: true, spill: true, accounted: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			argTypes := []types.Type{typ}
			if tc.ordered {
				argTypes = append(argTypes, types.T_int64.ToType())
			}
			exec := newGroupConcatExec(mp, multiAggInfo{
				aggID:     AggIdOfGroupConcat,
				argTypes:  argTypes,
				retType:   GroupConcatReturnType([]types.Type{typ}),
				emptyNull: true,
			}, "")

			if tc.ordered {
				require.NoError(t, exec.Configure(testGroupConcatOrderConfig(
					1, []byte{groupConcatOrderAsc}, "")))
				groupConcatOf(exec).maxLen = 20
			} else {
				require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 20)))
			}

			var (
				registry   *mpool.AllocationAccountRegistry
				account    *mpool.AllocationAccount
				allocation *AllocationAccount
			)
			if tc.accounted {
				registry, account, allocation = newTestAggregateAllocation(t)
				require.NoError(t, exec.SetAllocationAccount(allocation))
			}
			require.NoError(t, exec.GroupGrow(1))
			if tc.spill {
				ConfigureGroupConcatH0Spill(
					exec, groupConcatMinRunSize, context.Background(),
					func() (*os.File, error) {
						file, err := os.CreateTemp(t.TempDir(), "group-concat-geometry-")
						if err == nil {
							err = os.Remove(file.Name())
						}
						return file, err
					}, nil)
			}

			values := vector.NewVec(typ, mp)
			require.NoError(t, vector.AppendBytes(values, wkb, false, mp))
			vectors := []*vector.Vector{values}
			var orderKey *vector.Vector
			if tc.ordered {
				orderKey = vector.NewVec(types.T_int64.ToType(), mp)
				require.NoError(t, vector.AppendFixed(orderKey, int64(1), false, mp))
				vectors = append(vectors, orderKey)
			}
			groups := []uint64{1}
			if tc.accounted {
				require.NoError(t, exec.PreflightBatchFill(0, groups, vectors))
			}
			require.NoError(t, exec.BatchFill(0, groups, vectors))
			if tc.spill {
				require.True(t, groupConcatOf(exec).Spilled())
			}

			results, err := exec.FlushWithContext(context.Background())
			require.NoError(t, err)
			require.Len(t, results, 1)
			require.Equal(t, types.T_blob.ToType(), *results[0].GetType())
			require.Equal(t, wkb[:20], results[0].GetBytesAt(0))

			results[0].Free(results[0].MPool())
			values.Free(mp)
			if orderKey != nil {
				orderKey.Free(mp)
			}
			exec.Free()
			if tc.accounted {
				require.NoError(t, exec.ClearAllocationAccount(allocation))
				finishTestAggregateAllocation(t, registry, account)
			}
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestGroupConcatLargeValuesAcrossOrderedSpill(t *testing.T) {
	const sizeAboveUint16 = 1 << 16
	jsonLiteral := `"` + strings.Repeat("j", sizeAboveUint16-2) + `"`
	require.Len(t, jsonLiteral, sizeAboveUint16)
	jsonValue, err := bytejson.ParseFromString(jsonLiteral)
	require.NoError(t, err)
	jsonInput, err := types.EncodeJson(jsonValue)
	require.NoError(t, err)

	vectorValues := make([]float32, 1<<14)
	for i := range vectorValues {
		vectorValues[i] = -1
	}
	vectorInput := types.ArrayToBytes(vectorValues)
	vectorOutput := "[" + strings.Repeat("-1, ", len(vectorValues)-1) + "-1]"
	require.Len(t, vectorInput, sizeAboveUint16)
	require.Len(t, vectorOutput, sizeAboveUint16)

	cases := []struct {
		name  string
		typ   types.Type
		input []byte
		want  []byte
	}{
		{
			name:  "text",
			typ:   types.T_text.ToType(),
			input: bytes.Repeat([]byte("x"), 70000),
			want:  bytes.Repeat([]byte("x"), 70000),
		},
		{
			name:  "json",
			typ:   types.T_json.ToType(),
			input: jsonInput,
			want:  []byte(jsonLiteral),
		},
		{
			name:  "float32 vector",
			typ:   types.T_array_float32.ToType(),
			input: vectorInput,
			want:  []byte(vectorOutput),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Greater(t, len(tc.input), sizeAboveUint16-1)
			require.Greater(t, len(tc.want), sizeAboveUint16-1)

			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			defer func() {
				require.Zero(t, mp.CurrNB())
			}()

			exec := newGroupConcatExec(mp, multiAggInfo{
				aggID:     AggIdOfGroupConcat,
				argTypes:  []types.Type{tc.typ, types.T_int64.ToType()},
				retType:   GroupConcatReturnType([]types.Type{tc.typ}),
				emptyNull: true,
			}, "")
			defer exec.Free()
			require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, "")))
			groupConcatOf(exec).maxLen = uint64(len(tc.want))
			require.NoError(t, exec.GroupGrow(1))
			ConfigureGroupConcatH0Spill(
				exec, groupConcatMinRunSize, context.Background(),
				func() (*os.File, error) {
					file, err := os.CreateTemp(t.TempDir(), "group-concat-large-value-")
					if err == nil {
						err = os.Remove(file.Name())
					}
					return file, err
				}, nil)

			values := vector.NewVec(tc.typ, mp)
			defer values.Free(mp)
			require.NoError(t, vector.AppendBytes(values, tc.input, false, mp))
			order := vector.NewVec(types.T_int64.ToType(), mp)
			defer order.Free(mp)
			require.NoError(t, vector.AppendFixed(order, int64(1), false, mp))
			require.NoError(t, exec.BatchFill(0, []uint64{1}, []*vector.Vector{values, order}))
			require.True(t, groupConcatOf(exec).Spilled())

			result, err := exec.FlushWithContext(context.Background())
			defer func() {
				for _, resultVec := range result {
					if resultVec != nil {
						resultVec.Free(mp)
					}
				}
			}()
			require.NoError(t, err)
			require.Len(t, result, 1)
			require.Equal(t, types.T_text.ToType(), *result[0].GetType())
			require.Equal(t, tc.want, result[0].GetBytesAt(0))
		})
	}
}

func TestGroupConcatVectorValuesAcrossFinalizers(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() {
		require.Zero(t, mp.CurrNB())
	}()

	valueType := types.T_array_float32.ToType()
	first := types.ArrayToBytes([]float32{1, 2, 3})
	second := types.ArrayToBytes([]float32{-1, 0, 4})
	cases := []struct {
		name     string
		distinct bool
		ordered  bool
		values   [][]byte
		keys     []int64
		want     string
	}{
		{
			name:   "input order",
			values: [][]byte{first, second},
			want:   "[1, 2, 3]|[-1, 0, 4]",
		},
		{
			name:    "ordered",
			ordered: true,
			values:  [][]byte{second, first, second},
			keys:    []int64{3, 1, 2},
			want:    "[1, 2, 3]|[-1, 0, 4]|[-1, 0, 4]",
		},
		{
			name:     "ordered distinct",
			distinct: true,
			ordered:  true,
			values:   [][]byte{second, first, first},
			keys:     []int64{3, 1, 2},
			want:     "[1, 2, 3]|[-1, 0, 4]",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			argTypes := []types.Type{valueType}
			if tc.ordered {
				argTypes = append(argTypes, types.T_int64.ToType())
			}
			info := multiAggInfo{
				aggID:     AggIdOfGroupConcat,
				distinct:  tc.distinct,
				argTypes:  argTypes,
				retType:   GroupConcatReturnType([]types.Type{valueType}),
				emptyNull: true,
			}
			exec := newGroupConcatExec(mp, info, "|")
			defer exec.Free()
			if tc.ordered {
				require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, "|")))
			}
			require.NoError(t, exec.GroupGrow(1))

			values := vector.NewVec(valueType, mp)
			defer values.Free(mp)
			for _, value := range tc.values {
				require.NoError(t, vector.AppendBytes(values, value, false, mp))
			}
			vectors := []*vector.Vector{values}
			if tc.ordered {
				orderKeys := vector.NewVec(types.T_int64.ToType(), mp)
				defer orderKeys.Free(mp)
				require.NoError(t, vector.AppendFixedList(orderKeys, tc.keys, nil, mp))
				vectors = append(vectors, orderKeys)
			}

			groups := make([]uint64, len(tc.values))
			for i := range groups {
				groups[i] = 1
			}
			require.NoError(t, exec.BatchFill(0, groups, vectors))
			results, err := exec.Flush()
			require.NoError(t, err)
			require.Len(t, results, 1)
			defer results[0].Free(results[0].MPool())
			require.Equal(t, tc.want, string(results[0].GetBytesAt(0)))
		})
	}
}

func TestGroupConcatMaxLenPreservesOpaqueBinaryCharset(t *testing.T) {
	mp := mpool.MustNewZero()
	inputType := types.NewWithCharset(
		types.T_varchar, 16, 0, types.CharsetBinary)
	resultType := GroupConcatReturnType([]types.Type{inputType})
	require.Equal(t, types.T_text, resultType.Oid)
	require.Equal(t, types.CharsetBinary, resultType.Charset)
	require.True(t, groupConcatResultIsBinary(resultType))

	exec, err := MakeAgg(mp, AggIdOfGroupConcat, false, inputType)
	require.NoError(t, err)
	require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 2)))
	require.NoError(t, exec.GroupGrow(1))
	values := vector.NewVec(inputType, mp)
	require.NoError(t, vector.AppendBytes(
		values, []byte{0xff, 0xfe, 0xfd}, false, mp))
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))

	results, err := exec.Flush()
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, resultType, *results[0].GetType())
	require.Equal(t, []byte{0xff, 0xfe}, results[0].GetBytesAt(0))

	results[0].Free(results[0].MPool())
	values.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatPreservesTextCharsetForNestedMin(t *testing.T) {
	tests := []struct {
		name        string
		charset     uint8
		expectedMin string
	}{
		{name: "opaque binary", charset: types.CharsetBinary, expectedMin: "B"},
		{name: "utf8mb4 bin", charset: types.CharsetUTF8MB4Bin, expectedMin: "B"},
		{name: "legacy", charset: types.CharsetLegacy, expectedMin: "B"},
		{name: "general ci", charset: types.CharsetUTF8, expectedMin: "a"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			inputType := types.NewWithCharset(types.T_varchar, 10, 0, test.charset)
			input := vector.NewVec(inputType, mp)
			defer input.Free(mp)
			require.NoError(t, vector.AppendBytes(input, []byte("a"), false, mp))
			require.NoError(t, vector.AppendBytes(input, []byte("B"), false, mp))

			concat, err := MakeAgg(mp, AggIdOfGroupConcat, false, inputType)
			require.NoError(t, err)
			defer concat.Free()
			require.NoError(t, concat.GroupGrow(2))
			require.NoError(t, concat.BatchFill(0, []uint64{1, 2}, []*vector.Vector{input}))
			concatenated, err := concat.Flush()
			require.NoError(t, err)
			require.Len(t, concatenated, 1)
			defer concatenated[0].Free(mp)
			require.Equal(t, types.T_text, concatenated[0].GetType().Oid)
			require.Equal(t, test.charset, concatenated[0].GetType().Charset)

			minExec, err := MakeAgg(mp, AggIdOfMin, false, *concatenated[0].GetType())
			require.NoError(t, err)
			defer minExec.Free()
			require.NoError(t, minExec.GroupGrow(1))
			require.NoError(t, minExec.BulkFill(0, concatenated))
			minimum, err := minExec.Flush()
			require.NoError(t, err)
			require.Len(t, minimum, 1)
			defer minimum[0].Free(mp)
			require.Equal(t, test.expectedMin, string(minimum[0].GetBytesAt(0)))
		})
	}
}

func TestGroupConcatDistinctMerge(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     89,
		distinct:  true,
		argTypes:  []types.Type{types.T_varchar.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	left := newGroupConcatExec(mp, info, ",")
	right := newGroupConcatExec(mp, info, ",")
	require.NoError(t, left.GroupGrow(1))
	require.NoError(t, right.GroupGrow(1))

	vec := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"x"})
	require.NoError(t, left.Fill(0, 0, []*vector.Vector{vec}))
	require.NoError(t, right.Fill(0, 0, []*vector.Vector{vec}))
	require.NoError(t, left.BulkFill(0, []*vector.Vector{vec}))
	require.NoError(t, left.BatchMerge(right, 0, []uint64{1}))

	results, err := left.Flush()
	require.NoError(t, err)
	require.Equal(t, "x", string(results[0].GetBytesAt(0)))
	results[0].Free(mp)
	vec.Free(mp)
	left.Free()
	right.Free()
}

func TestGroupConcatOrderByMultipleArguments(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID: 90,
		argTypes: []types.Type{
			types.T_varchar.ToType(),
			types.T_varchar.ToType(),
			types.T_int64.ToType(),
			types.T_int64.ToType(),
		},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(3, []byte{groupConcatOrderAsc}, "|")))
	require.NoError(t, exec.GroupGrow(1))

	left := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"b", "a"})
	colon := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{":", ":"})
	right := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(right, []int64{2, 1}, nil, mp))
	orderKey := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(orderKey, []int64{2, 1}, nil, mp))

	require.NoError(t, exec.BatchFill(
		0,
		[]uint64{1, 1},
		[]*vector.Vector{left, colon, right, orderKey},
	))
	result, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "a:1|b:2", string(result[0].GetBytesAt(0)))

	left.Free(mp)
	colon.Free(mp)
	right.Free(mp)
	orderKey.Free(mp)
	result[0].Free(result[0].MPool())
	exec.Free()
}

func TestGroupConcatOrderByMultipleKeysAndNullPlacement(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID: 91,
		argTypes: []types.Type{
			types.T_varchar.ToType(),
			types.T_int64.ToType(),
			types.T_int64.ToType(),
		},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(
		1,
		[]byte{
			groupConcatOrderAsc | groupConcatOrderNullsLast,
			groupConcatOrderDesc | groupConcatOrderNullsFirst,
		},
		",",
	)))
	require.NoError(t, exec.GroupGrow(1))

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"null", "a", "b", "c"})
	firstKey := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(
		firstKey,
		[]int64{0, 1, 1, 2},
		[]bool{true, false, false, false},
		mp,
	))
	secondKey := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(secondKey, []int64{0, 1, 3, 2}, nil, mp))

	require.NoError(t, exec.BatchFill(
		0,
		[]uint64{1, 1, 1, 1},
		[]*vector.Vector{values, firstKey, secondKey},
	))
	result, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "b,a,c,null", string(result[0].GetBytesAt(0)))

	values.Free(mp)
	firstKey.Free(mp)
	secondKey.Free(mp)
	result[0].Free(result[0].MPool())
	exec.Free()
}

func TestGroupConcatOrderedDistinctSortsBeforeDedup(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:    92,
		distinct: true,
		argTypes: []types.Type{
			types.T_varchar.ToType(),
			types.T_int64.ToType(),
			types.T_int64.ToType(),
		},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(2, []byte{groupConcatOrderAsc}, ",")))
	require.NoError(t, exec.GroupGrow(1))

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"a", "b", "a", "a"})
	suffixes := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(suffixes, []int64{1, 2, 1, 2}, nil, mp))
	orderKey := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(orderKey, []int64{4, 3, 1, 2}, nil, mp))

	require.NoError(t, exec.BatchFill(
		0,
		[]uint64{1, 1, 1, 1},
		[]*vector.Vector{values, suffixes, orderKey},
	))
	result, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "a1,a2,b2", string(result[0].GetBytesAt(0)))

	values.Free(mp)
	suffixes.Free(mp)
	orderKey.Free(mp)
	result[0].Free(result[0].MPool())
	exec.Free()
}

func TestGroupConcatOrderedDistinctKeepsOneCandidatePerTuple(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     96,
		distinct:  true,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
	require.NoError(t, exec.GroupGrow(1))

	const rows = 1024
	values, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("same"), rows, mp)
	require.NoError(t, err)
	orderKeys := vector.NewVec(types.T_int64.ToType(), mp)
	keys := make([]int64, rows)
	groups := make([]uint64, rows)
	for i := range rows {
		keys[i] = int64(rows - i)
		groups[i] = 1
	}
	require.NoError(t, vector.AppendFixedList(orderKeys, keys, nil, mp))
	require.NoError(t, exec.BatchFill(
		0,
		groups,
		[]*vector.Vector{values, orderKeys},
	))

	result, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "same", string(result[0].GetBytesAt(0)))

	values.Free(mp)
	orderKeys.Free(mp)
	result[0].Free(result[0].MPool())
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatOrderedDistinctCanMerge(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     93,
		distinct:  true,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	config := testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, "|")
	left := newGroupConcatExec(mp, info, ",")
	right := newGroupConcatExec(mp, info, ",")
	require.NoError(t, left.Configure(config))
	require.NoError(t, right.Configure(config))
	require.NoError(t, left.GroupGrow(1))
	require.NoError(t, right.GroupGrow(1))

	leftValue := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"b"})
	leftKey := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(leftKey, []int64{2}, nil, mp))
	rightValue := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"a"})
	rightKey := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(rightKey, []int64{1}, nil, mp))

	require.NoError(t, left.Fill(0, 0, []*vector.Vector{leftValue, leftKey}))
	require.NoError(t, right.Fill(0, 0, []*vector.Vector{rightValue, rightKey}))
	require.NoError(t, left.BatchMerge(right, 0, []uint64{1}))
	result, err := left.Flush()
	require.NoError(t, err)
	require.Equal(t, "a|b", string(result[0].GetBytesAt(0)))

	leftValue.Free(mp)
	leftKey.Free(mp)
	rightValue.Free(mp)
	rightKey.Free(mp)
	result[0].Free(result[0].MPool())
	left.Free()
	right.Free()
}

func TestGroupConcatOrderConfigValidationAndReturnType(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID: 94,
		argTypes: []types.Type{
			types.T_varchar.ToType(),
			types.T_binary.ToType(),
		},
		retType:   types.T_blob.ToType(),
		emptyNull: true,
	}

	t.Run("binary order key does not change return type", func(t *testing.T) {
		exec := newGroupConcatExec(mp, info, ",")
		require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
		require.Equal(t, types.T_text, exec.retType.Oid)
		exec.Free()
	})

	t.Run("invalid configs", func(t *testing.T) {
		cases := [][]byte{
			EncodeGroupConcatOrderedConfig([]byte{groupConcatOrderConfigVersion + 1}, math.MaxUint64),
			testGroupConcatOrderConfig(2, nil, ","),
			testGroupConcatOrderConfig(2, []byte{groupConcatOrderAsc}, ","),
			testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc | groupConcatOrderDesc}, ","),
			testGroupConcatOrderConfig(
				1,
				[]byte{groupConcatOrderNullsFirst | groupConcatOrderNullsLast},
				",",
			),
		}
		for _, config := range cases {
			exec := newGroupConcatExec(mp, info, ",")
			require.Error(t, exec.Configure(config))
			exec.Free()
		}
	})

	t.Run("legacy separator can use old magic prefix", func(t *testing.T) {
		exec := newGroupConcatExec(mp, info, ",")
		separator := []byte("\x00GCORDER2")
		require.NoError(t, exec.Configure(separator))
		require.Equal(t, separator, groupConcatOf(exec).separator)
		require.Zero(t, len(groupConcatOf(exec).orderArgIndexes))
		exec.Free()
	})

	t.Run("legacy config clears ordered metadata", func(t *testing.T) {
		exec := newGroupConcatExec(mp, info, ",")
		require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
		require.NoError(t, exec.Configure([]byte("|")))
		require.Equal(t, len(info.argTypes), groupConcatOf(exec).concatArgCnt)
		require.Zero(t, len(groupConcatOf(exec).orderArgIndexes))
		require.Nil(t, groupConcatOf(exec).orderDesc)
		require.Nil(t, groupConcatOf(exec).orderNullsLast)
		require.Equal(t, []byte("|"), groupConcatOf(exec).separator)
		require.Equal(t, types.T_blob, exec.retType.Oid)
		exec.Free()
	})
}

func TestHasGroupConcatOrder(t *testing.T) {
	ordered := testGroupConcatOrderPayload(1, []byte{groupConcatOrderAsc}, "|")
	unordered := testGroupConcatOrderPayload(1, nil, "|")
	malformed := []byte{groupConcatOrderConfigVersion}

	require.True(t, HasGroupConcatOrder(ordered))
	require.True(t, HasGroupConcatOrder(EncodeGroupConcatOrderedConfig(ordered, 10)))
	require.False(t, HasGroupConcatOrder(unordered))
	require.False(t, HasGroupConcatOrder(EncodeGroupConcatOrderedConfig(unordered, 10)))
	require.False(t, HasGroupConcatOrder(malformed))
	require.False(t, HasGroupConcatOrder(EncodeGroupConcatConfig("|", 10)))
}

func TestGroupConcatOrderedMaxLen(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     96,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	planConfig := testGroupConcatOrderPayload(1, []byte{groupConcatOrderAsc}, "|")
	runtimeConfig := EncodeGroupConcatOrderedConfig(planConfig, 5)
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(runtimeConfig))
	require.NoError(t, exec.GroupGrow(2))

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{
		"ccc", "a", "bb", "ccc", "a", "bb",
	})
	orderKeys := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(
		orderKeys, []int64{3, 1, 2, 6, 4, 5}, nil, mp))
	require.NoError(t, exec.BatchFill(
		0,
		[]uint64{1, 1, 1, 2, 2, 2},
		[]*vector.Vector{values, orderKeys},
	))

	results, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "a|bb|", string(results[0].GetBytesAt(0)))
	require.Equal(t, "a|bb|", string(results[0].GetBytesAt(1)))
	sink := &groupConcatWarningSink{}
	ReportGroupConcatWarnings(exec, sink)
	require.Equal(t, uint64(2), sink.total)
	require.ElementsMatch(t, []string{
		"Row 3 was cut by GROUP_CONCAT()",
		"Row 6 was cut by GROUP_CONCAT()",
	}, sink.messages)

	refreshed := RefreshGroupConcatConfigMaxLen(runtimeConfig, 3)
	require.Equal(t, EncodeGroupConcatOrderedConfig(planConfig, 3), refreshed)

	values.Free(mp)
	orderKeys.Free(mp)
	results[0].Free(results[0].MPool())
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatH0WarningCounterSkipsNullWithOrdering(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spill bool
	}{
		{name: "resident"},
		{name: "spill", spill: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			info := multiAggInfo{
				aggID:     101,
				argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
				retType:   types.T_text.ToType(),
				emptyNull: true,
			}
			exec := newGroupConcatExec(mp, info, ",")
			require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, "|")))
			groupConcatOf(exec).maxLen = 4
			require.NoError(t, exec.GroupGrow(1))

			values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"aa", "", "bbb"})
			values.SetNull(1)
			orderKeys := vector.NewVec(types.T_int64.ToType(), mp)
			require.NoError(t, vector.AppendFixedList(
				orderKeys, []int64{1, 2, 3}, nil, mp))
			if tc.spill {
				ConfigureGroupConcatH0Spill(exec, groupConcatMinRunSize, context.Background(), func() (*os.File, error) {
					file, err := os.CreateTemp(t.TempDir(), "group-concat-h0-warning-")
					if err == nil {
						err = os.Remove(file.Name())
					}
					return file, err
				}, nil)
			}

			require.NoError(t, exec.BatchFill(
				0,
				[]uint64{1, 1, 1},
				[]*vector.Vector{values, orderKeys},
			))
			if tc.spill {
				require.NoError(t, groupConcatOf(exec).spillOrderedState(context.Background()))
			}

			results, err := exec.FlushWithContext(context.Background())
			require.NoError(t, err)
			require.Equal(t, "aa|b", string(results[0].GetBytesAt(0)))
			sink := &groupConcatWarningSink{}
			ReportGroupConcatWarnings(exec, sink)
			require.Equal(t, uint64(1), sink.total)
			require.Equal(t, []string{"Row 2 was cut by GROUP_CONCAT()"}, sink.messages)

			results[0].Free(results[0].MPool())
			values.Free(mp)
			orderKeys.Free(mp)
			exec.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestGroupConcatMaxLen(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     90,
		argTypes:  []types.Type{types.T_varchar.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 5)))

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"aa", "bb", "cc"})
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))

	results, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "aabbc", string(results[0].GetBytesAt(0)))

	values.Free(mp)
	results[0].Free(results[0].MPool())
	exec.Free()
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestGroupConcatBatchFillOffsetKeepsWarningSourceRow(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     98,
		argTypes:  []types.Type{types.T_varchar.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, "")
	require.NoError(t, exec.GroupGrow(1))
	SetGroupConcatMultiGroupContext(exec, true)
	require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 3)))
	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"a", "a", "bcdef"})
	require.NoError(t, exec.BatchFill(0, []uint64{1, 1}, []*vector.Vector{values}))
	require.NoError(t, exec.BatchFill(2, []uint64{1}, []*vector.Vector{values}))
	results, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "aab", string(results[0].GetBytesAt(0)))
	sink := &groupConcatWarningSink{}
	ReportGroupConcatWarnings(exec, sink)
	require.Equal(t, uint64(1), sink.total)
	require.Equal(t, []string{"Row 3 was cut by GROUP_CONCAT()"}, sink.messages)
	results[0].Free(results[0].MPool())
	values.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatMaxLenReportsWarningsOnce(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     94,
		argTypes:  []types.Type{types.T_varchar.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 5)))
	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"aa", "bb", "cc"})
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))

	results, err := exec.FlushWithContext(context.Background())
	require.NoError(t, err)
	require.Equal(t, "aabbc", string(results[0].GetBytesAt(0)))

	// A boundary that cannot publish diagnostics must not consume them; a later
	// session-aware boundary still needs to see the warning.
	ReportGroupConcatWarnings(exec, &struct{}{})
	sink := &groupConcatWarningSink{}
	ReportGroupConcatWarnings(exec, sink)
	require.Equal(t, uint64(1), sink.total)
	require.Equal(t, []uint16{moerr.ER_CUT_VALUE_GROUP_CONCAT}, sink.codes)
	require.Equal(t, []string{"Row 3 was cut by GROUP_CONCAT()"}, sink.messages)

	// A result can be inspected by more than one execution-layer boundary, but
	// the same truncation must not be reported twice.
	ReportGroupConcatWarnings(exec, sink)
	require.Equal(t, uint64(1), sink.total)
	require.Len(t, sink.messages, 1)

	results[0].Free(results[0].MPool())
	values.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatWarningRetentionLimitControlsPrefix(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		want  int
	}{
		{name: "zero", limit: 0, want: 0},
		{name: "one", limit: 1, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			info := multiAggInfo{
				aggID:     97,
				argTypes:  []types.Type{types.T_varchar.ToType()},
				retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
				emptyNull: true,
			}
			exec := newGroupConcatExec(mp, info, "")
			ConfigureGroupConcatWarningRetention(exec, tc.limit)
			require.NoError(t, exec.GroupGrow(1))
			require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 2)))
			values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"a", "b", "c", "d"})
			require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))
			results, err := exec.Flush()
			require.NoError(t, err)
			sink := new(groupConcatWarningSink)
			ReportGroupConcatWarnings(exec, sink)
			require.Equal(t, uint64(1), sink.total)
			require.Len(t, sink.messages, tc.want)
			if tc.want > 0 {
				require.Equal(t, "Row 3 was cut by GROUP_CONCAT()", sink.messages[0])
			}
			results[0].Free(results[0].MPool())
			values.Free(mp)
			exec.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestGroupConcatWarningsCountOnlySinkReceivesAllRows(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     97,
		argTypes:  []types.Type{types.T_varchar.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, "")
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 2)))
	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"a", "b", "c"})
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))
	results, err := exec.Flush()
	require.NoError(t, err)
	sink := new(groupConcatWarningCountSink)
	ReportGroupConcatWarnings(exec, sink)
	require.Equal(t, uint64(1), sink.total)
	ReportGroupConcatWarnings(exec, sink)
	require.Equal(t, uint64(1), sink.total)
	results[0].Free(results[0].MPool())
	values.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatWarningAccumulatorRetainsProductionOrderPrefix(t *testing.T) {
	mp := mpool.MustNewZero()
	makeExec := func(base uint64) (*groupAggExec, *vector.Vector, *vector.Vector) {
		info := multiAggInfo{
			aggID:     99,
			argTypes:  []types.Type{types.T_varchar.ToType()},
			retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
			emptyNull: true,
		}
		exec := newGroupConcatExec(mp, info, "")
		require.NoError(t, exec.GroupGrow(40))
		require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 3)))
		values := make([]string, 80)
		groups := make([]uint64, 80)
		for i := range values {
			values[i] = "aa"
			if i%2 == 1 {
				values[i] = "bb"
			}
			groups[i] = uint64(i/2 + 1)
		}
		valueVec := buildVarlenVec(t, mp, types.T_varchar.ToType(), values)
		if base != 0 {
			SetGroupConcatInputRowBase(exec, base)
		}
		require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{valueVec}))
		result, err := exec.Flush()
		require.NoError(t, err)
		return exec, valueVec, result[0]
	}

	first, firstValues, firstResult := makeExec(0)
	second, secondValues, secondResult := makeExec(100)
	var accumulator GroupConcatWarningAccumulator
	accumulator.Add(first)
	accumulator.Add(second)
	sink := &groupConcatWarningSink{}
	accumulator.Report(sink)
	require.Equal(t, uint64(80), sink.total)
	require.Len(t, sink.codes, groupConcatWarningRetentionLimit)
	require.Len(t, sink.messages, groupConcatWarningRetentionLimit)
	require.Equal(t, "Row 2 was cut by GROUP_CONCAT()", sink.messages[0])
	require.Equal(t, "Row 148 was cut by GROUP_CONCAT()",
		sink.messages[len(sink.messages)-1])
	firstResult.Free(mp)
	firstValues.Free(mp)
	first.Free()
	secondResult.Free(mp)
	secondValues.Free(mp)
	second.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatExecRetainsProductionOrderPrefix(t *testing.T) {
	exec := gcWrap(&groupConcat{warningRetentionLimit: 1})
	groupConcatOf(exec).recordTruncation(3)
	groupConcatOf(exec).recordTruncation(2)

	total, warnings := ConsumeGroupConcatWarnings(exec)
	require.Equal(t, uint64(2), total)
	require.Equal(t, []GroupConcatWarning{{Row: 3}}, warnings)
}

func TestGroupConcatWarningBudgetSealsAfterRejectedPrefixRow(t *testing.T) {
	budget := process.NewWarningDiagnosticBudget(
		process.WarningDiagnosticRecordOverhead +
			uint64(groupConcatWarningMessageLength(1)))
	exec := gcWrap(&groupConcat{
		warningRetentionLimit: 2,
		warningBudget:         budget,
	})

	groupConcatOf(exec).recordTruncation(100000)
	groupConcatOf(exec).recordTruncation(1)

	total, warnings := ConsumeGroupConcatWarnings(exec)
	require.Equal(t, uint64(2), total)
	require.Empty(t, warnings)
	require.Zero(t, budget.Used())
}

func TestGroupConcatWarningAccumulatorTransfersBudgetBeforeFormatting(t *testing.T) {
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	exec := gcWrap(&groupConcat{
		warningRetentionLimit: 1,
		warningBudget:         budget,
	})
	groupConcatOf(exec).recordTruncation(7)

	var accumulator GroupConcatWarningAccumulator
	accumulator.SetWarningRetentionLimit(1)
	accumulator.SetWarningBudget(budget)
	accumulator.Add(exec)
	require.Positive(t, budget.Used())

	sink := new(groupConcatWarningSink)
	accumulator.Report(sink)
	require.Equal(t, uint64(1), sink.total)
	require.Equal(t, []string{"Row 7 was cut by GROUP_CONCAT()"}, sink.messages)
	require.Zero(t, budget.Used())
}

func TestGroupConcatWarningAdmissionBoundsLargeRetentionBeforeFormatting(t *testing.T) {
	const maxErrorCount = int(^uint16(0))
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	exec := gcWrap(&groupConcat{
		warningRetentionLimit: maxErrorCount,
		warningBudget:         budget,
	})
	for row := uint64(1); row <= uint64(maxErrorCount); row++ {
		groupConcatOf(exec).recordTruncation(row)
	}

	require.Equal(t, uint64(maxErrorCount), groupConcatOf(exec).truncationCount)
	require.NotEmpty(t, groupConcatOf(exec).truncationRows)
	require.Less(t, len(groupConcatOf(exec).truncationRows), maxErrorCount)
	require.LessOrEqual(t, groupConcatOf(exec).warningChargeBytes, uint64(process.WarningDiagnosticMaxBytes))
	require.Equal(t, groupConcatOf(exec).warningChargeBytes, budget.Used())
	retained := len(groupConcatOf(exec).truncationRows)

	var accumulator GroupConcatWarningAccumulator
	accumulator.SetWarningRetentionLimit(maxErrorCount)
	accumulator.SetWarningBudget(budget)
	accumulator.Add(exec)
	sink := new(groupConcatWarningSink)
	accumulator.Report(sink)
	require.Equal(t, uint64(maxErrorCount), sink.total)
	require.Len(t, sink.messages, retained)
	require.Equal(t, "Row 1 was cut by GROUP_CONCAT()", sink.messages[0])
	require.Zero(t, budget.Used())
}

func TestGroupConcatWarningAccumulatorRetainsFirstBatchPrefix(t *testing.T) {
	var accumulator GroupConcatWarningAccumulator
	accumulator.SetWarningRetentionLimit(1)
	accumulator.addBatch(2, []GroupConcatWarning{{Row: 3}, {Row: 2}})

	sink := new(groupConcatWarningSink)
	accumulator.Report(sink)
	require.Equal(t, uint64(2), sink.total)
	require.Equal(t, []string{"Row 3 was cut by GROUP_CONCAT()"}, sink.messages)
}

func TestGroupConcatWarningConfigurationRebindsBudgetAndCapacity(t *testing.T) {
	rowOneCharge := groupConcatWarningRecordBytes(1)
	rowTwoCharge := groupConcatWarningRecordBytes(2)

	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	exec := gcWrap(&groupConcat{
		warningRetentionLimit: 4,
		truncationRows:        make([]GroupConcatWarning, 2, 8),
	})
	groupConcatOf(exec).truncationRows[0] = GroupConcatWarning{Row: 1}
	groupConcatOf(exec).truncationRows[1] = GroupConcatWarning{Row: 2}
	ConfigureGroupConcatWarningBudget(exec, budget)
	require.Equal(t, rowOneCharge+rowTwoCharge, budget.Used())

	ConfigureGroupConcatWarningRetention(exec, 1)
	require.Len(t, groupConcatOf(exec).truncationRows, 1)
	require.LessOrEqual(t, cap(groupConcatOf(exec).truncationRows), 2)
	require.Equal(t, rowOneCharge, budget.Used())
	ConfigureGroupConcatWarningRetention(exec, int(^uint16(0))+1)
	require.Equal(t, int(^uint16(0)), groupConcatOf(exec).warningRetentionLimit)
	ConfigureGroupConcatWarningRetention(exec, -1)
	require.Zero(t, groupConcatOf(exec).warningRetentionLimit)
	require.Empty(t, groupConcatOf(exec).truncationRows)
	require.Zero(t, budget.Used())

	rebind := gcWrap(&groupConcat{
		warningRetentionLimit: 2,
		truncationRows: []GroupConcatWarning{
			{Row: 1},
			{Row: 2},
		},
	})
	oldBudget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	ConfigureGroupConcatWarningBudget(rebind, oldBudget)
	smallBudget := process.NewWarningDiagnosticBudget(rowOneCharge)
	ConfigureGroupConcatWarningBudget(rebind, smallBudget)
	require.Zero(t, oldBudget.Used())
	require.Len(t, groupConcatOf(rebind).truncationRows, 1)
	require.True(t, groupConcatOf(rebind).warningRetentionSealed)
	require.Equal(t, rowOneCharge, smallBudget.Used())
	ConfigureGroupConcatWarningBudget(rebind, smallBudget)
	ConfigureGroupConcatWarningBudget(rebind, nil)
	require.NotSame(t, smallBudget, groupConcatOf(rebind).warningBudget)
	require.False(t, groupConcatOf(rebind).warningRetentionSealed)
	require.Equal(t, rowOneCharge, groupConcatOf(rebind).warningBudget.Used())
	groupConcatOf(rebind).clearTruncationWarnings()
	require.Zero(t, groupConcatOf(rebind).warningBudget.Used())

	ConfigureGroupConcatWarningRetention(nil, 1)
	ConfigureGroupConcatWarningBudget(nil, nil)
	require.Equal(t, groupConcatWarningRetentionLimit, GroupConcatWarningRetentionLimit(nil))
	invalid := gcWrap(&groupConcat{warningRetentionLimit: -1})
	require.Zero(t, GroupConcatWarningRetentionLimit(invalid))
	groupConcatOf(invalid).warningRetentionLimit = int(^uint16(0)) + 1
	require.Equal(t, int(^uint16(0)), GroupConcatWarningRetentionLimit(invalid))
}

func TestGroupConcatWarningAccumulatorBudgetOwnershipBoundaries(t *testing.T) {
	rows := []GroupConcatWarning{{Row: 1}, {Row: 2}}
	firstCharge := groupConcatWarningRecordBytes(rows[0].Row)
	secondCharge := groupConcatWarningRecordBytes(rows[1].Row)

	var nilAccumulator *GroupConcatWarningAccumulator
	nilAccumulator.SetWarningRetentionLimit(1)
	nilAccumulator.SetWarningBudget(nil)
	nilAccumulator.Add(nil)
	nilAccumulator.Reset()

	sameBudget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	require.True(t, sameBudget.Reserve(firstCharge+secondCharge))
	same := &GroupConcatWarningAccumulator{}
	same.SetWarningRetentionLimit(1)
	same.addBatchOwned(2, rows, sameBudget, firstCharge+secondCharge)
	require.Equal(t, uint64(2), same.total)
	require.Equal(t, rows[:1], same.rows)
	require.Equal(t, firstCharge, sameBudget.Used())
	same.Reset()
	require.Zero(t, sameBudget.Used())

	destinationBudget := process.NewWarningDiagnosticBudget(firstCharge)
	sourceBudget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	require.True(t, sourceBudget.Reserve(firstCharge+secondCharge))
	different := &GroupConcatWarningAccumulator{}
	different.SetWarningRetentionLimit(2)
	different.SetWarningBudget(destinationBudget)
	different.addBatchOwned(2, rows, sourceBudget, firstCharge+secondCharge)
	require.Equal(t, rows[:1], different.rows)
	require.True(t, different.warningRetentionSealed)
	require.Zero(t, sourceBudget.Used())
	require.Equal(t, firstCharge, destinationBudget.Used())
	different.Reset()
	require.Zero(t, destinationBudget.Used())

	budgeted := &GroupConcatWarningAccumulator{}
	budgeted.SetWarningRetentionLimit(1)
	budget := process.NewWarningDiagnosticBudget(firstCharge)
	budgeted.SetWarningBudget(budget)
	budgeted.addBatch(1, rows[:1])
	require.Equal(t, firstCharge, budget.Used())
	budgeted.Reset()
	require.Zero(t, budget.Used())

	zero := &GroupConcatWarningAccumulator{}
	zero.SetWarningRetentionLimit(0)
	zeroSource := process.NewWarningDiagnosticBudget(firstCharge)
	require.True(t, zeroSource.Reserve(firstCharge))
	zero.addBatchOwned(1, rows[:1], zeroSource, firstCharge)
	require.Zero(t, zeroSource.Used())

	saturated := &GroupConcatWarningAccumulator{total: ^uint64(0)}
	saturated.addBatchOwned(1, nil, nil, 0)
	require.Equal(t, ^uint64(0), saturated.total)
}

func TestGroupConcatWarningAccumulatorRejectsUnderchargedSameBudgetTransfer(t *testing.T) {
	rows := []GroupConcatWarning{{Row: 1}, {Row: 2}}
	firstCharge := groupConcatWarningRecordBytes(rows[0].Row)
	accounted := firstCharge + groupConcatWarningRecordBytes(rows[1].Row)
	sourceCharge := accounted - 1
	otherCharge := uint64(7)
	budget := process.NewWarningDiagnosticBudget(otherCharge + sourceCharge)
	require.True(t, budget.Reserve(otherCharge))
	require.True(t, budget.Reserve(sourceCharge))

	accumulator := &GroupConcatWarningAccumulator{}
	accumulator.SetWarningRetentionLimit(1)
	accumulator.SetWarningBudget(budget)
	accumulator.addBatchOwned(2, rows, budget, sourceCharge)

	require.Equal(t, rows[:1], accumulator.rows)
	require.Equal(t, uint64(2), accumulator.total)
	require.Equal(t, otherCharge+firstCharge, budget.Used())
	accumulator.Reset()
	require.Equal(t, otherCharge, budget.Used())
	budget.Release(otherCharge)
	require.Zero(t, budget.Used())
}

func TestGroupConcatWarningsAreDiscardedAfterFailedFinalization(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     95,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	orderConfig := testGroupConcatOrderPayload(1, []byte{groupConcatOrderAsc}, "")
	exec := newGroupConcatExec(mp, info, "")
	require.NoError(t, exec.Configure(EncodeGroupConcatOrderedConfig(orderConfig, 5)))
	require.NoError(t, exec.GroupGrow(1))
	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"aa", "bb", "cc"})
	orderKeys := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(orderKeys, []int64{1, 2, 3}, nil, mp))
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{values, orderKeys}))

	results, err := exec.FlushWithContext(context.Background())
	require.NoError(t, err)
	results[0].Free(results[0].MPool())

	// A cancelled generation must not expose warnings retained by the previous
	// generation, even when callers inspect the executor after the failure.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = exec.FlushWithContext(ctx)
	require.Error(t, err)
	sink := &groupConcatWarningSink{}
	ReportGroupConcatWarnings(exec, sink)
	require.Zero(t, sink.total)
	require.Empty(t, sink.messages)

	values.Free(mp)
	orderKeys.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatWarningsAreDiscardedWhenLaterGroupFinalizationFails(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     96,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	orderConfig := testGroupConcatOrderPayload(1, []byte{groupConcatOrderAsc}, "")
	exec := newGroupConcatExec(mp, info, "")
	require.NoError(t, exec.Configure(EncodeGroupConcatOrderedConfig(orderConfig, 5)))
	require.NoError(t, exec.GroupGrow(2))
	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{
		"aa", "bb", "cc", "aa", "bb", "cc",
	})
	orderKeys := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(
		orderKeys, []int64{1, 2, 3, 4, 5, 6}, nil, mp))
	require.NoError(t, exec.BatchFill(
		0,
		[]uint64{1, 1, 1, 2, 2, 2},
		[]*vector.Vector{values, orderKeys},
	))

	ctx := &cancelAfterGroupConcatWarningContext{
		Context: context.Background(),
		exec:    exec,
	}
	_, err := exec.FlushWithContext(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, groupConcatOf(exec).truncationCount)
	sink := &groupConcatWarningSink{}
	ReportGroupConcatWarnings(exec, sink)
	require.Zero(t, sink.total)
	require.Empty(t, sink.messages)

	values.Free(mp)
	orderKeys.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestGroupConcatMaxLenCanTruncateSeparator(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     91,
		argTypes:  []types.Type{types.T_varchar.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.Configure(EncodeGroupConcatConfig("--", 3)))

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"aa", "bb"})
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))

	results, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "aa-", string(results[0].GetBytesAt(0)))

	values.Free(mp)
	results[0].Free(results[0].MPool())
	exec.Free()
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestGroupConcatMaxLenKeepsTextWellFormed(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     92,
		argTypes:  []types.Type{types.T_varchar.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.Configure(EncodeGroupConcatConfig("", 4)))

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"你好"})
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))

	results, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "你", string(results[0].GetBytesAt(0)))

	values.Free(mp)
	results[0].Free(results[0].MPool())
	exec.Free()
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestGroupConcatMaxLenStopsAfterTruncatedUTF8Argument(t *testing.T) {
	tests := []struct {
		name    string
		ordered bool
		spill   bool
	}{
		{name: "input order"},
		{name: "ordered memory", ordered: true},
		{name: "ordered spill", ordered: true, spill: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			argTypes := []types.Type{
				types.T_varchar.ToType(),
				types.T_varchar.ToType(),
			}
			if tc.ordered {
				argTypes = append(argTypes, types.T_varchar.ToType())
			}
			info := multiAggInfo{
				aggID:     104,
				argTypes:  argTypes,
				retType:   types.T_text.ToType(),
				emptyNull: true,
			}
			exec := newGroupConcatExec(mp, info, ",")
			if tc.ordered {
				require.NoError(t, exec.Configure(testGroupConcatOrderConfig(2, []byte{groupConcatOrderAsc}, ",")))
			} else {
				require.NoError(t, exec.Configure(EncodeGroupConcatConfig(",", 4)))
			}
			groupConcatOf(exec).maxLen = 4
			require.NoError(t, exec.GroupGrow(1))

			first := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"你好", "later"})
			second := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"x", "y"})
			vectors := []*vector.Vector{first, second}
			var orderKey *vector.Vector
			if tc.ordered {
				keys := []string{"a", "b"}
				if tc.spill {
					keys[0] += strings.Repeat("k", int(groupConcatMinRunSize))
				}
				orderKey = buildVarlenVec(t, mp, types.T_varchar.ToType(), keys)
				vectors = append(vectors, orderKey)
			}
			if tc.spill {
				ConfigureGroupConcatH0Spill(
					exec,
					groupConcatMinRunSize,
					context.Background(),
					func() (*os.File, error) {
						file, err := os.CreateTemp(t.TempDir(), "group-concat-utf8-")
						if err == nil {
							err = os.Remove(file.Name())
						}
						return file, err
					},
					nil,
				)
			}

			require.NoError(t, exec.BatchFill(0, []uint64{1, 1}, vectors))
			if tc.spill {
				require.True(t, groupConcatOf(exec).Spilled())
			}
			results, err := exec.FlushWithContext(context.Background())
			require.NoError(t, err)
			require.Equal(t, "你", string(results[0].GetBytesAt(0)))

			results[0].Free(results[0].MPool())
			first.Free(mp)
			second.Free(mp)
			if orderKey != nil {
				orderKey.Free(mp)
			}
			exec.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestGroupConcatMaxLenStopsAfterTruncatedSeparator(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     93,
		argTypes:  []types.Type{types.T_varchar.ToType()},
		retType:   GroupConcatReturnType([]types.Type{types.T_varchar.ToType()}),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.Configure(EncodeGroupConcatConfig("你好", 2)))

	values := buildVarlenVec(t, mp, types.T_varchar.ToType(), []string{"a", "b"})
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))

	results, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, "a", string(results[0].GetBytesAt(0)))

	values.Free(mp)
	results[0].Free(results[0].MPool())
	exec.Free()
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestGroupConcatOrderedPayloadValidation(t *testing.T) {
	t.Run("invalid order fields release vectors", func(t *testing.T) {
		mp := mpool.MustNewZero()
		info := multiAggInfo{
			aggID:     95,
			argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
			retType:   types.T_text.ToType(),
			emptyNull: true,
		}
		exec := newGroupConcatExec(mp, info, ",")
		require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))

		entries := []groupConcatEntry{{orderPayload: []byte{1, 0}}}
		_, err := groupConcatOf(exec).restoreOrderVectors(context.Background(), entries)
		require.Error(t, err)
		require.Zero(t, mp.CurrNB())

		badFixedField := appendPayloadField(nil, []byte{1}, false)
		entries[0].orderPayload = badFixedField
		_, err = groupConcatOf(exec).restoreOrderVectors(context.Background(), entries)
		require.Error(t, err)
		require.Zero(t, mp.CurrNB())
		exec.Free()
	})
}

// testGroupConcatOrderConfig is the configuration compile gives an ordered
// GROUP_CONCAT: the plan payload behind the runtime header.
func testGroupConcatOrderConfig(
	concatArgCount int,
	orderFlags []byte,
	separator string,
) []byte {
	// The executor's default max length is unlimited.
	return EncodeGroupConcatOrderedConfig(
		testGroupConcatOrderPayload(concatArgCount, orderFlags, separator), math.MaxUint64)
}

// testGroupConcatOrderPayload is the plan's ordered GROUP_CONCAT payload.
func testGroupConcatOrderPayload(
	concatArgCount int,
	orderFlags []byte,
	separator string,
) []byte {
	separatorBytes := []byte(separator)
	config := make([]byte, 0, 13+5*len(orderFlags)+len(separatorBytes))
	config = append(config, groupConcatOrderConfigVersion)

	var encodedUint32 [4]byte
	binary.BigEndian.PutUint32(encodedUint32[:], uint32(concatArgCount))
	config = append(config, encodedUint32[:]...)
	binary.BigEndian.PutUint32(encodedUint32[:], uint32(len(orderFlags)))
	config = append(config, encodedUint32[:]...)
	config = append(config, orderFlags...)
	for i := range orderFlags {
		binary.BigEndian.PutUint32(encodedUint32[:], uint32(concatArgCount+i))
		config = append(config, encodedUint32[:]...)
	}
	binary.BigEndian.PutUint32(encodedUint32[:], uint32(len(separatorBytes)))
	config = append(config, encodedUint32[:]...)
	config = append(config, separatorBytes...)
	return config
}

func TestGroupConcatAccountedDistinctModeIndependentOfOrder(t *testing.T) {
	varchar := types.T_varchar.ToType()
	for _, tc := range []struct {
		name   string
		params []types.Type
		config []byte
		want   bool
	}{
		{name: "unordered", params: []types.Type{varchar}, config: EncodeGroupConcatConfig(",", 1024), want: true},
		{
			name:   "ordered",
			params: []types.Type{varchar, varchar},
			config: testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ","),
			want:   true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			registry, account, allocation := newTestAggregateAllocation(t)

			// configuration first, then the account
			configFirst, err := MakeAgg(mp, AggIdOfGroupConcat, true, tc.params...)
			require.NoError(t, err)
			require.NoError(t, configFirst.Configure(tc.config))
			require.NoError(t, configFirst.(*groupAggExec).SetAllocationAccount(allocation))

			// the shared factory: the account first, then the configuration
			accountFirst, err := MakeGroupAgg(mp, AggIdOfGroupConcat, true, allocation, tc.config, tc.params...)
			require.NoError(t, err)

			for _, exec := range []AggFuncExec{configFirst, accountFirst} {
				info := exec.(*groupAggExec).aggInfo
				require.Equal(t, tc.want, info.isDistinct)
				require.Equal(t, tc.want, info.preserveDistinctInputOrder)
			}

			for _, exec := range []AggFuncExec{configFirst, accountFirst} {
				exec.Free()
				require.NoError(t, exec.(*groupAggExec).ClearAllocationAccount(allocation))
			}
			finishTestAggregateAllocation(t, registry, account)
			require.Zero(t, mp.CurrNB())
		})
	}
}

// The payload compile builds from a plan's ordered GROUP_CONCAT config is
// the one the executor decodes, order keys at any argument index.
func TestEncodeGroupConcatOrderPayloadRoundTrip(t *testing.T) {
	flags := []byte{groupConcatOrderDesc | groupConcatOrderNullsLast, 0}
	payload := EncodeGroupConcatOrderPayload(2, flags, []uint32{1, 2}, "<|>")
	require.Equal(t, testGroupConcatOrderPayload(2, nil, "")[0], payload[0])

	concatArgCnt, indexes, desc, nullsLast, separator, err := decodeGroupConcatOrderConfig(payload)
	require.NoError(t, err)
	require.Equal(t, 2, concatArgCnt)
	require.Equal(t, []uint32{1, 2}, indexes)
	require.Equal(t, []bool{true, false}, desc)
	require.Equal(t, []bool{true, false}, nullsLast)
	require.Equal(t, "<|>", string(separator))
	require.True(t, HasGroupConcatOrder(EncodeGroupConcatOrderedConfig(payload, 7)))
}

// A Flush empties each chunk after its Final: a last chunk of one group
// must still number its warnings as a multi-group executor does.
func TestGroupConcatWarningRowsInLaterChunk(t *testing.T) {
	mp := mpool.MustNewZero()
	info := multiAggInfo{
		aggID:     AggIdOfGroupConcat,
		argTypes:  []types.Type{types.T_varchar.ToType()},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}
	exec := newGroupConcatExec(mp, info, ",")
	require.NoError(t, exec.Configure(EncodeGroupConcatConfig(",", 3)))
	require.NoError(t, exec.GroupGrow(AggBatchSize+1))
	values := buildVarlenVec(t, mp, types.T_varchar.ToType(),
		[]string{"aa", "bb", "cc", "dd", "ee", "ff"})
	last := uint64(AggBatchSize + 1)
	require.NoError(t, exec.BatchFill(0, []uint64{1, 1, 1, last, last, last},
		[]*vector.Vector{values}))
	results, err := exec.Flush()
	require.NoError(t, err)
	total, warnings := ConsumeGroupConcatWarnings(exec)
	require.Equal(t, uint64(2), total)
	require.Equal(t, []GroupConcatWarning{{Row: 1}, {Row: 4}}, warnings)
	for _, v := range results {
		v.Free(mp)
	}
	values.Free(mp)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

// An unordered GROUP_CONCAT(DISTINCT) preflight reserves room for each
// distinct entry of a group once: a batch of one large value repeated in two
// groups reserves what one row of each group does.
func TestGroupConcatDistinctPreflightCountsEachEntryOnce(t *testing.T) {
	for _, ordered := range []bool{false, true} {
		t.Run(fmt.Sprintf("ordered=%v", ordered), func(t *testing.T) {
			testGroupConcatDistinctPreflightCountsEachEntryOnce(t, ordered)
		})
	}
}

func testGroupConcatDistinctPreflightCountsEachEntryOnce(t *testing.T, ordered bool) {
	big := strings.Repeat("x", 4096)
	run := func(vals []string, groups []uint64) int {
		mp := mpool.MustNewZero()
		registry, account, allocation := newTestAggregateAllocation(t)
		argTypes := []types.Type{types.T_varchar.ToType()}
		if ordered {
			argTypes = append(argTypes, types.T_varchar.ToType())
		}
		exec := newGroupConcatExec(mp, multiAggInfo{
			aggID:     AggIdOfGroupConcat,
			distinct:  true,
			argTypes:  argTypes,
			retType:   types.T_text.ToType(),
			emptyNull: true,
		}, ",")
		require.NoError(t, exec.SetAllocationAccount(allocation))
		if ordered {
			require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderAsc}, ",")))
		}
		SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
		require.NoError(t, exec.GroupGrow(2))
		vec := buildVarlenVec(t, mp, types.T_varchar.ToType(), vals)
		vectors := []*vector.Vector{vec}
		if ordered {
			// ORDER BY the value itself
			vectors = append(vectors, vec)
		}
		require.NoError(t, exec.PreflightBatchFill(0, groups, vectors))
		capacity := int(exec.state[0].argSkl.Arena().Capacity())
		require.NoError(t, exec.BatchFill(0, groups, vectors))
		result, err := exec.FlushWithContext(context.Background())
		require.NoError(t, err)
		require.Equal(t, big, string(result[0].GetBytesAt(0)))
		require.Equal(t, big, string(result[0].GetBytesAt(1)))
		result[0].Free(result[0].MPool())
		vec.Free(mp)
		exec.Free()
		require.NoError(t, exec.ClearAllocationAccount(allocation))
		finishTestAggregateAllocation(t, registry, account)
		require.Zero(t, mp.CurrNB())
		return capacity
	}
	vals := make([]string, 256)
	groups := make([]uint64, 256)
	for i := range vals {
		vals[i] = big
		groups[i] = uint64(1 + i%2)
	}
	require.Equal(t, run([]string{big, big}, []uint64{1, 2}), run(vals, groups))
}

func TestDistinctArgumentBatchSeenOrInsertHashed(t *testing.T) {
	var batch distinctArgumentBatch
	groups := []uint64{1, 1, 1, 2}
	never := func(int) (bool, error) {
		t.Fatal("rows of different hashes or groups must not be compared")
		return false, nil
	}
	dup, err := batch.seenOrInsertHashed(groups, 0, 7, never)
	require.NoError(t, err)
	require.False(t, dup)
	// Same hash, different entry: kept, and probing goes on past it.
	dup, err = batch.seenOrInsertHashed(groups, 1, 7, func(int) (bool, error) { return false, nil })
	require.NoError(t, err)
	require.False(t, dup)
	dup, err = batch.seenOrInsertHashed(groups, 2, 7, func(earlier int) (bool, error) { return earlier == 1, nil })
	require.NoError(t, err)
	require.True(t, dup)
	// Same hash in another group is never compared.
	dup, err = batch.seenOrInsertHashed(groups, 3, 7, never)
	require.NoError(t, err)
	require.False(t, dup)

	var fresh distinctArgumentBatch
	_, err = fresh.seenOrInsertHashed(groups, 0, 9, never)
	require.NoError(t, err)
	boom := errors.New("boom")
	_, err = fresh.seenOrInsertHashed(groups, 1, 9, func(int) (bool, error) { return false, boom })
	require.ErrorIs(t, err, boom)
	_, err = fresh.seenOrInsertHashed(groups, len(groups), 9, never)
	require.Error(t, err)
}

// An ordered GROUP_CONCAT(DISTINCT) compacted after every batch writes what
// it writes uncompacted: each value once, where its first row comes in the
// order. Compacted, it keeps one entry per value, tagged with that row.
func TestGroupConcatOrderedDistinctCompaction(t *testing.T) {
	const rows, values, groupCount, batch = 4096, 37, 3, 256
	// The order key is a permutation of the rows: no two rows tie.
	key := func(r int) int64 { return int64(r * 2654435761 % rows) }
	value := func(r int) string { return fmt.Sprintf("v%02d", r*7%values) }
	group := func(r int) uint64 { return uint64(r%groupCount) + 1 }
	for _, desc := range []bool{false, true} {
		better := func(a, b int64) bool { return a < b }
		flag := groupConcatOrderAsc
		if desc {
			better, flag = func(a, b int64) bool { return a > b }, groupConcatOrderDesc
		}
		// best[g][v] is the key of the row of value v that comes first in group g.
		best := make([]map[string]int64, groupCount)
		want := make([]string, groupCount)
		for g := range best {
			best[g] = map[string]int64{}
			for r := 0; r < rows; r++ {
				if group(r) != uint64(g+1) {
					continue
				}
				if k, ok := best[g][value(r)]; !ok || better(key(r), k) {
					best[g][value(r)] = key(r)
				}
			}
			vals := make([]string, 0, len(best[g]))
			for v := range best[g] {
				vals = append(vals, v)
			}
			slices.SortFunc(vals, func(a, b string) int {
				if better(best[g][a], best[g][b]) {
					return -1
				}
				return 1
			})
			want[g] = strings.Join(vals, ",")
		}
		for _, compact := range []bool{false, true} {
			t.Run(fmt.Sprintf("desc=%v/compact=%v", desc, compact), func(t *testing.T) {
				mp := mpool.MustNewZero()
				registry, account, allocation := newTestAggregateAllocation(t)
				exec := newGroupConcatExec(mp, multiAggInfo{
					aggID:     AggIdOfGroupConcat,
					distinct:  true,
					argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
					retType:   types.T_text.ToType(),
					emptyNull: true,
				}, ",")
				require.NoError(t, exec.SetAllocationAccount(allocation))
				require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{flag}, ",")))
				g := groupConcatOf(exec)
				if compact {
					g.compactMin = 1
				}
				SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
				require.NoError(t, exec.GroupGrow(groupCount))
				for base := 0; base < rows; base += batch {
					vals := make([]string, batch)
					keys := make([]int64, batch)
					groups := make([]uint64, batch)
					for i := range vals {
						vals[i], keys[i], groups[i] = value(base+i), key(base+i), group(base+i)
					}
					v := buildVarlenVec(t, mp, types.T_varchar.ToType(), vals)
					k := vector.NewVec(types.T_int64.ToType(), mp)
					require.NoError(t, vector.AppendFixedList(k, keys, nil, mp))
					vectors := []*vector.Vector{v, k}
					require.NoError(t, exec.PreflightBatchFill(0, groups, vectors))
					require.NoError(t, exec.BatchFill(0, groups, vectors))
					v.Free(mp)
					k.Free(mp)
				}
				if compact {
					for grp := range groupCount {
						chunk, row := exec.states.Pos(uint64(grp))
						require.Equal(t, len(best[grp]), exec.states.SavedRows(chunk, row))
						require.NoError(t, exec.states.EachSavedTagged(chunk, row, func(_ []byte, tag uint64) error {
							r := int(tag) - 1
							require.Equal(t, uint64(grp+1), group(r))
							require.Equal(t, best[grp][value(r)], key(r))
							return nil
						}))
					}
				}
				result, err := exec.FlushWithContext(context.Background())
				require.NoError(t, err)
				for grp := range groupCount {
					require.Equal(t, want[grp], string(result[0].GetBytesAt(grp)))
				}
				result[0].Free(result[0].MPool())
				exec.Free()
				require.NoError(t, exec.ClearAllocationAccount(allocation))
				finishTestAggregateAllocation(t, registry, account)
				require.Zero(t, mp.CurrNB())
			})
		}
	}
}

// Compaction gives up, changing nothing, when it would keep most of the state:
// here every entry is its value's only one.
func TestGroupConcatOrderedDistinctCompactionSkipsWhenNothingToDrop(t *testing.T) {
	const rows = 1024
	mp := mpool.MustNewZero()
	registry, account, allocation := newTestAggregateAllocation(t)
	exec := newGroupConcatExec(mp, multiAggInfo{
		aggID:     AggIdOfGroupConcat,
		distinct:  true,
		argTypes:  []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
		retType:   types.T_text.ToType(),
		emptyNull: true,
	}, ",")
	require.NoError(t, exec.SetAllocationAccount(allocation))
	require.NoError(t, exec.Configure(testGroupConcatOrderConfig(1, []byte{groupConcatOrderDesc}, ",")))
	g := groupConcatOf(exec)
	g.compactMin = 1
	SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
	require.NoError(t, exec.GroupGrow(1))
	want := make([]string, rows)
	for base := 0; base < rows; base += 256 {
		vals := make([]string, 256)
		keys := make([]int64, 256)
		groups := make([]uint64, 256)
		for i := range vals {
			r := base + i
			vals[i], keys[i], groups[i] = fmt.Sprintf("v%04d", r), int64(r), 1
			want[rows-1-r] = vals[i]
		}
		v := buildVarlenVec(t, mp, types.T_varchar.ToType(), vals)
		k := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(k, keys, nil, mp))
		vectors := []*vector.Vector{v, k}
		require.NoError(t, exec.PreflightBatchFill(0, groups, vectors))
		before := exec.state[0].argSkl
		require.NoError(t, exec.BatchFill(0, groups, vectors))
		// the state was not rebuilt
		require.Same(t, before, exec.state[0].argSkl)
		v.Free(mp)
		k.Free(mp)
	}
	require.Equal(t, rows, exec.states.SavedRows(0, 0))
	result, err := exec.FlushWithContext(context.Background())
	require.NoError(t, err)
	require.Equal(t, strings.Join(want, ","), string(result[0].GetBytesAt(0)))
	result[0].Free(result[0].MPool())
	exec.Free()
	require.NoError(t, exec.ClearAllocationAccount(allocation))
	finishTestAggregateAllocation(t, registry, account)
	require.Zero(t, mp.CurrNB())
}
