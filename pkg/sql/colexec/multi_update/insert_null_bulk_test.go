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

package multi_update

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type nullInsertHarness struct {
	proc        *process.Process
	op          *MultiUpdate
	updateCtx   *MultiUpdateCtx
	info        *updateCtxInfo
	input       *batch.Batch
	insertBuf   *batch.Batch
	analyzer    process.Analyzer
	keyInput    int
	mainPKInput int
}

func newNullInsertHarness(
	tb testing.TB,
	tableType UpdateTableType,
	keyType, mainPKType types.Type,
	insertCols []int,
	onWrite func(*batch.Batch) error,
) *nullInsertHarness {
	tb.Helper()
	require.Len(tb, insertCols, 2)
	proc := testutil.NewProcess(tb)
	ctrl := gomock.NewController(tb)
	mp := proc.Mp()
	updateCtx := &MultiUpdateCtx{
		TableDef:   &plan.TableDef{Name: "t_unit"},
		InsertCols: insertCols,
	}
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().Write(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, bat *batch.Batch, _ []string) error {
			if onWrite != nil {
				return onWrite(bat)
			}
			return nil
		}).AnyTimes()
	rel.EXPECT().Reset(gomock.Any()).Return(nil).AnyTimes()
	info := &updateCtxInfo{
		Source:       rel,
		tableType:    tableType,
		isContiguous: isContiguousMapping(insertCols),
	}
	op := &MultiUpdate{
		MultiUpdateCtx: []*MultiUpdateCtx{updateCtx},
		ctr: container{
			updateCtxInfos: map[string]*updateCtxInfo{"t_unit": info},
			action:         actionInsert,
		},
	}
	op.addAffectedRowsFunc = op.doAddAffectedRows

	width := 0
	for _, col := range insertCols {
		width = max(width, col+1)
	}
	input := batch.NewWithSize(width)
	for i := range input.Vecs {
		input.Vecs[i] = vector.NewVec(types.T_int32.ToType(), mp)
	}
	input.Vecs[insertCols[0]] = vector.NewVec(keyType, mp)
	input.Vecs[insertCols[1]] = vector.NewVec(mainPKType, mp)
	insertBuf := batch.NewWithSize(2)
	insertBuf.Vecs[0] = vector.NewVec(keyType, mp)
	insertBuf.Vecs[1] = vector.NewVec(mainPKType, mp)
	op.ctr.insertBuf = []*batch.Batch{insertBuf}
	h := &nullInsertHarness{
		proc: proc, op: op, updateCtx: updateCtx, info: info,
		input: input, insertBuf: insertBuf, analyzer: process.NewTempAnalyzer(),
		keyInput: insertCols[0], mainPKInput: insertCols[1],
	}
	tb.Cleanup(func() {
		input.Clean(mp)
		op.Free(proc, false, nil)
		proc.Free()
		if got := mp.CurrNB(); got != 0 {
			tb.Errorf("mpool retains %d bytes after null-insert cleanup", got)
		}
	})
	return h
}

func nullInsertValue(row int) string {
	suffix := strconv.Itoa(1000001 + row)
	return strings.Repeat("x", 200-len(suffix)) + suffix
}

func fillVarcharNullInsert(
	tb testing.TB,
	h *nullInsertHarness,
	values []string,
	keyNulls, pkNulls map[int]bool,
) {
	tb.Helper()
	mp := h.proc.Mp()
	h.input.Vecs[h.keyInput].CleanOnlyData()
	h.input.Vecs[h.mainPKInput].CleanOnlyData()
	for row, value := range values {
		require.NoError(tb, vector.AppendBytes(
			h.input.Vecs[h.keyInput], []byte(value), keyNulls[row], mp))
		require.NoError(tb, vector.AppendFixed(
			h.input.Vecs[h.mainPKInput], int64(row+1), pkNulls[row], mp))
	}
	h.input.SetRowCount(len(values))
}

type varcharInsertSnapshot struct {
	keys    []string
	pks     []int64
	pkNulls []bool
}

func snapshotVarcharInsert(bat *batch.Batch) varcharInsertSnapshot {
	s := varcharInsertSnapshot{}
	for row := 0; row < bat.RowCount(); row++ {
		s.keys = append(s.keys, string(bat.Vecs[0].GetBytesAt(row)))
		s.pks = append(s.pks, vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], row))
		s.pkNulls = append(s.pkNulls, bat.Vecs[1].IsNull(uint64(row)))
	}
	return s
}

func requireVarcharInsertRows(
	t *testing.T,
	s varcharInsertSnapshot,
	values []string,
	sourceRows []int,
	pkNulls map[int]bool,
) {
	t.Helper()
	require.Len(t, s.keys, len(sourceRows))
	require.Len(t, s.pks, len(sourceRows))
	require.Len(t, s.pkNulls, len(sourceRows))
	for outRow, sourceRow := range sourceRows {
		require.Equal(t, values[sourceRow], s.keys[outRow], "key at output row %d", outRow)
		require.Equal(t, pkNulls[sourceRow], s.pkNulls[outRow], "PK NULL at output row %d", outRow)
		if !pkNulls[sourceRow] {
			require.Equal(t, int64(sourceRow+1), s.pks[outRow], "PK at output row %d", outRow)
		}
	}
}

func TestCheckNullAndInsertUniqueBulkSurvivors(t *testing.T) {
	var snapshots []varcharInsertSnapshot
	h := newNullInsertHarness(t, UpdateUniqueIndexTable,
		types.New(types.T_varchar, 200, 0), types.T_int64.ToType(), []int{1, 3},
		func(bat *batch.Batch) error {
			snapshots = append(snapshots, snapshotVarcharInsert(bat))
			return nil
		})

	values := make([]string, 9)
	for row := range values {
		values[row] = nullInsertValue(row)
	}
	keyNulls := map[int]bool{0: true, 3: true, 7: true}
	pkNulls := map[int]bool{4: true}
	fillVarcharNullInsert(t, h, values, keyNulls, pkNulls)
	require.NoError(t, h.op.check_null_and_insert_table(
		h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf))
	firstRows := []int{1, 2, 4, 5, 6, 8}
	require.Len(t, snapshots, 1)
	requireVarcharInsertRows(t, snapshots[0], values, firstRows, pkNulls)
	require.Equal(t, len(firstRows), h.insertBuf.RowCount())
	require.Equal(t, int64(len(firstRows)), h.analyzer.GetOpStats().WrittenRows)

	// The destination owns its copy: changing the input after Write cannot
	// change either the key payload or the fixed-width primary key.
	require.NoError(t, vector.SetBytesAt(
		h.input.Vecs[h.keyInput], 1, []byte(strings.Repeat("z", 200)), h.proc.Mp()))
	require.NoError(t, vector.SetFixedAtNoTypeCheck(h.input.Vecs[h.mainPKInput], 1, int64(999)))
	requireVarcharInsertRows(t, snapshotVarcharInsert(h.insertBuf), values, firstRows, pkNulls)

	// Reuse the same input and destination with a shorter, different NULL map.
	// The second write must not retain stale rows or disturb the first snapshot.
	secondValues := make([]string, 5)
	for row := range secondValues {
		secondValues[row] = nullInsertValue(row + 20)
	}
	secondKeyNulls := map[int]bool{1: true, 4: true}
	secondPKNulls := map[int]bool{2: true}
	fillVarcharNullInsert(t, h, secondValues, secondKeyNulls, secondPKNulls)
	require.NoError(t, h.op.check_null_and_insert_table(
		h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf))
	secondRows := []int{0, 2, 3}
	require.Len(t, snapshots, 2)
	requireVarcharInsertRows(t, snapshots[0], values, firstRows, pkNulls)
	requireVarcharInsertRows(t, snapshots[1], secondValues, secondRows, secondPKNulls)
	require.Equal(t, len(secondRows), h.insertBuf.RowCount())
	require.Equal(t, int64(len(firstRows)+len(secondRows)), h.analyzer.GetOpStats().WrittenRows)
	require.Equal(t, int64(len(secondValues)), h.op.ctr.insertKeep.Len())
	require.Equal(t, len(secondRows), h.op.ctr.insertKeep.Count())
	require.Zero(t, h.op.GetAffectedRows(), "hidden UNIQUE writes do not affect the main-table count")
}

func TestCheckNullAndInsertUniqueResetReleasesMask(t *testing.T) {
	var snapshots []varcharInsertSnapshot
	h := newNullInsertHarness(t, UpdateUniqueIndexTable,
		types.New(types.T_varchar, 200, 0), types.T_int64.ToType(), []int{1, 3},
		func(bat *batch.Batch) error {
			snapshots = append(snapshots, snapshotVarcharInsert(bat))
			return nil
		})

	values := make([]string, 130)
	for row := range values {
		values[row] = nullInsertValue(row)
	}
	keyNulls := map[int]bool{0: true, 1: true, 65: true, 129: true}
	pkNulls := map[int]bool{4: true}
	fillVarcharNullInsert(t, h, values, keyNulls, pkNulls)
	require.NoError(t, h.op.check_null_and_insert_table(
		h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf))
	firstRows := make([]int, 0, len(values)-len(keyNulls))
	for row := range values {
		if !keyNulls[row] {
			firstRows = append(firstRows, row)
		}
	}
	require.Len(t, snapshots, 1)
	requireVarcharInsertRows(t, snapshots[0], values, firstRows, pkNulls)

	keep := &h.op.ctr.insertKeep
	charge := int64(keep.CapWords() * 8)
	require.Positive(t, charge)
	require.Equal(t, int64(len(values)), keep.Len())
	require.Equal(t, len(firstRows), keep.Count())
	beforeReset := h.proc.Mp().CurrNB()
	require.GreaterOrEqual(t, beforeReset, charge)

	// Reset owns execution-generation cleanup even when prepared pipeline
	// cleanup deliberately does not call Free. insertBuf keeps its own capacity.
	h.op.Reset(h.proc, false, nil)
	require.Equal(t, beforeReset-charge, h.proc.Mp().CurrNB())
	require.Zero(t, keep.CapWords())
	require.Zero(t, keep.Len())
	require.Zero(t, keep.Count())

	// Error reset is also terminal for this generation and repeated Reset is
	// idempotent. Reuse then starts with a fresh selection and different NULLs.
	afterReset := h.proc.Mp().CurrNB()
	h.op.Reset(h.proc, true, errors.New("injected reset error"))
	require.Equal(t, afterReset, h.proc.Mp().CurrNB())
	require.Zero(t, keep.CapWords())
	require.NoError(t, h.op.Prepare(h.proc))

	secondValues := make([]string, 67)
	for row := range secondValues {
		secondValues[row] = nullInsertValue(row + 200)
	}
	secondKeyNulls := map[int]bool{1: true, 3: true, 66: true}
	secondPKNulls := map[int]bool{2: true}
	fillVarcharNullInsert(t, h, secondValues, secondKeyNulls, secondPKNulls)
	require.NoError(t, h.op.check_null_and_insert_table(
		h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf))
	secondRows := make([]int, 0, len(secondValues)-len(secondKeyNulls))
	for row := range secondValues {
		if !secondKeyNulls[row] {
			secondRows = append(secondRows, row)
		}
	}
	require.Len(t, snapshots, 2)
	requireVarcharInsertRows(t, snapshots[1], secondValues, secondRows, secondPKNulls)
	require.Equal(t, len(secondRows), h.insertBuf.RowCount())
	require.Equal(t, len(secondRows), keep.Count())
	require.Equal(t, int64(len(firstRows)+len(secondRows)), h.analyzer.GetOpStats().WrittenRows)

	beforeFree := h.proc.Mp().CurrNB()
	h.op.Free(h.proc, false, nil)
	require.Less(t, h.proc.Mp().CurrNB(), beforeFree)
	require.Zero(t, keep.CapWords())
	h.op.Free(h.proc, false, nil)
}

func TestCheckNullAndInsertUniqueConstAndFixedVectors(t *testing.T) {
	t.Run("const NULL writes no hidden rows", func(t *testing.T) {
		writes := 0
		h := newNullInsertHarness(t, UpdateUniqueIndexTable,
			types.New(types.T_varchar, 200, 0), types.T_int64.ToType(), []int{0, 1},
			func(*batch.Batch) error { writes++; return nil })
		constRows := 4
		h.input.Vecs[0] = vector.NewConstNull(*h.input.Vecs[0].GetType(), constRows, h.proc.Mp())
		pk, err := vector.NewConstFixed(types.T_int64.ToType(), int64(42), constRows, h.proc.Mp())
		require.NoError(t, err)
		h.input.Vecs[1] = pk
		h.input.SetRowCount(constRows)
		require.NoError(t, h.op.check_null_and_insert_table(
			h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf))
		require.Zero(t, writes)
		require.Zero(t, h.insertBuf.Vecs[0].Length())
		require.Zero(t, h.insertBuf.Vecs[1].Length())
		require.Zero(t, h.analyzer.GetOpStats().WrittenRows)
		require.Zero(t, h.op.ctr.insertKeep.Count())
	})

	t.Run("const non-NULL keeps the ordinary zero-copy dispatch", func(t *testing.T) {
		var snapshot varcharInsertSnapshot
		h := newNullInsertHarness(t, UpdateUniqueIndexTable,
			types.New(types.T_varchar, 200, 0), types.T_int64.ToType(), []int{0, 1},
			func(bat *batch.Batch) error {
				snapshot = snapshotVarcharInsert(bat)
				return nil
			})
		constRows := 4
		key, err := vector.NewConstBytes(*h.input.Vecs[0].GetType(), []byte(nullInsertValue(1)), constRows, h.proc.Mp())
		require.NoError(t, err)
		h.input.Vecs[0] = key
		pk, err := vector.NewConstFixed(types.T_int64.ToType(), int64(42), constRows, h.proc.Mp())
		require.NoError(t, err)
		h.input.Vecs[1] = pk
		h.input.SetRowCount(constRows)
		require.NoError(t, h.op.insert_unique_index_table(h.proc, h.analyzer, 0, h.input))
		require.Nil(t, h.op.ctr.insertKeep.MPool(), "the mixed-NULL mask must not be initialized")
		require.Equal(t, []string{nullInsertValue(1), nullInsertValue(1), nullInsertValue(1), nullInsertValue(1)}, snapshot.keys)
		require.Equal(t, []int64{42, 42, 42, 42}, snapshot.pks)
		require.Equal(t, int64(constRows), h.analyzer.GetOpStats().WrittenRows)
		require.Same(t, key, h.info.refBatch.Vecs[0], "the no-NULL contiguous path still borrows the source")
	})

	t.Run("fixed keys and constant PK preserve survivor order", func(t *testing.T) {
		const rows = 6
		var gotKeys, gotPKs []int64
		h := newNullInsertHarness(t, UpdateUniqueIndexTable,
			types.T_int64.ToType(), types.T_int64.ToType(), []int{1, 3},
			func(bat *batch.Batch) error {
				gotKeys = append([]int64(nil), vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])...)
				gotPKs = append([]int64(nil), vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])...)
				return nil
			})
		for row := 0; row < rows; row++ {
			require.NoError(t, vector.AppendFixed(h.input.Vecs[h.keyInput], int64(100+row), row == 1 || row == 4, h.proc.Mp()))
		}
		pk, err := vector.NewConstFixed(types.T_int64.ToType(), int64(99), rows, h.proc.Mp())
		require.NoError(t, err)
		h.input.Vecs[h.mainPKInput] = pk
		h.input.SetRowCount(rows)
		require.NoError(t, h.op.check_null_and_insert_table(
			h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf))
		require.Equal(t, []int64{100, 102, 103, 105}, gotKeys)
		require.Equal(t, []int64{99, 99, 99, 99}, gotPKs)
		require.Equal(t, 4, h.insertBuf.RowCount())
	})
}

func TestCheckNullAndInsertSecondaryKeepsLegacyPath(t *testing.T) {
	var gotKeys, gotPKs []int64
	h := newNullInsertHarness(t, UpdateSecondaryIndexTable,
		types.T_int64.ToType(), types.T_int64.ToType(), []int{0, 1},
		func(bat *batch.Batch) error {
			gotKeys = append([]int64(nil), vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])...)
			gotPKs = append([]int64(nil), vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])...)
			return nil
		})
	for row := 0; row < 5; row++ {
		require.NoError(t, vector.AppendFixed(h.input.Vecs[0], int64(10+row), row == 2, h.proc.Mp()))
		require.NoError(t, vector.AppendFixed(h.input.Vecs[1], int64(row+1), false, h.proc.Mp()))
	}
	h.input.SetRowCount(5)
	require.NoError(t, h.op.check_null_and_insert_table(
		h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf))
	require.Equal(t, []int64{10, 11, 13, 14}, gotKeys)
	require.Equal(t, []int64{1, 2, 4, 5}, gotPKs)
	require.Nil(t, h.op.ctr.insertKeep.MPool(), "ordinary secondary input must retain its legacy copy path")
}

func TestCheckNullAndInsertUniqueCopyErrorAllowsReuse(t *testing.T) {
	writes := 0
	h := newNullInsertHarness(t, UpdateUniqueIndexTable,
		types.T_int64.ToType(), types.T_int64.ToType(), []int{0, 1},
		func(*batch.Batch) error { writes++; return nil })
	for row := 0; row < 5; row++ {
		require.NoError(t, vector.AppendFixed(h.input.Vecs[0], int64(10+row), row == 1, h.proc.Mp()))
		require.NoError(t, vector.AppendFixed(h.input.Vecs[1], int64(row+1), false, h.proc.Mp()))
	}
	h.input.SetRowCount(5)

	otherProc := testutil.NewProcess(t)
	badPK := vector.NewVec(types.T_int64.ToType(), otherProc.Mp())
	h.insertBuf.Vecs[1] = badPK
	err := h.op.check_null_and_insert_table(h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf)
	require.ErrorContains(t, err, "pool")
	require.Zero(t, writes)
	require.Zero(t, h.analyzer.GetOpStats().WrittenRows)
	require.Equal(t, 4, h.insertBuf.Vecs[0].Length(), "the first bulk copy completed before the PK copy error")

	badPK.Free(otherProc.Mp())
	otherProc.Free()
	h.insertBuf.Vecs[1] = vector.NewVec(types.T_int64.ToType(), h.proc.Mp())
	require.NoError(t, h.op.check_null_and_insert_table(
		h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf))
	require.Equal(t, 1, writes)
	require.Equal(t, 4, h.insertBuf.RowCount())
	require.Equal(t, int64(4), h.analyzer.GetOpStats().WrittenRows)
}

func TestCheckNullAndInsertUniqueWriteErrorAllowsReuse(t *testing.T) {
	injected := errors.New("injected hidden UNIQUE write failure")
	attempts := 0
	h := newNullInsertHarness(t, UpdateUniqueIndexTable,
		types.T_int64.ToType(), types.T_int64.ToType(), []int{0, 1},
		func(*batch.Batch) error {
			attempts++
			if attempts == 1 {
				return injected
			}
			return nil
		})
	for row := 0; row < 4; row++ {
		require.NoError(t, vector.AppendFixed(h.input.Vecs[0], int64(10+row), row == 0, h.proc.Mp()))
		require.NoError(t, vector.AppendFixed(h.input.Vecs[1], int64(row+1), false, h.proc.Mp()))
	}
	h.input.SetRowCount(4)
	err := h.op.check_null_and_insert_table(h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf)
	require.ErrorIs(t, err, injected)
	require.Equal(t, 1, attempts)
	require.Zero(t, h.analyzer.GetOpStats().WrittenRows)

	require.NoError(t, h.op.check_null_and_insert_table(
		h.proc, h.analyzer, h.updateCtx, h.input, h.insertBuf))
	require.Equal(t, 2, attempts)
	require.Equal(t, 3, h.insertBuf.RowCount())
	require.Equal(t, int64(3), h.analyzer.GetOpStats().WrittenRows)
}
