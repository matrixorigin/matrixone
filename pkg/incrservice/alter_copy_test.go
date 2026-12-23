// Copyright 2023 Matrix Origin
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

package incrservice

import (
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"

	"github.com/stretchr/testify/require"
)

func TestAlterCopyOffset(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []uint64
		want   uint64
	}{
		{"after first insert", []uint64{32, 10031}, 31},
		{"empty copy with start", []uint64{31, 10031}, 30},
		{"prefetched", []uint64{32, 5031, 5031, 10031}, 31},
		{"other CN intervened", []uint64{32, 101, 5031, 10031}, 5030},
		{"other CN owns tail", []uint64{32, 5031}, 10030},
		{"exhausted", nil, 10030},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := AutoColumn{ColIndex: 1, ColName: "id", Step: 1}
			cc := &columnCache{col: col, committed: true, ranges: &ranges{step: 1, values: tc.values}}
			table := &tableCache{tableID: 8, epochID: 2, cols: []AutoColumn{col}}
			table.mu.cols = map[string]*columnCache{"id": cc}
			s := &service{}
			s.mu.tables = map[uint64]incrTableCache{8: table}
			require.Equal(t, tc.want, AlterCopyOffset(s, 8, 2, 1, 10030))
			require.EqualValues(t, 10030, AlterCopyOffset(s, 8, 3, 1, 10030))
			require.EqualValues(t, 10030, AlterCopyOffset(s, 8, 2, 0, 10030))
			require.EqualValues(t, 10030, AlterCopyOffset(s, 7, 2, 1, 10030))
			cc.allocation = newAllocationAttempt()
			require.EqualValues(t, 10030, AlterCopyOffset(s, 8, 2, 1, 10030))
			require.Zero(t, table.lifecycle.users)
		})
	}
}

func TestAlterCopyOffsetTerminal(t *testing.T) {
	const last = uint64(math.MaxUint64)
	cc := &columnCache{col: AutoColumn{Step: 1}, committed: true,
		terminal: true, terminalValue: last,
		ranges: &ranges{step: 1, values: []uint64{last - 1, last}}}
	require.Equal(t, last-2, cc.alterCopyOffset(last))
	// A stale catalog bound cannot prove ownership.
	require.Equal(t, last-1, cc.alterCopyOffset(last-1))
	issue := func(want uint64) {
		t.Helper()
		var issued uint64
		require.NoError(t, cc.applyAutoValues(context.Background(), 1, 1, nil,
			func(int) bool { return false }, func(_ int, v uint64, _ timestamp.Timestamp) error { issued = v; return nil }, nil))
		require.Equal(t, want, issued)
	}
	issue(last - 1)
	require.Equal(t, last-1, cc.alterCopyOffset(last))
	issue(last)
	require.Equal(t, last, cc.alterCopyOffset(last))
}
