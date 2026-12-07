// Copyright 2021 - 2024 Matrix Origin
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

package table_function

import (
	"encoding/json"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestFillStatsShuffleResult(t *testing.T) {
	stats := &pb.StatsInfo{ShuffleRangeMap: map[string]*pb.ShuffleRange{
		"k":      {IsStrType: true, Uniform: 0.1, StringResult: []uint64{9223372036854775809, 9223372036854775810, 9223372036854775811}},
		"legacy": {IsStrType: true, Uniform: 0.2, Result: []float64{1.25, 2.5, 4.75}},
	}}
	for _, tc := range []struct {
		name    string
		verbose bool
		exact   string
		legacy  string
	}{
		{name: "abbreviated", exact: `[9223372036854775809,"...",9223372036854775811]`, legacy: `[1.25,"...",4.75]`},
		{name: "verbose", verbose: true, exact: `[9223372036854775809,9223372036854775810,9223372036854775811]`, legacy: `[1.25,2.5,4.75]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			defer bat.Clean(proc.Mp())
			tf := &TableFunction{Attrs: []string{"shuffle_range_map"}}
			require.NoError(t, fillStats(bat, tf, &pb.StatsInfoKey{}, stats, 1, tc.verbose, proc))

			var got map[string]struct{ Result []json.RawMessage }
			require.NoError(t, json.Unmarshal(bat.Vecs[0].GetBytesAt(0), &got))
			exact, err := json.Marshal(got["k"].Result)
			require.NoError(t, err)
			require.Equal(t, tc.exact, string(exact))
			legacy, err := json.Marshal(got["legacy"].Result)
			require.NoError(t, err)
			require.Equal(t, tc.legacy, string(legacy))
		})
	}
}
