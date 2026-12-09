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
		"dense": {IsStrType: true, StringResult: []uint64{1<<63 | 1, 1<<63 | 3}},
		"wide":  {IsStrType: true, Result: []float64{1.25, 2.5, 4.75}, StringResult: []uint64{1<<63 | 1, 1<<63 | 3}},
	}}
	for _, tc := range []struct {
		name    string
		verbose bool
		legacy  string
	}{
		{name: "abbreviated", legacy: `[1.25,"...",4.75]`},
		{name: "verbose", verbose: true, legacy: `[1.25,2.5,4.75]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			defer bat.Clean(proc.Mp())
			tf := &TableFunction{Attrs: []string{"shuffle_range_map"}}
			require.NoError(t, fillStats(bat, tf, &pb.StatsInfoKey{}, stats, 1, tc.verbose, proc))

			var got map[string]map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(bat.Vecs[0].GetBytesAt(0), &got))
			require.Contains(t, got, "dense")
			require.NotContains(t, got["dense"], "result")
			require.JSONEq(t, tc.legacy, string(got["wide"]["result"]))
		})
	}
}
