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

package statsinfo

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"
)

func TestStringShuffleRangePrecision(t *testing.T) {
	for _, tc := range []struct {
		name string
		step int
	}{
		{name: "dense", step: 1},
		{name: "wide", step: 4096},
		{name: "identical prefixes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const objectCount = 4096
			prefixAt := func(i int) string {
				key := 0x01000000 + i*tc.step
				if i >= 256 {
					key = 0x41000000 + (i-256)*tc.step
				}
				return fmt.Sprintf("%08x", key)
			}
			s := &ShuffleRange{IsStrType: true, SampleRatio: 1}
			for i := 0; i < objectCount; i++ {
				prefix := prefixAt(i)
				s.UpdateString([]byte(prefix+"-00"), []byte(prefix+"-99"), 100, 0)
			}
			s.Eval()
			s.ReleaseUnused()
			require.Nil(t, s.Result)
			require.Equal(t, 0.999, s.Uniform)
			if tc.step == 0 {
				require.Empty(t, s.StringResult)
				return
			}
			require.Len(t, s.StringResult, DefaultEvalSize-1)
			// Equal-sized objects place each quantile four objects apart.
			for i, boundary := range s.StringResult {
				require.Equal(t, binary.BigEndian.Uint64([]byte(prefixAt((i+1)*4))), boundary, "boundary %d", i)
			}

			original := &StatsInfo{ShuffleRangeMap: map[string]*ShuffleRange{"k": s}}
			wire, err := original.Marshal()
			require.NoError(t, err)
			require.Len(t, wire, original.ProtoSize())
			var decoded StatsInfo
			require.NoError(t, decoded.Unmarshal(wire))
			require.Equal(t, s.StringResult, decoded.ShuffleRangeMap["k"].StringResult)
			require.Equal(t, s.StringResult, proto.Clone(original).(*StatsInfo).ShuffleRangeMap["k"].StringResult)
		})
	}
}
