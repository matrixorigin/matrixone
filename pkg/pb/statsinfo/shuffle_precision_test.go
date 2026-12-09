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

func TestStringShuffleRangeOwnsSampleBounds(t *testing.T) {
	histogram := ShuffleRange{IsStrType: true, SampleRatio: 1}
	minBound := []byte("41000012-tail")
	maxBound := []byte("41000fed-tail")
	histogram.UpdateString(minBound, maxBound, 8192, 0)

	// Widen the reused buffers in both directions before the histogram is read.
	copy(minBound, "01000000")
	copy(maxBound, "51000000")
	histogram.UpdateString(minBound, maxBound, 8192, 0)

	require.Equal(t, [][]byte{[]byte("41000012"), []byte("01000000")}, histogram.Mins)
	require.Equal(t, [][]byte{[]byte("41000fed"), []byte("51000000")}, histogram.Maxs)
}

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
			require.Equal(t, 0.999, s.Uniform)
			if tc.step == 0 {
				require.Nil(t, s.Result)
				require.Empty(t, s.StringResult)
				return
			}
			require.Len(t, s.StringResult, DefaultEvalSize-1)
			if tc.name == "wide" {
				require.Len(t, s.Result, DefaultEvalSize-1)
			} else {
				require.Nil(t, s.Result)
			}
			// Equal-sized objects place each quantile four objects apart.
			for i, boundary := range s.StringResult {
				prefix := []byte(prefixAt((i + 1) * 4))
				require.Equal(t, binary.BigEndian.Uint64(prefix), boundary, "boundary %d", i)
				if s.Result != nil {
					var legacy float64
					for _, digit := range prefix {
						legacy = legacy*256 + float64(digit)
					}
					require.Equal(t, legacy, s.Result[i], "legacy boundary %d", i)
				}
			}

			original := &StatsInfo{ShuffleRangeMap: map[string]*ShuffleRange{"k": s}}
			wire, err := original.Marshal()
			require.NoError(t, err)
			require.Len(t, wire, original.ProtoSize())
			var decoded StatsInfo
			require.NoError(t, decoded.Unmarshal(wire))
			require.Equal(t, s.StringResult, decoded.ShuffleRangeMap["k"].StringResult)
			require.Equal(t, s.Result, decoded.ShuffleRangeMap["k"].Result)
			require.Equal(t, s.StringResult, proto.Clone(original).(*StatsInfo).ShuffleRangeMap["k"].StringResult)
		})
	}
}

// Two individually decodable candidates can leave a residual digit or be
// out of order. The legacy writer can still publish them if floats differ.
func TestDecodeStringRangesPreservesLegacyOutput(t *testing.T) {
	legacy, exact := decodeStringRanges([]float64{5, 0}, 2, []byte{1, 2})
	require.Equal(t, []float64{float64(0x0102) * (1 << 48), float64(0x0101) * (1 << 48)}, legacy)
	require.Nil(t, exact)

	legacy, exact = decodeStringRanges([]float64{2, 1}, 2, []byte{1, 2})
	require.Equal(t, []float64{float64(0x0201) * (1 << 48), float64(0x0102) * (1 << 48)}, legacy)
	require.Nil(t, exact)

	const prefix = uint64(0x8000000000000401)
	// With radix 4 and alphabet {0, 1, 4, 128}, this prefix's digits
	// are 3,0,0,0,0,0,2,1. Converting the assembled uint64 once would
	// round up, while accumulating its bytes as floats rounds down.
	legacy, exact = decodeStringRanges([]float64{3*16384 + 2*4 + 1}, 8, []byte{0, 1, 4, 128})
	require.Equal(t, []uint64{prefix}, exact)
	require.Equal(t, []float64{float64(1 << 63)}, legacy)
}
