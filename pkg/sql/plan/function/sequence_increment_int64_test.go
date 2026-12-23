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

package function

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

func TestEmitFromRowInt64MinimumIncrement(t *testing.T) {
	row := func(domain SequenceDomain, last, minv, maxv uint64, cycle bool) seqRowData {
		return seqRowData{
			domain: domain, last: last, minv: minv, maxv: maxv,
			incr: math.MinInt64, cycle: cycle, isCalled: true,
		}
	}

	t.Run("signed zero to minimum then exhaustion", func(t *testing.T) {
		r := row(SeqDomainInt64, seqBits(int64(0)), seqBits(int64(math.MinInt64)), seqBits(int64(math.MaxInt64)), false)
		got, err := emitFromRow(context.Background(), r, "s")
		require.NoError(t, err)
		require.Equal(t, seqEmission{bits: seqBits(int64(math.MinInt64))}, got)
		r.last = got.bits
		_, err = emitFromRow(context.Background(), r, "s")
		require.EqualError(t, err, "internal error: Reached minimum value of sequence s")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
	})

	t.Run("signed cycle wraps only after minimum", func(t *testing.T) {
		r := row(SeqDomainInt64, seqBits(int64(0)), seqBits(int64(math.MinInt64)), seqBits(int64(math.MaxInt64)), true)
		got, err := emitFromRow(context.Background(), r, "s")
		require.NoError(t, err)
		require.Equal(t, seqEmission{bits: seqBits(int64(math.MinInt64))}, got)
		r.last = got.bits
		got, err = emitFromRow(context.Background(), r, "s")
		require.NoError(t, err)
		require.Equal(t, seqEmission{bits: seqBits(int64(math.MaxInt64)), wrapped: true}, got)
	})

	for _, tc := range []struct {
		name   string
		domain SequenceDomain
		last   uint64
		minv   uint64
		maxv   uint64
	}{
		{"smallint", SeqDomainInt16, seqBits(int16(0)), seqBits(int16(math.MinInt16)), seqBits(int16(10))},
		{"int", SeqDomainInt32, seqBits(int32(0)), seqBits(int32(math.MinInt32)), seqBits(int32(10))},
		{"smallint unsigned", SeqDomainUint16, seqBits(uint16(10)), seqBits(uint16(0)), seqBits(uint16(20))},
		{"int unsigned", SeqDomainUint32, seqBits(uint32(10)), seqBits(uint32(0)), seqBits(uint32(20))},
	} {
		t.Run(tc.name+" oversized step exhausts", func(t *testing.T) {
			r := row(tc.domain, tc.last, tc.minv, tc.maxv, false)
			got, err := emitFromRow(context.Background(), r, "s")
			require.EqualError(t, err, "internal error: Reached minimum value of sequence s")
			require.Equal(t, seqEmission{}, got)
		})
		t.Run(tc.name+" oversized step cycles", func(t *testing.T) {
			r := row(tc.domain, tc.last, tc.minv, tc.maxv, true)
			got, err := emitFromRow(context.Background(), r, "s")
			require.NoError(t, err)
			require.Equal(t, seqEmission{bits: tc.maxv, wrapped: true}, got)
		})
	}

	t.Run("unsigned exact boundary then exhaustion", func(t *testing.T) {
		r := row(SeqDomainUint64, seqBits(uint64(1)<<63), seqBits(uint64(0)), seqBits(uint64(math.MaxUint64)), false)
		got, err := emitFromRow(context.Background(), r, "s")
		require.NoError(t, err)
		require.Equal(t, seqEmission{bits: 0}, got)
		r.last = got.bits
		_, err = emitFromRow(context.Background(), r, "s")
		require.EqualError(t, err, "internal error: Reached minimum value of sequence s")
	})

	t.Run("unsigned cycle", func(t *testing.T) {
		r := row(SeqDomainUint64, seqBits(uint64(0)), seqBits(uint64(0)), seqBits(uint64(math.MaxUint64)), true)
		got, err := emitFromRow(context.Background(), r, "s")
		require.NoError(t, err)
		require.Equal(t, seqEmission{bits: seqBits(uint64(math.MaxUint64)), wrapped: true}, got)
	})
}
