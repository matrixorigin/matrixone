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

package compile

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestSequenceIncrementInt64MinimumCreate(t *testing.T) {
	ctx := testutil.NewProc(t).Ctx
	stmt := parseCreateSequence(t, "CREATE SEQUENCE s AS BIGINT INCREMENT BY -9223372036854775808 MINVALUE -9223372036854775808 MAXVALUE 9223372036854775807 START WITH 0 NO CYCLE")
	incr, minV, maxV, start, err := makeSequenceParam[int64](ctx, stmt)
	require.NoError(t, err)
	require.Equal(t, int64(math.MinInt64), incr)
	require.Equal(t, int64(math.MinInt64), minV)
	require.Equal(t, int64(math.MaxInt64), maxV)
	require.Zero(t, start)

	proc := testutil.NewProcess(t)
	defer proc.Free()
	baseline := proc.Mp().CurrNB()
	table := &plan.TableDef{Cols: []*plan.ColDef{{Typ: plan.Type{Id: int32(types.T_int64)}}}}
	bat, err := makeSequenceInitBatch(ctx, stmt, table, proc)
	require.NoError(t, err)
	require.NotNil(t, bat)
	defer func() {
		bat.Clean(proc.Mp())
		require.Equal(t, baseline, proc.Mp().CurrNB())
	}()
	require.Equal(t, []int64{0}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]))
	require.Equal(t, []int64{math.MinInt64}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[1]))
	require.Equal(t, []int64{math.MaxInt64}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[2]))
	require.Equal(t, []int64{0}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[3]))
	require.Equal(t, []int64{math.MinInt64}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[4]))
	require.Equal(t, []bool{false}, vector.MustFixedColWithTypeCheck[bool](bat.Vecs[5]))
	require.Equal(t, []bool{false}, vector.MustFixedColWithTypeCheck[bool](bat.Vecs[6]))
}

func TestSequenceIncrementInt64MinimumAlter(t *testing.T) {
	ctx := testutil.NewProc(t).Ctx
	stmt := parseAlterSequence(t, "ALTER SEQUENCE s INCREMENT BY -9223372036854775808 START WITH 0")
	row := sequenceRow[int64](1, math.MinInt64, math.MaxInt64, 1, 1, false, true)
	original := append([]interface{}(nil), row...)
	last, incr, minV, maxV, start, cycle, called, err := makeAlterSequenceParam[int64](ctx, stmt, row)
	require.NoError(t, err)
	require.Zero(t, last)
	require.Equal(t, int64(math.MinInt64), incr)
	require.Equal(t, int64(math.MinInt64), minV)
	require.Equal(t, int64(math.MaxInt64), maxV)
	require.Zero(t, start)
	require.False(t, cycle)
	require.False(t, called, "an ahead START WITH restarts without issuing a value")
	require.Equal(t, original, row)
}

func TestSequenceIncrementRejectsOutOfRangeWithoutStateChange(t *testing.T) {
	ctx := testutil.NewProc(t).Ctx
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"zero", "0"},
		{"positive int64 overflow", "9223372036854775808"},
		{"negative int64 overflow", "-9223372036854775809"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			create := parseCreateSequence(t, "CREATE SEQUENCE s AS BIGINT INCREMENT BY "+tc.sql)
			_, _, _, _, err := makeSequenceParam[int64](ctx, create)
			require.Error(t, err)

			alter := parseAlterSequence(t, "ALTER SEQUENCE s INCREMENT BY "+tc.sql+" START WITH 0")
			row := sequenceRow[int64](1, math.MinInt64, math.MaxInt64, 1, -2, false, true)
			original := append([]interface{}(nil), row...)
			_, _, _, _, _, _, _, err = makeAlterSequenceParam[int64](ctx, alter, row)
			require.Error(t, err)
			require.Equal(t, original, row)
		})
	}
}

func TestSequenceIncrementOrdinaryNegativeAcrossDomains(t *testing.T) {
	ctx := testutil.NewProc(t).Ctx
	t.Run("smallint", func(t *testing.T) {
		stmt := parseCreateSequence(t, "CREATE SEQUENCE s AS SMALLINT INCREMENT BY -2")
		incr, _, _, _, err := makeSequenceParam[int16](ctx, stmt)
		require.NoError(t, err)
		require.Equal(t, int64(-2), incr)
	})
	t.Run("bigint unsigned", func(t *testing.T) {
		stmt := parseCreateSequence(t, "CREATE SEQUENCE s AS BIGINT UNSIGNED INCREMENT BY -2")
		incr, _, _, _, err := makeSequenceParam[uint64](ctx, stmt)
		require.NoError(t, err)
		require.Equal(t, int64(-2), incr)
	})
	t.Run("minimum keeps int64 width on smallint unsigned", func(t *testing.T) {
		stmt := parseCreateSequence(t, "CREATE SEQUENCE s AS SMALLINT UNSIGNED INCREMENT BY -9223372036854775808")
		incr, _, _, _, err := makeSequenceParam[uint16](ctx, stmt)
		require.NoError(t, err)
		require.Equal(t, int64(math.MinInt64), incr)
	})
}
