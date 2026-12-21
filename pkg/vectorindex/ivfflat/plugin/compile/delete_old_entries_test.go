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
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestIvfIndexDeleteOldEntries_InitialGenerationSkipsPruning(t *testing.T) {
	for _, version := range []int64{0} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			ctx := &countCtx{
				stubCtx: stubCtx{qryDatabase: "db"},
				result:  int64Result(version),
			}

			require.NoError(t, ivfIndexDeleteOldEntries(ctx, "meta", "centroids", "entries", "db"))
			require.NotContains(t, strings.Join(ctx.sqls, "\n"), "DELETE FROM")
			require.NotContains(t, strings.Join(ctx.sqls, "\n"), "pruning_start")
			require.Contains(t, ctx.query, "'version'")
		})
	}
}

func versionRowsResult(t *testing.T, values []int64, nullAt int) executor.Result {
	t.Helper()
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	for i, value := range values {
		require.NoError(t, vector.AppendFixed(vec, value, i == nullAt, mp))
	}
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(len(values))
	return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
}

func TestIvfIndexDeleteOldEntries_SkipsEmptyBatch(t *testing.T) {
	mp := mpool.MustNewZero()
	emptyVec := vector.NewVec(types.T_int64.ToType(), mp)
	empty := batch.NewWithSize(1)
	empty.Vecs[0] = emptyVec
	empty.SetRowCount(0)
	validVec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(validVec, int64(0), false, mp))
	valid := batch.NewWithSize(1)
	valid.Vecs[0] = validVec
	valid.SetRowCount(1)
	ctx := &countCtx{
		stubCtx: stubCtx{qryDatabase: "db"},
		result: executor.Result{
			Batches: []*batch.Batch{empty, valid},
			Mp:      mp,
		},
	}

	require.NoError(t, ivfIndexDeleteOldEntries(ctx, "meta", "centroids", "entries", "db"))
	require.NotContains(t, strings.Join(ctx.sqls, "\n"), "DELETE FROM")
}

func TestIvfIndexDeleteOldEntries_RejectsMalformedVersion(t *testing.T) {
	tests := []struct {
		name   string
		result executor.Result
		want   string
	}{
		{name: "NULL", result: versionRowsResult(t, []int64{0}, 0), want: "exactly one"},
		{name: "duplicate rows", result: versionRowsResult(t, []int64{0, 1}, -1), want: "exactly one"},
		{name: "negative version", result: versionRowsResult(t, []int64{-1}, -1), want: "cannot be negative"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := &countCtx{stubCtx: stubCtx{qryDatabase: "db"}, result: tt.result}
			err := ivfIndexDeleteOldEntries(ctx, "meta", "centroids", "entries", "db")
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.want)
			require.NotContains(t, strings.Join(ctx.sqls, "\n"), "DELETE FROM")
		})
	}
}

func TestIvfIndexDeleteOldEntries_UsesVersionLiteral(t *testing.T) {
	for _, version := range []int64{1, 2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			ctx := &countCtx{
				stubCtx: stubCtx{qryDatabase: "db"},
				result:  int64Result(version),
			}

			require.NoError(t, ivfIndexDeleteOldEntries(ctx, "meta", "centroids", "entries", "db"))
			joined := strings.Join(ctx.sqls, "\n")
			require.Contains(t, joined, fmt.Sprintf("WHERE `__mo_index_centroid_version` < %d;", version))
			require.Contains(t, joined, fmt.Sprintf("WHERE `__mo_index_centroid_fk_version` < %d;", version))
			require.NotContains(t, joined, "SELECT CAST")
		})
	}
}

func TestIvfIndexDeleteOldEntries_MissingVersionFailsClosed(t *testing.T) {
	ctx := &countCtx{stubCtx: stubCtx{qryDatabase: "db"}}
	err := ivfIndexDeleteOldEntries(ctx, "meta", "centroids", "entries", "db")
	require.Error(t, err)
	require.Contains(t, err.Error(), "exactly one")
	require.NotContains(t, strings.Join(ctx.sqls, "\n"), "DELETE FROM")

	selectErr := moerr.NewInternalErrorNoCtx("version lookup failed")
	ctx = &countCtx{stubCtx: stubCtx{qryDatabase: "db"}, err: selectErr}
	require.ErrorIs(t, ivfIndexDeleteOldEntries(ctx, "meta", "centroids", "entries", "db"), selectErr)
	require.Empty(t, ctx.sqls)
}
