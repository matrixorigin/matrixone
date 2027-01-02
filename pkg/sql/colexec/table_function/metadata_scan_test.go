// Copyright 2025 Matrix Origin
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
	"strings"
	"testing"

	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
)

type mock struct {
	name               string
	source             *vector.Vector
	col                *vector.Vector
	expected_db        string
	expected_tbl       string
	expected_idx       string
	expected_col       string
	expected_tombstone bool
	expected_err       error
}

func TestHandleDataSource(t *testing.T) {
	defer leaktest.AfterTest(t)()
	mp := mpool.MustNewZero()

	testCases := []mock{
		{
			name:               "invalid_source_length",
			source:             createStringVector(t, mp, []string{"db", "table"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_tombstone: false,
			expected_err:       moerr.NewInternalErrorNoCtx("wrong input len"),
		},
		{
			name:               "invalid_col_length",
			source:             createStringVector(t, mp, []string{"db.table"}),
			col:                createStringVector(t, mp, []string{"col1", "col2"}),
			expected_tombstone: false,
			expected_err:       moerr.NewInternalErrorNoCtx("wrong input len"),
		},
		{
			name:         "empty_source",
			source:       createStringVector(t, mp, nil),
			col:          createStringVector(t, mp, []string{"col"}),
			expected_err: moerr.NewInternalErrorNoCtx("wrong input len"),
		},
		{
			name:         "null_source",
			source:       vector.NewConstNull(types.T_varchar.ToType(), 2, mp),
			col:          createConstStringVector(t, mp, "col", 2),
			expected_err: moerr.NewInvalidInputNoCtx("metadata_scan arguments cannot be NULL"),
		},
		{
			name:         "fixed_width_source",
			source:       createConstIntVector(t, mp, 1, 2),
			col:          createConstStringVector(t, mp, "col", 2),
			expected_err: moerr.NewInvalidInputNoCtx("metadata_scan arguments must be strings"),
		},
		{
			name:               "valid_old_format",
			source:             createStringVector(t, mp, []string{"db1.table1"}),
			col:                createStringVector(t, mp, []string{"col1"}),
			expected_db:        "db1",
			expected_tbl:       "table1",
			expected_col:       "col1",
			expected_tombstone: false,
		},
		{
			name:         "multirow_constant_arguments",
			source:       createConstStringVector(t, mp, "db1.table1", 2),
			col:          createConstStringVector(t, mp, "col1", 2),
			expected_db:  "db1",
			expected_tbl: "table1",
			expected_col: "col1",
		},
		{
			name:         "mixed_singleton_and_multirow_constant",
			source:       createStringVector(t, mp, []string{"db1.table1"}),
			col:          createConstStringVector(t, mp, "col1", 2),
			expected_db:  "db1",
			expected_tbl: "table1",
			expected_col: "col1",
		},
		{
			name:               "valid_new_format",
			source:             createStringVector(t, mp, []string{"db2.table2.?index1"}),
			col:                createStringVector(t, mp, []string{"col2"}),
			expected_db:        "db2",
			expected_tbl:       "table2",
			expected_idx:       "index1",
			expected_col:       "col2",
			expected_tombstone: false,
		},
		{
			name:               "invalid_new_format_index1",
			source:             createStringVector(t, mp, []string{"db.table.index"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_tombstone: false,
			expected_err:       moerr.NewInternalErrorNoCtx("index name must start with ? and follow identifier rules"),
		},
		{
			name:               "double?",
			source:             createStringVector(t, mp, []string{"db.table.??index"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_db:        "db",
			expected_tbl:       "table",
			expected_idx:       "?index",
			expected_col:       "col",
			expected_tombstone: false,
		},
		{
			name:               "invalid_new_format_identifier",
			source:             createStringVector(t, mp, []string{"db.table.#index"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_tombstone: false,
			expected_err:       moerr.NewInternalErrorNoCtx("index name must start with ? and follow identifier rules"),
		},
		{
			name:               "invalid_format_1_part",
			source:             createStringVector(t, mp, []string{"justdb"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_tombstone: false,
			expected_err:       moerr.NewInternalErrorNoCtx("source must be in db_name.table_name or db_name.table_name.?index_name or db_name.table_name.# or db_name.table_name.?index_name.# format"),
		},
		{
			name:               "invalid_format_4_parts",
			source:             createStringVector(t, mp, []string{"db.table.extra.?index"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_tombstone: false,
			expected_err:       moerr.NewInternalErrorNoCtx("invalid tombstone identifier: must be #"),
		},
		{
			name:               "empty_dbname",
			source:             createStringVector(t, mp, []string{".table.?index"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_db:        "",
			expected_tbl:       "table",
			expected_idx:       "index",
			expected_col:       "col",
			expected_tombstone: false,
		},
		{
			name:               "whitespace_in_source",
			source:             createStringVector(t, mp, []string{"db.table.? index"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_db:        "db",
			expected_tbl:       "table",
			expected_idx:       " index",
			expected_col:       "col",
			expected_tombstone: false,
		},
		{
			name:               "underscore_identifier",
			source:             createStringVector(t, mp, []string{"_db.table.?_index"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_db:        "_db",
			expected_tbl:       "table",
			expected_idx:       "_index",
			expected_col:       "col",
			expected_tombstone: false,
		},
		{
			name:               "valid_tombstone_format",
			source:             createStringVector(t, mp, []string{"db3.table3.#"}),
			col:                createStringVector(t, mp, []string{"col3"}),
			expected_db:        "db3",
			expected_tbl:       "table3",
			expected_col:       "col3",
			expected_tombstone: true,
			expected_idx:       "",
		},
		{
			name:               "invalid_tombstone_with_extra_char",
			source:             createStringVector(t, mp, []string{"db.table.##"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_err:       moerr.NewInternalErrorNoCtx("index name must start with ? and follow identifier rules"),
			expected_tombstone: false,
		},
		{
			name:               "mixed_tombstone_and_index",
			source:             createStringVector(t, mp, []string{"db.table.#?index"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_err:       moerr.NewInternalErrorNoCtx("index name must start with ? and follow identifier rules"),
			expected_tombstone: false,
		},
		{
			name:               "valid_new_four_format",
			source:             createStringVector(t, mp, []string{"db.table.?index.#"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_db:        "db",
			expected_tbl:       "table",
			expected_idx:       "index",
			expected_col:       "col",
			expected_tombstone: true,
		},
		{
			name:               "invalid_new_four_format",
			source:             createStringVector(t, mp, []string{"db.table.index.#"}),
			col:                createStringVector(t, mp, []string{"col"}),
			expected_err:       moerr.NewInternalErrorNoCtx("index name must start with ? and follow identifier rules"),
			expected_tombstone: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if tc.source != nil {
					tc.source.Free(mp)
				}
				if tc.col != nil {
					tc.col.Free(mp)
				}
			}()

			db, tbl, idx, col, visitTombstone, err := handleDataSource(tc.source, tc.col)

			if tc.expected_err != nil {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.expected_err.Error())
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.expected_db, db)
				require.Equal(t, tc.expected_tbl, tbl)
				require.Equal(t, tc.expected_idx, idx)
				require.Equal(t, tc.expected_col, col)
				require.Equal(t, tc.expected_tombstone, visitTombstone)
			}
		})
	}
}

func createStringVector(t *testing.T, mp *mpool.MPool, values []string) *vector.Vector {
	vec := vector.NewVec(types.T_varchar.ToType())
	for _, v := range values {
		err := vector.AppendBytes(vec, []byte(v), false, mp)
		require.NoError(t, err)
	}
	return vec
}

func createConstStringVector(t *testing.T, mp *mpool.MPool, value string, length int) *vector.Vector {
	vec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(value), length, mp)
	require.NoError(t, err)
	return vec
}

func createConstIntVector(t *testing.T, mp *mpool.MPool, value int32, length int) *vector.Vector {
	vec, err := vector.NewConstFixed(types.T_int32.ToType(), value, length, mp)
	require.NoError(t, err)
	return vec
}

func TestMetadataBatchAllocationFailure(t *testing.T) {
	const budget = 1 << 20
	mp, err := mpool.NewMPool(t.Name(), budget, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	attrs := []string{"ROWS_CNT", "OBJECT_NAME"}
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	bat.Vecs[1] = vector.NewOffHeapVecWithType(types.T_varchar.ToType())
	defer bat.Clean(mp)
	infos := []*plan.MetadataScanInfo{{RowCnt: 42, ObjectName: "inline"}, {RowCnt: 17, ObjectName: strings.Repeat("x", 80)}}

	// Leave room for both vector headers, but no area for the second name.
	for _, v := range bat.Vecs {
		require.NoError(t, v.PreExtend(len(infos), mp))
	}
	func() {
		held, err := mp.Alloc(budget-int(mp.CurrNB()), true)
		require.NoError(t, err)
		defer mp.Free(held)
		require.Error(t, fillMetadataBatch(bat, proc, attrs, infos))
		require.Zero(t, bat.RowCount())
		for _, v := range bat.Vecs {
			require.Zero(t, v.Length())
		}
	}()
	require.NoError(t, fillMetadataBatch(bat, proc, attrs, infos))
	require.Equal(t, len(infos), bat.RowCount())
	require.Equal(t, []int64{42, 17}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]))
	for i, info := range infos {
		require.Equal(t, info.ObjectName, bat.Vecs[1].GetStringAt(i))
	}
}

func TestMetadataBatchProjection(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	tf := &TableFunction{Attrs: []string{"MIN", "DELETE_TS"}}
	tf.ctr.retSchema = []types.Type{types.T_varchar.ToType(), types.T_TS.ToType()}
	bat := tf.createResultBatch()
	defer bat.Clean(proc.Mp())
	require.NoError(t, fillMetadataBatch(bat, proc, tf.Attrs, nil))
	require.Zero(t, bat.RowCount())

	zm := index.NewZM(types.T_int64, 0)
	index.UpdateZMAny(zm, int64(7))
	ts := types.BuildTS(19, 3)
	infos := []*plan.MetadataScanInfo{{DeleteTs: ts[:]}, {ZoneMap: zm}}
	require.Error(t, fillMetadataBatch(bat, proc, tf.Attrs, infos))
	require.Zero(t, bat.Vecs[0].Length())
	require.Zero(t, bat.Vecs[1].Length())
	infos[1].DeleteTs = ts[:]
	require.NoError(t, fillMetadataBatch(bat, proc, tf.Attrs, infos))
	require.Equal(t, len(infos), bat.RowCount())
	require.True(t, bat.Vecs[0].IsNull(0))
	require.False(t, bat.Vecs[0].IsNull(1))
	require.Equal(t, zm.GetMinBuf(), bat.Vecs[0].GetBytesAt(1))
	require.Equal(t, []types.TS{ts, ts}, vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[1]))
}
