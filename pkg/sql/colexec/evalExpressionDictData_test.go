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

package colexec

import (
	"fmt"
	"math/rand"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// dictBenchString is value v of a string column of typ: "" or one or two
// bytes for a column of width 2, "Brand#v" otherwise.
func dictBenchString(typ types.Type, v int) string {
	switch {
	case typ.Width != 2:
		return fmt.Sprintf("Brand#%d", v)
	case v == 0:
		return ""
	}
	return strconv.FormatInt(int64(v), 36)
}

// dictBenchBatch returns rows rows of ndv values as a FLAT and as a DICT
// column of typ, a string type or BIGINT; every value is used.
func dictBenchBatch(t testing.TB, proc *process.Process, typ types.Type, rows, ndv int) (flat, coded *batch.Batch) {
	t.Helper()
	mp := proc.Mp()
	r := rand.New(rand.NewSource(int64(rows*1000 + ndv)))
	flat, coded = batch.NewWithSize(1), batch.NewWithSize(1)
	flat.Vecs[0], coded.Vecs[0] = vector.NewVec(typ, mp), vector.NewVec(typ, mp)
	for i := 0; i < rows; i++ {
		v := i
		if i >= ndv {
			v = r.Intn(ndv)
		}
		if typ.IsVarlen() {
			require.NoError(t, vector.AppendBytes(flat.Vecs[0], []byte(dictBenchString(typ, v)), false, mp))
		} else {
			require.NoError(t, vector.AppendFixed(flat.Vecs[0], int64(v), false, mp))
		}
	}
	ok, err := vector.EncodeDict(coded.Vecs[0], flat.Vecs[0], mp)
	require.NoError(t, err)
	require.True(t, ok)
	flat.SetRowCount(rows)
	coded.SetRowCount(rows)
	return flat, coded
}

// dictBenchFewRows keeps rows of the 8192 rows of ndv values as a scan that
// drops the others does: their codes and the whole dictionary.
func dictBenchFewRows(t testing.TB, proc *process.Process, typ types.Type, rows, ndv int) (flat, coded *batch.Batch) {
	t.Helper()
	mp := proc.Mp()
	allFlat, allCoded := dictBenchBatch(t, proc, typ, 8192, ndv)
	defer func() { allFlat.Clean(mp); allCoded.Clean(mp) }()
	var keep bitmap.Bitmap
	require.NoError(t, keep.InitWithSize(8192, mp))
	defer keep.Free()
	for i := range rows {
		keep.Add(uint64(i * (8192 / rows)))
	}
	flat, coded = batch.NewWithSize(1), batch.NewWithSize(1)
	flat.Vecs[0], coded.Vecs[0] = vector.NewVec(typ, mp), vector.NewVec(typ, mp)
	require.NoError(t, flat.Vecs[0].UnionByMask(allFlat.Vecs[0], &keep, mp))
	ok, err := vector.CopyDictByMask(coded.Vecs[0], allCoded.Vecs[0], &keep, mp)
	require.NoError(t, err)
	require.True(t, ok)
	flat.SetRowCount(rows)
	coded.SetRowCount(rows)
	return flat, coded
}
