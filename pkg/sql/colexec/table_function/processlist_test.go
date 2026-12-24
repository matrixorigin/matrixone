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

package table_function

import (
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestMySQLProcessListRows(t *testing.T) {
	proc := testutil.NewProc(t)
	tf := &TableFunction{Attrs: []string{"id", "time", "db", "info"}}
	tf.ctr.retSchema = []types.Type{
		types.T_int64.ToType(), types.T_int32.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
	}
	s := &processlistState{}
	s.startPreamble(tf, proc, 0)
	defer s.free(tf, proc, false, nil)
	sessions := []*status.Session{
		{SessionID: "internal-without-client-id"},
		{ConnID: 42, QueryStart: time.Now().Add(-3 * time.Second), DB: "db1", Info: "select 1"},
		{ConnID: 43, QueryStart: time.Now().Add(time.Minute)},
		{ConnID: 44},
	}
	require.NoError(t, s.fillMySQLRows(tf, proc, sessions))
	require.Equal(t, 3, s.batch.RowCount())
	require.Equal(t, []int64{42, 43, 44}, vector.MustFixedColWithTypeCheck[int64](s.batch.Vecs[0]))

	elapsed := vector.MustFixedColWithTypeCheck[int32](s.batch.Vecs[1])
	require.GreaterOrEqual(t, elapsed[0], int32(3))
	require.Zero(t, elapsed[1])
	require.True(t, s.batch.Vecs[1].GetNulls().Contains(2))
	require.Equal(t, "db1", s.batch.Vecs[2].GetStringAt(0))
	require.True(t, s.batch.Vecs[2].GetNulls().Contains(1))
	require.Equal(t, "select 1", s.batch.Vecs[3].GetStringAt(0))
	require.True(t, s.batch.Vecs[3].GetNulls().Contains(1))
}
