// Copyright 2024 Matrix Origin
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

package external

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestHiveRuntimePartitionFilter(t *testing.T) {
	proc := testutil.NewProc(t)
	proc.SetMessageBoard(message.NewMessageBoard())
	col := makeColExpr(0, "e.p")
	col.Typ = types.T_int32.ToType().PlanType()
	param := &tree.ExternParam{ExParamConst: tree.ExParamConst{Filepath: "/data", HivePartitioning: true, HivePartitionCols: []string{"p"}, HivePartitionColTypes: []tree.HivePartColType{{Id: col.Typ.Id, NullAbility: true}}}}
	e := NewArgument()
	defer e.Release()
	e.HiveRuntimeProbe = &plan.RuntimeFilterSpec{Tag: 7, Expr: col}
	e.Es = &ExternalParam{ExParamConst: ExParamConst{Extern: param, Cols: []*plan.ColDef{{Name: "p", Typ: col.Typ}}}, ExParam: ExParam{Fileparam: &ExFileparam{Filepath: "/data/p=3/a.parquet"}}}
	require.False(t, e.skipHiveFile(proc), "late filter must not delay or skip current file")
	v := vector.NewVec(types.T_int32.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(v, int32(2), false, proc.Mp()))
	payload, err := v.MarshalBinary()
	require.NoError(t, err)
	v.Free(proc.Mp())
	message.SendMessage(message.RuntimeFilterMessage{Tag: 7, Typ: message.RuntimeFilter_IN, Card: 1, Data: payload}, proc.GetMessageBoard())
	require.True(t, e.skipHiveFile(proc))
	e.Es.Fileparam.Filepath = "/data/p=02/b.parquet"
	require.False(t, e.skipHiveFile(proc))
	e.Es.Fileparam.Filepath = "/data/p=invalid/b.parquet"
	require.False(t, e.skipHiveFile(proc), "preserve the normal reader error")

	// Registered values override even a physically misleading directory name.
	two := "2"
	param.HiveTable = &tree.HiveTableRef{}
	param.HiveFiles = &tree.HiveScanFiles{FilePartition: map[string]int{"/data/p=3/c.parquet": 0}, Values: [][]*string{{&two}}}
	e.Es.Fileparam.Filepath = "/data/p=3/c.parquet"
	require.False(t, e.skipHiveFile(proc))
	for _, tc := range []struct {
		kind int32
		skip bool
	}{
		{message.RuntimeFilter_PASS, false}, {message.RuntimeFilter_DROP, true}, {message.RuntimeFilter_IN, false},
	} {
		e.Reset(proc, false, nil)
		proc.SetMessageBoard(message.NewMessageBoard())
		require.False(t, e.skipHiveFile(proc))
		message.SendMessage(message.RuntimeFilterMessage{Tag: 7, Typ: tc.kind, Card: 1, Data: []byte{1}}, proc.GetMessageBoard())
		require.Equal(t, tc.skip, e.skipHiveFile(proc))
	}
	e.Free(proc, false, nil)
	require.Nil(t, e.hiveRuntime.receiver)
}

func TestHiveRuntimeFilterReadBudget(t *testing.T) {
	for _, tc := range []struct {
		name         string
		count, width int
		prune        bool
	}{
		{"key boundary", 1, runtimefilter.HiveMaxKeyBytes, true},
		{"oversized single key", 1, runtimefilter.HiveMaxKeyBytes + 1, false},
		{"full count and width", runtimefilter.HiveMaxKeys, runtimefilter.HiveMaxKeyBytes, true},
		{"over count", runtimefilter.HiveMaxKeys + 1, 2, false},
		{"over wire bound", 1, runtimefilter.HiveMaxPayloadBytes, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			proc.SetMessageBoard(message.NewMessageBoard())
			typ := types.T_text.ToType()
			col := makeColExpr(0, "e.p")
			col.Typ = typ.PlanType()
			param := &tree.ExternParam{ExParamConst: tree.ExParamConst{Filepath: "/data", HivePartitioning: true, HivePartitionCols: []string{"p"},
				HivePartitionColTypes: []tree.HivePartColType{{Id: col.Typ.Id, Charset: col.Typ.Charset, NullAbility: true}}}}
			e := NewArgument()
			defer e.Release()
			e.HiveRuntimeProbe = &plan.RuntimeFilterSpec{Tag: 7, Expr: col}
			e.Es = &ExternalParam{ExParamConst: ExParamConst{Extern: param, Cols: []*plan.ColDef{{Name: "p", Typ: col.Typ}}},
				ExParam: ExParam{Fileparam: &ExFileparam{Filepath: "/data/p=red/a.parquet"}}}
			v := vector.NewVec(typ, proc.Mp())
			value := []byte(strings.Repeat("x", tc.width))
			for i := 0; i < tc.count; i++ {
				require.NoError(t, vector.AppendBytes(v, value, false, proc.Mp()))
			}
			encoded, err := v.MarshalBinary()
			require.NoError(t, err)
			v.Free(proc.Mp())
			message.SendMessage(message.RuntimeFilterMessage{Tag: 7, Typ: message.RuntimeFilter_IN, Card: int32(tc.count), Data: encoded}, proc.GetMessageBoard())
			require.Equal(t, tc.prune, e.skipHiveFile(proc))
			require.Equal(t, tc.prune, e.hiveRuntime.predicate != nil)
			e.Reset(proc, false, nil)
			require.Nil(t, e.hiveRuntime.predicate)
		})
	}
}
