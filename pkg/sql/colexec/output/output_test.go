// Copyright 2021 Matrix Origin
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

package output

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	Rows = 10 // default rows
)

// add unit tests for cases
type outputTestCase struct {
	arg   *Output
	types []types.Type
	proc  *process.Process
}

func sqlOutput(_ *batch.Batch, _ *perfcounter.CounterSet) error {
	return nil
}

func makeTestCases(t *testing.T) []outputTestCase {
	return []outputTestCase{
		{
			proc: testutil.NewProcess(t),
			types: []types.Type{
				types.T_int8.ToType(),
			},
			arg: &Output{
				Data: nil,
				Func: sqlOutput,
			},
		},
		{
			proc: testutil.NewProcess(t),
			types: []types.Type{
				types.T_int8.ToType(),
			},
			arg: &Output{
				ctr: container{
					block: true,
				},
				Data: nil,
				Func: sqlOutput,
			},
		},
	}
}

func TestString(t *testing.T) {
	var buf bytes.Buffer
	arg := &Output{}
	arg.String(&buf)
	require.Equal(t, "output: sql output", buf.String())
}

func TestPrepare(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
	}
}

func TestOutput(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		bats := []*batch.Batch{
			newBatch(tc.types, tc.proc, Rows),
			newBatch(tc.types, tc.proc, Rows),
			batch.EmptyBatch,
		}
		resetChildren(tc.arg, bats)
		_, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		tc.arg.GetChildren(0).Reset(tc.proc, false, nil)
		tc.arg.Reset(tc.proc, false, nil)

		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		resetChildren(tc.arg, bats)
		_, err = vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		tc.arg.GetChildren(0).Reset(tc.proc, false, nil)
		tc.arg.GetChildren(0).Free(tc.proc, false, nil)
		tc.arg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

func TestOutputCallbackCPUIsNotOutputWait(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &Output{
		Func: func(_ *batch.Batch, _ *perfcounter.CounterSet) error {
			time.Sleep(time.Millisecond)
			return nil
		},
	}
	require.NoError(t, arg.Prepare(proc))
	bat := newBatch([]types.Type{types.T_int8.ToType()}, proc, 1)
	resetChildren(arg, []*batch.Batch{bat})

	_, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	delta := arg.OpAnalyzer.GetOpStats().ResourceDelta()
	require.Zero(t, delta.Usage.WaitNS[resource.WaitOutput])
	require.Positive(t, delta.Usage.ExclusiveActiveNS)

	arg.GetChildren(0).Free(proc, false, nil)
	arg.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// create a new block based on the type information
func newBatch(ts []types.Type, proc *process.Process, rows int64) *batch.Batch {
	return testutil.NewBatch(ts, false, int(rows), proc.Mp())
}

func resetChildren(arg *Output, bats []*batch.Batch) {
	op := colexec.NewMockOperator().WithBatchs(bats)
	arg.Children = nil
	arg.AppendChild(op)
}

// TestOutputPadRuneChar: under PAD_CHAR_TO_FULL_LENGTH a RuneX CHAR column is
// sent as its padded text, a RuneX VARCHAR and other columns as they are, and
// the child's batch is left unchanged.
func TestOutputPadRuneChar(t *testing.T) {
	charTyp, _ := types.NewRuneType(4, false, types.CharsetUTF8)
	varcharTyp, _ := types.NewRuneType(3, true, types.CharsetUTF8)
	for _, pad := range []bool{false, true} {
		for _, block := range []bool{false, true} {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			mode := ""
			if pad {
				mode = "STRICT_TRANS_TABLES,PAD_CHAR_TO_FULL_LENGTH"
			}
			proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return mode, nil })

			bat := batch.NewWithSize(3)
			bat.Vecs[0] = vector.NewVec(charTyp, proc.Mp())
			bat.Vecs[1] = vector.NewVec(varcharTyp, proc.Mp())
			bat.Vecs[2] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
			for i, s := range []string{"ab", "中"} {
				for j, typ := range []types.Type{charTyp, varcharTyp} {
					appendText, err := vector.TextAppender(typ, types.TextParseOptions{})
					require.NoError(t, err)
					require.NoError(t, appendText(bat.Vecs[j], s, proc.Mp()))
				}
				require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(i), false, proc.Mp()))
			}
			bat.SetRowCount(2)

			var got [][]string
			arg := &Output{
				ctr: container{block: block},
				Func: func(b *batch.Batch, _ *perfcounter.CounterSet) error {
					if b == nil {
						return nil
					}
					require.Equal(t, 2, b.RowCount())
					// block mode sends a copy of the child's batch
					if !block {
						require.Same(t, bat.Vecs[2], b.Vecs[2])
						require.Same(t, bat.Vecs[1], b.Vecs[1])
					}
					require.Equal(t, varcharTyp, *b.Vecs[1].GetType())
					var rows []string
					if pad {
						require.Equal(t, types.T_char, b.Vecs[0].GetType().Oid)
						for i := 0; i < 2; i++ {
							rows = append(rows, b.Vecs[0].GetStringAt(i))
						}
					} else {
						require.Equal(t, charTyp, *b.Vecs[0].GetType())
					}
					got = append(got, rows)
					return nil
				},
			}
			require.NoError(t, arg.Prepare(proc))
			resetChildren(arg, []*batch.Batch{bat})
			_, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.Len(t, got, 1)
			if pad {
				require.Equal(t, []string{"ab  ", "中   "}, got[0])
			}
			require.Equal(t, charTyp, *bat.Vecs[0].GetType(), "the child's batch is unchanged")

			arg.GetChildren(0).Free(proc, false, nil)
			arg.Reset(proc, false, nil)
			arg.Free(proc, false, nil)
			bat.Clean(proc.Mp())
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		}
	}
}

// TestOutputNoRuneCharSkipsSqlMode: a query without a RuneX CHAR column never
// resolves sql_mode, so the output does not depend on a resolver that cannot
// answer (as for a statement prepared by a finished procedure).
func TestOutputNoRuneCharSkipsSqlMode(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		t.Fatal("sql_mode resolved without a RuneX CHAR column")
		return nil, nil
	})
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(1), false, proc.Mp()))
	bat.SetRowCount(1)
	sent := 0
	arg := &Output{Func: func(b *batch.Batch, _ *perfcounter.CounterSet) error {
		if b != nil {
			sent++
		}
		return nil
	}}
	require.NoError(t, arg.Prepare(proc))
	resetChildren(arg, []*batch.Batch{bat})
	_, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.Equal(t, 1, sent)
	arg.GetChildren(0).Free(proc, false, nil)
	arg.Reset(proc, false, nil)
	arg.Free(proc, false, nil)
	bat.Clean(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}
