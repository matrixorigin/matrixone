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

package hashbuild

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const hugePagesTestRows = 300_000 // enough for cell blocks of 4 MiB

func liveMappings() int {
	n, _ := mpool.MappedRegions()
	return n
}

func setHugePages(proc *process.Process, on bool) {
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == process.EnableHugePagesVariable && on {
			return int8(1), nil
		}
		return int8(0), nil
	})
}

// sendDistinctKeys sends rows distinct BIGINT keys, then (with end) the end
// of the input, from a goroutine: the receiver's channel holds few batches.
func sendDistinctKeys(t *testing.T, tc buildTestCase, rows int, end bool) chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for start := 0; start < rows; start += 8192 {
			n := min(8192, rows-start)
			vec := vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
			for i := range n {
				if err := vector.AppendFixed(vec, int64(start+i)*7919, false, tc.proc.Mp()); err != nil {
					t.Error(err)
					return
				}
			}
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vec
			bat.SetRowCount(n)
			select {
			case tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(bat, nil, tc.proc.Mp()):
			case <-tc.proc.Ctx.Done():
				bat.Clean(tc.proc.Mp())
				return
			}
		}
		if end {
			tc.proc.Reg.MergeReceivers[0].Ch2 <- process.NewPipelineSignalToDirectly(nil, nil, tc.proc.Mp())
		}
	}()
	return done
}

func newHugePagesTestCase(t *testing.T) buildTestCase {
	tc := newTestCase(t, []types.Type{types.T_int64.ToType()},
		[]*plan.Expr{newExpr(0, types.T_int64.ToType())})
	tc.proc.Reg.MergeReceivers[0].Ch2 = make(chan process.PipelineSignal, 4)
	require.NoError(t, tc.marg.Prepare(tc.proc))
	require.NoError(t, tc.arg.Prepare(tc.proc))
	tc.arg.SetChildren([]vm.Operator{tc.marg})
	return tc
}

// With enable_huge_pages on, the join map's large cell blocks are mapped,
// and they are unmapped however the statement ends: the map consumed and
// the board reset, or never consumed and the board drained at the
// statement's terminal, or the build canceled before its input ended.
// Without it, nothing is mapped.
func TestHashBuildHugePagesReleasedOnEveryExit(t *testing.T) {
	if mpool.HugePageSize() == 0 {
		t.Skip("no transparent huge pages on this host")
	}
	for _, exit := range []string{"off", "reset", "terminal-drain"} {
		t.Run(exit, func(t *testing.T) {
			tc := newHugePagesTestCase(t)
			setHugePages(tc.proc, exit != "off")
			base := liveMappings()
			done := sendDistinctKeys(t, tc, hugePagesTestRows, true)
			result, err := vm.Exec(tc.arg, tc.proc)
			<-done
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, result.Status)
			if exit == "off" {
				require.Equal(t, base, liveMappings())
			} else {
				require.Greater(t, liveMappings(), base, "the published map holds mapped blocks")
			}

			tc.arg.Free(tc.proc, exit == "terminal-drain", nil)
			tc.marg.Free(tc.proc, exit == "terminal-drain", nil)
			if exit == "terminal-drain" {
				tc.proc.GetMessageBoard().CloseAndDrain()
			} else {
				tc.proc.GetMessageBoard().Reset()
			}
			require.Equal(t, base, liveMappings())
		})
	}
	t.Run("canceled", func(t *testing.T) {
		tc := newHugePagesTestCase(t)
		setHugePages(tc.proc, true)
		base := liveMappings()
		ctx, cancel := context.WithCancel(tc.proc.Ctx)
		tc.proc.Ctx = ctx
		done := sendDistinctKeys(t, tc, hugePagesTestRows, false)
		go func() {
			<-done
			cancel()
		}()
		_, err := vm.Exec(tc.arg, tc.proc)
		require.ErrorIs(t, err, context.Canceled)
		tc.arg.Free(tc.proc, true, err)
		tc.marg.Free(tc.proc, true, err)
		tc.proc.GetMessageBoard().CloseAndDrain()
		require.Equal(t, base, liveMappings())
	})
}
