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

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestWitnessPlacement(t *testing.T) {
	c := Compile{proc: testutil.NewProcess(t), addr: "here", cnList: engine.Nodes{{Addr: "here"}}}
	require.True(t, c.witnessPlacement())
	c.cnList = engine.Nodes{{Addr: "there"}}
	require.False(t, c.witnessPlacement())
	c.cnList = append(c.cnList, engine.Node{Addr: "here"})
	require.False(t, c.witnessPlacement())
	c.cnList = c.cnList[1:]
	c.isPrepare = true
	require.False(t, c.witnessPlacement())
	c.isPrepare = false
	c.SetPlanGenerationReused(true)
	c.pn = &plan.Plan{IsPrepare: true}
	require.False(t, c.witnessPlacement())
}

func TestWitnessMemory(t *testing.T) {
	c := Compile{proc: testutil.NewProcess(t)}
	budget, err := process.NewExecutionResourceBudget(64<<20, 64<<20)
	require.NoError(t, err)
	g, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	err = c.proc.SetExecutionResourceBudgetForTesting(g)
	require.NoError(t, err)
	before := g.Used()
	require.True(t, c.reserveWitnessMemory())
	require.Equal(t, before+table_scan.WitnessSortBytes, g.Used())
	require.False(t, c.reserveWitnessMemory())
	closed := 0
	c.closeWitnessReaders = func() { closed++ }
	c.releaseWitness()
	c.releaseWitness()
	require.Equal(t, 1, closed)
	require.Equal(t, before, g.Used())
	for _, left := range []uint64{0, table_scan.WitnessSortBytes} {
		pressure, err := g.ReserveTransientMemory(g.Cap() - left)
		require.NoError(t, err)
		require.False(t, c.reserveWitnessMemory())
		require.Nil(t, c.witnessMemory)
		pressure.Release()
		require.Equal(t, before, g.Used())
	}
}
