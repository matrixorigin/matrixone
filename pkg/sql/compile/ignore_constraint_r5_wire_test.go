// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestIgnoreConstraintR5RemotePrefix(t *testing.T) {
	records := []process.WarningDiagnostic{
		{Level: "Warning", Code: 1062, Constraint: true, Ordinal: 1, Message: strings.Repeat("p", 150)},
		{Level: "Warning", Code: 1062, Constraint: true, Ordinal: 2, Message: strings.Repeat("z", 100)},
		{Level: "Warning", Code: 1062, Constraint: true, Ordinal: 2, Message: "a"},
	}
	for _, order := range [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/reverse=%v", order, reverse), func(t *testing.T) {
				parentBudget := process.NewWarningDiagnosticBudget(400)
				parent := process.NewWarningDiagnosticBatch(2, true, parentBudget)
				defer parent.Discard()
				shards := [][]int{order[:2], order[2:]}
				if reverse {
					shards[0], shards[1] = shards[1], shards[0]
				}
				for _, shard := range shards {
					budget := process.NewWarningDiagnosticBudget(400)
					child := process.NewWarningDiagnosticBatch(2, true, budget)
					for _, i := range shard {
						child.AppendBatch(1, []process.WarningDiagnostic{records[i]})
					}
					total, detail, expressions, owner, charge, _, cuts, count, cutoff := child.TakeRemoteWithConstraints()
					owner.Release(charge)
					require.Zero(t, budget.Used())
					data, err := marshalRemoteTerminalWithWarnings(remoteTerminalEnvelope{WarningTotal: total, WarningRecords: detail, WarningExpressions: expressions, WarningGroupConcatCuts: cuts, WarningConstraintCount: count, WarningConstraintCutoff: cutoff}, 1<<20)
					require.NoError(t, err)
					sender := &messageSenderOnClient{warningBatch: parent}
					require.NoError(t, sender.dealRemoteTerminal(data, true))
				}
				total, got, _, owner, charge, _, _, _, _ := parent.TakeRemoteWithConstraints()
				owner.Release(charge)
				require.EqualValues(t, 3, total)
				require.Equal(t, []process.WarningDiagnostic{records[0], records[2]}, got)
				require.Zero(t, parentBudget.Used())
			})
		}
	}
}

func TestWarningDiagnosticCR2RemoteConversionCutoff(t *testing.T) {
	budget := process.NewWarningDiagnosticBudget(250)
	parent := process.NewWarningDiagnosticBatch(10, true, budget)
	defer parent.Discard()
	child := process.NewWarningDiagnosticBatch(10, true, process.NewWarningDiagnosticBudget(250))
	child.AddIntegerAssignmentWarning(1, 0, 0, func() string { return "conv" })
	child.AddIntegerAssignmentWarning(2, 0, 0, func() string { return strings.Repeat("x", 55) })
	total, records, expressions, owner, charge, _, cuts, count, cutoff := child.TakeRemoteWithConstraints()
	owner.Release(charge)
	require.Zero(t, owner.Used())
	data, err := marshalRemoteTerminalWithWarnings(remoteTerminalEnvelope{
		WarningTotal: total, WarningRecords: records, WarningExpressions: expressions,
		WarningGroupConcatCuts: cuts, WarningConstraintCount: count, WarningConstraintCutoff: cutoff,
	}, 1<<20)
	require.NoError(t, err)
	sender := &messageSenderOnClient{warningBatch: parent}
	require.NoError(t, sender.dealRemoteTerminal(data, true))
	parent.AddConstraintWarning(1062, func() (string, bool) { return "dupe", true }, 3)
	total, records, owner, charge, _ = parent.Take()
	owner.Release(charge)
	require.EqualValues(t, 3, total)
	require.EqualValues(t, 100, charge)
	require.Equal(t, []process.WarningDiagnostic{{Level: "Warning", Code: 1264, Message: "conv"}}, records)
	require.Zero(t, budget.Used())
}
