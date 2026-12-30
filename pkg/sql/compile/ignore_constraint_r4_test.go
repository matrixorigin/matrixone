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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestIgnoreConstraintR4Failure(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	parent := process.NewWarningDiagnosticBatch(100, true, budget)
	defer parent.Discard()
	proc.SetWarningDiagnosticBatch(parent)
	c := &Compile{proc: proc}
	child := c.ensureWarningBatch()
	for range 80 {
		child.AddWarning(1292, func() string { return "conversion" })
	}
	child.AddConstraintWarning(1062, func() (string, bool) { return "duplicate", true })
	c.finishRunWarnings(false)
	total, records, owner, charge, _ := parent.Take()
	defer owner.Release(charge)
	require.EqualValues(t, 80, total)
	require.Len(t, records, 80)
	for _, record := range records {
		require.Equal(t, process.WarningDiagnostic{Level: "Warning", Code: 1292, Message: "conversion"}, record)
	}
}
