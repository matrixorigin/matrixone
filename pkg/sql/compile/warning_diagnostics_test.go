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
	"encoding/json"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type blockingWarningSession struct {
	entered chan struct{}
	resume  chan struct{}
	budget  *process.WarningDiagnosticBudget
}

func (*blockingWarningSession) GetTempTable(string, string) (string, bool) { return "", false }
func (*blockingWarningSession) AddTempTable(string, string, string)        {}
func (*blockingWarningSession) RemoveTempTable(string, string)             {}
func (*blockingWarningSession) RemoveTempTableByRealName(string, string)   {}
func (*blockingWarningSession) GetSqlModeNoAutoValueOnZero() (bool, bool)  { return false, false }
func (s *blockingWarningSession) NewWarningDiagnosticBatch() *process.WarningDiagnosticBatch {
	close(s.entered)
	<-s.resume
	return process.NewWarningDiagnosticBatch(2, true, s.budget)
}
func (*blockingWarningSession) PublishWarningDiagnosticBatch(b *process.WarningDiagnosticBatch) {
	b.Discard()
}

func TestWarningBatchDoesNotReopenAfterAttemptCloses(t *testing.T) {
	proc := testutil.NewProcess(t)
	sink := &blockingWarningSession{entered: make(chan struct{}), resume: make(chan struct{}), budget: process.NewWarningDiagnosticBudget(4096)}
	proc.Session = sink
	c := &Compile{proc: proc}
	result := make(chan *process.WarningDiagnosticBatch, 1)
	go func() { result <- c.ensureWarningBatch() }()
	<-sink.entered
	c.finishWarnings(false)
	close(sink.resume)
	require.Nil(t, <-result)
	require.Nil(t, c.ensureWarningBatch(), "late producers cannot create a new generation")
	require.Zero(t, sink.budget.Used())
}

func TestWarningNestedAttemptTransfersOwnership(t *testing.T) {
	proc := testutil.NewProcess(t)
	budget := process.NewWarningDiagnosticBudget(4096)
	parent := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(parent)
	c := &Compile{proc: proc}
	child := c.ensureWarningBatch()
	require.NotNil(t, child)
	c.bindWarningBatch(child)
	child.AddWarning(1265, func() string { return "invalid" })
	c.finishWarnings(true)
	c.restoreWarningBindings()
	require.Same(t, parent, proc.GetWarningDiagnosticBatch())
	total, records, owner, charge, _ := parent.Take()
	require.EqualValues(t, 1, total)
	require.Equal(t, []process.WarningDiagnostic{{Level: "Warning", Code: 1265, Message: "invalid"}}, records)
	owner.Release(charge)
	require.Zero(t, budget.Used())
}

func TestRemoteWarningsBoundedAndMergedOnce(t *testing.T) {
	message := strings.Repeat("\\\"", 600)
	envelope := remoteTerminalEnvelope{WarningTotal: 4, WarningRecords: []process.WarningDiagnostic{
		{Level: "Warning", Code: 1265, Message: message},
		{Level: "Warning", Code: 1265, Message: message},
	}}
	base, err := marshalRemoteTerminalWithWarnings(remoteTerminalEnvelope{WarningTotal: 4}, 1<<20)
	require.NoError(t, err)
	encoded, err := marshalRemoteTerminalWithWarnings(envelope, len(base)+len(message)*2+100)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded), len(base)+len(message)*2+100)
	var decoded remoteTerminalEnvelope
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.EqualValues(t, 4, decoded.WarningTotal)
	require.Len(t, decoded.WarningRecords, 1)

	budget := process.NewWarningDiagnosticBudget(4096)
	target := process.NewWarningDiagnosticBatch(10, true, budget)
	sender := &messageSenderOnClient{warningBatch: target}
	require.NoError(t, sender.dealRemoteTerminal(encoded, true))
	require.NoError(t, sender.dealRemoteTerminal(encoded, true))
	total, records, owner, charge, _ := target.Take()
	require.EqualValues(t, 4, total)
	require.Len(t, records, 1)
	owner.Release(charge)
	require.Zero(t, budget.Used())
}

func TestWarningRetryDiscardsOldGeneration(t *testing.T) {
	proc := testutil.NewProcess(t)
	budget := process.NewWarningDiagnosticBudget(4096)
	parent := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(parent)
	first := &Compile{proc: proc}
	old := first.ensureWarningBatch()
	first.bindWarningBatch(old)
	old.AddWarning(1265, func() string { return "rolled back" })
	first.finishWarnings(false)
	old.AddWarning(1265, func() string { t.Fatal("late producer was not sealed"); return "" })
	first.restoreWarningBindings()

	second := &Compile{proc: proc}
	current := second.ensureWarningBatch()
	second.bindWarningBatch(current)
	current.AddWarning(1265, func() string { return "committed" })
	second.finishWarnings(true)
	second.restoreWarningBindings()
	total, records, owner, charge, _ := parent.Take()
	require.EqualValues(t, 1, total)
	require.Equal(t, "committed", records[0].Message)
	owner.Release(charge)
	require.Zero(t, budget.Used())
}

func TestWarningBatchGenerationSurvivesCompileReuse(t *testing.T) {
	proc := newIssue27261Process(t)
	sink := &blockingWarningSession{entered: make(chan struct{}), resume: make(chan struct{}), budget: process.NewWarningDiagnosticBudget(4096)}
	proc.Session = sink
	c := allocateNewCompile(proc)
	result := make(chan *process.WarningDiagnosticBatch, 1)
	go func() { result <- c.ensureWarningBatch() }()
	<-sink.entered

	pool := &singleCompilePool{}
	c.releaseToPool(pool)
	next := allocateNewCompileFromPool(newIssue27261Process(t), pool)
	defer next.Release()
	require.Same(t, c, next)
	close(sink.resume)
	require.Nil(t, <-result, "old batch cannot attach to a reused Compile")
	require.Nil(t, next.warningBatch.Load())
	require.Zero(t, sink.budget.Used())
}

func TestGroupConcatWritePolicy(t *testing.T) {
	for _, tc := range []struct {
		stmt   tree.Statement
		ignore bool
	}{
		{&tree.Insert{}, false},
		{&tree.Insert{OnDuplicateUpdate: tree.UpdateExprs{nil}}, true},
		{&tree.Update{}, false},
		{&tree.Update{Ignore: true}, true},
		{&tree.Replace{}, false},
		{&tree.Delete{}, false},
		{&tree.Delete{Ignore: true}, true},
	} {
		proc := testutil.NewProcess(t)
		c := &Compile{stmt: tc.stmt, proc: proc}
		BindStatementRuntimeProfile(proc, tc.stmt)
		for _, mode := range []string{"", "STRICT_TRANS_TABLES", "STRICT_ALL_TABLES", "TRADITIONAL"} {
			proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return mode, nil })
			wantStrict := mode != "" && !tc.ignore
			require.Equal(t, wantStrict, proc.StrictDataWrite())
			require.Equal(t, !wantStrict, c.needsWriteWarnings())
		}
		proc.Free()
	}

	// CTAS population enforces strict write policy without classifying as an
	// ordinary INSERT/DML for legacy 4.2-dev division-by-zero checks.
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("CreateTableAsSelect", "", false)
	c := &Compile{stmt: &tree.Insert{}, proc: proc}
	for _, mode := range []string{"", "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO"} {
		proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return mode, nil })
		wantStrict := mode != ""
		require.True(t, proc.IsDataWrite())
		require.Equal(t, wantStrict, proc.StrictDataWrite())
		require.Equal(t, !wantStrict, c.needsWriteWarnings())
	}
}
