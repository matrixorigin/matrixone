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

package process

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func TestWarningDiagnosticBatchRetentionAndTransfer(t *testing.T) {
	budget := NewWarningDiagnosticBudget(2 * (WarningDiagnosticMaxMessageBytes + WarningDiagnosticRecordOverhead))
	batch := NewWarningDiagnosticBatch(2, true, budget)
	message := strings.Repeat("界", WarningDiagnosticMaxMessageBytes)
	for i := 0; i < 3; i++ {
		batch.AddNote(1291, func() string { return message })
	}
	total, records, owner, charge, _ := batch.Take()
	require.EqualValues(t, 3, total)
	require.Len(t, records, 2)
	require.True(t, utf8.ValidString(records[0].Message))
	require.LessOrEqual(t, len(records[0].Message), WarningDiagnosticMaxMessageBytes)
	require.Equal(t, owner.Used(), charge)
	owner.Release(charge)
	require.Zero(t, owner.Used())
}

func TestWarningDiagnosticBatchClosesOnTransfer(t *testing.T) {
	budget := NewWarningDiagnosticBudget(1024)
	batch := NewWarningDiagnosticBatch(10, true, budget)
	batch.AddNote(1291, func() string { return "first" })
	_, records, owner, charge, _ := batch.Take()
	require.Len(t, records, 1)
	batch.AddNote(1291, func() string { t.Fatal("closed batch must not retain a new condition"); return "" })
	batch.Discard()
	require.Equal(t, charge, owner.Used())
	owner.Release(charge)
	require.Zero(t, owner.Used())
}

func TestWarningDiagnosticBatchConcurrentAddAndDiscard(t *testing.T) {
	budget := NewWarningDiagnosticBudget(1 << 20)
	batch := NewWarningDiagnosticBatch(1000, true, budget)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				batch.AddNote(1291, func() string { return "duplicate" })
			}
		}()
	}
	batch.Discard()
	wg.Wait()
	require.Zero(t, budget.Used())
}

func TestWarningDiagnosticBatchSuppressionAndDiscard(t *testing.T) {
	budget := NewWarningDiagnosticBudget(WarningDiagnosticRecordOverhead + 1)
	batch := NewWarningDiagnosticBatch(10, true, budget)
	batch.AddNote(1291, func() string { return "a" })
	batch.AddNote(1291, func() string { return "too large" })
	batch.AddNote(1291, func() string { t.Fatal("retention must stay sealed"); return "" })
	total, records, owner, charge, sealed := batch.Take()
	require.EqualValues(t, 3, total)
	require.Len(t, records, 1)
	require.True(t, sealed)
	owner.Release(charge)

	budget = NewWarningDiagnosticBudget(1024)
	batch = NewWarningDiagnosticBatch(10, true, budget)
	batch.AddNote(1291, func() string { return "a" })
	batch.Discard()
	require.Zero(t, budget.Used())
	batch = NewWarningDiagnosticBatch(10, false, budget)
	batch.AddNote(1291, func() string { t.Fatal("disabled notes must not format"); return "" })
	total, records, _, _, _ = batch.Take()
	require.Zero(t, total)
	require.Empty(t, records)
}

func TestWarningDiagnosticChildTransferAndClosedParent(t *testing.T) {
	budget := NewWarningDiagnosticBudget(4096)
	parent := NewWarningDiagnosticBatch(2, true, budget)
	child := parent.NewWarningDiagnosticBatch()
	child.AddWarning(1265, func() string { return "child" })
	child.AddWarning(1265, func() string { return "second" })
	child.AddWarning(1265, func() string { t.Fatal("retention limit must avoid formatting"); return "" })
	charged := budget.Used()
	parent.PublishWarningDiagnosticBatch(child)
	require.Equal(t, charged, budget.Used(), "same-budget transfer must not reserve twice")
	total, records, owner, charge, _ := parent.Take()
	require.EqualValues(t, 3, total)
	require.Equal(t, []WarningDiagnostic{
		{Level: "Warning", Code: 1265, Message: "child"},
		{Level: "Warning", Code: 1265, Message: "second"},
	}, records)
	owner.Release(charge)
	require.Zero(t, budget.Used())

	parent = NewWarningDiagnosticBatch(10, true, budget)
	child = parent.NewWarningDiagnosticBatch()
	child.AddWarning(1265, func() string { return "late" })
	parent.CloseForWrites()
	parent.PublishWarningDiagnosticBatch(child)
	parent.Discard()
	require.Zero(t, budget.Used(), "a late child must release its reservation")
}

func TestWarningDiagnosticBatchRemoteCountAndSeal(t *testing.T) {
	budget := NewWarningDiagnosticBudget(4096)
	batch := NewWarningDiagnosticBatch(0, true, budget)
	batch.AppendBatch(3, []WarningDiagnostic{{Level: "Warning", Code: 1265, Message: "dropped"}})
	batch.CloseForWrites()
	batch.AddWarning(1265, func() string { t.Fatal("closed batch formatted a warning"); return "" })
	total, records, _, _, _ := batch.Take()
	require.EqualValues(t, 3, total)
	require.Empty(t, records)
	require.Zero(t, budget.Used())
}

func TestExpressionWarningsMergeByOccurrenceWithoutRetainedMessages(t *testing.T) {
	budget := NewWarningDiagnosticBudget(0)
	coordinator := NewWarningDiagnosticBatch(0, false, budget)
	coordinator.SetExpressionCount(65)
	remote := NewWarningDiagnosticBatch(0, false, budget)
	remote.SetExpressionCount(65)
	noMessage := func() string { t.Fatal("unretained warnings must not format"); return "" }
	coordinator.AddExpressionWarning(1, 1292, noMessage)
	remote.AddExpressionWarning(1, 1292, noMessage)
	remote.AddExpressionWarning(65, 1292, noMessage)
	remote.AddExpressionWarning(65, 1292, noMessage)
	total, records, expressions, _, _, _ := remote.TakeRemote()
	require.EqualValues(t, 2, total)
	require.Empty(t, records)
	require.False(t, coordinator.AppendRemoteBatch(2, nil, []uint64{1, 2}), "out-of-range occurrence")
	require.True(t, coordinator.AppendRemoteBatch(total, records, expressions))
	coordinator.AddExpressionWarning(65, 1292, noMessage)
	coordinator.AddWarning(1265, noMessage)
	total, records, _, _, _ = coordinator.Take()
	require.EqualValues(t, 3, total)
	require.Empty(t, records)
	require.Zero(t, budget.Used())
}

func TestGroupConcatFailureKeepsConversionWarnings(t *testing.T) {
	for _, limit := range []int{0, 4} {
		budget := NewWarningDiagnosticBudget(4096)
		parent := NewWarningDiagnosticBatch(limit, true, budget)
		child := parent.NewWarningDiagnosticBatch()
		child.AddWarning(1260, func() string { return "cut" })
		child.AddWarning(1265, func() string { return "conversion" })
		require.True(t, child.AppendRemoteWarnings(2, nil, nil, 2))
		parent.PublishWarningDiagnosticBatch(child)
		require.True(t, parent.SealFailure())
		total, records, owner, charge, _ := parent.Take()
		require.EqualValues(t, 1, total)
		if limit == 0 {
			require.Empty(t, records)
		} else {
			require.Equal(t, []WarningDiagnostic{{Level: "Warning", Code: 1265, Message: "conversion"}}, records)
		}
		owner.Release(charge)
		require.Zero(t, budget.Used())
	}
}

func TestGroupConcatAttemptConcurrentPublication(t *testing.T) {
	for _, cut := range []bool{true, false} {
		a := &GroupConcatAttempt{}
		var wg sync.WaitGroup
		const writers = 8
		var commits, aborts int
		start := make(chan struct{})
		for i := range writers {
			wg.Go(func() {
				<-start
				a.StageWrite(func(context.Context) error { commits++; return nil },
					func(context.Context, error) error { aborts++; return nil })
				if i == writers-1 && cut {
					a.Report(7, true)
				}
			})
		}
		close(start)
		wg.Wait()
		row, complete := a.Status()
		require.True(t, complete)
		var cause error
		if cut {
			require.EqualValues(t, 7, row)
			cause = context.Canceled
		}
		require.ErrorIs(t, a.FinishWrites(t.Context(), cause), cause)
		require.NoError(t, a.FinishWrites(t.Context(), nil))
		require.Equal(t, writers, commits+aborts)
		require.Equal(t, cut, aborts == writers)
	}
}

func TestWarningProbeTracksPresenceWithoutFormatting(t *testing.T) {
	var nilBatch *WarningDiagnosticBatch
	require.False(t, nilBatch.Warned())

	probe := NewWarningProbe()
	require.False(t, probe.Warned())
	probe.AddWarning(1411, func() string {
		t.Fatal("probe must not format warning messages")
		return ""
	})
	require.True(t, probe.Warned())
	total, records, _, charge, _ := probe.Take()
	require.EqualValues(t, 1, total)
	require.Empty(t, records)
	require.Zero(t, charge)
}

func TestConstraintWarningBoundsAndSaturation(t *testing.T) {
	bounded := BoundWarningMessage(strings.Repeat("界", 2000) + "\xff")
	require.True(t, utf8.ValidString(bounded))
	require.LessOrEqual(t, len(bounded), WarningDiagnosticMaxMessageBytes)
	require.Equal(t, "a?b", BoundWarningMessage("a\xffb"))
	budget := NewWarningDiagnosticBudget(WarningDiagnosticMaxBytes)
	b := NewWarningDiagnosticBatch(100, true, budget)
	message := strings.Repeat("x", WarningDiagnosticMaxMessageBytes)
	for i := 0; i < 100; i++ {
		b.AddConstraintWarning(1062, func() (string, bool) { return message, true })
	}
	// The exact cutoff key is one separately accounted bounded record.
	require.LessOrEqual(t, budget.Used(), uint64(WarningDiagnosticMaxBytes+WarningDiagnosticMaxMessageBytes+WarningDiagnosticRecordOverhead))
	b.AppendBatch(^uint64(0), nil)
	b.AddConstraintWarning(1062, func() (string, bool) { t.Fatal("retention exhausted"); return "", false })
	total, records, owner, charge, _ := b.Take()
	require.Equal(t, ^uint64(0), total)
	require.Equal(t, WarningDiagnosticMaxBytes/(WarningDiagnosticMaxMessageBytes+WarningDiagnosticRecordOverhead), len(records))
	owner.Release(charge)
	b.AddConstraintWarning(1062, func() (string, bool) { t.Fatal("closed"); return "", false })
	require.Zero(t, budget.Used())
}

func TestWarningDiagnosticAssignmentAtomicEviction(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
		want []string
	}{
		{"fits_after_multiple_evictions", 105, []string{"note", strings.Repeat("x", 105)}},
		{"cannot_fit", 300, []string{"note"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget := NewWarningDiagnosticBudget(WarningDiagnosticRecordBytes("note") + WarningDiagnosticRecordBytes("later") + WarningDiagnosticRecordBytes("latest"))
			batch := NewWarningDiagnosticBatch(3, true, budget)
			batch.AddNote(1291, func() string { return "note" })
			batch.AddIntegerAssignmentWarning(3, 0, 0, func() string { return "later" })
			batch.AddIntegerAssignmentWarning(4, 0, 0, func() string { return "latest" })
			batch.AddIntegerAssignmentWarning(1, 0, 0, func() string { return strings.Repeat("x", tc.size) })
			total, records, owner, charge, _ := batch.Take()
			require.EqualValues(t, 4, total)
			require.Equal(t, charge, owner.Used())
			owner.Release(charge)
			require.Zero(t, owner.Used())
			require.Zero(t, budget.constraintUsed)
			var messages []string
			for _, record := range records {
				messages = append(messages, record.Message)
			}
			require.Equal(t, tc.want, messages)
		})
	}
}

func TestWarningDiagnosticAssignmentAndConstraints(t *testing.T) {
	for _, failed := range []bool{false, true} {
		budget := NewWarningDiagnosticBudget(WarningDiagnosticMaxBytes)
		batch := NewWarningDiagnosticBatch(5, true, budget)
		group := batch.NewAssignmentColumnGroup()
		batch.AddIntegerAssignmentWarning(2, group, 1, func() string { return "2b" })
		batch.AddConstraintWarning(3819, func() (string, bool) { return "check", true }, 3)
		batch.AddIntegerAssignmentWarning(1, group, 1, func() string { return "1b" })
		batch.AddConstraintWarning(1062, func() (string, bool) { return "duplicate", true }, 2)
		batch.AddIntegerAssignmentWarning(1, group, 0, func() string { return "1a" })

		want := []WarningDiagnostic{
			{Level: "Warning", Code: 1264, Message: "1a"},
			{Level: "Warning", Code: 1264, Message: "1b"},
			{Level: "Warning", Code: 1264, Message: "2b"},
		}
		if failed {
			require.True(t, batch.SealFailure())
		} else {
			want = append(want,
				WarningDiagnostic{Level: "Warning", Code: 1062, Message: "duplicate"},
				WarningDiagnostic{Level: "Warning", Code: 3819, Message: "check"})
		}
		total, records, owner, charge, _ := batch.Take()
		owner.Release(charge)
		require.Zero(t, budget.Used())
		require.EqualValues(t, len(want), total)
		require.Equal(t, want, records)
	}
}

func TestWarningDiagnosticCR1MixedRetention(t *testing.T) {
	for _, limit := range []int{0, 1, 2, 3, 4, 5} {
		for _, remote := range []bool{false, true} {
			budget := NewWarningDiagnosticBudget(WarningDiagnosticMaxBytes)
			batch := NewWarningDiagnosticBatch(limit, true, budget)
			batch.AddIntegerAssignmentWarning(4, 0, 0, func() string { return "fourth" })
			batch.AddIntegerAssignmentWarning(2, 0, 0, func() string { return "second" })
			constraints := batch
			if remote {
				constraints = NewWarningDiagnosticBatch(limit, true, NewWarningDiagnosticBudget(WarningDiagnosticMaxBytes))
			}
			constraints.AddConstraintWarning(1062, func() (string, bool) { return "first", true }, 1)
			constraints.AddConstraintWarning(3819, func() (string, bool) { return "third", true }, 3)
			constraints.AddConstraintWarning(1062, func() (string, bool) { return "second duplicate", true }, 2)
			if remote {
				batch.PublishWarningDiagnosticBatch(constraints)
			}
			total, records, owner, charge, _ := batch.Take()
			owner.Release(charge)
			require.Zero(t, budget.Used())
			require.EqualValues(t, 5, total)
			want := []WarningDiagnostic{
				{Level: "Warning", Code: 1062, Message: "first"},
				{Level: "Warning", Code: 1264, Message: "second"},
				{Level: "Warning", Code: 1062, Message: "second duplicate"},
				{Level: "Warning", Code: 3819, Message: "third"},
				{Level: "Warning", Code: 1264, Message: "fourth"},
			}
			require.Equal(t, want[:limit], append([]WarningDiagnostic{}, records...), "limit=%d remote=%v", limit, remote)
		}
	}
}

func TestWarningDiagnosticCR1RemoteConversionOrdinal(t *testing.T) {
	budget := NewWarningDiagnosticBudget(2 * WarningDiagnosticRecordBytes("aaa"))
	coordinator := NewWarningDiagnosticBatch(10, true, budget)
	coordinator.AddConstraintWarning(1062, func() (string, bool) { return "aaa", true }, 1)
	remote := NewWarningDiagnosticBatch(10, true, NewWarningDiagnosticBudget(WarningDiagnosticMaxBytes))
	remote.AddIntegerAssignmentWarning(3, 0, 0, func() string { return "ccc" })
	remote.AddIntegerAssignmentWarning(2, 0, 0, func() string { return "bbb" })
	total, records, expressions, owner, charge, _, cuts, constraints, cutoff := remote.TakeRemoteWithConstraints()
	owner.Release(charge)
	require.Zero(t, owner.Used())
	encoded, err := json.Marshal(records)
	require.NoError(t, err)
	var decoded []WarningDiagnostic
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.True(t, coordinator.AppendRemoteWarnings(total, decoded, expressions, cuts, WarningConstraintSummary{Count: constraints, Cutoff: cutoff}))
	total, records, owner, charge, _ = coordinator.Take()
	owner.Release(charge)
	require.Zero(t, budget.Used())
	require.EqualValues(t, 3, total)
	require.Equal(t, []WarningDiagnostic{
		{Level: "Warning", Code: 1062, Message: "aaa"},
		{Level: "Warning", Code: 1264, Message: "bbb"},
	}, records)
}

func TestWarningDiagnosticCR1ChildConversionOrdinal(t *testing.T) {
	budget := NewWarningDiagnosticBudget(2 * WarningDiagnosticRecordBytes("aaa"))
	parent := NewWarningDiagnosticBatch(1, true, budget)
	child := parent.NewWarningDiagnosticBatch()
	parent.AddIntegerAssignmentWarning(3, 0, 0, func() string { return "ccc" })
	child.AddIntegerAssignmentWarning(1, 0, 0, func() string { return "aaa" })
	parent.PublishWarningDiagnosticBatch(child)
	total, records, owner, charge, _ := parent.Take()
	owner.Release(charge)
	require.Zero(t, budget.Used())
	require.EqualValues(t, 2, total)
	require.Equal(t, []WarningDiagnostic{{Level: "Warning", Code: 1264, Message: "aaa"}}, records)
}

func TestWarningDiagnosticCR2ConversionCutoff(t *testing.T) {
	for _, tc := range []struct {
		name          string
		constraintRow uint64
		want          []WarningDiagnostic
	}{
		{"later", 3, []WarningDiagnostic{{Level: "Warning", Code: 1264, Message: "conv"}}},
		{"same", 2, []WarningDiagnostic{{Level: "Warning", Code: 1264, Message: "conv"}}},
		{"earlier", 1, []WarningDiagnostic{{Level: "Warning", Code: 1264, Message: "conv"}, {Level: "Warning", Code: 1062, Message: "dupe"}}},
	} {
		for _, transfer := range []string{"local", "child", "other-budget", "remote", "discard"} {
			t.Run(tc.name+"/"+transfer, func(t *testing.T) {
				budget := NewWarningDiagnosticBudget(250)
				parent := NewWarningDiagnosticBatch(10, true, budget)
				child := parent
				switch transfer {
				case "child":
					child = parent.NewWarningDiagnosticBatch()
				case "remote", "other-budget":
					child = NewWarningDiagnosticBatch(10, true, NewWarningDiagnosticBudget(250))
				}
				child.AddIntegerAssignmentWarning(1, 0, 0, func() string { return "conv" })
				child.AddIntegerAssignmentWarning(2, 0, 0, func() string { return strings.Repeat("x", 55) })
				if transfer == "remote" {
					total, records, expressions, owner, charge, _, cuts, count, cutoff := child.TakeRemoteWithConstraints()
					owner.Release(charge)
					require.Zero(t, owner.Used())
					data, err := json.Marshal(WarningConstraintSummary{Count: count, Cutoff: cutoff})
					require.NoError(t, err)
					var summary WarningConstraintSummary
					require.NoError(t, json.Unmarshal(data, &summary))
					require.True(t, parent.AppendRemoteWarnings(total, records, expressions, cuts, summary))
				} else if child != parent {
					parent.PublishWarningDiagnosticBatch(child)
					require.Zero(t, child.charge)
				}
				parent.AddConstraintWarning(1062, func() (string, bool) { return "dupe", true }, tc.constraintRow)
				if transfer == "discard" {
					parent.Discard()
				} else {
					total, records, owner, charge, _ := parent.Take()
					owner.Release(charge)
					require.EqualValues(t, 3, total)
					require.EqualValues(t, len(tc.want)*100, charge)
					require.Equal(t, tc.want, records)
				}
				require.Zero(t, budget.used)
				require.Zero(t, budget.constraintUsed)
			})
		}
	}
}

func TestWarningDiagnosticCR2EarlierColumnCutoff(t *testing.T) {
	budget := NewWarningDiagnosticBudget(250)
	batch := NewWarningDiagnosticBatch(10, true, budget)
	group := batch.NewAssignmentColumnGroup()
	batch.AddIntegerAssignmentWarning(1, group, 1, func() string { return "late" })
	batch.AddIntegerAssignmentWarning(1, group, 0, func() string { return strings.Repeat("x", 200) })
	batch.AddConstraintWarning(3819, func() (string, bool) { return "fail", true }, 1)
	total, records, owner, charge, _ := batch.Take()
	owner.Release(charge)
	require.EqualValues(t, 3, total)
	require.Empty(t, records)
	require.Zero(t, budget.used)
	require.Zero(t, budget.constraintUsed)
}

func TestWarningDiagnosticCR3FullCountEarlierColumnCutoff(t *testing.T) {
	budget := NewWarningDiagnosticBudget(250)
	batch := NewWarningDiagnosticBatch(1, true, budget)
	defer batch.Discard()
	group := batch.NewAssignmentColumnGroup()
	batch.AddIntegerAssignmentWarning(1, group, 1, func() string { return "late" })
	require.Len(t, batch.records, 1)
	require.False(t, batch.sealed)
	require.EqualValues(t, 100, budget.Used())
	batch.AddIntegerAssignmentWarning(1, group, 0, func() string { return strings.Repeat("x", 200) })
	batch.AddConstraintWarning(3819, func() (string, bool) { return "fail", true }, 1)
	total, records, owner, charge, sealed := batch.Take()
	defer owner.Release(charge)
	require.EqualValues(t, 3, total)
	require.Empty(t, records)
	require.True(t, sealed)
	require.Zero(t, charge)
	require.Zero(t, budget.Used())
	require.Zero(t, budget.constraintUsed)
}

func TestWarningDiagnosticCR3FullCountEarlierRowCutoff(t *testing.T) {
	for _, tc := range []struct {
		name       string
		constraint bool
		discard    bool
	}{
		{name: "with-constraint", constraint: true},
		{name: "without-constraint"},
		{name: "discard", constraint: true, discard: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget := NewWarningDiagnosticBudget(250)
			batch := NewWarningDiagnosticBatch(2, true, budget)
			defer batch.Discard()
			batch.AddIntegerAssignmentWarning(1, 0, 0, func() string { return "row1" })
			batch.AddIntegerAssignmentWarning(3, 0, 0, func() string { return "row3" })
			require.Len(t, batch.records, 2)
			require.False(t, batch.sealed)
			require.EqualValues(t, 200, budget.Used())
			batch.AddIntegerAssignmentWarning(2, 0, 0, func() string {
				return strings.Repeat("x", 200-WarningDiagnosticRecordOverhead)
			})
			wantTotal := uint64(3)
			if tc.constraint {
				batch.AddConstraintWarning(1062, func() (string, bool) { return "dupe", true }, 2)
				wantTotal++
			}
			if tc.discard {
				batch.Discard()
				require.Zero(t, budget.Used())
				require.Zero(t, budget.constraintUsed)
				return
			}
			total, records, owner, charge, sealed := batch.Take()
			owner.Release(charge)
			require.Equal(t, wantTotal, total)
			require.Equal(t, []WarningDiagnostic{{Level: "Warning", Code: 1264, Message: "row1"}}, records)
			require.True(t, sealed)
			require.EqualValues(t, 100, charge)
			require.Zero(t, budget.Used())
			require.Zero(t, budget.constraintUsed)
		})
	}
}

func TestWarningDiagnosticCR2IndependentCutoffs(t *testing.T) {
	budget := NewWarningDiagnosticBudget(250)
	parent := NewWarningDiagnosticBatch(10, true, budget)
	child := NewWarningDiagnosticBatch(10, true, NewWarningDiagnosticBudget(250))
	child.AddConstraintWarning(1062, func() (string, bool) { return strings.Repeat("x", 200), true }, 1)
	child.AddIntegerAssignmentWarning(2, 0, 0, func() string { return "conv" })
	child.AddIntegerAssignmentWarning(3, 0, 0, func() string { return strings.Repeat("x", 55) })
	parent.PublishWarningDiagnosticBatch(child)
	parent.AddIntegerAssignmentWarning(4, 0, 0, func() string { return "late" })
	require.True(t, parent.SealFailure())
	total, records, owner, charge, _ := parent.Take()
	owner.Release(charge)
	require.EqualValues(t, 3, total)
	require.EqualValues(t, 100, charge)
	require.Equal(t, []WarningDiagnostic{{Level: "Warning", Code: 1264, Message: "conv"}}, records)
	require.Zero(t, child.budget.Used())
	require.Zero(t, budget.used)
	require.Zero(t, budget.constraintUsed)
}

func TestRepeatedWarningRetainsOnlyBudgetedPrefix(t *testing.T) {
	budget := NewWarningDiagnosticBudget(2 * WarningDiagnosticRecordBytes("a"))
	batch := NewWarningDiagnosticBatch(10, true, budget)
	calls := 0
	batch.AddRepeatedWarning(1292, ^uint64(0), func() string {
		calls++
		return "a"
	})
	batch.AddRepeatedWarning(1292, 4, func() string { t.Fatal("sealed"); return "" })
	total, records, _, charge, _ := batch.Take()
	require.Equal(t, ^uint64(0), total)
	require.Equal(t, 1, calls)
	require.Len(t, records, 2)
	require.Equal(t, "a", records[0].Message)
	require.Equal(t, "a", records[1].Message)
	budget.Release(charge)
	require.Zero(t, budget.Used())
}
