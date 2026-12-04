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
