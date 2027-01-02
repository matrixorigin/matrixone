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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIgnoreConstraintR4OrderedMerge(t *testing.T) {
	for _, limit := range []int{1, 2, 3, 100} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			budget := NewWarningDiagnosticBudget(WarningDiagnosticMaxBytes)
			parent := NewWarningDiagnosticBatch(limit, true, budget)
			defer parent.Discard()
			stages := []string{
				`[{"level":"Warning","code":1452,"message":"missing parent","constraint":true,"ordinal":6}]`,
				`[{"level":"Warning","code":1062,"message":"Duplicate entry '1' for key 'id'","constraint":true,"ordinal":3}]`,
				`[{"level":"Warning","code":1062,"message":"Duplicate entry '7' for key 'id'","constraint":true,"ordinal":2},{"level":"Warning","code":1062,"message":"Duplicate entry '8' for key 'id'","constraint":true,"ordinal":4}]`,
				`[{"level":"Warning","code":3819,"message":"Check constraint 'ck_n' is violated","constraint":true,"ordinal":5}]`,
			}
			for _, stage := range stages {
				var records []WarningDiagnostic
				require.NoError(t, json.Unmarshal([]byte(stage), &records))
				child := parent.NewWarningDiagnosticBatch()
				require.True(t, child.AppendRemoteBatch(uint64(len(records)), records, nil))
				parent.PublishWarningDiagnosticBatch(child)
			}
			total, records, owner, charge, _ := parent.Take()
			defer owner.Release(charge)
			want := []WarningDiagnostic{
				{Level: "Warning", Code: 1062, Message: "Duplicate entry '7' for key 'id'"},
				{Level: "Warning", Code: 1062, Message: "Duplicate entry '1' for key 'id'"},
				{Level: "Warning", Code: 1062, Message: "Duplicate entry '8' for key 'id'"},
				{Level: "Warning", Code: 3819, Message: "Check constraint 'ck_n' is violated"},
				{Level: "Warning", Code: 1452, Message: "missing parent"},
			}
			require.EqualValues(t, len(want), total)
			require.Equal(t, want[:min(limit, len(want))], records)
		})
	}
}

func TestIgnoreConstraintR4ConversionPriority(t *testing.T) {
	for _, limit := range []int{2, 3, 100} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			budget := NewWarningDiagnosticBudget(WarningDiagnosticMaxBytes)
			b := NewWarningDiagnosticBatch(limit, true, budget)
			defer b.Discard()
			for range 70 {
				b.AddConstraintWarning(1062, func() (string, bool) { return "duplicate", true })
			}
			want := make([]WarningDiagnostic, 0, limit)
			for range 80 {
				b.AddWarning(1292, func() string { return "conversion" })
				if len(want) < limit {
					want = append(want, WarningDiagnostic{Level: "Warning", Code: 1292, Message: "conversion"})
				}
			}
			for len(want) < limit {
				want = append(want, WarningDiagnostic{Level: "Warning", Code: 1062, Message: "duplicate"})
			}
			total, records, owner, charge, _ := b.Take()
			defer owner.Release(charge)
			require.EqualValues(t, 150, total)
			require.Equal(t, want, records)
		})
	}
}

func TestIgnoreConstraintR4SameRowTie(t *testing.T) {
	budget := NewWarningDiagnosticBudget(WarningDiagnosticMaxBytes)
	b := NewWarningDiagnosticBatch(2, true, budget)
	defer b.Discard()
	for _, data := range []string{
		`{"level":"Warning","code":3819,"message":"check z","constraint":true,"ordinal":4}`,
		`{"level":"Warning","code":1062,"message":"key b","constraint":true,"ordinal":4}`,
		`{"level":"Warning","code":1062,"message":"key a","constraint":true,"ordinal":4}`,
	} {
		var record WarningDiagnostic
		require.NoError(t, json.Unmarshal([]byte(data), &record))
		b.AppendBatch(1, []WarningDiagnostic{record})
	}
	total, rows, owner, charge, _ := b.Take()
	defer owner.Release(charge)
	require.EqualValues(t, 3, total)
	require.Equal(t, []WarningDiagnostic{{Level: "Warning", Code: 1062, Message: "key a"}, {Level: "Warning", Code: 1062, Message: "key b"}}, rows)
}

func TestIgnoreConstraintR4BytePrefix(t *testing.T) {
	budget := NewWarningDiagnosticBudget(400)
	parent := NewWarningDiagnosticBatch(100, true, budget)
	defer parent.Discard()
	appendRecord := func(batch *WarningDiagnosticBatch, ordinal int, message string) {
		data, err := json.Marshal(map[string]any{"level": "Warning", "code": 1062, "message": message, "constraint": true, "ordinal": ordinal})
		require.NoError(t, err)
		var record WarningDiagnostic
		require.NoError(t, json.Unmarshal(data, &record))
		batch.AppendBatch(1, []WarningDiagnostic{record})
	}
	// A later fragment first exhausts its byte allowance at row 3. An
	// earlier row displaces its remaining row, and subsequent small detail
	// must not jump over the omitted row 2.
	child := parent.NewWarningDiagnosticBatch()
	appendRecord(child, 3, "later")
	appendRecord(child, 2, strings.Repeat("x", 300))
	parent.PublishWarningDiagnosticBatch(child)
	appendRecord(parent, 1, strings.Repeat("a", 200))
	appendRecord(parent, 4, "tiny")
	total, records, owner, charge, _ := parent.Take()
	defer owner.Release(charge)
	require.EqualValues(t, 4, total)
	require.Equal(t, []WarningDiagnostic{{Level: "Warning", Code: 1062, Message: strings.Repeat("a", 200)}}, records)
}
