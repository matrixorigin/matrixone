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
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIgnoreConstraintR5PrefixPermutations(t *testing.T) {
	records := []WarningDiagnostic{
		{Level: "Warning", Code: 1062, Constraint: true, Ordinal: 1, Message: strings.Repeat("p", 150)},
		{Level: "Warning", Code: 1062, Constraint: true, Ordinal: 2, Message: "a"},
		{Level: "Warning", Code: 1062, Constraint: true, Ordinal: 2, Message: strings.Repeat("z", 100)},
	}
	orders := [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	for _, order := range orders {
		for _, mode := range []string{"add", "append", "child-first", "child-last", "nested", "three-shards"} {
			t.Run(fmt.Sprintf("%v/%s", order, mode), func(t *testing.T) {
				budget := NewWarningDiagnosticBudget(400)
				parent := NewWarningDiagnosticBatch(2, true, budget)
				defer parent.Discard()
				put := func(b *WarningDiagnosticBatch, index int) {
					record := records[index]
					if mode == "add" {
						b.AddConstraintWarning(record.Code, func() (string, bool) { return record.Message, true }, record.Ordinal)
					} else {
						b.AppendBatch(1, []WarningDiagnostic{record})
					}
				}
				switch mode {
				case "three-shards":
					for _, index := range order {
						child := parent.NewWarningDiagnosticBatch()
						put(child, index)
						parent.PublishWarningDiagnosticBatch(child)
					}
				case "child-first", "child-last", "nested":
					children := []*WarningDiagnosticBatch{parent.NewWarningDiagnosticBatch(), parent.NewWarningDiagnosticBatch()}
					for _, child := range children {
						defer child.Discard()
					}
					put(children[0], order[0])
					put(children[0], order[1])
					put(children[1], order[2])
					if mode == "child-last" {
						children[0], children[1] = children[1], children[0]
					}
					if mode == "nested" {
						children[1].PublishWarningDiagnosticBatch(children[0])
						parent.PublishWarningDiagnosticBatch(children[1])
					} else {
						for _, child := range children {
							parent.PublishWarningDiagnosticBatch(child)
						}
					}
				default:
					for _, index := range order {
						put(parent, index)
					}
				}
				total, got, _, owner, charge, _, _, _, _ := parent.TakeRemoteWithConstraints()
				owner.Release(charge)
				require.EqualValues(t, 3, total)
				require.Equal(t, records[:2], got)
				require.Zero(t, budget.Used())
			})
		}
	}
}

func TestIgnoreConstraintR5EqualCutoff(t *testing.T) {
	first := WarningDiagnostic{Level: "Warning", Code: 1062, Constraint: true, Ordinal: 1, Message: strings.Repeat("p", 150)}
	tie := WarningDiagnostic{Level: "Warning", Code: 1062, Constraint: true, Ordinal: 2, Message: "a"}
	later := WarningDiagnostic{Level: "Warning", Code: 3819, Constraint: true, Ordinal: 2, Message: "b"}
	for _, order := range [][]WarningDiagnostic{{first, tie, tie, later}, {tie, tie, later, first}, {later, tie, first, tie}, {first, later, tie, tie}} {
		budget := NewWarningDiagnosticBudget(400)
		b := NewWarningDiagnosticBatch(3, true, budget)
		for _, record := range order {
			b.AppendBatch(1, []WarningDiagnostic{record})
		}
		total, rows, _, owner, charge, _, _, _, _ := b.TakeRemoteWithConstraints()
		owner.Release(charge)
		require.EqualValues(t, 4, total)
		require.Equal(t, []WarningDiagnostic{first, tie}, rows)
		require.Zero(t, budget.Used())
	}
}
