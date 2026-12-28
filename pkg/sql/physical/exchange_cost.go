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

package physical

import "math"

// Quantity distinguishes missing planning evidence from a known zero.
type Quantity struct {
	Value float64
	Known bool
}

func finiteNonnegative(v float64) bool { return v >= 0 && !math.IsInf(v, 0) && !math.IsNaN(v) }

func Known(value float64) Quantity {
	if !finiteNonnegative(value) {
		return Quantity{}
	}
	return Quantity{Value: value, Known: true}
}

func (q Quantity) valid() bool { return q.Known && finiteNonnegative(q.Value) }

func (q Quantity) lessThan(other Quantity) bool {
	return q.valid() && other.valid() && q.Value < other.Value
}

func (q Quantity) Scale(factor float64) Quantity {
	if !q.valid() || !finiteNonnegative(factor) {
		return Quantity{}
	}
	return Known(q.Value * factor)
}

func (q Quantity) Add(other Quantity) Quantity {
	if !q.valid() || !other.valid() {
		return Quantity{}
	}
	return Known(q.Value + other.Value)
}

// Transfer is the estimated remote payload priced at both materialized
// widths. Neither projection is a measurement of serialized wire bytes.
type Transfer struct {
	Dense, Declared Quantity
}

func (t Transfer) Scale(factor float64) Transfer {
	return Transfer{t.Dense.Scale(factor), t.Declared.Scale(factor)}
}

func (t Transfer) Add(other Transfer) Transfer {
	return Transfer{t.Dense.Add(other.Dense), t.Declared.Add(other.Declared)}
}

// PreferTo compares legal alternatives of one exchange. Require a strict
// improvement in both width scenarios. Capacity is a veto, not a price
// that can be offset by moving fewer bytes or a runtime memory grant.
func (t Transfer) PreferTo(reference Transfer, resident, available Quantity) bool {
	return resident.valid() && available.valid() && available.Value > 0 && resident.Value <= available.Value &&
		t.Dense.lessThan(reference.Dense) && t.Declared.lessThan(reference.Declared)
}

// PreferBuildDelivery compares one complete build copy per remote CN
// against gathering an equal share of the probe from those same CNs.
// Charge even the declared build against the dense probe. Cancel the
// common (owners-1) factor rather than multiplying by the number of lanes.
func PreferBuildDelivery(probeDense, buildDeclared, resident, budget Quantity, owners int) bool {
	if owners < 2 || !resident.lessThan(budget) || !probeDense.valid() {
		return false
	}
	return buildDeclared.lessThan(Known(probeDense.Value / float64(owners)))
}
