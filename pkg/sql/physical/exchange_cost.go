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

// JoinDistribution describes inter-CN delivery. Broadcast includes the
// bucket-preserving implementation: one copy per CN, not per hash table.
type JoinDistribution uint8

const (
	Shuffle JoinDistribution = iota
	Broadcast
	Gather
)

// JoinInputs prices the same projected streams under different deliveries.
type JoinInputs struct {
	Probe, Build         Transfer
	ProbeRows, BuildRows Quantity
}

// JoinCost keeps incomparable dimensions separate. WorkRows counts remote
// deliveries, duplicate hash insertions and additional serial merge inputs;
// common scan, probe and first-build work cancels. It is not elapsed time.
type JoinCost struct {
	Remote   Transfer
	WorkRows Quantity
	Resident Quantity
}

func (in JoinInputs) delivery(probe, build float64, resident Quantity) JoinCost {
	if !finiteNonnegative(probe) || !finiteNonnegative(build) || probe > 1 || build > 1 {
		return JoinCost{}
	}
	return JoinCost{
		Remote:   in.Probe.Scale(probe).Add(in.Build.Scale(build)),
		WorkRows: in.ProbeRows.Scale(probe).Add(in.BuildRows.Scale(build)),
		Resident: resident,
	}
}

func (in JoinInputs) Shuffle(probe, build float64, resident Quantity) JoinCost {
	return in.delivery(probe, build, resident)
}

func (in JoinInputs) Gather(probe, build float64, resident Quantity) JoinCost {
	cost := in.delivery(probe, build, resident)
	// A new merge consumes the entire stream, including the local share.
	if probe > 0 {
		cost.WorkRows = cost.WorkRows.Add(in.ProbeRows)
	}
	if build > 0 {
		cost.WorkRows = cost.WorkRows.Add(in.BuildRows)
	}
	return cost
}

func (in JoinInputs) Broadcast(owners int, perOwner Quantity) JoinCost {
	if owners < 2 {
		return JoinCost{}
	}
	copies := float64(owners - 1)
	return JoinCost{
		Remote:   in.Build.Scale(copies),
		WorkRows: in.BuildRows.Scale(2 * copies),
		Resident: perOwner.Scale(float64(owners)),
	}
}

// PreferTo compares equivalent routings within the same distribution.
func (c JoinCost) PreferTo(ref JoinCost, available Quantity) bool {
	return c.WorkRows.valid() && ref.WorkRows.valid() && c.WorkRows.Value <= ref.WorkRows.Value &&
		c.Remote.PreferTo(ref.Remote, c.Resident, available)
}

// JoinAlternatives contains at most one legal offer per distribution.
// An absent offer has unknown cost, not zero cost.
type JoinAlternatives [Gather + 1]JoinCost

// Choose changes distribution only for an unambiguous improvement. Even
// at declared widths the challenger must beat the dense reference. If two
// improvements trade off bytes against work, keep the incumbent instead
// of letting enumeration order decide.
func (a JoinAlternatives) Choose(ref JoinDistribution, available Quantity) JoinDistribution {
	if int(ref) >= len(a) {
		return ref
	}
	beats := func(c, r JoinCost) bool {
		return c.PreferTo(r, available) && c.Resident.lessThan(available) && c.Remote.Declared.lessThan(r.Remote.Dense)
	}
	best := ref
	for i, cost := range a {
		if JoinDistribution(i) == ref || !beats(cost, a[ref]) {
			continue
		}
		if best == ref || beats(cost, a[best]) {
			best = JoinDistribution(i)
		} else if !beats(a[best], cost) {
			return ref
		}
	}
	return best
}
