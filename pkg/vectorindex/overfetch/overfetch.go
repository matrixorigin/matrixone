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

// Package overfetch computes the candidate budget of an index search that sets
// IndexSearchScan.PostFilterOverFetch when a join may discard candidates. Classic
// fulltext and explicit filtered vector POST have different defaults.
//
// The math lives here — rather than in the planner — because for a prepared
// statement k (LIMIT ?) is not known until EXECUTE. The index search scan
// resolves k at EXECUTE and calls into this package, so a literal limit and a
// bound parameter go through the identical calculation.
package overfetch

import "math"

// MinExtraCandidates is the additive floor in Limit: every budget fetches at
// least k+10, so a small k still has headroom the multiplier alone would not give.
const MinExtraCandidates uint64 = 10

// factorStep is one bucket of the multiplier step function: k < Below uses Factor.
// Steps are ordered ascending by Below and the last one falls through to the
// package's default factor.
type factorStep struct {
	Below  uint64
	Factor float64
}

// filteredPostModeSteps define the step function.
var (
	filteredPostModeSteps = []factorStep{
		{Below: 50, Factor: 5.0},
		{Below: 100, Factor: 2.0},
		{Below: 200, Factor: 1.5},
	}
	filteredPostModeDefaultFactor = 1.3
)

func factorFromSteps(k uint64, steps []factorStep, defaultFactor float64) float64 {
	for _, step := range steps {
		if k < step.Below {
			return step.Factor
		}
	}
	return defaultFactor
}

// FilteredPostModeFactor returns the over-fetch multiplier for k.
func FilteredPostModeFactor(k uint64) float64 {
	return factorFromSteps(k, filteredPostModeSteps, filteredPostModeDefaultFactor)
}

// Limit applies factor to k, floored so it always fetches at least k+10, and
// saturates at MaxUint64 instead of overflowing.
func Limit(k uint64, factor float64) uint64 {
	if k == 0 {
		return 0
	}
	if factor < 1 {
		factor = 1
	}
	multiplied := k
	if factor > 1 {
		product := float64(k) * factor
		if product >= float64(math.MaxUint64) {
			multiplied = math.MaxUint64
		} else {
			multiplied = uint64(product)
		}
	}

	withFloor := k
	if k > math.MaxUint64-MinExtraCandidates {
		withFloor = math.MaxUint64
	} else {
		withFloor += MinExtraCandidates
	}
	return max(multiplied, withFloor)
}

// FilteredPostModeLimit is Limit(k, FilteredPostModeFactor(k)).
func FilteredPostModeLimit(k uint64) uint64 {
	return Limit(k, FilteredPostModeFactor(k))
}

// VectorPostLimit reserves headroom for small pages within one search.
// Limit the default expansion to the historical Top-10 budget. Larger
// requests never lose candidates when LIMIT or OFFSET increases.
func VectorPostLimit(k, itopk, maxItopk uint64) uint64 {
	if k == 0 {
		return 0
	}
	if itopk == 0 {
		itopk = min(uint64(50), Limit(k, 5))
	}
	if maxItopk != 0 {
		itopk = min(itopk, maxItopk)
	}
	return max(k, itopk)
}
