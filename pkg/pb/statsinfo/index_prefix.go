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

package statsinfo

import "slices"

// An untracked key can account for at most 1/(K+1) of the input rows.
const MaxFrequentKeys = 128

// AddFrequency folds a weighted key into a Misra-Gries summary. Cancellation
// removes the same number of votes from K+1 different keys. Remaining counts
// are lower bounds, including after merging independently collected batches.
func (s *IndexPrefixStats) AddFrequency(key, weight uint64) {
	if weight == 0 {
		return
	}
	s.Rows += weight
	m := s.Frequent
	if m[key] != 0 || len(m) < MaxFrequentKeys {
		m[key] += weight
		return
	}
	delta := weight
	if weight > 1 {
		for _, n := range m {
			delta = min(delta, n)
		}
	}
	s.cancel(delta)
	if weight > delta {
		m[key] = weight - delta
	}
}

// MergeFrequencies combines partial Misra-Gries summaries. Pruning after
// summing by key keeps a pairwise merge independent of map iteration order.
func (s *IndexPrefixStats) MergeFrequencies(other *IndexPrefixStats) {
	s.Rows += other.Rows
	s.MaxError += other.MaxError
	for k, n := range other.Frequent {
		s.Frequent[k] += n
	}
	if len(s.Frequent) <= MaxFrequentKeys {
		return
	}
	var counts [2 * MaxFrequentKeys]uint64
	n := 0
	for _, v := range s.Frequent {
		counts[n] = v
		n++
	}
	slices.Sort(counts[:n])
	s.cancel(counts[n-MaxFrequentKeys-1])
}

// Pruning removes at most delta occurrences of each key.
func (s *IndexPrefixStats) cancel(delta uint64) {
	s.MaxError += delta
	for k, v := range s.Frequent {
		if v <= delta {
			delete(s.Frequent, k)
		} else {
			s.Frequent[k] = v - delta
		}
	}
}

func (s *IndexPrefixStats) ValidFrequencies() bool {
	if len(s.Frequent) > MaxFrequentKeys {
		return false
	}
	remaining := s.Rows
	for _, n := range s.Frequent {
		if n == 0 || n > remaining {
			return false
		}
		remaining -= n
	}
	if s.MaxError == 0 {
		return remaining == 0
	}
	// Each cancellation discards votes from at least K+1 distinct keys.
	return s.MaxError <= remaining/(MaxFrequentKeys+1)
}

// Bounds includes every occurrence of the hashed key, even after merging
// partials. Each cancellation can discard at most one vote per key per round.
func (s *IndexPrefixStats) Bounds(key uint64) (lower, upper uint64) {
	lower = s.Frequent[key]
	return lower, lower + s.MaxError
}
