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

import (
	"math"
	"slices"
)

const MaxFrequentKeys = 16

// AddFrequency folds a weighted key into a Misra-Gries summary. Cancellation
// removes the same number of votes from K+1 different keys. Remaining counts
// are lower bounds, including after merging independently collected batches.
func (s *IndexPrefixStats) AddFrequency(key, weight uint64) {
	if weight == 0 {
		return
	}
	m := s.Frequent
	if m[key] != 0 || len(m) < MaxFrequentKeys {
		m[key] += weight
		return
	}
	delta := weight
	for _, n := range m {
		delta = min(delta, n)
	}
	for k, n := range m {
		if n == delta {
			delete(m, k)
		} else {
			m[k] = n - delta
		}
	}
	if weight > delta {
		m[key] = weight - delta
	}
}

// MergeFrequencies combines partial Misra-Gries summaries. Pruning after
// summing by key keeps a pairwise merge independent of map iteration order.
func (s *IndexPrefixStats) MergeFrequencies(other *IndexPrefixStats) {
	s.Rows += other.Rows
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
	delta := counts[n-MaxFrequentKeys-1]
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
	return true
}

// Finalize discards counters that could be residual votes from cancellation.
// For the remaining tail, the joint distinct count supplies the average.
func (s *IndexPrefixStats) Finalize(ndv uint64) {
	s.Distinct = min(ndv, s.Rows)
	remaining := s.Rows
	for _, n := range s.Frequent {
		remaining -= n
	}
	maxError := remaining / (MaxFrequentKeys + 1)
	for k, n := range s.Frequent {
		if n <= maxError {
			delete(s.Frequent, k)
		}
	}
}

func (s *IndexPrefixStats) Estimate(key uint64) float64 {
	if n := s.Frequent[key]; n > 0 {
		return float64(n)
	}
	rows := s.Rows
	for _, n := range s.Frequent {
		rows -= n
	}
	if s.Distinct <= uint64(len(s.Frequent)) {
		return 1
	}
	return math.Max(1, float64(rows)/float64(s.Distinct-uint64(len(s.Frequent))))
}
