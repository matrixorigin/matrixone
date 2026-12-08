// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
)

func NewShuffleRange(isString bool) *pb.ShuffleRange {
	return &pb.ShuffleRange{IsStrType: isString}
}

func ShuffleRangeReEvalUnsigned(ranges []float64, buckets int, nullCount, tableRows int64) []uint64 {
	return sampleBoundaries[uint64](ranges, buckets, nullCount, tableRows)
}

func ShuffleRangeReEvalSigned(ranges []float64, buckets int, nullCount, tableRows int64) []int64 {
	return sampleBoundaries[int64](ranges, buckets, nullCount, tableRows)
}

func sampleBoundaries[T int64 | uint64, S float64 | uint64](ranges []S, buckets int, nullCount, tableRows int64) []T {
	if buckets <= 1 || buckets > len(ranges)/2 {
		return nil
	}
	boundaries := make([]T, buckets-1)
	if tableRows/int64(buckets) <= nullCount {
		// Start at the minimum sample when NULLs can fill a bucket.
		for i := range boundaries {
			boundaries[i] = T(ranges[i*(len(ranges)-1)/(buckets-1)])
		}
	} else {
		for i := range boundaries {
			boundaries[i] = T(ranges[(i+1)*len(ranges)/buckets-1])
		}
	}
	return boundaries
}
