// Copyright 2021 Matrix Origin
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

package dbutils

import (
	"fmt"
	"runtime"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// The pools keep idle vectors up to their limits for as long as the TN runs, so
// the limits are small: 80 MB for small vectors and 64 MB for transient ones. A
// larger vector, or one more than the pool has, is allocated and freed.
func MakeDefaultSmallPool(name string) *vector.VectorPool {
	return vector.NewVectorPool(
		name,
		10240,
		vector.WithAllocationLimit(8*mpool.KB),
		vector.WithMPool(engine.SmallAllocator),
	)
}

func MakeDefaultTransientPool(name string) *vector.VectorPool {
	return vector.NewVectorPool(
		name,
		128,
		vector.WithAllocationLimit(512*mpool.KB),
		vector.WithMPool(engine.SmallAllocator),
	)
}

func FormatMemStats(memstats runtime.MemStats) string {
	return fmt.Sprintf(
		"TotalAlloc:%dMB Sys:%dMB HeapAlloc:%dMB HeapSys:%dMB HeapIdle:%dMB HeapReleased:%dMB HeapInuse:%dMB NextGC:%dMB NumGC:%d PauseNs:%d",
		memstats.TotalAlloc/mpool.MB,
		memstats.Sys/mpool.MB,
		memstats.HeapAlloc/mpool.MB,
		memstats.HeapSys/mpool.MB,
		memstats.HeapIdle/mpool.MB,
		memstats.HeapReleased/mpool.MB,
		memstats.HeapInuse/mpool.MB,
		memstats.NextGC/mpool.MB,
		memstats.NumGC,
		memstats.PauseTotalNs,
	)
}

func PrintMemStats() {
	var memstats runtime.MemStats
	runtime.ReadMemStats(&memstats)
	logutil.Infof("HeapInfo:%s", FormatMemStats(memstats))
}
