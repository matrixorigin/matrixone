// Copyright 2024 Matrix Origin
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

package fileservice

import (
	"fmt"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// newMemoryCacheAllocator creates one dedicated Memory Cache allocator. Memory
// caches must not silently fall back: admission uses its size classes and its
// isolated resource statistics are the source of fragmentation metrics.
func newMemoryCacheAllocator() (malloc.Allocator, malloc.MemoryCacheAllocator) {
	raw, err := malloc.NewMemoryCacheAllocator()
	if err != nil {
		panic(fmt.Sprintf("initialize memory cache jemalloc arena: %v", err))
	}

	allocator := malloc.Allocator(raw)
	allocator = malloc.DecorateWithDefaultConfig(allocator)
	// with metrics
	allocator = malloc.NewMetricsAllocator(
		allocator,
		metric.MallocCounter.WithLabelValues("memory-cache-allocate"),
		metric.MallocGauge.WithLabelValues("memory-cache-inuse"),
		metric.MallocCounter.WithLabelValues("memory-cache-allocate-objects"),
		metric.MallocGauge.WithLabelValues("memory-cache-inuse-objects"),
		metric.OffHeapInuseGauge.WithLabelValues("memory-cache"),
	)
	return allocator, raw
}

// memoryCacheAllocator is used only by cache-like paths without a configured
// MemCache. Configured caches create their own arena in NewMemCache.
var memoryCacheAllocator = sync.OnceValue(func() malloc.Allocator {
	allocator, _ := newMemoryCacheAllocator()
	return allocator
})

func newMemoryCacheDataAllocator() (*bytesAllocator, malloc.MemoryCacheAllocator) {
	allocator, raw := newMemoryCacheAllocator()
	return newBytesAllocator(allocator), raw
}

var ioAllocator = sync.OnceValue(func() malloc.Allocator {
	allocator := malloc.GetDefault(nil)
	// with metrics
	allocator = malloc.NewMetricsAllocator(
		allocator,
		metric.MallocCounter.WithLabelValues("io-allocate"),
		metric.MallocGauge.WithLabelValues("io-inuse"),
		metric.MallocCounter.WithLabelValues("io-allocate-objects"),
		metric.MallocGauge.WithLabelValues("io-inuse-objects"),
		metric.OffHeapInuseGauge.WithLabelValues("io"),
	)
	return allocator
})
