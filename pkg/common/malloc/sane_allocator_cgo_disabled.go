// Copyright 2026 Matrix Origin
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

//go:build !cgo

package malloc

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/prometheus/client_golang/prometheus"
)

// SimpleCAllocator allows on-heap MPool users to build without cgo.
// Go memory cannot satisfy the ownership contract of a native allocation.
type SimpleCAllocator struct{}

func NewSimpleCAllocator(
	prometheus.Counter,
	prometheus.Gauge,
	prometheus.Counter,
	prometheus.Gauge,
	prometheus.Gauge,
) *SimpleCAllocator {
	return &SimpleCAllocator{}
}

func (a *SimpleCAllocator) Malloc(size uint64) ([]byte, error) {
	return a.Allocate(size)
}

func (*SimpleCAllocator) Allocate(size uint64) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	return nil, moerr.NewNotSupportedNoCtx("native memory allocation requires cgo")
}

func (*SimpleCAllocator) ReallocZero(old []byte, oldSize, size uint64) ([]byte, error) {
	if oldSize == 0 && cap(old) == 0 && size == 0 {
		return nil, nil
	}
	return old, moerr.NewNotSupportedNoCtx("native memory reallocation requires cgo")
}

func (*SimpleCAllocator) Deallocate(b []byte, size uint64) {
	if cap(b) != 0 || size != 0 {
		panic(moerr.NewInternalErrorNoCtx("cannot free native memory without cgo"))
	}
}
