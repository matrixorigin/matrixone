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

package table_function

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// The before-snapshot store and the replay buffer share one bound. The store
// spills through the existing visible-state implementation when this allocator
// cannot admit another chunk; the replay buffer spills on ErrMPoolCapacity.
type tableChangesRecoveryResources struct {
	throttler rscthrottler.RSCThrottler
}

func newTableChangesRecoveryResources() *tableChangesRecoveryResources {
	return &tableChangesRecoveryResources{throttler: rscthrottler.NewMemThrottler(
		"TableChangesVisibleState", 0.8,
		rscthrottler.WithConstLimit(2*tableChangesMaxInMemoryBytes),
		rscthrottler.WithAcquirePolicy(rscthrottler.AcquirePolicyForDataBranch),
	)}
}

func (r *tableChangesRecoveryResources) NewVisibleStateStore() (engine.VisibleStateStore, error) {
	return databranchutils.NewVisibleStateStore(&tableChangesStoreAllocator{
		upstream: malloc.GetDefault(nil), throttler: r.throttler,
	}, r.throttler)
}

func (r *tableChangesRecoveryResources) ReserveBuffer(bytes int64) error {
	if bytes <= 0 {
		return nil
	}
	if _, ok := r.throttler.Acquire(bytes); !ok {
		return moerr.NewMPoolCapacityNoCtxf("table_changes cannot reserve %d replay bytes", bytes)
	}
	return nil
}

func (r *tableChangesRecoveryResources) ReleaseBuffer(bytes int64) {
	if bytes > 0 {
		r.throttler.Release(bytes)
	}
}

type tableChangesStoreAllocator struct {
	upstream  malloc.Allocator
	throttler rscthrottler.RSCThrottler
}

func (a *tableChangesStoreAllocator) Allocate(size uint64, hints malloc.Hints) ([]byte, malloc.Deallocator, error) {
	if size == 0 {
		return nil, nil, nil
	}
	if size > math.MaxInt64 {
		return nil, nil, moerr.NewMPoolCapacityNoCtxf("table_changes cannot allocate %d snapshot bytes", size)
	}
	if _, ok := a.throttler.Acquire(int64(size)); !ok {
		return nil, nil, nil // Let the visible-state store spill its existing chunks.
	}
	buf, dec, err := a.upstream.Allocate(size, hints)
	if err != nil || buf == nil {
		if dec != nil {
			dec.Deallocate()
		}
		a.throttler.Release(int64(size))
		return nil, nil, err
	}
	return buf, malloc.ChainDeallocator(dec, malloc.FuncDeallocator(func() {
		a.throttler.Release(int64(size))
	})), nil
}

var _ engine.VisibleStateRecoveryResources = (*tableChangesRecoveryResources)(nil)
var _ malloc.Allocator = (*tableChangesStoreAllocator)(nil)
