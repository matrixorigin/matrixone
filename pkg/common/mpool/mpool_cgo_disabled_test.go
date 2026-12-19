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

package mpool

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestMPoolWithoutCGO(t *testing.T) {
	mp := MustNew("without-cgo")
	defer DeleteMPool(mp)
	before := globalOffHeapUsed.Load()
	b, err := mp.Alloc(128, true)
	require.Nil(t, b)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity))
	require.ErrorContains(t, err, "requires cgo")
	require.Zero(t, mp.offHeapUsed.Load())
	require.Equal(t, before, globalOffHeapUsed.Load())
	require.Zero(t, mp.CurrNB())

	b, err = mp.Alloc(128, false)
	require.NoError(t, err)
	require.Len(t, b, 128)
	mp.Free(b)
	require.Zero(t, mp.OnHeapCurrNB())
}

func TestMPoolRollbackWithoutCGO(t *testing.T) {
	mp := MustNew("without-cgo-rollback")
	defer DeleteMPool(mp)
	registry, account := newTestAllocationAccount(t, 128, 1)
	before := globalOffHeapUsed.Load()
	checkRejected := func(b []byte, err error) {
		t.Helper()
		require.Nil(t, b)
		require.ErrorContains(t, err, "requires cgo")
		require.Zero(t, mp.offHeapUsed.Load())
		require.Equal(t, before, globalOffHeapUsed.Load())
		require.Zero(t, mp.CurrNB())
	}

	// The second attempt must reach the allocator again with just one
	// metadata slot and exactly one allocation's worth of account capacity.
	for i := 0; i < 2; i++ {
		checkRejected(mp.AllocAccounted(128, account, AllocationOwnerMin, AllocationSiteMin))
		require.Zero(t, account.Snapshot().Used)
		require.Zero(t, registry.LiveAllocationMetadata())
		require.Zero(t, registry.CommittedCapacity())
	}
	finalizeTestAllocationAccount(t, registry, account)

	releases := 0
	checkRejected(mp.AllocAdmitted(128, func(size uint64) (func(), error) {
		require.Equal(t, uint64(128), size)
		return func() { releases++ }, nil
	}))
	require.Equal(t, 1, releases)
}
