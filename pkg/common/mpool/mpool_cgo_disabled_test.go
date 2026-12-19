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
