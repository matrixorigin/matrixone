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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestSimpleCAllocatorWithoutCGO(t *testing.T) {
	a := NewSimpleCAllocator(nil, nil, nil, nil, nil)
	for _, alloc := range []func(uint64) ([]byte, error){a.Allocate, a.Malloc} {
		b, err := alloc(0)
		require.NoError(t, err)
		require.Nil(t, b)
		b, err = alloc(1)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
		require.Nil(t, b)
	}
	b, err := a.ReallocZero(nil, 0, 0)
	require.NoError(t, err)
	require.Nil(t, b)
	b, err = a.ReallocZero(nil, 0, 1)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	require.Nil(t, b)
	old := []byte{42}
	b, err = a.ReallocZero(old, 1, 2)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	require.Same(t, &old[0], &b[0])
	a.Deallocate(nil, 0)
	require.Panics(t, func() { a.Deallocate(old, 1) })
}
