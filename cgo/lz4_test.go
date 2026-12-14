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

//go:build cgo && !mo_purego_lz4

package cgo

import (
	"bytes"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/require"
)

func TestTryDecompressLZ4(t *testing.T) {
	raw := bytes.Repeat([]byte("abcd"), 16384)
	src := make([]byte, lz4.CompressBlockBound(len(raw)))
	n, err := lz4.CompressBlock(raw, src, nil)
	require.NoError(t, err)
	require.Positive(t, n)
	dst := make([]byte, len(raw))
	require.True(t, TryDecompressLZ4(src[:n], dst))
	require.Equal(t, raw, dst)
	require.False(t, TryDecompressLZ4(src[:n], dst[:len(dst)-1]))
	require.False(t, TryDecompressLZ4(src[:n], make([]byte, len(raw)+1)))
	require.False(t, TryDecompressLZ4(nil, dst))
	require.False(t, TryDecompressLZ4(src[:n], nil))
}
