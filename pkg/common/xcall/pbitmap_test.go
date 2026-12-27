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

package xcall

import (
	"reflect"
	"testing"

	"github.com/ebitengine/purego"
	"github.com/stretchr/testify/require"
)

func TestPBitmapLayout(t *testing.T) {
	// Mirror the V1 slot order pinned by the C compiler in pbitmap.c.
	check := func(typ reflect.Type, names ...string) {
		t.Helper()
		require.Equal(t, len(names), typ.NumField())
		for i, name := range names {
			require.Equal(t, name, typ.Field(i).Name)
			require.Equal(t, uintptr(i*8), typ.Field(i).Offset, name)
		}
	}
	check(reflect.TypeFor[pbitmapAPI](), "create", "free", "add", "next", "need", "finish",
		"merge", "finalize", "bytes", "count", "bounds", "orWords", "contains", "test",
		"size", "serialize", "load")
	check(reflect.TypeFor[fixedKeys](), "bytes", "width", "rows", "nullBytes")
	require.Equal(t, uintptr(8), reflect.TypeFor[PBitmapSource]().Size())

	mustLoad(t)
	sym, err := purego.Dlsym(sdk.loaded.Load().handle, "XCPBitmap_V1")
	require.NoError(t, err)
	table, fixed := pbitmapLayout()
	api := bindPBitmap(sym, table, fixed)
	require.NotNil(t, api)
	incomplete := *api
	incomplete.merge = 0
	require.False(t, incomplete.complete())
	require.Nil(t, bindPBitmap(sym, table+8, fixed))
	require.Nil(t, bindPBitmap(sym, table, fixed+8))
}

func TestPBitmapWithoutSymbol(t *testing.T) {
	withFuncs(t, func(f *sdkFuncs) { f.pbitmap = nil }, func() {
		require.ErrorContains(t, Ready(), "XCPBitmap_V1")
		_, err := NewPBitmap()
		require.ErrorContains(t, err, "XCPBitmap_V1")
		_, err = LoadPBitmap([]byte{1})
		require.ErrorContains(t, err, "XCPBitmap_V1")
	})
}

func TestPBitmapFixedRows(t *testing.T) {
	p, err := NewPBitmap()
	require.NoError(t, err)
	defer p.Free()
	keys := []byte{7, 8, 9}
	_, rc := p.AddFixed(keys, 1, 3, []uint64{2}, 0, 0)
	require.EqualValues(t, PBitmapOK, rc)
	require.EqualValues(t, PBitmapOK, p.Finalize(0))
	require.EqualValues(t, 2, p.Count())
	require.True(t, p.Contains(9))
	require.False(t, p.Contains(8))
	dst := []byte{99, 99, 99, 99}
	p.TestFixed(keys, 1, []uint64{1}, dst[:3])
	require.Equal(t, []byte{0, 0, 1, 99}, dst)
	buf := make([]byte, p.SerializedSize())
	require.True(t, p.SerializeInto(buf))
	q, err := LoadPBitmap(buf)
	require.NoError(t, err)
	defer q.Free()
	require.Equal(t, p.Count(), q.Count())
	require.True(t, q.Contains(7))
	require.False(t, q.Contains(8))
}
