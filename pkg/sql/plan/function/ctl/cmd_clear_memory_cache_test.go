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

package ctl

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newClearMemoryCacheProc(ctx context.Context) *process.Process {
	proc := &process.Process{Base: &process.BaseProcess{}}
	proc.Ctx = ctx
	return proc
}

func TestHandleClearMemoryCacheWrongService(t *testing.T) {
	_, err := handleClearMemoryCache(newClearMemoryCacheProc(context.Background()), tn, "", nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrWrongService))
}

func TestHandleClearMemoryCacheRejectsParameter(t *testing.T) {
	_, err := handleClearMemoryCache(newClearMemoryCacheProc(context.Background()), cn, "all", nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
}

func TestHandleClearMemoryCacheIsRegistered(t *testing.T) {
	require.Contains(t, supportedServiceTypes, cn)
	_, ok := supportedCmds[ClearMemoryCacheMethod]
	require.True(t, ok)
}

func TestHandleClearMemoryCacheEmptiesDataCache(t *testing.T) {
	ctx := context.Background()
	cache := fileservice.NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "test-clear-memory-cache")
	defer cache.Close(ctx)
	vec := &fileservice.IOVector{
		FilePath: "shared:/test-clear-memory-cache",
		Entries: []fileservice.IOEntry{{
			Size:       4,
			CachedData: cache.CopyToCacheData(ctx, []byte("1234")),
		}},
	}
	require.NoError(t, cache.Update(ctx, vec, false))
	vec.Release()

	hit := &fileservice.IOVector{
		FilePath: "shared:/test-clear-memory-cache",
		Entries:  []fileservice.IOEntry{{Size: 4}},
	}
	require.NoError(t, cache.Read(ctx, hit))
	require.NotNil(t, hit.Entries[0].CachedData)
	hit.Release()

	result, err := handleClearMemoryCache(newClearMemoryCacheProc(ctx), cn, " ", nil)
	require.NoError(t, err)
	assert.Equal(t, ClearMemoryCacheMethod, result.Method)
	data, ok := result.Data.(ClearMemoryCacheResult)
	require.True(t, ok)
	assert.Equal(t, ClearMemoryCacheScope, data.Scope)
	assert.GreaterOrEqual(t, data.DataCacheBytes, int64(4))
	assert.GreaterOrEqual(t, data.MetadataCacheBytes, int64(0))

	read := &fileservice.IOVector{
		FilePath: "shared:/test-clear-memory-cache",
		Entries:  []fileservice.IOEntry{{Size: 4}},
	}
	require.NoError(t, cache.Read(ctx, read))
	assert.Nil(t, read.Entries[0].CachedData)
	read.Release()
}

func TestHandleClearMemoryCacheCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := handleClearMemoryCache(newClearMemoryCacheProc(ctx), cn, "", nil)
	require.ErrorIs(t, err, context.Canceled)
}
