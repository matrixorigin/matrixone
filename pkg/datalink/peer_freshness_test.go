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

package datalink

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNamedDatalinkRangeAfterPeerReplacement(t *testing.T) {
	ctx := t.Context()
	args := fileservice.ObjectStorageArguments{Name: "shared", Endpoint: "disk", Bucket: t.TempDir()}
	root := t.TempDir()
	mem, disk := toml.ByteSize(fileservice.DisableCacheCapacity), toml.ByteSize(1<<20)
	reader, err := fileservice.NewS3FS(ctx, args, fileservice.CacheConfig{
		DiskPath: &root, DiskCapacity: &disk, MemoryCapacity: &mem,
	}, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { reader.Close(context.Background()) })
	writer, err := fileservice.NewS3FS(ctx, args, fileservice.DisabledCacheConfig, nil, true, false)
	require.NoError(t, err)
	t.Cleanup(func() { writer.Close(context.Background()) })
	write := func(value string) {
		t.Helper()
		require.NoError(t, writer.Write(ctx, fileservice.IOVector{FilePath: "key",
			Entries: []fileservice.IOEntry{{Data: []byte(value), Size: int64(len(value))}}}))
	}
	write("01234")
	// An ordinary read must populate a real range before the peer changes it.
	read := func(t require.TestingT) bool {
		v := fileservice.IOVector{FilePath: "key", Policy: fileservice.SkipFullFilePreloads | fileservice.ExactRead, Entries: []fileservice.IOEntry{{Offset: 1, Size: 3}}}
		defer v.Release()
		require.NoError(t, reader.Read(ctx, &v))
		require.Equal(t, "123", string(v.Entries[0].Data))
		return v.Entries[0].WasFromCache()
	}
	require.False(t, read(t))
	reader.FlushCache(ctx)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.True(c, read(c))
	}, 5*time.Second, time.Millisecond)
	proc := &process.Process{Base: &process.BaseProcess{FileService: reader,
		SessionInfo: process.SessionInfo{Account: "sys", Role: "moadmin"}}}
	proc.ReplaceTopCtx(ctx)
	proc.BuildPipelineContext(ctx)
	dl, err := NewDatalink("file://shared:/key?offset=1&size=3", proc)
	require.NoError(t, err)
	require.NoError(t, writer.Delete(ctx, "key"))
	_, err = dl.GetBytes(proc)
	if !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		t.Errorf("expected a deleted external file, got %v", err)
	}
	write("abcde")
	got, err := dl.GetBytes(proc)
	require.NoError(t, err)
	require.Equal(t, "bcd", string(got))
}
