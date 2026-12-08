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

package indexfile

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// XFS speculatively allocates past EOF for chunked writes until the last writer closes.
// Both paths must admit a file that fits once those blocks are released.
func TestCacheStagingClosesWriterOnXFS(t *testing.T) {
	root := t.TempDir()
	var stat unix.Statfs_t
	require.NoError(t, unix.Statfs(root, &stat))
	if stat.Type != unix.XFS_SUPER_MAGIC || stat.Bsize != 4096 {
		t.Skip("requires XFS with 4 KiB blocks")
	}
	for _, operation := range []string{"write", "rebuild"} {
		t.Run(operation, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			cache, err := fileservice.NewIndexFileCache(ctx, dir, fscache.ConstCapacity(400<<10), "", 0)
			require.NoError(t, err)
			t.Cleanup(func() {
				if cache != nil {
					cache.Close(ctx)
				}
			})
			ctrl := gomock.NewController(t)
			data := randomBytes(300<<10, 33)
			ref := testRef(data)
			rows := make([]chunkRow, 0, ref.numChunks())
			for start := 0; start < len(data); start += ChunkSize {
				end := min(start+ChunkSize, len(data))
				rows = append(rows, chunkRow{indexID: ref.IndexID, chunkID: int64(start / ChunkSize), data: data[start:end], tag: ref.Tag})
			}
			tbl := &fakeTable{tableID: 33, rows: func() []chunkRow { return rows }}
			env := newEnv(t, ctrl, tbl, cache)
			if operation == "write" {
				size, sum, err := Write(ctx, env, ref, &onceReader{src: bytes.NewReader(data)}, func(sql string) error {
					token := sql[strings.Index(sql, "('")+2 : strings.Index(sql, "',")]
					src, err := LookupSource(token, []byte("txn-1"))
					if err != nil {
						return err
					}
					return src.File.(*os.File).Sync()
				})
				require.NoError(t, err)
				require.Equal(t, int64(len(data)), size)
				require.Equal(t, ref.Checksum, sum)
			} else {
				ref.Verify = func(f *os.File, _ int64, _ string) error { return f.Sync() }
				f, err := Open(ctx, env, ref)
				require.NoError(t, err)
				require.Equal(t, data, readFile(t, f))
				require.NoError(t, f.Close())
			}
			// Close drains asynchronous eviction before checking the on-disk entry.
			cache.Close(ctx)
			cache = nil
			reopened, err := fileservice.NewIndexFileCache(ctx, dir, fscache.ConstCapacity(400<<10), "", 0)
			require.NoError(t, err)
			t.Cleanup(func() { reopened.Close(ctx) })
			files, err := reopened.Open(ctx, entryName(33, &ref), dataFile, manifestFile)
			require.NoError(t, err, "the 300 KiB entry fits after its writer closes")
			defer func() {
				for _, f := range files {
					_ = f.Close()
				}
			}()
			got, err := io.ReadAll(files[0])
			require.NoError(t, err)
			require.Equal(t, data, got)
		})
	}
}
