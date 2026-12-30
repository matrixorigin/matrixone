// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package backup

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

type countRewriteReads struct {
	fileservice.FileService
	reads atomic.Int32
}

func (f *countRewriteReads) Read(ctx context.Context, vec *fileservice.IOVector) error {
	f.reads.Add(1)
	return f.FileService.Read(ctx, vec)
}

func TestRewriteChecksum(t *testing.T) {
	ctx := t.Context()
	mem, err := fileservice.NewMemoryFS("dst", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer mem.Close(ctx)
	dst := &countRewriteReads{FileService: mem}
	fs := &rewriteChecksumFS{FileService: dst}
	var group errgroup.Group
	for i := 0; i < 16; i++ {
		group.Go(func() error {
			name := fmt.Sprintf("ckp/block-%d", i)
			data := []byte(name)
			vec := fileservice.IOVector{FilePath: name, Entries: []fileservice.IOEntry{
				{Data: data[:3], Size: 3}, {Data: data[3:], Offset: 3, Size: int64(len(data) - 3)},
			}}
			if err := fs.Write(ctx, vec); err != nil {
				return err
			}
			clear(data)
			got, err := fs.checksum(ctx, name, int64(len(data)))
			if err != nil {
				return err
			}
			if fmt.Sprintf("%x", got) != fmt.Sprintf("%x", sha256.Sum256([]byte(name))) {
				return fmt.Errorf("wrong checksum for %s", name)
			}
			return nil
		})
	}
	require.NoError(t, group.Wait())
	require.Zero(t, dst.reads.Load())
	_, err = fs.checksum(ctx, "ckp/block-0", 30)
	require.ErrorContains(t, err, "size mismatch")

	// A failed duplicate write must not replace a committed checksum.
	err = fs.Write(ctx, fileservice.IOVector{FilePath: "ckp/block-0", Entries: []fileservice.IOEntry{
		{Data: []byte("bad"), Size: 3},
	}})
	require.Error(t, err)
	got, err := fs.checksum(ctx, "ckp/block-0", int64(len("ckp/block-0")))
	require.NoError(t, err)
	want := sha256.Sum256([]byte("ckp/block-0"))
	require.Equal(t, want[:], got)
	require.Zero(t, dst.reads.Load())

	require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: "stream", Entries: []fileservice.IOEntry{
		{ReaderForWrite: strings.NewReader("test"), Size: -1},
	}}))
	got, err = fs.checksum(ctx, "stream", 4)
	require.NoError(t, err)
	want = sha256.Sum256([]byte("test"))
	require.Equal(t, want[:], got)
	require.EqualValues(t, 1, dst.reads.Load())
	_, err = fs.checksum(ctx, "absent", 1)
	require.Error(t, err)
}
