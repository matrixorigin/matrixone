// Copyright 2022 Matrix Origin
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

package fileservice

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIOEntriesReader(t *testing.T) {
	ctx := context.Background()

	entries := []IOEntry{
		{
			Offset: 0,
			Size:   1,
			Data:   []byte("a"),
		},
	}
	assert.Nil(t, iotest.TestReader(newIOEntriesReader(ctx, entries), []byte("a")))

	entries = []IOEntry{
		{
			Offset: 1,
			Size:   1,
			Data:   []byte("a"),
		},
	}
	assert.Nil(t, iotest.TestReader(newIOEntriesReader(ctx, entries), []byte("\x00a")))

	entries = []IOEntry{
		{
			Offset: 0,
			Size:   1024,
			Data:   bytes.Repeat([]byte("a"), 1024),
		},
	}
	assert.Nil(t, iotest.TestReader(newIOEntriesReader(ctx, entries), bytes.Repeat([]byte("a"), 1024)))

	entries = []IOEntry{
		{
			Size:           -1,
			ReaderForWrite: bytes.NewReader([]byte("abc")),
		},
	}
	assert.Nil(t, iotest.TestReader(newIOEntriesReader(ctx, entries), []byte("abc")))

}

func TestIOEntryString(t *testing.T) {
	entry := IOEntry{
		Size:   90,
		Offset: -1,
	}
	str := entry.String()
	if str != "IOEntry(offset = -1, size = 90)" {
		t.Fatalf("got %v", str)
	}
}

func TestIOEntriesReaderContinuesAfterUnknownLengthStream(t *testing.T) {
	// EOF arrives with the last byte of the first source at a buffer boundary.
	r := newIOEntriesReader(t.Context(), []IOEntry{
		{Size: -1, ReaderForWrite: iotest.DataErrReader(strings.NewReader("a"))},
		{Offset: 2, Size: 1, Data: []byte("z")},
	})
	got, err := io.ReadAll(iotest.OneByteReader(r))
	require.NoError(t, err)
	require.Equal(t, "a\x00z", string(got))
}

func TestLocalFSWriteChecksBoundedSource(t *testing.T) {
	ctx := t.Context()
	fs, err := NewLocalFS(ctx, "local", t.TempDir(), DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)

	// An unknown-size prefix prevents a final length check from detecting a
	// truncated entry. The cursor must check each bounded source itself.
	for _, tc := range []struct {
		name     string
		data     string
		terminal error
	}{
		{"empty", "", io.EOF},
		{"short", "b", io.EOF},
		{"failed", "bc", io.ErrClosedPipe},
		{"complete", "bc", io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := readerFunc(func(p []byte) (int, error) {
				return copy(p, tc.data), tc.terminal
			})
			tail := strings.NewReader("z")
			err := fs.Write(ctx, IOVector{FilePath: tc.name, Entries: []IOEntry{
				{Size: -1, ReaderForWrite: strings.NewReader("a")},
				{Offset: 1, Size: 2, ReaderForWrite: src},
				{Offset: 3, Size: 1, ReaderForWrite: tail},
			}})
			if tc.terminal != io.EOF {
				require.ErrorIs(t, err, tc.terminal)
			} else if len(tc.data) < 2 {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrSizeNotMatch), "%v", err)
			} else {
				require.NoError(t, err)
				v := IOVector{FilePath: tc.name, Entries: []IOEntry{{Size: -1}}}
				defer v.Release()
				require.NoError(t, fs.Read(ctx, &v))
				require.Equal(t, "abcz", string(v.Entries[0].Data))
				return
			}
			require.Equal(t, 1, tail.Len())
			_, err = fs.StatFile(ctx, tc.name)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
		})
	}
}
