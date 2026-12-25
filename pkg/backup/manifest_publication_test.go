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

package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

var manifestPublicationPaths = []string{
	taeList,
	taeList + ".sha256",
	taeSum,
	taeSum + ".sha256",
}

type manifestPublicationFaultFS struct {
	fileservice.FileService
	failPath string
	failErr  error
	failOnce bool
	readPath string
	readErr  error
	statPath string
	statErr  error
	writes   map[string]int
	deletes  []string
}

func (f *manifestPublicationFaultFS) Write(ctx context.Context, vector fileservice.IOVector) error {
	f.writes[vector.FilePath]++
	if vector.FilePath == f.failPath && f.failErr != nil {
		if f.failOnce {
			f.failPath = ""
		}
		return f.failErr
	}
	return f.FileService.Write(ctx, vector)
}

func (f *manifestPublicationFaultFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	if vector.FilePath == f.readPath && f.readErr != nil {
		return f.readErr
	}
	return f.FileService.Read(ctx, vector)
}

func (f *manifestPublicationFaultFS) StatFile(ctx context.Context, name string) (*fileservice.DirEntry, error) {
	if name == f.statPath && f.statErr != nil {
		return nil, f.statErr
	}
	return f.FileService.StatFile(ctx, name)
}

func (f *manifestPublicationFaultFS) Delete(ctx context.Context, names ...string) error {
	f.deletes = append(f.deletes, names...)
	return f.FileService.Delete(ctx, names...)
}

type manifestPublicationFixture struct {
	base       fileservice.FileService
	fs         *manifestPublicationFaultFS
	files      []*taeFile
	backupTime string
	backupTS   string
	typ        string
	expected   map[string][]byte
}

func newManifestPublicationFixture(t *testing.T) *manifestPublicationFixture {
	t.Helper()
	base, err := fileservice.NewMemoryFS(t.Name(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { base.Close(context.Background()) })

	listData := []byte("object,7,0102,true,1-0\n")
	sumData := []byte("2026-01-01 00:00:00,7,1-0,full\n")
	listChecksum := sha256.Sum256(listData)
	sumChecksum := sha256.Sum256(sumData)
	return &manifestPublicationFixture{
		base: base,
		fs: &manifestPublicationFaultFS{
			FileService: base,
			writes:      make(map[string]int),
		},
		files: []*taeFile{{
			path:     "object",
			size:     7,
			checksum: []byte{0x01, 0x02},
			needCopy: true,
			ts:       types.BuildTS(1, 0),
		}},
		backupTime: "2026-01-01 00:00:00",
		backupTS:   "1-0",
		typ:        "full",
		expected: map[string][]byte{
			taeList:             listData,
			taeList + ".sha256": listChecksum[:],
			taeSum:              sumData,
			taeSum + ".sha256":  sumChecksum[:],
		},
	}
}

func (f *manifestPublicationFixture) save(ctx context.Context) error {
	return saveTaeFilesList(ctx, f.fs, f.files, f.backupTime, f.backupTS, f.typ)
}

func (f *manifestPublicationFixture) writeRaw(t *testing.T, state map[string][]byte) {
	t.Helper()
	for name, data := range state {
		require.NoError(t, f.base.Write(t.Context(), fileservice.IOVector{
			FilePath: name,
			Entries: []fileservice.IOEntry{{
				Offset: 0,
				Size:   int64(len(data)),
				Data:   data,
			}},
		}))
	}
}

func (f *manifestPublicationFixture) requireState(t *testing.T, state map[string][]byte) {
	t.Helper()
	for name, want := range state {
		if len(want) == 0 {
			entry, err := f.base.StatFile(t.Context(), name)
			require.NoError(t, err, name)
			require.Zero(t, entry.Size, name)
			continue
		}
		got, err := readFile(t.Context(), f.base, name)
		require.NoError(t, err, name)
		require.Equal(t, want, got, name)
	}
}

func (f *manifestPublicationFixture) requireComplete(t *testing.T) {
	t.Helper()
	listData, err := readFileAndCheck(t.Context(), f.base, taeList)
	require.NoError(t, err)
	require.Equal(t, f.expected[taeList], listData)
	sumData, err := readFileAndCheck(t.Context(), f.base, taeSum)
	require.NoError(t, err)
	require.Equal(t, f.expected[taeSum], sumData)
	f.requireState(t, f.expected)

	entries, err := fileservice.SortedList(f.base.List(t.Context(), ""))
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name)
	}
	require.Equal(t, manifestPublicationPaths, names)
}

func requireManifestWriteCounts(t *testing.T, fs *manifestPublicationFaultFS, failedPath string) {
	t.Helper()
	for _, name := range manifestPublicationPaths {
		want := 1
		if name == failedPath {
			want = 2
		}
		require.Equal(t, want, fs.writes[name], name)
	}
	require.Empty(t, fs.deletes)
}

func TestNewBugManifestPublicationRetryAfterPartialFailure(t *testing.T) {
	t.Run("first_write_control", func(t *testing.T) {
		f := newManifestPublicationFixture(t)
		require.NoError(t, f.save(t.Context()))
		f.requireComplete(t)
		requireManifestWriteCounts(t, f.fs, "")
	})

	t.Run("retry_after_tae_sum_failure", func(t *testing.T) {
		f := newManifestPublicationFixture(t)
		injected := errors.New("injected tae_sum write failure")
		f.fs.failPath = taeSum
		f.fs.failErr = injected
		f.fs.failOnce = true

		require.ErrorIs(t, f.save(t.Context()), injected)
		f.requireState(t, map[string][]byte{
			taeList:             f.expected[taeList],
			taeList + ".sha256": f.expected[taeList+".sha256"],
		})
		_, err := f.base.StatFile(t.Context(), taeSum)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)

		require.NoError(t, f.save(t.Context()), "manifest publication must be retryable")
		f.requireComplete(t)
		requireManifestWriteCounts(t, f.fs, taeSum)
	})
}

func newEmptyManifestPublicationFixture(t *testing.T) *manifestPublicationFixture {
	t.Helper()
	f := newManifestPublicationFixture(t)
	f.files = nil
	sumData := []byte("2026-01-01 00:00:00,0,1-0,full\n")
	emptyChecksum := sha256.Sum256(nil)
	sumChecksum := sha256.Sum256(sumData)
	require.Equal(t, emptyContentSHA256Hex, hex.EncodeToString(emptyChecksum[:]))
	f.expected = map[string][]byte{
		taeList:             {},
		taeList + ".sha256": emptyChecksum[:],
		taeSum:              sumData,
		taeSum + ".sha256":  sumChecksum[:],
	}
	return f
}

func (f *manifestPublicationFixture) requireEmptyListStat(t *testing.T) {
	t.Helper()
	entry, err := f.base.StatFile(t.Context(), taeList)
	require.NoError(t, err)
	require.Zero(t, entry.Size, "tae_list must exist and be empty, not be missing")
}

func (f *manifestPublicationFixture) requireEmptyComplete(t *testing.T) {
	t.Helper()
	f.requireEmptyListStat(t)
	sumData, err := readFileAndCheck(t.Context(), f.base, taeSum)
	require.NoError(t, err)
	require.Equal(t, f.expected[taeSum], sumData)
	f.requireState(t, f.expected)
	entries, err := fileservice.SortedList(f.base.List(t.Context(), ""))
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name)
	}
	require.Equal(t, manifestPublicationPaths, names)
}

func TestManifestPublicationEmptyListRetryAfterPartialFailure(t *testing.T) {
	t.Run("first_write_control", func(t *testing.T) {
		f := newEmptyManifestPublicationFixture(t)
		_, err := f.base.StatFile(t.Context(), taeList)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
		require.NoError(t, f.save(t.Context()))
		f.requireEmptyListStat(t)
		f.requireState(t, map[string][]byte{
			taeList + ".sha256": f.expected[taeList+".sha256"],
			taeSum:              f.expected[taeSum],
			taeSum + ".sha256":  f.expected[taeSum+".sha256"],
		})
		requireManifestWriteCounts(t, f.fs, "")
	})

	t.Run("retry_after_tae_sum_failure", func(t *testing.T) {
		f := newEmptyManifestPublicationFixture(t)
		injected := errors.New("injected empty-list tae_sum write failure")
		f.fs.failPath = taeSum
		f.fs.failErr = injected
		f.fs.failOnce = true

		require.ErrorIs(t, f.save(t.Context()), injected)
		f.requireEmptyListStat(t)
		checksumEntry, err := f.base.StatFile(t.Context(), taeList+".sha256")
		require.NoError(t, err)
		require.Equal(t, int64(sha256.Size), checksumEntry.Size)
		_, err = f.base.StatFile(t.Context(), taeSum)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)

		require.NoError(t, f.save(t.Context()), "empty manifest publication must be retryable")
		f.requireEmptyComplete(t)
		requireManifestWriteCounts(t, f.fs, taeSum)
	})
}

func TestManifestPublicationEmptyListControls(t *testing.T) {
	t.Run("already_complete_replay_preserves_foreign_bytes", func(t *testing.T) {
		f := newEmptyManifestPublicationFixture(t)
		require.NoError(t, f.save(t.Context()))
		f.requireEmptyComplete(t)
		foreign := map[string][]byte{
			"foreign-generation":        []byte("retained generation"),
			"foreign-generation.sha256": []byte("retained checksum"),
		}
		f.writeRaw(t, foreign)
		f.fs.writes = make(map[string]int)

		require.NoError(t, f.save(t.Context()))
		for _, name := range manifestPublicationPaths {
			require.Zero(t, f.fs.writes[name], name)
		}
		require.Empty(t, f.fs.deletes)
		sumData, err := readFileAndCheck(t.Context(), f.base, taeSum)
		require.NoError(t, err)
		require.Equal(t, f.expected[taeSum], sumData)
		f.requireEmptyListStat(t)
		f.requireState(t, f.expected)
		f.requireState(t, foreign)
	})

	t.Run("read_error_is_not_empty", func(t *testing.T) {
		f := newEmptyManifestPublicationFixture(t)
		f.writeRaw(t, map[string][]byte{taeList: {}})
		injected := errors.New("injected empty-list read failure")
		f.fs.readPath = taeList
		f.fs.readErr = injected
		require.ErrorIs(t, f.save(t.Context()), injected)
		for _, name := range manifestPublicationPaths {
			require.Zero(t, f.fs.writes[name], name)
		}
		require.Empty(t, f.fs.deletes)
		f.requireEmptyListStat(t)
	})

	t.Run("stat_error_is_not_empty", func(t *testing.T) {
		f := newEmptyManifestPublicationFixture(t)
		f.writeRaw(t, map[string][]byte{taeList: {}})
		injected := errors.New("injected empty-list stat failure")
		f.fs.statPath = taeList
		f.fs.statErr = injected
		require.ErrorIs(t, f.save(t.Context()), injected)
		for _, name := range manifestPublicationPaths {
			require.Zero(t, f.fs.writes[name], name)
		}
		require.Empty(t, f.fs.deletes)
		f.requireEmptyListStat(t)
	})

	for _, tc := range []struct {
		name         string
		emptyFixture bool
		existing     []byte
	}{
		{name: "empty_expected_rejects_nonempty", emptyFixture: true, existing: []byte("foreign nonempty")},
		{name: "nonempty_expected_rejects_empty", existing: []byte{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f *manifestPublicationFixture
			if tc.emptyFixture {
				f = newEmptyManifestPublicationFixture(t)
			} else {
				f = newManifestPublicationFixture(t)
			}
			f.writeRaw(t, map[string][]byte{taeList: tc.existing})
			require.Error(t, f.save(t.Context()))
			for _, name := range manifestPublicationPaths {
				require.Zero(t, f.fs.writes[name], name)
			}
			require.Empty(t, f.fs.deletes)
			f.requireState(t, map[string][]byte{taeList: tc.existing})
		})
	}

	t.Run("checksum_conflict_is_preserved", func(t *testing.T) {
		f := newEmptyManifestPublicationFixture(t)
		wrongChecksum := []byte("wrong existing checksum")
		f.writeRaw(t, map[string][]byte{
			taeList:             {},
			taeList + ".sha256": wrongChecksum,
		})
		require.Error(t, f.save(t.Context()))
		for _, name := range manifestPublicationPaths {
			require.Zero(t, f.fs.writes[name], name)
		}
		require.Empty(t, f.fs.deletes)
		f.requireEmptyListStat(t)
		f.requireState(t, map[string][]byte{taeList + ".sha256": wrongChecksum})
		_, err := f.base.StatFile(t.Context(), taeSum)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
	})

	t.Run("cancellation", func(t *testing.T) {
		f := newEmptyManifestPublicationFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, f.save(ctx), context.Canceled)
		for _, name := range manifestPublicationPaths {
			require.Zero(t, f.fs.writes[name], name)
			_, err := f.base.StatFile(t.Context(), name)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
		}
		require.Empty(t, f.fs.deletes)
	})

	t.Run("nonretryable_error", func(t *testing.T) {
		f := newEmptyManifestPublicationFixture(t)
		injected := errors.New("permanent empty-list tae_sum failure")
		f.fs.failPath = taeSum
		f.fs.failErr = injected
		require.ErrorIs(t, f.save(t.Context()), injected)
		require.ErrorIs(t, f.save(t.Context()), injected)
		require.Equal(t, 1, f.fs.writes[taeList])
		require.Equal(t, 1, f.fs.writes[taeList+".sha256"])
		require.Equal(t, 2, f.fs.writes[taeSum])
		require.Zero(t, f.fs.writes[taeSum+".sha256"])
		require.Empty(t, f.fs.deletes)
		f.requireEmptyListStat(t)
		_, err := f.base.StatFile(t.Context(), taeSum)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
	})
}

func TestManifestPublicationPartialFailureMatrix(t *testing.T) {
	for _, failedPath := range manifestPublicationPaths {
		t.Run(failedPath, func(t *testing.T) {
			f := newManifestPublicationFixture(t)
			injected := errors.New("injected write failure for " + failedPath)
			f.fs.failPath = failedPath
			f.fs.failErr = injected
			f.fs.failOnce = true

			require.ErrorIs(t, f.save(t.Context()), injected)
			require.NoError(t, f.save(t.Context()))
			f.requireComplete(t)
			requireManifestWriteCounts(t, f.fs, failedPath)
		})
	}
}

func TestManifestPublicationRejectsMismatchedExistingFiles(t *testing.T) {
	for _, mismatchedPath := range manifestPublicationPaths {
		t.Run(mismatchedPath, func(t *testing.T) {
			f := newManifestPublicationFixture(t)
			state := make(map[string][]byte)
			for _, name := range manifestPublicationPaths {
				if name == mismatchedPath {
					state[name] = []byte("mismatched existing bytes for " + name)
					break
				}
				state[name] = f.expected[name]
			}
			f.writeRaw(t, state)

			require.Error(t, f.save(t.Context()))
			for _, name := range manifestPublicationPaths {
				require.Zero(t, f.fs.writes[name], name)
			}
			require.Empty(t, f.fs.deletes)
			f.requireState(t, state)
			seenTarget := false
			for _, name := range manifestPublicationPaths {
				if name == mismatchedPath {
					seenTarget = true
					continue
				}
				if seenTarget {
					_, err := f.base.StatFile(t.Context(), name)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
				}
			}
		})
	}
}

func TestManifestPublicationPropagatesReadErrors(t *testing.T) {
	for _, readPath := range manifestPublicationPaths {
		t.Run(readPath, func(t *testing.T) {
			f := newManifestPublicationFixture(t)
			state := make(map[string][]byte)
			for _, name := range manifestPublicationPaths {
				if name == readPath {
					break
				}
				state[name] = f.expected[name]
			}
			f.writeRaw(t, state)
			injected := errors.New("injected read failure for " + readPath)
			f.fs.readPath = readPath
			f.fs.readErr = injected

			require.ErrorIs(t, f.save(t.Context()), injected)
			for _, name := range manifestPublicationPaths {
				require.Zero(t, f.fs.writes[name], name)
			}
			require.Empty(t, f.fs.deletes)
			f.requireState(t, state)
		})
	}
}

func TestManifestPublicationCancellation(t *testing.T) {
	f := newManifestPublicationFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, f.save(ctx), context.Canceled)
	for _, name := range manifestPublicationPaths {
		require.Zero(t, f.fs.writes[name], name)
		_, err := f.base.StatFile(t.Context(), name)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
	}
}

func TestManifestPublicationPropagatesNonRetryableError(t *testing.T) {
	f := newManifestPublicationFixture(t)
	injected := errors.New("permanent non-retryable tae_sum failure")
	f.fs.failPath = taeSum
	f.fs.failErr = injected

	require.ErrorIs(t, f.save(t.Context()), injected)
	require.ErrorIs(t, f.save(t.Context()), injected)
	require.Equal(t, 1, f.fs.writes[taeList])
	require.Equal(t, 1, f.fs.writes[taeList+".sha256"])
	require.Equal(t, 2, f.fs.writes[taeSum])
	require.Zero(t, f.fs.writes[taeSum+".sha256"])
	require.Empty(t, f.fs.deletes)
}

func TestManifestPublicationIndependentGenerationSafety(t *testing.T) {
	f := newManifestPublicationFixture(t)
	require.NoError(t, f.save(t.Context()))
	foreign := map[string][]byte{
		"other-generation":             []byte("retained generation"),
		"other-generation.sha256":      []byte("retained checksum"),
		"other-generation-unrelated":   []byte("also retained"),
		"other-generation/retained.ta": []byte("nested retained bytes"),
	}
	f.writeRaw(t, foreign)
	f.fs.writes = make(map[string]int)

	otherFiles := []*taeFile{{
		path:     "different-object",
		size:     9,
		checksum: []byte{0xff},
		needCopy: true,
		ts:       types.BuildTS(2, 0),
	}}
	require.Error(t, saveTaeFilesList(
		t.Context(), f.fs, otherFiles, f.backupTime, "2-0", f.typ,
	))
	for _, name := range manifestPublicationPaths {
		require.Zero(t, f.fs.writes[name], name)
	}
	require.Empty(t, f.fs.deletes)
	f.requireState(t, f.expected)
	f.requireState(t, foreign)
}
