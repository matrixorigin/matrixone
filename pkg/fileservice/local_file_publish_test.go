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
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestPublishLocalFileTransfersStagingName(t *testing.T) {
	root := t.TempDir()
	staged, dst := filepath.Join(root, ".tmp.test"), filepath.Join(root, "nested", "object")
	require.NoError(t, os.WriteFile(staged, []byte("winner"), 0600))
	published, err := publishLocalFile(staged, dst, "nested/object", false)
	require.NoError(t, err)
	require.True(t, published)
	// On either path the caller has no staging cleanup left after success.
	require.NoFileExists(t, staged)

	require.NoError(t, os.WriteFile(staged, []byte("next writer"), 0600))
	removeUnpublishedLocalFile(staged, &published)
	nextPublished, err := publishLocalFile(staged, dst, "nested/object", false)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists), "%v", err)
	require.False(t, nextPublished)
	got, err := os.ReadFile(staged)
	require.NoError(t, err)
	require.Equal(t, "next writer", string(got))
	removeUnpublishedLocalFile(staged, &nextPublished)
	require.NoFileExists(t, staged)
	got, err = os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, "winner", string(got))
}

func TestLocalFileLinkCleanup(t *testing.T) {
	setup := func(t *testing.T) (string, string) {
		root := t.TempDir()
		staged := filepath.Join(root, ".tmp.test")
		require.NoError(t, os.WriteFile(staged, []byte("winner"), 0600))
		return staged, filepath.Join(root, "file")
	}

	t.Run("reclaim last link after destination deletion", func(t *testing.T) {
		staged, dst := setup(t)
		calls := 0
		err := linkLocalFile(staged, dst, func(path string) error {
			require.Equal(t, staged, path)
			calls++
			if calls == 1 {
				got, err := os.ReadFile(dst)
				require.NoError(t, err)
				require.Equal(t, "winner", string(got))
				require.NoError(t, os.Remove(dst))
				return syscall.EIO
			}
			return os.Remove(path)
		})
		require.NoError(t, err)
		require.Equal(t, 2, calls)
		require.NoFileExists(t, dst)
		require.NoFileExists(t, staged)
	})

	t.Run("lost unlink response and reused name", func(t *testing.T) {
		staged, dst := setup(t)
		calls := 0
		err := linkLocalFile(staged, dst, func(path string) error {
			calls++
			if calls == 2 {
				// The retry succeeded but the writer did not get the response.
				require.NoError(t, os.Remove(path))
				require.NoError(t, os.WriteFile(path, []byte("next writer"), 0600))
			}
			return syscall.EIO
		})
		require.NoError(t, err)
		require.Equal(t, 2, calls)
		got, err := os.ReadFile(staged)
		require.NoError(t, err)
		require.Equal(t, "next writer", string(got))
		got, err = os.ReadFile(dst)
		require.NoError(t, err)
		require.Equal(t, "winner", string(got))
	})

	t.Run("persistent failure is bounded and does not undo publication", func(t *testing.T) {
		staged, dst := setup(t)
		calls := 0
		err := linkLocalFile(staged, dst, func(string) error {
			calls++
			return syscall.EACCES
		})
		require.NoError(t, err)
		require.Equal(t, 3, calls)
		require.FileExists(t, staged)
		got, err := os.ReadFile(dst)
		require.NoError(t, err)
		require.Equal(t, "winner", string(got))
	})
}

func TestCreateLocalFileWithoutExclusiveRename(t *testing.T) {
	for _, reason := range []error{syscall.EINVAL, syscall.ENOSYS, syscall.EOPNOTSUPP} {
		t.Run(reason.Error(), func(t *testing.T) {
			root := t.TempDir()
			staged, dst := filepath.Join(root, ".tmp.test"), filepath.Join(root, "file")
			unsupported := func(string, string) error { return reason }
			require.NoError(t, os.WriteFile(staged, []byte("winner"), 0600))
			require.NoError(t, createLocalFile(staged, dst, unsupported))
			require.NoFileExists(t, staged)

			require.NoError(t, os.WriteFile(staged, []byte("loser"), 0600))
			err := createLocalFile(staged, dst, unsupported)
			require.True(t, os.IsExist(err), "%v", err)
			got, err := os.ReadFile(dst)
			require.NoError(t, err)
			require.Equal(t, "winner", string(got))
			// The failed caller still owns its staging file.
			got, err = os.ReadFile(staged)
			require.NoError(t, err)
			require.Equal(t, "loser", string(got))
		})
	}
	for _, reason := range []error{syscall.EIO, syscall.EACCES, syscall.EEXIST} {
		t.Run(reason.Error(), func(t *testing.T) {
			root := t.TempDir()
			staged, dst := filepath.Join(root, ".tmp.test"), filepath.Join(root, "file")
			require.NoError(t, os.WriteFile(staged, []byte("data"), 0600))
			err := createLocalFile(staged, dst, func(string, string) error { return reason })
			require.ErrorIs(t, err, reason)
			require.NoFileExists(t, dst)
			require.FileExists(t, staged)
		})
	}
}
