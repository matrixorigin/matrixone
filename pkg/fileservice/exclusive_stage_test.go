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
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestExclusiveStageCleanup(t *testing.T) {
	unsupported := func(string, string) error { return syscall.EOPNOTSUPP }
	stage := func(t *testing.T, dir string) *os.File {
		t.Helper()
		s, err := claimExclusiveStage(dir, 0, 1)
		require.NoError(t, err)
		t.Cleanup(func() { s.guard.Close() })
		_, err = s.file.WriteString("winner")
		require.NoError(t, err)
		require.NoError(t, s.file.Close())
		return s.guard
	}
	read := func(t *testing.T, path string) string {
		t.Helper()
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		return string(b)
	}

	t.Run("native publish and competing writer", func(t *testing.T) {
		dir := t.TempDir()
		dst := filepath.Join(dir, "dst")
		src := stage(t, dir)
		require.NoError(t, publishExclusiveWith(src, dst, "dst", renameNoReplace, os.Remove))
		require.NoFileExists(t, src.Name())
		for _, rename := range []func(string, string) error{renameNoReplace, unsupported} {
			src = stage(t, dir)
			require.NoError(t, os.WriteFile(src.Name(), []byte("loser"), 0600))
			err := publishExclusiveWith(src, dst, "dst", rename, os.Remove)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists), "%v", err)
			require.Equal(t, "winner", read(t, dst))
			require.NoFileExists(t, src.Name())
		}
	})

	t.Run("ambiguous rename never tries a link", func(t *testing.T) {
		dir := t.TempDir()
		src, dst := stage(t, dir), filepath.Join(dir, "dst")
		err := publishExclusiveWith(src, dst, "dst", func(string, string) error { return syscall.EIO }, os.Remove)
		require.ErrorIs(t, err, syscall.EIO)
		require.NoFileExists(t, dst)
		require.NoFileExists(t, src.Name())
	})

	t.Run("rename succeeded but reply lost", func(t *testing.T) {
		dir := t.TempDir()
		src, dst := stage(t, dir), filepath.Join(dir, "dst")
		err := publishExclusiveWith(src, dst, "dst", func(from, to string) error {
			require.NoError(t, os.Rename(from, to))
			require.NoError(t, os.WriteFile(from, []byte("new writer"), 0600))
			return syscall.EIO
		}, os.Remove)
		require.ErrorIs(t, err, syscall.EIO)
		require.Equal(t, "winner", read(t, dst))
		require.Equal(t, "new writer", read(t, src.Name()))
	})

	t.Run("reclaim after destination deletion", func(t *testing.T) {
		dir := t.TempDir()
		src, dst := stage(t, dir), filepath.Join(dir, "dst")
		calls := 0
		err := publishExclusiveWith(src, dst, "dst", unsupported, func(path string) error {
			calls++
			if calls == 1 {
				require.Equal(t, "winner", read(t, dst))
				require.NoError(t, os.Remove(dst))
				return syscall.EIO
			}
			return os.Remove(path)
		})
		require.NoError(t, err)
		require.Equal(t, 2, calls)
		require.NoFileExists(t, src.Name())
		require.NoFileExists(t, dst)
	})

	t.Run("lost reply and name reuse", func(t *testing.T) {
		dir := t.TempDir()
		src, dst := stage(t, dir), filepath.Join(dir, "dst")
		calls := 0
		err := publishExclusiveWith(src, dst, "dst", unsupported, func(path string) error {
			calls++
			require.NoError(t, os.Remove(path))
			require.NoError(t, os.WriteFile(path, []byte("other"), 0600))
			return syscall.EIO
		})
		require.NoError(t, err)
		require.Equal(t, "winner", read(t, dst))
		require.Equal(t, 1, calls)
		require.Equal(t, "other", read(t, src.Name()))
	})

	t.Run("reclaim a retained link without truncating its destination", func(t *testing.T) {
		dir := t.TempDir()
		dst := filepath.Join(dir, "dst")
		src := stage(t, dir)
		calls := 0
		err := publishExclusiveWith(src, dst, "dst", unsupported, func(string) error { calls++; return syscall.EACCES })
		require.NoError(t, err)
		require.Equal(t, 3, calls)
		require.NoError(t, src.Close())
		next, err := claimExclusiveStage(dir, 0, 1)
		require.NoError(t, err)
		defer next.discard()
		_, err = next.file.WriteString("next")
		require.NoError(t, err)
		require.Equal(t, "winner", read(t, dst))
	})
}

func TestExclusiveStagePermissions(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can bypass file permissions")
	}
	dir := t.TempDir()
	occupied := filepath.Join(dir, ".tmp.mo+0.mofstemp")
	require.NoError(t, os.WriteFile(occupied, []byte("other writer"), 0400))

	// With two slots the next probe must reach the free slot.
	s, err := claimExclusiveStage(dir, 0, 2)
	require.NoError(t, err)
	defer s.discard()
	require.NotEqual(t, occupied, s.file.Name())
	data, err := os.ReadFile(occupied)
	require.NoError(t, err)
	require.Equal(t, "other writer", string(data))

	// Failure to create a new file is a directory error, not contention.
	blocked := t.TempDir()
	require.NoError(t, os.Chmod(blocked, 0500))
	defer os.Chmod(blocked, 0700)
	_, err = claimExclusiveStage(blocked, 0, 2)
	require.ErrorIs(t, err, os.ErrPermission)
}

func TestExclusiveStageRestart(t *testing.T) {
	if dir := os.Getenv("MO_TEST_STAGE_DIR"); dir != "" {
		s, err := claimExclusiveStage(dir, 0, 1)
		require.NoError(t, err)
		_, err = s.file.WriteString("abandoned")
		require.NoError(t, err)
		os.Exit(0)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestExclusiveStageRestart$")
	cmd.Env = append(os.Environ(), "MO_TEST_STAGE_DIR="+dir)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	s, err := claimExclusiveStage(dir, 0, 1)
	require.NoError(t, err)
	defer s.discard()
	info, err := s.file.Stat()
	require.NoError(t, err)
	require.Zero(t, info.Size())
	_, err = s.file.WriteString("live")
	require.NoError(t, err)
	require.NoError(t, s.file.Close())
	_, err = claimExclusiveStage(dir, 0, 1)
	require.ErrorContains(t, err, "no free exclusive staging slot")
	dst := filepath.Join(dir, "dst")
	_, err = s.publish(dst, "dst")
	require.NoError(t, err)
	data, err := os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, "live", string(data))
}

func TestExclusiveStageWithoutFlock(t *testing.T) {
	for _, cause := range []error{syscall.EOPNOTSUPP, syscall.ENOLCK, syscall.EIO} {
		t.Run(cause.Error(), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "slot")
			lock := func(int, int) error { return cause }
			f, err := claimStageSlot(path, lock)
			if cause == syscall.EIO {
				require.ErrorIs(t, err, cause)
				return
			}
			require.NoError(t, err)
			_, err = f.WriteString("live")
			require.NoError(t, err)
			_, err = claimStageSlot(path, lock)
			require.ErrorIs(t, err, os.ErrExist)
			dst := path + ".published"
			require.NoError(t, publishExclusiveWith(f, dst, "dst", func(string, string) error { return syscall.EOPNOTSUPP }, os.Remove))
			require.NoError(t, f.Close())
			// The same lockless slot is reusable after successful publication.
			f, err = claimStageSlot(path, lock)
			require.NoError(t, err)
			defer f.Close()
			_, err = f.WriteString("next")
			require.NoError(t, err)
			next, err := claimStageSlot(path, syscall.Flock)
			require.NoError(t, err)
			defer next.Close()
			data, err := os.ReadFile(f.Name())
			require.NoError(t, err)
			require.Equal(t, "next", string(data))
			data, err = os.ReadFile(dst)
			require.NoError(t, err)
			require.Equal(t, "live", string(data))
		})
	}
}
