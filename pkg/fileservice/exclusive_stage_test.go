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

func TestExclusiveStageCleanup(t *testing.T) {
	unsupported := func(string, string) error { return syscall.EOPNOTSUPP }
	stage := func(t *testing.T, dir string) string {
		t.Helper()
		f, err := claimExclusiveStage(dir, "dst", 0, 2)
		require.NoError(t, err)
		_, err = f.WriteString("winner")
		require.NoError(t, err)
		require.NoError(t, f.Close())
		return f.Name()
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
		require.NoError(t, publishExclusive(src, dst, "dst"))
		require.NoFileExists(t, src)
		for _, rename := range []func(string, string) error{renameNoReplace, unsupported} {
			require.Equal(t, src, stage(t, dir))
			require.NoError(t, os.WriteFile(src, []byte("loser"), 0600))
			err := publishExclusiveWith(src, dst, "dst", rename, os.Remove)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists), "%v", err)
			require.Equal(t, "winner", read(t, dst))
			require.NoFileExists(t, src)
		}
	})

	t.Run("ambiguous rename never tries a link", func(t *testing.T) {
		dir := t.TempDir()
		src, dst := stage(t, dir), filepath.Join(dir, "dst")
		err := publishExclusiveWith(src, dst, "dst", func(string, string) error { return syscall.EIO }, os.Remove)
		require.ErrorIs(t, err, syscall.EIO)
		require.NoFileExists(t, dst)
		require.NoFileExists(t, src)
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
		require.Equal(t, "new writer", read(t, src))
	})

	t.Run("disjoint from flock reclamation", func(t *testing.T) {
		dir := t.TempDir()
		src := stage(t, dir)
		// A 4.2 writer may reclaim an unlocked numeric slot before publication.
		require.NoFileExists(t, filepath.Join(dir, ".tmp.mo+0.mofstemp"))
		require.Equal(t, "winner", read(t, src))
	})

	t.Run("skip destination and occupied slots", func(t *testing.T) {
		dir := t.TempDir()
		other := stage(t, dir)
		dst := exclusiveStagePrefix + "1.mofstemp"
		f, err := claimExclusiveStage(dir, dst, 0, 2)
		require.Error(t, err)
		require.Nil(t, f)
		require.NoFileExists(t, filepath.Join(dir, dst))
		require.Equal(t, "winner", read(t, other))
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
		require.NoFileExists(t, src)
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
		require.Equal(t, "other", read(t, src))
	})

	t.Run("persistent failure bounds retained names across reopen", func(t *testing.T) {
		dir := t.TempDir()
		dst := filepath.Join(dir, "dst")
		retained := make([]string, 0, 2)
		for range 2 {
			src := stage(t, dir)
			calls := 0
			err := publishExclusiveWith(src, dst, "dst", unsupported, func(string) error {
				calls++
				return syscall.EACCES
			})
			require.NoError(t, err)
			require.Equal(t, 3, calls)
			require.Equal(t, "winner", read(t, dst))
			require.NoError(t, os.Remove(dst))
			retained = append(retained, src)
		}
		// No in-process registry: another opener sees both occupied names.
		f, err := claimExclusiveStage(dir, "dst", 1, 2)
		require.ErrorContains(t, err, "no free exclusive staging slot")
		require.Nil(t, f)
		for _, path := range retained {
			require.Equal(t, "winner", read(t, path))
		}
		require.NoError(t, os.Remove(retained[0]))
		require.Equal(t, retained[0], stage(t, dir))
	})
}
