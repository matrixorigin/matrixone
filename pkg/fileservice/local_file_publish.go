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
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

// Check early so a known duplicate does not consume a caller's input stream.
// Publication below makes the final decision if writers overlap.
func checkLocalFileAbsent(dst, name string) error {
	_, err := os.Lstat(dst)
	switch {
	case err == nil:
		return moerr.NewFileAlreadyExistsNoCtx(name)
	case os.IsNotExist(err):
		return nil
	default:
		return err
	}
}

// publishLocalFile installs a complete, closed staging file. A directory sync
// error occurs after publication, so the caller no longer owns the staging name.
func publishLocalFile(staged, dst, name string, replace bool) (bool, error) {
	dir, err := openLocalDir(filepath.Dir(dst))
	if err != nil {
		return false, err
	}
	defer dir.Close()
	if replace {
		if err := os.Rename(staged, dst); err != nil {
			return false, err
		}
	} else if err := createLocalFile(staged, dst, renameLocalFileNoReplace); err != nil {
		if os.IsExist(err) {
			return false, moerr.NewFileAlreadyExistsNoCtx(name)
		}
		return false, err
	}
	return true, dir.Sync()
}

func createLocalFile(staged, dst string, renameNoReplace func(string, string) error) error {
	err := renameNoReplace(staged, dst)
	if err == nil {
		return nil
	}
	// Linux NFS rejects nonzero rename flags with EINVAL. Only fall back
	// on unsupported operations, never on an ambiguous I/O failure.
	if err != syscall.EINVAL && !errors.Is(err, errors.ErrUnsupported) {
		return &os.LinkError{Op: "atomic rename without replacement", Old: staged, New: dst, Err: err}
	}
	return linkLocalFile(staged, dst, os.Remove)
}

// Only the hard-link fallback needs a second name removed. Keep the original
// inode pinned until cleanup ends, even if dst is concurrently deleted.
func linkLocalFile(staged, dst string, remove func(string) error) error {
	f, err := os.Open(staged)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := os.Link(staged, dst); err != nil {
		return err
	}

	// Publication succeeded. Finish cleanup here, never in a deferred or
	// background path that could outlive this writer's ownership.
	if err := removeStagingLink(f, remove); err != nil {
		logutil.Warn("fileservice: published local file but could not remove staging link",
			zap.String("staged", staged), zap.Error(err))
	}
	return nil
}

func removeStagingLink(f *os.File, remove func(string) error) error {
	if err := remove(f.Name()); err == nil || os.IsNotExist(err) {
		return nil
	}
	original, err := f.Stat()
	if err != nil {
		return err
	}
	for range 2 {
		// A failed unlink may have taken effect. CreateTemp cannot
		// replace a live name, but another writer can reuse a freed one.
		current, statErr := os.Lstat(f.Name())
		if os.IsNotExist(statErr) {
			return nil
		}
		if statErr != nil {
			return statErr
		}
		if !os.SameFile(original, current) {
			return nil
		}
		if err = remove(f.Name()); err == nil || os.IsNotExist(err) {
			return nil
		}
	}
	return err
}

// Once published, a reused staging name might belong to another writer.
func removeUnpublishedLocalFile(staged string, published *bool) {
	if !*published {
		_ = os.Remove(staged)
	}
}

// openLocalDir creates missing ancestors durably. The caller owns the handle,
// so syncing a recreated directory never uses a descriptor for its former inode.
func openLocalDir(path string) (*os.File, error) {
	dir, err := os.Open(path + string(os.PathSeparator))
	if !os.IsNotExist(err) {
		return dir, err
	}
	parent := filepath.Dir(path)
	if parent == path {
		return nil, err
	}
	p, err := openLocalDir(parent)
	if err != nil {
		return nil, err
	}
	defer p.Close()
	if err := os.Mkdir(path, 0755); err != nil && !os.IsExist(err) {
		return nil, err
	}
	if err := p.Sync(); err != nil {
		return nil, err
	}
	return os.Open(path + string(os.PathSeparator))
}

func ensureLocalDir(path string) error {
	dir, err := openLocalDir(path)
	if err != nil {
		return err
	}
	return dir.Close()
}

func removeLocalFile(path string) error {
	if err := os.Remove(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
