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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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

// publishLocalFile takes ownership of staged on entry. The result reports
// publication separately from errors syncing the parent directory.
func publishLocalFile(staged, dst, name string, replace bool) (bool, error) {
	dir, err := openLocalDir(filepath.Dir(dst))
	if err != nil {
		_ = os.Remove(staged)
		return false, err
	}
	defer dir.Close()
	if replace {
		err = os.Rename(staged, dst)
		if err != nil {
			_ = os.Remove(staged)
		}
	} else {
		err = publishExclusive(staged, dst, name)
	}
	if err != nil {
		return false, err
	}
	return true, dir.Sync()
}

func discardUnpublishedStage(f *os.File, owned *bool) {
	if *owned {
		_ = os.Remove(f.Name())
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
