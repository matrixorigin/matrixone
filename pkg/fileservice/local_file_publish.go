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

// publish takes ownership of staged on entry. The result reports
// publication separately from errors syncing the parent directory.
func (s *localStage) publish(dst, name string) (bool, error) {
	staged := s.file.Name()
	s.file = nil
	dir, err := openLocalDir(filepath.Dir(dst))
	if err != nil {
		_ = os.Remove(staged)
		return false, err
	}
	defer dir.Close()
	if s.guard == nil {
		err = os.Rename(staged, dst)
		if err != nil {
			_ = os.Remove(staged)
		}
	} else {
		err = publishExclusiveWith(s.guard, dst, name, renameNoReplace, os.Remove)
	}
	if err != nil {
		return false, err
	}
	return true, dir.Sync()
}

func (s *localStage) discard() {
	if s.file != nil {
		_ = s.file.Close()
		_ = os.Remove(s.file.Name())
	}
	if s.guard != nil {
		_ = s.guard.Close()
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

// removeLocalFiles removes the files that exist. It goes on after an error. Each
// directory is synced once, after the last of its files.
func removeLocalFiles(paths ...string) error {
	errs := make([]error, 0, 2)
	dirs := make(map[string]struct{}, 1)
	for _, path := range paths {
		if err := os.Remove(path); err == nil {
			dirs[filepath.Dir(path)] = struct{}{}
		} else if !os.IsNotExist(err) {
			errs = append(errs, err)
		}
	}
	for path := range dirs {
		dir, err := os.Open(path)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		errs = append(errs, dir.Sync(), dir.Close())
	}
	return errors.Join(errs...)
}
