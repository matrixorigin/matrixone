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

// publishLocalFile takes ownership of the closed stage, including on failure.
// After publication another writer can reuse the name, even if directory sync fails.
func publishLocalFile(staged, dst, name string, replace bool) (bool, error) {
	parent := filepath.Dir(dst)
	if err := ensureLocalDir(parent); err != nil {
		_ = os.Remove(staged)
		return false, err
	}
	// A searchable, writable directory need not be readable. Publish first,
	// then report any failure to open or sync the directory for durability.
	var err error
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
	return true, syncLocalDir(parent)
}

// ensureLocalDir creates missing ancestors durably without opening an existing
// directory. A create must not require directory read permission until sync.
func ensureLocalDir(path string) error {
	_, err := os.Stat(path + string(os.PathSeparator))
	if !os.IsNotExist(err) {
		return err
	}
	parent := filepath.Dir(path)
	if parent == path {
		return err
	}
	if err := ensureLocalDir(parent); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0755); err != nil {
		if !os.IsExist(err) {
			return err
		}
		// Another creator may have installed the directory in the meantime.
		_, err = os.Stat(path + string(os.PathSeparator))
		return err
	}
	return syncLocalDir(parent)
}

// The handle belongs to this sync operation, not to the file service.
func syncLocalDir(path string) error {
	dir, err := os.Open(path + string(os.PathSeparator))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// removeLocalFiles removes the files that exist. It goes on after an error. Each
// directory is synced once, after the last of its files.
func removeLocalFiles(paths ...string) error {
	var errs []error
	dirs := make(map[string]struct{}, 1)
	for _, path := range paths {
		if err := os.Remove(path); err == nil {
			dirs[filepath.Dir(path)] = struct{}{}
		} else if !os.IsNotExist(err) {
			errs = append(errs, err)
		}
	}
	for dir := range dirs {
		if err := syncLocalDir(dir); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
