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
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"syscall"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"
)

// '+' is invalid in logical file paths. Reserve a namespace for unpublished
// writes without excluding user files such as .tmp.csv from explicit dot globs.
const localStagePrefix = ".tmp.mo+"

// A crash or an unlink failure can leave a staging link. Bound the number
// of names and reclaim them on demand, never by age.
const exclusiveStageSlots = 4096

type localStage struct {
	file *os.File
	// Keep the lock and inode alive across the writer's checked Close and publication.
	guard *os.File
}

func newLocalStage(dir string, replace bool) (*localStage, error) {
	if replace {
		f, err := os.CreateTemp(dir, localStagePrefix+"replace-*.mofstemp")
		if err != nil {
			return nil, err
		}
		return &localStage{file: f}, nil
	}
	return claimExclusiveStage(dir, rand.IntN(exclusiveStageSlots), exclusiveStageSlots)
}

func claimExclusiveStage(dir string, start, slots int) (*localStage, error) {
	if dir == "" {
		dir = os.TempDir()
	}
	// Odd strides visit distinct slots in the power-of-two pool.
	step := rand.IntN(slots) | 1
	var cleanupErr error
	for i := range min(slots, 64) {
		path := filepath.Join(dir, localStagePrefix+strconv.Itoa((start+i*step)%slots)+".mofstemp")
		guard, err := claimStageSlot(path, unix.Flock)
		if os.IsExist(err) {
			continue
		}
		if err != nil {
			if pe, ok := err.(*os.PathError); ok && pe.Op == "remove" {
				cleanupErr = err
				continue
			}
			return nil, err
		}
		if guard == nil {
			continue
		}
		f, err := os.OpenFile(guard.Name(), os.O_RDWR|unix.O_NOFOLLOW, 0)
		if err != nil {
			guard.Close()
			return nil, err
		}
		return &localStage{file: f, guard: guard}, nil
	}
	if cleanupErr != nil {
		return nil, cleanupErr
	}
	return nil, moerr.NewInternalErrorNoCtxf("fileservice: no free exclusive staging slot found in %q", dir)
}

type stageFlock func(fd, how int) error

func claimStageSlot(path string, flock stageFlock) (*os.File, error) {
	const create = os.O_CREATE | os.O_EXCL
	f, err := lockStage(path, create, flock)
	if os.IsExist(err) {
		f, err = lockStage(path, 0, flock)
		if err == nil && f != nil {
			// Never truncate an orphan: it may still alias a published file.
			err = os.Remove(path)
			f.Close()
			if err != nil {
				return nil, err
			}
			f, err = lockStage(path, create, flock)
		}
	}
	if errors.Is(err, errors.ErrUnsupported) || errors.Is(err, unix.ENOLCK) || errors.Is(err, unix.ENOSYS) {
		// Without a lock we cannot prove abandonment. Use a disjoint,
		// create-only slot even if another client can acquire locks.
		return os.OpenFile(path+".nolock.mofstemp", os.O_RDWR|create, 0600)
	}
	return f, err
}

// A nil file without error means another writer won. Check identity after
// locking: a reclaimer may have unlinked the name between open and flock.
func lockStage(path string, flags int, flock stageFlock) (*os.File, error) {
	f, err := os.OpenFile(path, flags|os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0600)
	// An occupied slot may disappear or be private to another writer.
	// Only a reopen can skip it. Creation errors belong to this writer.
	if flags == 0 && (os.IsNotExist(err) || os.IsPermission(err)) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, nil
		}
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	current, err := os.Lstat(path)
	if os.IsNotExist(err) || (err == nil && (!info.Mode().IsRegular() || !os.SameFile(info, current))) {
		f.Close()
		return nil, nil
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func publishExclusiveWith(f *os.File, dst, logical string, rename func(string, string) error, remove func(string) error) error {
	staged := f.Name()
	err := rename(staged, dst)
	if err == nil {
		return nil
	}
	// Some mounts support hard links but not exclusive rename. Never retry
	// an ambiguous I/O failure using another publication primitive.
	if err == syscall.EINVAL || errors.Is(err, errors.ErrUnsupported) {
		err = os.Link(staged, dst)
	} else {
		err = &os.LinkError{Op: "rename without replacement", Old: staged, New: dst, Err: err}
	}
	if cleanupErr := removeStageLink(f, remove); cleanupErr != nil {
		logutil.Warn("fileservice: could not remove exclusive staging link",
			zap.String("staged", staged), zap.Error(cleanupErr))
	}
	if os.IsExist(err) {
		return moerr.NewFileAlreadyExistsNoCtx(logical)
	}
	return err
}

func removeStageLink(f *os.File, remove func(string) error) error {
	original, err := f.Stat()
	if err != nil {
		return err
	}
	for range 3 {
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
