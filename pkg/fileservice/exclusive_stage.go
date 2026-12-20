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
	"strings"
	"syscall"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

// '+' is invalid in logical file paths. Reserve a namespace for unpublished
// writes without excluding user files such as .tmp.csv from explicit dot globs.
const localStagePrefix = ".tmp.mo+"

// 4.2 reclaims unlocked numeric slots under localStagePrefix. Create-only
// writers hold no flock, so their slots must be disjoint even before publish.
const exclusiveStagePrefix = localStagePrefix + "exclusive-"

// A link can survive a crash or persistent unlink errors. Limit the names
// that can own such a link, including across restarts and other processes
// using the root. Never reclaim a slot by age: it may be an active writer.
// Use both existing staging conventions so local and disk-object lists
// ignore these files. This bounds file count, not the size of a write.
const exclusiveStageSlots = 4096

func newExclusiveStage(dir, dst string) (*os.File, error) {
	return claimExclusiveStage(dir, filepath.Base(dst), rand.IntN(exclusiveStageSlots), exclusiveStageSlots)
}

func claimExclusiveStage(dir, base string, start, slots int) (*os.File, error) {
	if dir == "" {
		dir = os.TempDir()
	}
	// Bound filesystem calls under contention. An odd stride spreads probes
	// across the power-of-two namespace without retrying an occupied name.
	step := rand.IntN(slots) | 1
	for i := range min(slots, 64) {
		name := exclusiveStagePrefix + strconv.Itoa((start+i*step)%slots) + ".mofstemp"
		if strings.EqualFold(name, base) {
			continue
		}
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
		if !os.IsExist(err) {
			return f, err
		}
	}
	return nil, moerr.NewInternalErrorNoCtxf("fileservice: no free exclusive staging slot found in %q; check concurrent writes and retained temporary files", dir)
}

// publishExclusive takes ownership of the staged name on entry, including
// on failure. The caller must not unlink it again after a failed directory
// sync, a lost rename response, or another writer reusing the slot.
func publishExclusive(staged, dst, logical string) error {
	return publishExclusiveWith(staged, dst, logical, renameNoReplace, os.Remove)
}

func publishExclusiveWith(staged, dst, logical string, rename func(string, string) error, remove func(string) error) error {
	// Pin the inode through cleanup. A failed rename or unlink may already
	// have taken effect and freed the name for another writer.
	f, err := os.Open(staged)
	if err != nil {
		if !os.IsNotExist(err) {
			_ = remove(staged)
		}
		return err
	}
	defer f.Close()
	err = rename(staged, dst)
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
