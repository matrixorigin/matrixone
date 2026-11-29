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

package datalink

import (
	"context"
	"crypto/sha256"
	"runtime"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"golang.org/x/sync/semaphore"
)

type sourceBudget struct {
	slots *semaphore.Weighted
	refs  int
}

var readBudget = struct {
	sync.Mutex
	blocking   *semaphore.Weighted
	responsive *semaphore.Weighted
	perSource  int64
	sources    map[[32]byte]*sourceBudget
}{
	blocking:   semaphore.NewWeighted(int64(2 * runtime.GOMAXPROCS(0))),
	responsive: semaphore.NewWeighted(int64(2 * runtime.GOMAXPROCS(0))),
	perSource:  int64(runtime.GOMAXPROCS(0)),
	sources:    make(map[[32]byte]*sourceBudget),
}

// AcquireRead bounds outstanding reads, including canceled reads still being
// cleaned up. Context-responsive and potentially blocking providers have
// separate budgets, and each source has its own share. Keys contain no secrets.
func (d Datalink) AcquireRead(ctx context.Context, fs fileservice.FileService) (func(), error) {
	path, err := d.parsedPath()
	if err != nil {
		return nil, err
	}
	source := strings.ToLower(path.Service) + "\x00" + strings.Join(path.ServiceArguments, "\x00")
	if path.Service == "" {
		source = path.File
	}
	global := readBudget.blocking
	if fileservice.SQLReadUsesContext(fs, path) {
		global = readBudget.responsive
		source = "\x01" + source
	} else {
		source = "\x00" + source
	}
	key := sha256.Sum256([]byte(source))
	readBudget.Lock()
	entry := readBudget.sources[key]
	if entry == nil {
		entry = &sourceBudget{slots: semaphore.NewWeighted(readBudget.perSource)}
		readBudget.sources[key] = entry
	}
	entry.refs++
	readBudget.Unlock()
	releaseRef := func() {
		readBudget.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(readBudget.sources, key)
		}
		readBudget.Unlock()
	}
	if err := entry.slots.Acquire(ctx, 1); err != nil {
		releaseRef()
		return nil, err
	}
	if err := global.Acquire(ctx, 1); err != nil {
		entry.slots.Release(1)
		releaseRef()
		return nil, err
	}
	return func() {
		global.Release(1)
		entry.slots.Release(1)
		releaseRef()
	}, nil
}
