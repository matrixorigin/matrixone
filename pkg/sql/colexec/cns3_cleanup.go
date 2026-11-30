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

package colexec

import (
	"context"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"go.uber.org/zap"
)

const (
	// FileService.ParsePath rejects '#', including in local SQL export paths.
	spillCleanupDirPrefix = "#cn-spill-cleanup-"
	spillCleanupInterval  = 10 * time.Second
	spillCleanupPageSize  = 64
	// An empty marker's execute bit distinguishes it from files created
	// through SQL exports, including paths that reach the same directory.
	spillMarkerMode = 0o500
)

type cnSpillCleanup struct {
	shared fileservice.FileService
	dir    string

	mu         sync.Mutex
	pending    []string
	generation uint64
	marking    int
	blocked    atomic.Bool
}

// StartCNS3Cleanup retries abandoned spills using markers on the CN metadata
// disk. The shared store is available to SQL exporters and cannot authorize
// deletion of object files.
func (srv *Server) StartCNS3Cleanup(st *stopper.Stopper, serviceID string, local, shared fileservice.FileService) error {
	cleanup := &cnSpillCleanup{shared: shared}
	if local, ok := local.(interface{ RootPath() string }); ok {
		cleanup.dir = filepath.Join(local.RootPath(), spillCleanupDirPrefix+url.PathEscape(serviceID))
		// Reserve the private path before starting the SQL listeners.
		if err := cleanup.makeLocalDir(); errors.Is(err, os.ErrExist) {
			cleanup.blocked.Store(true)
		} else if err != nil {
			logutil.Warn("failed to reserve CN spill cleanup directory", zap.Error(err))
		}
	}
	if err := st.RunNamedTask("cn-spill-cleanup", cleanup.run); err != nil {
		return err
	}
	srv.spillCleanup = cleanup
	return nil
}

// WithCNS3SpillCleanup stops new uploads while abandoned spill objects await
// deletion so the cleanup backlog cannot fill the CN metadata disk.
func WithCNS3SpillCleanup(serviceID string) ioutil.SinkerOption {
	srv := GetServer(serviceID)
	if srv == nil || srv.spillCleanup == nil {
		return ioutil.WithSpillCleanup(nil, nil)
	}
	return ioutil.WithSpillCleanup(srv.spillCleanup.checkSpill, srv.spillCleanup.remember)
}

func (c *cnSpillCleanup) checkSpill() error {
	if c.blocked.Load() {
		return moerr.NewInvalidStateNoCtx("CN spill cleanup is waiting for shared storage or local metadata")
	}
	return nil
}

// FlushCNS3Cleanup retries the in-memory fallback after pipeline owners stop.
func (srv *Server) FlushCNS3Cleanup() error {
	if srv == nil || srv.spillCleanup == nil {
		return nil
	}
	ctx, cancel := context.WithTimeoutCause(context.Background(), spillCleanupInterval, moerr.CauseCleanUpUselessFiles)
	defer cancel()
	return srv.spillCleanup.retryPending(ctx)
}

func (c *cnSpillCleanup) remember(fs fileservice.FileService, stats []objectio.ObjectStats) error {
	if services, ok := fs.(*fileservice.FileServices); ok {
		var err error
		if fs, err = fileservice.Get[fileservice.FileService](services, services.Name()); err != nil {
			return err
		}
	}
	if fs == nil || !reflect.ValueOf(fs).Comparable() || fs != c.shared {
		return moerr.NewInternalErrorNoCtx("cannot defer spill cleanup for a different file service")
	}

	names := make([]string, len(stats))
	for i := range stats {
		names[i] = stats[i].ObjectName().String()
	}
	if len(names) == 0 {
		return nil
	}
	c.mu.Lock()
	c.generation++
	c.marking++
	c.blocked.Store(true)
	c.mu.Unlock()
	ctx, cancel := context.WithTimeoutCause(context.Background(), spillCleanupInterval, moerr.CauseCleanUpUselessFiles)
	err := c.storeLocal(ctx, names)
	cancel()
	c.mu.Lock()
	c.marking--
	if err != nil {
		c.pending = append(c.pending, names...)
	}
	c.mu.Unlock()
	if err != nil {
		logutil.Warn("CN retained unpublished spill keys in memory", zap.Int("objects", len(names)), zap.Error(err))
	}
	return nil
}

func (c *cnSpillCleanup) storeLocal(ctx context.Context, names []string) error {
	if len(names) == 0 {
		return nil
	}
	if c.dir == "" {
		return moerr.NewInternalErrorNoCtx("CN spill cleanup has no local metadata directory")
	}
	if err := c.makeLocalDir(); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	root, err := c.openLocal()
	if err != nil {
		return err
	}
	defer root.Close()
	for _, name := range names {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if !validSpillObjectName(name) {
			return moerr.NewInternalErrorNoCtx("invalid unpublished spill name")
		}
		f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, spillMarkerMode)
		if errors.Is(err, os.ErrExist) {
			info, statErr := root.Lstat(name)
			if statErr == nil && isSpillMarker(info) {
				f, err = root.Open(name)
			}
		} else if err == nil {
			// The execute bit is part of the marker format. A restrictive
			// umask can mask it at creation time.
			if err := f.Chmod(spillMarkerMode); err != nil {
				return errors.Join(err, f.Close(), root.Remove(name))
			}
		}
		if err != nil {
			return err
		}
		if err := errors.Join(f.Sync(), f.Close()); err != nil {
			return err
		}
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
		return err
	}
	parent, err := os.Open(filepath.Dir(c.dir))
	if err != nil {
		return err
	}
	return errors.Join(parent.Sync(), parent.Close())
}

func (c *cnSpillCleanup) makeLocalDir() error {
	if err := os.Mkdir(c.dir, 0o700); err != nil {
		return err
	}
	if err := os.Chmod(c.dir, 0o700); err != nil {
		return errors.Join(err, os.Remove(c.dir))
	}
	return nil
}

func (c *cnSpillCleanup) openLocal() (*os.Root, error) {
	info, err := os.Lstat(c.dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		return nil, moerr.NewInternalErrorNoCtx("invalid CN spill cleanup directory")
	}
	return os.OpenRoot(c.dir)
}

func (c *cnSpillCleanup) retryPending(ctx context.Context) (err error) {
	c.mu.Lock()
	pending := c.pending
	c.pending = nil
	c.mu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	failed := pending[:0]
	defer func() {
		c.mu.Lock()
		c.pending = append(c.pending, failed...)
		c.pending = append(c.pending, pending...)
		c.mu.Unlock()
	}()

	storeCtx, cancel := context.WithTimeoutCause(ctx, spillCleanupInterval, moerr.CauseCleanUpUselessFiles)
	storeErr := c.storeLocal(storeCtx, pending)
	cancel()
	if storeErr == nil {
		pending = nil
		return nil
	}
	for len(pending) > 0 {
		if ctx.Err() != nil {
			return errors.Join(err, context.Cause(ctx))
		}
		name := pending[0]
		pending[0] = ""
		pending = pending[1:]
		if deleteErr := c.deleteObject(ctx, name); deleteErr != nil {
			failed = append(failed, name)
			if err == nil {
				err = errors.Join(storeErr, deleteErr)
			}
		}
	}
	return err
}

func (c *cnSpillCleanup) run(ctx context.Context) {
	ticker := time.NewTicker(spillCleanupInterval)
	defer ticker.Stop()
	for {
		if err := c.replay(ctx); err != nil && ctx.Err() == nil {
			logutil.Warn("CN spill keys retained for retry", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *cnSpillCleanup) replay(ctx context.Context) error {
	c.mu.Lock()
	generation, marking := c.generation, c.marking
	c.mu.Unlock()
	err := c.retryPending(ctx)
	if c.sweepLocal(ctx) && marking == 0 {
		c.mu.Lock()
		// A writer may have added a marker after the scan reached its slot.
		if generation == c.generation && len(c.pending) == 0 {
			c.blocked.Store(false)
		}
		c.mu.Unlock()
	}
	return err
}

func (c *cnSpillCleanup) sweepLocal(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	if c.dir == "" {
		return true
	}
	root, err := c.openLocal()
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	if err != nil {
		logutil.Warn("failed to open CN spill cleanup directory", zap.Error(err))
		return false
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		logutil.Warn("failed to open CN spill cleanup directory", zap.Error(err))
		return false
	}
	defer dir.Close()
	drained := true
	for ctx.Err() == nil {
		entries, err := dir.ReadDir(spillCleanupPageSize)
		for _, entry := range entries {
			if ctx.Err() != nil {
				return false
			}
			name := entry.Name()
			if !validSpillObjectName(name) {
				continue
			}
			info, statErr := entry.Info()
			if statErr != nil {
				drained = drained && errors.Is(statErr, os.ErrNotExist)
				continue
			}
			if !isSpillMarker(info) {
				continue
			}
			deleteErr := c.deleteObject(ctx, name)
			if deleteErr == nil {
				deleteErr = root.Remove(name)
				if errors.Is(deleteErr, os.ErrNotExist) {
					continue
				}
			}
			if deleteErr != nil {
				drained = false
				logutil.Warn("CN spill marker retained for retry", zap.String("object", name), zap.Error(deleteErr))
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				logutil.Warn("failed to list CN spill markers", zap.Error(err))
				return false
			}
			return drained
		}
	}
	return false
}

func (c *cnSpillCleanup) deleteObject(ctx context.Context, name string) error {
	ctx, cancel := context.WithTimeoutCause(ctx, spillCleanupInterval, moerr.CauseCleanUpUselessFiles)
	defer cancel()
	return c.shared.Delete(fileservice.WithHDFSOperationDeadline(ctx), name)
}

func isSpillMarker(info os.FileInfo) bool {
	return info.Mode().IsRegular() && info.Mode().Perm() == spillMarkerMode && info.Size() == 0
}

func validSpillObjectName(name string) bool {
	if len(name) != objectio.NameStringLen || name[36] != '_' || uuid.Validate(name[:36]) != nil {
		return false
	}
	_, err := strconv.ParseUint(name[37:], 10, 16)
	return err == nil
}
