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
	"context"
	"sync"
	"testing"
	"time"

	"iter"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type errorListFileService struct {
	name      string
	listErr   error
	entryName string
	withEntry bool
}

func (e *errorListFileService) Name() string { return e.name }
func (e *errorListFileService) Write(ctx context.Context, vector IOVector) error {
	return nil
}
func (e *errorListFileService) Read(ctx context.Context, vector *IOVector) error {
	return nil
}
func (e *errorListFileService) ReadCache(ctx context.Context, vector *IOVector) error {
	return nil
}
func (e *errorListFileService) List(ctx context.Context, dirPath string) iter.Seq2[*DirEntry, error] {
	return func(yield func(*DirEntry, error) bool) {
		var entry *DirEntry
		if e.withEntry {
			entry = &DirEntry{Name: e.entryName}
		}
		yield(entry, e.listErr)
	}
}
func (e *errorListFileService) Delete(ctx context.Context, filePaths ...string) error {
	return nil
}
func (e *errorListFileService) StatFile(ctx context.Context, filePath string) (*DirEntry, error) {
	return nil, nil
}
func (e *errorListFileService) PrefetchFile(ctx context.Context, filePath string) error {
	return nil
}
func (e *errorListFileService) Cost() *CostAttr { return nil }
func (e *errorListFileService) Close(ctx context.Context) {
}

func TestTmpFileServiceGCHandlesNilEntry(t *testing.T) {
	fs := &TmpFileService{
		FileService: &errorListFileService{
			name:    "tmp",
			listErr: moerr.NewInternalErrorNoCtx("list failed"),
		},
		apps: make(map[string]*AppFS),
	}
	appConfig := &AppConfig{
		Name: "app",
		GCFn: func(filePath string, fs FileService) (bool, error) {
			return false, nil
		},
	}
	app := &AppFS{
		tmpFS:     fs,
		appConfig: appConfig,
	}
	fs.apps[appConfig.Name] = app

	require.NotPanics(t, func() {
		fs.gc(context.Background())
		fs.init()
	})
}

func TestTmpSingletonCloseDoesNotWaitForGCConstructor(t *testing.T) {
	ctx := context.Background()
	tmpServiceMu.Lock()
	previous := tmpService
	tmpService = nil
	tmpServiceMu.Unlock()
	if previous != nil {
		previous.Close(ctx)
	}
	root := t.TempDir()
	fs, err := NewTmpFileService("TMP", root, time.Millisecond)
	require.NoError(t, err)
	proceed, finish, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var proceedOnce, finishOnce, startClose sync.Once
	startCloser := func() {
		startClose.Do(func() {
			go func() {
				fs.Close(ctx)
				close(done)
			}()
		})
	}
	t.Cleanup(func() {
		startCloser()
		assert.Eventually(t, fs.closed.Load, 5*time.Second, time.Millisecond)
		proceedOnce.Do(func() { close(proceed) })
		finishOnce.Do(func() { close(finish) })
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("temporary file service cleanup did not finish")
			return
		}
		tmpServiceMu.Lock()
		if tmpService == fs {
			tmpService = nil
		}
		tmpServiceMu.Unlock()
	})
	instances := make(chan *TmpFileService, 8)
	errs := make(chan error, 8)
	for i := 0; i < cap(instances); i++ {
		go func() {
			instance, err := NewTmpFileService("TMP", root, time.Millisecond)
			instances <- instance
			errs <- err
		}()
	}
	for i := 0; i < cap(instances); i++ {
		require.NoError(t, <-errs)
		require.Same(t, fs, <-instances)
	}

	entered := make(chan struct{})
	type constructorResult struct {
		fs  *TmpFileService
		err error
	}
	result := make(chan constructorResult, 1)
	var enteredOnce sync.Once
	app, err := fs.GetOrCreateApp(&AppConfig{
		Name: "constructor-during-gc",
		GCFn: func(string, FileService) (bool, error) {
			enteredOnce.Do(func() { close(entered) })
			<-proceed
			instance, err := NewTmpFileService("TMP", root, time.Millisecond)
			if err == nil {
				instance.Close(ctx)
			}
			select {
			case result <- constructorResult{fs: instance, err: err}:
			default:
			}
			<-finish
			return false, nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, app.Write(ctx, IOVector{
		FilePath: "probe", Entries: []IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("temporary file GC did not start")
	}
	startCloser()
	require.Eventually(t, fs.closed.Load, 5*time.Second, time.Millisecond)
	proceedOnce.Do(func() { close(proceed) })
	select {
	case result := <-result:
		require.NoError(t, result.err)
		require.Same(t, fs, result.fs, "a closing singleton must not be replaced while another holder may still reference it")
	case <-time.After(5 * time.Second):
		t.Fatal("GC callback could not return from construction and repeated Close")
	}
	select {
	case <-done:
		t.Fatal("first Close returned while the GC callback was still active")
	default:
	}
	finishOnce.Do(func() { close(finish) })
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("temporary file service did not close")
	}

	next, err := NewTmpFileService("TMP", root, time.Hour)
	require.NoError(t, err)
	require.Same(t, fs, next, "closed production singleton behavior remains stable")
	var callers sync.WaitGroup
	for i := 0; i < 8; i++ {
		callers.Add(1)
		go func() {
			defer callers.Done()
			fs.Close(ctx)
		}()
	}
	callers.Wait()
}

func TestTmpFileServiceGCHandlesErrorWithEntry(t *testing.T) {
	fs := &TmpFileService{
		FileService: &errorListFileService{
			name:      "tmp",
			listErr:   moerr.NewInternalErrorNoCtx("list failed"),
			entryName: "file",
			withEntry: true,
		},
		apps: make(map[string]*AppFS),
	}
	appConfig := &AppConfig{
		Name: "app",
		GCFn: func(filePath string, fs FileService) (bool, error) {
			return false, nil
		},
	}
	app := &AppFS{
		tmpFS:     fs,
		appConfig: appConfig,
	}
	fs.apps[appConfig.Name] = app

	require.NotPanics(t, func() {
		fs.gc(context.Background())
	})
}
