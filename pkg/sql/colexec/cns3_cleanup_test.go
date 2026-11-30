// Copyright 2021 Matrix Origin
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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/stretchr/testify/require"
)

const (
	firstSpillKey  = "00000000-0000-4000-8000-000000000001_00000"
	secondSpillKey = "00000000-0000-4000-8000-000000000002_00000"
	thirdSpillKey  = "00000000-0000-4000-8000-000000000003_00000"
)

type spillCleanupPartialDeleteFS struct {
	fileservice.FileService
	failed       string
	beforeDelete func(context.Context, string)
}

func (fs *spillCleanupPartialDeleteFS) Delete(ctx context.Context, paths ...string) error {
	for _, path := range paths {
		if fs.beforeDelete != nil {
			fs.beforeDelete(ctx, path)
		}
		if path == fs.failed {
			return errors.New("injected delete failure")
		}
	}
	return fs.FileService.Delete(ctx, paths...)
}

func TestCNSpillCleanupReplaysOnlyPrivateLocalMarkers(t *testing.T) {
	ctx := t.Context()
	base, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { base.Close(context.Background()) })
	for _, key := range []string{firstSpillKey, secondSpillKey, thirdSpillKey} {
		require.NoError(t, base.Write(ctx, fileservice.IOVector{
			FilePath: key,
			Entries:  []fileservice.IOEntry{{Size: 1, Data: []byte{1}}},
		}))
	}
	sharedRecord := "cn-spill-cleanup/00000000-0000-4000-8000-000000000004.names"
	require.NoError(t, base.Write(ctx, fileservice.IOVector{
		FilePath: sharedRecord,
		Entries:  []fileservice.IOEntry{{Size: int64(len(secondSpillKey)), Data: []byte(secondSpillKey)}},
	}))
	dir := filepath.Join(t.TempDir(), spillCleanupDirPrefix+"cn1")
	cleanup := &cnSpillCleanup{shared: base, dir: dir}
	require.NoError(t, cleanup.storeLocal(ctx, []string{firstSpillKey}))
	_, _, err = fileservice.GetForETL(ctx, nil, filepath.Join(dir, thirdSpillKey))
	require.Error(t, err, "SQL file paths cannot address the marker directory")
	// A restrictive umask can remove write permission from an export, but
	// cannot give an exported file an execute bit.
	require.NoError(t, os.WriteFile(filepath.Join(dir, thirdSpillKey), nil, 0o400))

	replacement := &cnSpillCleanup{shared: base, dir: dir}
	replacement.sweepLocal(ctx)
	_, err = base.StatFile(ctx, firstSpillKey)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	for _, key := range []string{secondSpillKey, thirdSpillKey, sharedRecord} {
		_, err = base.StatFile(ctx, key)
		require.NoError(t, err)
	}
	_, err = os.Stat(filepath.Join(dir, firstSpillKey))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCNSpillCleanupContinuesPastFailedPendingMarker(t *testing.T) {
	ctx := t.Context()
	base, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { base.Close(context.Background()) })
	fs := &spillCleanupPartialDeleteFS{FileService: base, failed: firstSpillKey}
	for _, key := range []string{firstSpillKey, secondSpillKey, thirdSpillKey} {
		require.NoError(t, base.Write(ctx, fileservice.IOVector{
			FilePath: key,
			Entries:  []fileservice.IOEntry{{Size: 1, Data: []byte{1}}},
		}))
	}
	cleanup := &cnSpillCleanup{shared: fs, pending: []string{firstSpillKey, secondSpillKey}}
	cleanup.blocked.Store(true)
	require.ErrorContains(t, cleanup.retryPending(ctx), "injected delete failure")
	require.Error(t, cleanup.checkSpill())
	require.Equal(t, []string{firstSpillKey}, cleanup.pending)
	_, err = base.StatFile(ctx, secondSpillKey)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))

	cleanup.dir = filepath.Join(t.TempDir(), spillCleanupDirPrefix+"cn1")
	require.NoError(t, cleanup.storeLocal(ctx, []string{firstSpillKey, thirdSpillKey}))
	cleanup.sweepLocal(ctx)
	_, err = base.StatFile(ctx, thirdSpillKey)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	_, err = base.StatFile(ctx, firstSpillKey)
	require.NoError(t, err)
	require.NoError(t, cleanup.retryPending(ctx))
	require.Empty(t, cleanup.pending)
	require.Error(t, cleanup.checkSpill(), "the durable marker still owns a failed deletion")
	fs.failed = ""
	require.NoError(t, cleanup.replay(ctx))
	require.NoError(t, cleanup.checkSpill())
}

func TestCNSpillCleanupKeepsGateClosedDuringConcurrentHandoff(t *testing.T) {
	ctx := t.Context()
	base, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { base.Close(context.Background()) })
	started := make(chan struct{})
	release := make(chan struct{})
	guard, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	fs := &spillCleanupPartialDeleteFS{FileService: base, beforeDelete: func(ctx context.Context, name string) {
		if name == firstSpillKey {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}}
	cleanup := &cnSpillCleanup{shared: fs, dir: filepath.Join(t.TempDir(), spillCleanupDirPrefix+"cn1")}
	cleanup.blocked.Store(true)
	require.NoError(t, cleanup.storeLocal(ctx, []string{firstSpillKey}))
	finished := make(chan error, 1)
	go func() { finished <- cleanup.replay(guard) }()
	select {
	case <-started:
	case <-guard.Done():
		t.Fatal("replay did not start deleting the original marker")
	}
	var stats objectio.ObjectStats
	segment := objectio.Segmentid(uuid.MustParse(secondSpillKey[:36]))
	require.NoError(t, objectio.SetObjectStatsObjectName(&stats, objectio.BuildObjectName(&segment, 0)))
	require.NoError(t, cleanup.remember(fs, []objectio.ObjectStats{stats}))
	close(release)
	select {
	case err := <-finished:
		require.NoError(t, err)
	case <-guard.Done():
		t.Fatal("replay did not return")
	}
	fs.beforeDelete = nil
	require.Error(t, cleanup.checkSpill(), "a stale scan cannot reopen admission")
	require.NoError(t, cleanup.replay(ctx))
	require.NoError(t, cleanup.checkSpill())
}
