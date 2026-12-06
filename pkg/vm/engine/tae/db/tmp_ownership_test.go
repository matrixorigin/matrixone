// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package db

import (
	"context"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/stretchr/testify/require"
)

func TestBorrowedTmpSurvivesDBClose(t *testing.T) {
	ctx := context.Background()
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	ioutil.Start("")
	t.Cleanup(func() { ioutil.Stop("") })
	tmp, err := fileservice.NewTestTmpFileService("TMP", t.TempDir(), 10*time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { tmp.Close(ctx) })
	seen := make(chan struct{}, 1)
	app, err := tmp.GetOrCreateApp(&fileservice.AppConfig{
		Name: "borrowed",
		GCFn: func(string, fileservice.FileService) (bool, error) {
			select {
			case seen <- struct{}{}:
			default:
			}
			return false, nil
		},
	})
	require.NoError(t, err)
	dir := t.TempDir()
	opts := &options.Options{TmpFs: tmp}
	lock, err := createDBLock(dir)
	require.NoError(t, err)
	defer func() {
		if lock != nil {
			_ = lock.Close()
		}
	}()
	_, err = Open(ctx, dir, opts)
	require.Error(t, err)
	require.NoError(t, lock.Close())
	lock = nil
	instance, err := Open(ctx, dir, opts)
	require.NoError(t, err)
	require.NoError(t, instance.Close())
	instance, err = Open(ctx, dir, opts)
	require.NoError(t, err)
	require.NoError(t, instance.Close())
	require.NoError(t, app.Write(ctx, fileservice.IOVector{
		FilePath: "probe", Entries: []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}))
	select {
	case <-seen:
	case <-time.After(5 * time.Second):
		t.Fatal("DB.Close stopped its caller's TMP GC")
	}
}

func TestOwnedTmpOnFailedOpenAndRestart(t *testing.T) {
	defer leaktest.AfterTest(t)()
	ctx := context.Background()
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	ioutil.Start("")
	defer ioutil.Stop("")
	dir := t.TempDir()
	opts := &options.Options{}
	lock, err := createDBLock(dir)
	require.NoError(t, err)
	defer func() {
		if lock != nil {
			_ = lock.Close()
		}
	}()
	failed, err := Open(ctx, dir, opts)
	require.Error(t, err)
	require.NotNil(t, failed)
	require.NotNil(t, failed.ownedTmpFS)
	require.Nil(t, opts.TmpFs)
	require.NoError(t, lock.Close())
	lock = nil

	first, err := Open(ctx, dir, opts)
	require.NoError(t, err)
	require.Same(t, opts, first.Opts)
	require.NotNil(t, opts.Clock)
	require.NotNil(t, opts.Fs)
	defer func() {
		if first != nil {
			_ = first.Close()
		}
	}()
	firstTmp := first.Runtime.TmpFS
	reusable := first.Opts
	require.Nil(t, reusable.TmpFs)
	require.NoError(t, first.Close())
	first = nil
	second, err := Open(ctx, dir, reusable)
	require.NoError(t, err)
	defer func() {
		if second != nil {
			_ = second.Close()
		}
	}()
	require.NotSame(t, firstTmp, second.Runtime.TmpFS)
	require.Nil(t, second.Opts.TmpFs)
	require.NoError(t, second.Runtime.TmpFS.Write(ctx, fileservice.IOVector{
		FilePath: "restart-probe", Entries: []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}))
	require.NoError(t, second.Close())
	second = nil
}
