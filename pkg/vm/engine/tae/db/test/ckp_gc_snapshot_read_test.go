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

package test

import (
	"context"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
)

type deleteHookFS struct {
	fileservice.FileService
	hook atomic.Pointer[func(files []string)]
}

func (fs *deleteHookFS) Delete(ctx context.Context, files ...string) error {
	if hook := fs.hook.Load(); hook != nil {
		(*hook)(files)
	}
	return fs.FileService.Delete(ctx, files...)
}

// While disk GC deletes the checkpoints that it merged, a snapshot read must not
// find them in the list of checkpoints.
func TestMergedCheckpointsAreNotListedWhenDeleted(t *testing.T) {
	ctx := context.Background()
	opts := config.WithQuickScanAndCKPOpts(nil)
	opts.GCCfg.GCMergeCount = 2
	fs := &deleteHookFS{FileService: objectio.TmpNewFileservice(ctx, path.Join(testutils.InitTestEnv(ModuleName, t), "data"))}
	opts.Fs = fs
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	runner := tae.BGCheckpointRunner

	var deleted, listed atomic.Int32
	hook := func(files []string) {
		current := runner.GetCheckpointMetaFiles()
		for _, file := range files {
			_, meta := ioutil.TryDecodeTSRangeFile(file)
			if !meta.IsMetadataFile() && !meta.IsCompactExt() {
				continue
			}
			deleted.Add(1)
			if _, ok := current[meta.GetName()]; ok {
				listed.Add(1)
			}
		}
	}
	fs.hook.Store(&hook)
	defer fs.hook.Store(nil)

	schema := catalog.MockSchemaAll(5, 2)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 200)
	defer bat.Close()
	bats := bat.Split(200)
	tae.CreateRelAndAppend(bats[0], true)
	next := 1
	require.Eventually(t, func() bool {
		if next < len(bats) {
			tae.DoAppend(bats[next])
			next++
		}
		return deleted.Load() > 0
	}, testutil.TestCheckpointTimeout, 20*time.Millisecond)
	require.Zero(t, listed.Load())
}
