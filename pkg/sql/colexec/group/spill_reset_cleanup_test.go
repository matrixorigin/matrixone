// Copyright 2024 Matrix Origin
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

package group

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type groupResetUnlinkFS struct {
	*fileservice.LocalETLFS
	blocked  bool
	attempts int
}

func (fs *groupResetUnlinkFS) RemoveFile(ctx context.Context, name string) error {
	fs.attempts++
	if fs.blocked {
		return errors.New("injected unlink failure")
	}
	return fs.LocalETLFS.RemoveFile(ctx, name)
}

func TestGroupResetFreeRetriesPendingSpillDelete(t *testing.T) {
	for _, mode := range []string{"group", "distinct"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			local, err := fileservice.NewLocalETLFS("spill", dir)
			require.NoError(t, err)
			t.Cleanup(func() { local.Close(context.Background()) })
			fs := &groupResetUnlinkFS{LocalETLFS: local, blocked: true}
			proc := testutil.NewProcess(t)
			t.Cleanup(proc.Free)
			budget := process.MustNewExecutionResourceBudget(64<<20, 64<<20)
			t.Cleanup(budget.Close)
			generation, err := budget.OpenGeneration(1)
			require.NoError(t, err)
			t.Cleanup(generation.Close)

			g := &Group{}
			g.ctr.mp = mpool.MustNewZero()
			g.ctr.budget = generation
			t.Cleanup(func() { g.Free(proc, true, nil) })
			bucket := &spillBucket{name: "group-bucket"}
			if mode == "distinct" {
				controller, err := newDistinctSpillController(&g.ctr)
				require.NoError(t, err)
				g.ctr.distinctSpill = controller
				bucket = controller.root[0]
			} else {
				g.ctr.spillBkts = append(g.ctr.spillBkts, bucket)
			}
			require.NoError(t, g.ctr.openSpillBucket(proc, fs, bucket))
			_, err = bucket.writer.Write([]byte("test spill"))
			require.NoError(t, err)
			require.NoError(t, bucket.flushWriter())
			charge := budget.SpillDiskUsed()
			require.Positive(t, charge)
			require.Equal(t, charge, generation.SpillDiskUsed())
			require.Positive(t, budget.SpillFDUsed())
			path := filepath.Join(dir, bucket.name)
			require.FileExists(t, path)

			g.Reset(proc, true, nil)
			require.Equal(t, 2, fs.attempts)
			require.FileExists(t, path)
			require.Equal(t, charge, budget.SpillDiskUsed())
			require.Equal(t, charge, generation.SpillDiskUsed())
			require.Zero(t, budget.SpillFDUsed())
			require.Zero(t, generation.SpillFDUsed())
			require.Nil(t, bucket.file)
			require.Nil(t, bucket.writer)
			require.Nil(t, bucket.diskToken)
			require.Nil(t, g.ctr.distinctSpill)
			require.Empty(t, g.ctr.spillBkts)

			// The generation can close after Reset; the still-live reservation
			// remains refundable by the final owner.
			generation.Close()
			fs.blocked = false
			g.Free(proc, true, nil)
			require.Equal(t, 3, fs.attempts)
			require.NoFileExists(t, path)
			require.Zero(t, budget.SpillDiskUsed())
			require.Zero(t, generation.SpillDiskUsed())
			g.Free(proc, true, nil)
			require.Equal(t, 3, fs.attempts)
		})
	}
}
