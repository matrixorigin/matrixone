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

package tables

import (
	"runtime"
	"testing"
	"weak"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
)

type nopScheduler struct{ tasks.TaskScheduler }

func (nopScheduler) ScheduleScopedFn(*tasks.Context, tasks.TaskType, *model.ID, func() error) (tasks.Task, error) {
	return nil, nil
}

// The first version of an object entry has the transaction that created the
// object. An object must not keep it after the next version.
func TestObjectReleasesOldMeta(t *testing.T) {
	table := catalog.MockTableEntryWithDB(catalog.MockDBEntryWithAccInfo(0, 1), 1)
	oid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&oid, true, false, false)
	rt := &dbutils.Runtime{Scheduler: nopScheduler{}}
	obj, old := func() (*baseObject, weak.Pointer[catalog.ObjectEntry]) {
		meta := catalog.MockObjectEntry(table, stats, false, nil, types.BuildTS(1, 0))
		obj := newBaseObject(nil, meta, rt)
		obj.initAppendMVCC(meta)
		obj.UpdateMeta(meta.Clone())
		return obj, weak.Make(meta)
	}()
	for range 3 {
		runtime.GC()
	}
	require.Nil(t, old.Value())
	require.Same(t, obj.meta.Load(), obj.appendMVCC.GetMeta())
	runtime.KeepAlive(obj)
	runtime.KeepAlive(table)
}
