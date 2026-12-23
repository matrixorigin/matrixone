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

package jobs

import (
	"context"
	"math/rand"
	"slices"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"go.uber.org/zap"
)

type flushObjTask struct {
	*tasks.BaseTask
	data      *containers.Batch
	meta      *catalog.ObjectEntry
	fs        fileservice.FileService
	name      objectio.ObjectName
	blocks    []objectio.BlockObject
	schemaVer uint32
	seqnums   []uint16
	stat      objectio.ObjectStats
	attempted bool

	createAt    time.Time
	partentTask string

	mu      sync.Mutex
	cancel  context.CancelFunc
	running sync.WaitGroup
}

func NewFlushObjTask(
	ctx *tasks.Context,
	schemaVer uint32,
	seqnums []uint16,
	fs fileservice.FileService,
	meta *catalog.ObjectEntry,
	data *containers.Batch,
	parentTask string,
) *flushObjTask {

	if meta.IsTombstone {
		// [data rowId, pk, tombstone rowId, commitTS]
		// remove the `tombstone rowId`
		seqnums = append(seqnums[:2], seqnums[3:]...)
		delete(data.Nameidx, data.Attrs[2])
		data.Attrs = append(data.Attrs[:2], data.Attrs[3:]...)

		data.Vecs[2].Close()
		data.Vecs = append(data.Vecs[:2], data.Vecs[3:]...)
	}

	task := &flushObjTask{
		schemaVer:   schemaVer,
		seqnums:     seqnums,
		data:        data,
		meta:        meta,
		fs:          fs,
		createAt:    time.Now(),
		partentTask: parentTask,
	}
	task.BaseTask = tasks.NewBaseTask(task, tasks.IOTask, ctx)
	return task
}

func (task *flushObjTask) Scope() *common.ID { return task.meta.AsCommonID() }

func (task *flushObjTask) Execute(ctx context.Context) (err error) {
	task.mu.Lock()
	data := task.data
	if data == nil {
		task.mu.Unlock()
		return nil
	}
	task.data = nil
	ctx, cancel := context.WithCancel(ctx)
	task.cancel = cancel
	task.running.Add(1)
	task.mu.Unlock()
	defer task.running.Done()
	defer cancel()
	defer func() {
		if data != nil {
			data.Close()
		}
	}()

	if v := ctx.Value(TestFlushBailoutPos1{}); v != nil {
		time.Sleep(time.Duration(rand.Intn(200)) * time.Millisecond)
	}
	waitT := time.Since(task.createAt)
	seg := task.meta.ID().Segment()
	name := objectio.BuildObjectName(seg, 0)
	task.name = name
	cnBatch := containers.ToCNBatch(data)
	arena := objectio.GetArena(objectio.ArenaSmall)
	defer func() {
		arena.Reset()
		objectio.PutArena(arena)
	}()
	writer, err := ioutil.NewBlockWriterWithArena(
		task.fs,
		name,
		task.schemaVer,
		task.seqnums,
		task.meta.IsTombstone,
		arena,
	)
	if err != nil {
		return err
	}
	writer.SetAppendable()

	if task.meta.IsTombstone {
		writer.SetPrimaryKeyWithType(
			uint16(objectio.TombstonePrimaryKeyIdx),
			index.HBF,
			index.ObjectPrefixFn,
			index.BlockPrefixFn,
		)
	} else {
		if task.meta.GetSchema().HasPK() {
			writer.SetPrimaryKey(uint16(task.meta.GetSchema().GetSingleSortKeyIdx()))
		} else if task.meta.GetSchema().HasSortKey() {
			writer.SetSortKey(uint16(task.meta.GetSchema().GetSingleSortKeyIdx()))
		}
		if task.meta.GetSchema().HasFakePK() {
			writer.SetFakePK(uint16(task.meta.GetSchema().GetPrimaryKey().Idx))
		}
	}

	if err = ctx.Err(); err != nil {
		return err
	}
	dataRows := cnBatch.RowCount()
	inst := time.Now()
	err = writeFlushBatch(writer, cnBatch, task.meta.GetSchema(), task.seqnums)
	if err != nil {
		return err
	}
	data.Close()
	data = nil
	copyT := time.Since(inst)
	inst = time.Now()
	if err = ctx.Err(); err != nil {
		return err
	}
	task.attempted = true
	if tables.ClaimFirstSnapshot(task.meta.GetObjectData()) {
		ctx = fileservice.WithSnapshotWrite(ctx, name.String())
	}
	task.blocks, _, err = writer.Sync(ctx)
	if err != nil {
		return err
	}
	ioT := time.Since(inst)
	if time.Since(task.createAt) > SlowFlushIOTask {
		logutil.Info(
			"[FLUSH-SLOW-OBJ]",
			zap.String("task", task.partentTask),
			common.AnyField("obj", task.meta.ID().ShortStringEx()),
			common.AnyField("wait", waitT),
			common.AnyField("copy", copyT),
			common.AnyField("io", ioT),
			common.AnyField("data-rows", dataRows),
		)
	}
	task.stat = writer.Stats()
	return err
}

func (task *flushObjTask) release() {
	if task == nil {
		return
	}
	task.mu.Lock()
	data := task.data
	task.data = nil
	cancel := task.cancel
	task.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if data != nil {
		// Only pending data can be released here; running tasks own their data.
		data.Close()
	}
}

// Old CTAS could persist a nullable ANY column for a NULL-only window.
// Its WAL rows cannot be drained by rejecting every flush, even after DROP.
// Only materialize proven NULLs from such a column. Never reinterpret a
// value, a key, or an untyped vector from a concrete schema. The writer
// rejects any unresolved type left over. Both flush outputs use this path.
func writeFlushBatch(writer *ioutil.BlockWriter, src *batch.Batch, schema *catalog.Schema, seqnums []uint16) error {
	out := src
	for i, v := range src.Vecs {
		if v.GetType().Oid != types.T_any || !v.AllNull() || i >= len(seqnums) {
			continue
		}
		idx, ok := schema.SeqnumMap[seqnums[i]]
		if !ok {
			continue
		}
		col := schema.ColDefs[idx]
		if col.Type.Oid != types.T_any || col.Primary || col.SortKey || col.Hidden {
			continue
		}
		if out == src {
			out = &batch.Batch{Vecs: slices.Clone(src.Vecs), Attrs: src.Attrs}
			out.SetRowCount(src.RowCount())
		}
		nulls := vector.NewVec(types.T_text.ToType())
		defer nulls.Free(common.DefaultAllocator)
		if err := vector.AppendMultiBytes(nulls, nil, true, v.Length(), common.DefaultAllocator); err != nil {
			return err
		}
		out.Vecs[i] = nulls
	}
	_, err := writer.WriteBatch(out)
	return err
}
