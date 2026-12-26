// Copyright 2021-2024 Matrix Origin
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

package multi_update

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type spillTxn struct{ client.TxnOperator }

func (*spillTxn) Txn() txn.TxnMeta { return txn.TxnMeta{ID: []byte("spill")} }

type spillRelation struct {
	engine.Relation
	id             uint64
	raw, persisted int
	fail           error
}

func (r *spillRelation) GetTableID(context.Context) uint64 { return r.id }
func (*spillRelation) GetEngineType() engine.EngineType    { return engine.Disttae }
func (r *spillRelation) Delete(_ context.Context, b *batch.Batch, _ string) error {
	if b.Attrs[0] == catalog.Row_ID {
		r.raw += b.RowCount()
	} else {
		for i := 0; i < b.RowCount(); i++ {
			s := objectio.ObjectStats(b.Vecs[0].GetBytesAt(i))
			r.persisted += int(s.Rows())
		}
	}
	return r.fail
}

func spillTestOperator(t *testing.T, fs bool) (*MultiUpdate, *process.Process, []*spillRelation) {
	_, ctrl, proc := prepareTestCtx(t, fs)
	proc.Base.TxnOperator = &spillTxn{}
	op := NewArgument()
	op.Engine = prepareTestEng(ctrl, false)
	op.MultiUpdateCtx = prepareTestDeleteMultiUpdateCtx(true, true)
	op.AppendChild(colexec.NewMockOperator())
	for i, c := range op.MultiUpdateCtx {
		c.TableDef.TblId = uint64(100 + i)
	}
	require.NoError(t, op.Prepare(proc))
	rels := make([]*spillRelation, len(op.MultiUpdateCtx))
	for i, c := range op.MultiUpdateCtx {
		rels[i] = &spillRelation{id: c.TableDef.TblId}
		op.ctr.updateCtxInfos[c.TableDef.Name].Source = rels[i]
	}
	t.Cleanup(func() {
		op.Free(proc, false, nil)
		op.Release()
		proc.GetFileService().Close(proc.Ctx)
		proc.Base.TxnOperator = nil
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	return op, proc, rels
}

func TestDeleteSpillThreshold(t *testing.T) {
	op, p, rels := spillTestOperator(t, true)
	bats, rows := prepareTestDeleteBatchs(p.Mp(), 3, true, true)
	defer func() {
		for _, b := range bats {
			b.Clean(p.Mp())
		}
	}()
	// One duplicate across the boundary and one within the spill.
	ids := vector.MustFixedColWithTypeCheck[types.Rowid](bats[1].Vecs[0])
	ids[0] = vector.MustFixedColWithTypeCheck[types.Rowid](bats[0].Vecs[0])[0]
	ids[1] = ids[0]
	bats[1].Vecs[2].GetNulls().Add(3)
	op.ctr.deleteBytes = DeleteWriteS3Threshold - uint64(bats[0].Size()) - 1
	require.NoError(t, op.updateOneBatch(p, op.OpAnalyzer, bats[0]))
	require.Nil(t, op.ctr.deleteWriters)
	require.NoError(t, op.updateOneBatch(p, op.OpAnalyzer, bats[1]))
	require.Len(t, op.ctr.deleteWriters, 3)
	require.NoError(t, op.updateOneBatch(p, op.OpAnalyzer, bats[2]))
	for range 2 {
		_, err := op.Call(p)
		require.NoError(t, err)
	}
	require.Equal(t, rows, op.GetAffectedRows())
	for i, r := range rels {
		expected := int(rows)
		if i == 1 {
			expected--
		}
		require.Equal(t, bats[0].RowCount(), r.raw)
		require.Equal(t, expected-r.raw, r.persisted)
	}
	op.Reset(p, false, nil)
	require.Zero(t, op.ctr.deleteBytes)
	require.Nil(t, op.ctr.deleteWriters)
}

func TestDeleteSpillWorkspace(t *testing.T) {
	op, p, _ := spillTestOperator(t, false)
	bats, _ := prepareTestDeleteBatchs(p.Mp(), 1, false, false)
	b := bats[0]
	defer b.Clean(p.Mp())
	op.ctr.deleteBytes = DeleteWriteS3Threshold - uint64(b.Size())
	// Classify by the resolved relation even if the plan carries a stale ID.
	op.MultiUpdateCtx[0].TableDef.TblId = 200
	op.delegated = true
	require.False(t, op.spillDeleteBatch(p, b, 0))
	op.delegated = false
	op.IsRemote = true
	require.False(t, op.spillDeleteBatch(p, b, 0))
	op.IsRemote = false
	op.MultiUpdateCtx[1].InsertCols = []int{1}
	require.False(t, op.spillDeleteBatch(p, b, 0))
	op.MultiUpdateCtx[1].InsertCols = nil
	require.True(t, op.spillDeleteBatch(p, b, 0))
	rows := vector.MustFixedColWithTypeCheck[types.Rowid](b.Vecs[0])
	last := &rows[len(rows)-1]
	last.SetSegment(colexec.TxnWorkspaceSegment)
	require.False(t, op.spillDeleteBatch(p, b, 0))
	last.SetSegment(types.Segmentid{3})
	server := colexec.MustGetServer(p.GetService())
	server.PutCnSegment(p.GetTxnOperator().Txn().ID, 100, last.BorrowSegmentID(), colexec.TxnWorkspaceUnCommitType)
	require.False(t, op.spillDeleteBatch(p, b, 0))
	require.True(t, op.spillDeleteBatch(p, b, 1))
}

type failingDeleteWriter struct {
	owned                                    bool
	writeErr, syncErr, metadataErr, closeErr error
	discardErr                               error
	closed, discarded                        int
}

func (w *failingDeleteWriter) WriteOwned(context.Context, *batch.Batch) (bool, error) {
	return w.owned, w.writeErr
}
func (w *failingDeleteWriter) Sync(context.Context) ([]objectio.ObjectStats, error) {
	return []objectio.ObjectStats{{}}, w.syncErr
}
func (w *failingDeleteWriter) FillBlockInfoBat() (*batch.Batch, error) {
	return &batch.Batch{Attrs: []string{catalog.ObjectMeta_ObjectStats}}, w.metadataErr
}
func (w *failingDeleteWriter) Close() error { w.closed++; return w.closeErr }
func (w *failingDeleteWriter) Discard(ctx context.Context) error {
	w.discarded++
	return errors.Join(ctx.Err(), w.discardErr)
}

func TestDeleteSpillOwnership(t *testing.T) {
	failure := errors.New("spill failure")
	for _, stage := range []string{"write", "sync", "metadata", "publish", "close", "reset"} {
		t.Run(stage, func(t *testing.T) {
			op, p, rels := spillTestOperator(t, false)
			first, second := &failingDeleteWriter{}, &failingDeleteWriter{}
			op.ctr.deleteWriters = []deleteWriter{first, second}
			switch stage {
			case "write":
				first.owned, first.writeErr = true, failure
				op.ctr.deleteBuf[0] = batch.NewWithSize(0)
				require.ErrorIs(t, op.writeDeleteBatch(p, op.OpAnalyzer, 0, op.ctr.deleteBuf[0]), failure)
				require.Nil(t, op.ctr.deleteBuf[0])
			case "sync":
				second.syncErr = failure
			case "metadata":
				second.metadataErr = failure
			case "publish":
				rels[1].fail = failure
			case "close":
				first.closeErr = failure
			case "reset":
				ctx, cancel := context.WithCancel(p.Ctx)
				cancel()
				p.Ctx = ctx
			}
			if stage != "write" && stage != "reset" {
				_, err := op.Call(p)
				require.ErrorIs(t, err, failure)
				require.Equal(t, 1, first.closed)
				require.Zero(t, first.discarded)
				require.Nil(t, op.ctr.deleteWriters)
			}
			op.Reset(p, true, failure)
			if stage == "write" || stage == "reset" {
				require.Equal(t, 1, first.discarded)
			}
			require.Equal(t, 1, second.discarded)
		})
	}
}

func TestDeleteSpillLimit(t *testing.T) {
	op, p, rels := spillTestOperator(t, true)
	bats, _ := prepareTestDeleteBatchs(p.Mp(), 1, true, true)
	defer bats[0].Clean(p.Mp())
	child := limit.NewArgument().WithLimit(plan.MakePlan2Uint64ConstExprWithType(128))
	child.AppendChild(colexec.NewMockOperator().WithBatchs(bats))
	defer child.Release()
	defer child.Free(p, false, nil)
	require.NoError(t, child.Prepare(p))
	op.SetChild(child, 0)
	op.ctr.deleteBytes = DeleteWriteS3Threshold
	result, err := op.Call(p)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Equal(t, 128, result.Batch.RowCount())
	require.EqualValues(t, 128, op.GetAffectedRows())
	for _, rel := range rels {
		require.Equal(t, 128, rel.persisted)
	}
	require.Nil(t, op.ctr.deleteWriters)
}

type emptyStopChild struct{ *colexec.MockOperator }

func (c *emptyStopChild) Call(proc *process.Process) (vm.CallResult, error) {
	r, err := c.MockOperator.Call(proc)
	r.Status = vm.ExecStop
	return r, err
}

func TestDeleteSpillEmptyStop(t *testing.T) {
	op, p, _ := spillTestOperator(t, false)
	failure := errors.New("terminal sync failed")
	writer := &failingDeleteWriter{syncErr: failure}
	op.ctr.deleteWriters = []deleteWriter{writer}
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{batch.EmptyBatch, batch.EmptyBatch})
	op.SetChild(child, 0)
	_, err := op.Call(p)
	require.NoError(t, err)
	require.NotNil(t, op.ctr.deleteWriters)
	op.SetChild(&emptyStopChild{child}, 0)
	_, err = op.Call(p)
	require.ErrorIs(t, err, failure)
	require.Equal(t, 1, writer.discarded)
	require.Nil(t, op.ctr.deleteWriters)
}

type failedDeleteChild struct {
	*colexec.MockOperator
	err error
}

func (c *failedDeleteChild) Call(*process.Process) (vm.CallResult, error) {
	return vm.CancelResult, c.err
}

func TestDeleteSpillChildError(t *testing.T) {
	stop := new(moerr.PipelineStop)
	cleanupErr := errors.New("discard failed")
	for _, tc := range []struct {
		name                 string
		childErr, discardErr error
	}{
		{"stop", stop, nil},
		{"wrapped stop", fmt.Errorf("child: %w", stop), nil},
		{"stop with cleanup failure", stop, cleanupErr},
		{"execution failure", errors.New("child failed"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op, p, _ := spillTestOperator(t, false)
			w := &failingDeleteWriter{discardErr: tc.discardErr}
			op.ctr.deleteWriters = []deleteWriter{w}
			op.SetChild(&failedDeleteChild{colexec.NewMockOperator(), tc.childErr}, 0)
			_, err := vm.Exec(op, p)
			if tc.discardErr == nil {
				require.Equal(t, moerr.PipelineStopCause(tc.childErr), moerr.PipelineStopCause(err))
				require.Same(t, tc.childErr, err)
			} else {
				require.ErrorIs(t, err, tc.childErr)
				require.ErrorIs(t, err, tc.discardErr)
				require.Nil(t, moerr.PipelineStopCause(err))
			}
			require.Nil(t, op.ctr.deleteWriters)
			op.Reset(p, true, err)
			require.Equal(t, 1, w.discarded)
			require.Zero(t, w.closed)
		})
	}
}
