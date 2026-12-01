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

package table_function

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/datalink"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

type blockedChunksService struct {
	fileservice.ETLFileService
	started, release, closed chan struct{}
}

func (*blockedChunksService) Name() string { return "shared" }
func (s *blockedChunksService) Read(_ context.Context, vec *fileservice.IOVector) error {
	*vec.Entries[0].ReadCloserForRead = &chunksReader{closed: s.closed}
	close(s.started)
	<-s.release
	return nil
}

type chunksReader struct{ closed chan struct{} }

func (*chunksReader) Read([]byte) (int, error) { return 0, io.EOF }
func (r *chunksReader) Close() error           { close(r.closed); return nil }

func TestLoadFileChunksReturnsOnBlockedRead(t *testing.T) {
	service := &blockedChunksService{started: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{})}
	t.Cleanup(func() {
		select {
		case <-service.release:
		default:
			close(service.release)
		}
	})
	proc := testutil.NewProc(t)
	proc.Base.FileService = service
	proc.Base.SessionInfo.Account, proc.Base.SessionInfo.Role = "sys", "moadmin"
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	proc.Ctx = ctx
	tf := &TableFunction{Attrs: []string{"chunk_id", "offset", "data"}, Rets: loadFileChunksTestCols()}
	tf.ctr.retSchema = []types.Type{types.T_int64.ToType(), types.T_int64.ToType(), types.T_blob.ToType()}
	st := &loadFileChunksState{batch: tf.createResultBatch(), dl: datalink.Datalink{MoPath: "shared:object", Size: -1}, endOffset: 1, chunkSize: 1, initialized: true}
	defer st.free(tf, proc, false, nil)
	result := make(chan error, 1)
	go func() { _, err := st.call(tf, proc); result <- err }()
	<-service.started
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("chunk read did not return on cancellation")
	}
	close(service.release)
	select {
	case <-service.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("late chunk reader was not closed")
	}
}

func TestLoadFileChunks(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "test")
	err := os.WriteFile(filePath, []byte("abcdef"), 0o600)
	require.NoError(t, err)

	proc := testutil.NewProc(t)
	proc.Base.SessionInfo.Account = "sys"
	proc.Base.SessionInfo.Role = "moadmin"
	tf := &TableFunction{
		Attrs:    []string{"chunk_id", "offset", "data"},
		Rets:     loadFileChunksTestCols(),
		FuncName: "load_file_chunks",
		OperatorBase: vm.OperatorBase{
			OperatorInfo: vm.OperatorInfo{
				Idx:     0,
				IsFirst: false,
				IsLast:  false,
			},
		},
	}

	tf.Args = []*plan.Expr{
		{
			Typ: plan.Type{
				Id:    int32(types.T_varchar),
				Width: 256,
			},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_Sval{
						Sval: "file://" + filePath,
					},
				},
			},
		},
		{
			Typ: plan.Type{
				Id: int32(types.T_int64),
			},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{
						I64Val: 4,
					},
				},
			},
		},
	}

	retSchema := make([]types.Type, len(tf.Rets))
	for i := range tf.Rets {
		typ := tf.Rets[i].Typ
		retSchema[i] = types.New(types.T(typ.Id), typ.Width, typ.Scale)
	}
	tf.ctr.retSchema = retSchema

	tvfst, err := loadFileChunksPrepare(proc, tf)
	require.NoError(t, err)

	for i := range tf.ctr.executorsForArgs {
		tf.ctr.argVecs[i], err = tf.ctr.executorsForArgs[i].Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
	}

	err = tvfst.start(tf, proc, 0, nil)
	require.NoError(t, err)

	var ids []int64
	var offsets []int64
	var chunks []string
	for {
		res, err := tvfst.call(tf, proc)
		require.NoError(t, err)
		if res.Batch.IsDone() {
			break
		}
		bat := res.Batch
		for i := 0; i < bat.RowCount(); i++ {
			ids = append(ids, vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], i))
			offsets = append(offsets, vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], i))
			chunks = append(chunks, string(bat.Vecs[2].GetBytesAt(i)))
		}
	}
	tvfst.free(tf, proc, false, nil)

	require.Equal(t, []int64{0, 1}, ids)
	require.Equal(t, []int64{0, 4}, offsets)
	require.Equal(t, []string{"abcd", "ef"}, chunks)
}

func TestLoadFileChunksRejectsUnprivilegedLocalPath(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "test")
	require.NoError(t, os.WriteFile(filePath, []byte("abcdef"), 0o600))

	proc := testutil.NewProc(t)
	proc.Base.SessionInfo.Account = "tenant"
	proc.Base.SessionInfo.Role = "public"
	tf := &TableFunction{
		Attrs:    []string{"chunk_id", "offset", "data"},
		Rets:     loadFileChunksTestCols(),
		FuncName: "load_file_chunks",
	}
	tf.Args = []*plan.Expr{
		{Typ: plan.Type{Id: int32(types.T_varchar), Width: 256}, Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "file://" + filePath}},
		}},
		{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 4}},
		}},
	}
	tf.ctr.retSchema = []types.Type{types.T_int64.ToType(), types.T_int64.ToType(), types.T_blob.ToType()}

	state, err := loadFileChunksPrepare(proc, tf)
	require.NoError(t, err)
	for i := range tf.ctr.executorsForArgs {
		tf.ctr.argVecs[i], err = tf.ctr.executorsForArgs[i].Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
	}
	require.ErrorContains(t, state.start(tf, proc, 0, nil), "only the sys account moadmin role")
	state.free(tf, proc, false, err)
}

func loadFileChunksTestCols() []*plan.ColDef {
	i64Typ := types.T_int64.ToType()
	blobTyp := types.T_blob.ToType()
	return []*plan.ColDef{
		{Name: "chunk_id", Typ: makeTestPlanType(&i64Typ)},
		{Name: "offset", Typ: makeTestPlanType(&i64Typ)},
		{Name: "data", Typ: makeTestPlanType(&blobTyp)},
	}
}

func makeTestPlanType(typ *types.Type) plan.Type {
	return plan.Type{
		Id:    int32(typ.Oid),
		Width: typ.Width,
		Scale: typ.Scale,
	}
}
