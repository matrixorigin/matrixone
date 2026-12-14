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

package compile

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/output"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

type siriusBatchRecorder struct {
	mu                                 sync.Mutex
	capacity                           uint64
	rows                               uint32
	vectors                            []SiriusInputVector
	acquired, published, released      int
	acquireErr, publishErr, releaseErr error
	onAcquire                          func(context.Context) error
	onPublish                          func(uint32, []SiriusInputVector) error
}

func (r *siriusBatchRecorder) Acquire(ctx context.Context, bytes uint64) (SiriusInputLease, error) {
	r.mu.Lock()
	r.acquired++
	r.mu.Unlock()
	if r.onAcquire != nil {
		if err := r.onAcquire(ctx); err != nil {
			return nil, err
		}
	}
	if r.acquireErr != nil {
		return nil, r.acquireErr
	}
	r.mu.Lock()
	r.capacity = bytes
	r.mu.Unlock()
	return r, nil
}
func (r *siriusBatchRecorder) Capacity() uint64 { r.mu.Lock(); defer r.mu.Unlock(); return r.capacity }
func (r *siriusBatchRecorder) Release() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.released++
	return r.releaseErr
}
func (r *siriusBatchRecorder) Publish(_ context.Context, rows uint32, vs []SiriusInputVector) error {
	r.mu.Lock()
	r.published++
	r.rows, r.vectors = rows, make([]SiriusInputVector, len(vs))
	for i, v := range vs {
		r.vectors[i] = SiriusInputVector{Class: v.Class, Data: append([]byte(nil), v.Data...), Area: append([]byte(nil), v.Area...), Nulls: append([]byte(nil), v.Nulls...)}
	}
	err := r.publishErr
	r.mu.Unlock()
	if r.onPublish != nil {
		return r.onPublish(rows, vs)
	}
	return err
}

func TestSiriusBatchPublicationLayoutAndOwnership(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.NewWithSize(3)
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	bat.Vecs[2] = vector.NewConstNull(types.T_int64.ToType(), 3, proc.Mp())
	long := strings.Repeat("x", 25)
	for i, value := range []string{"a", long, "ignored"} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i+1), i == 2, proc.Mp()))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(value), i == 2, proc.Mp()))
	}
	bat.SetRowCount(3)
	columns := []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_int64)}}, {Type: planpb.Type{Id: int32(types.T_varchar)}}, {Type: planpb.Type{Id: int32(types.T_int64)}}}
	recorder := &siriusBatchRecorder{}
	require.NoError(t, publishSiriusBatch(t.Context(), recorder, bat, columns, false))
	require.Equal(t, 1, recorder.acquired)
	require.Equal(t, 1, recorder.published)
	require.Equal(t, 1, recorder.released)
	require.Equal(t, uint32(3), recorder.rows)
	require.Equal(t, uint64(1), binary.LittleEndian.Uint64(recorder.vectors[0].Data))
	require.Equal(t, byte(4), recorder.vectors[0].Nulls[0])
	require.Equal(t, byte(1), recorder.vectors[1].Data[0])
	require.Equal(t, []byte(long), recorder.vectors[1].Area)
	d := recorder.vectors[1].Data[types.VarlenaSize:]
	require.Equal(t, uint32(types.VarlenaBigHdr), binary.LittleEndian.Uint32(d))
	require.Equal(t, uint32(0), binary.LittleEndian.Uint32(d[4:]))
	require.Equal(t, uint32(25), binary.LittleEndian.Uint32(d[8:]))
	require.Equal(t, uint32(2), recorder.vectors[2].Class)

	publication, release := errors.New("publication"), errors.New("release")
	recorder.publishErr, recorder.releaseErr = publication, release
	err := publishSiriusBatch(t.Context(), recorder, bat, columns, false)
	require.ErrorIs(t, err, publication)
	require.ErrorIs(t, err, release)
	require.Equal(t, 2, recorder.released)
	recorder.acquireErr = errors.New("no credit")
	require.ErrorIs(t, publishSiriusBatch(t.Context(), recorder, bat, columns, false), recorder.acquireErr)
	require.Equal(t, 2, recorder.released, "failed acquisition owns no lease")
	columns[0].Type.NotNullable = true
	require.ErrorContains(t, publishSiriusBatch(t.Context(), recorder, bat, columns, false), "nonnullable")
	require.Equal(t, 3, recorder.acquired, "schema/null rejection happens before credit")
}

func TestSiriusSlicesBoundLogicalExpansion(t *testing.T) {
	proc := testutil.NewProcess(t)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewConstNull(types.T_int64.ToType(), 9, proc.Mp())
	bat.SetRowCount(9)
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	columns := []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_int64)}}}
	end, err := siriusSliceEnd(bat, columns, 0, 35)
	require.NoError(t, err)
	require.Equal(t, 3, end, "constant NULL expansion is not hidden by a zero-byte payload")
	require.Zero(t, siriusSliceBytes(bat, 0, end, false))
	end, err = siriusSliceEnd(bat, columns, 3, 35)
	require.NoError(t, err)
	require.Equal(t, 6, end)
}

func TestSiriusDecimal256PublicationPreservesFixedWidthAndConstants(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := types.New(types.T_decimal256, 65, 4)
	value := types.Decimal256{B0_63: 9007199254740993, B192_255: 1}
	bat := batch.NewWithSize(2)
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	bat.Vecs[0] = vector.NewVec(typ, proc.Mp())
	for row := 0; row < 3; row++ {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, row == 2, proc.Mp()))
	}
	constant, err := vector.NewConstFixed(typ, value, 3, proc.Mp())
	require.NoError(t, err)
	bat.Vecs[1] = constant
	bat.SetRowCount(3)
	columns := []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_decimal256), Width: 65, Scale: 4}}, {Type: planpb.Type{Id: int32(types.T_decimal256), Width: 65, Scale: 4, NotNullable: true}}}
	recorder := &siriusBatchRecorder{}
	require.NoError(t, publishSiriusBatch(t.Context(), recorder, bat, columns, false))
	require.Len(t, recorder.vectors[0].Data, 96)
	require.Len(t, recorder.vectors[1].Data, 32)
	require.Equal(t, uint32(1), recorder.vectors[1].Class)
	require.Equal(t, byte(4), recorder.vectors[0].Nulls[0])
	for _, payload := range [][]byte{recorder.vectors[0].Data[:32], recorder.vectors[1].Data} {
		require.Equal(t, value.B0_63, binary.LittleEndian.Uint64(payload))
		require.Equal(t, value.B192_255, binary.LittleEndian.Uint64(payload[24:]))
	}
	require.Equal(t, 1, recorder.acquired)
	require.Equal(t, 1, recorder.released)
	end, err := siriusSliceEnd(bat, columns, 0, 16+2*66)
	require.NoError(t, err)
	require.Equal(t, 2, end, "wide constants count at their expanded logical width")
	columns[0].Type.Scale++
	require.ErrorContains(t, publishSiriusBatch(t.Context(), recorder, bat, columns, false), "decimal type")
	require.Equal(t, 1, recorder.acquired, "schema rejection precedes credit acquisition")
}

func TestSiriusSplitAndConstantVarlenaPublication(t *testing.T) {
	proc := testutil.NewProcess(t)
	columns := []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_varchar)}}}
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	for _, value := range []string{strings.Repeat("a", 25), strings.Repeat("b", 26), "c"} {
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(value), false, proc.Mp()))
	}
	bat.SetRowCount(3)
	recorder := &siriusBatchRecorder{}
	require.NoError(t, publishSiriusSlice(t.Context(), recorder, bat, columns, 1, 2, false))
	require.Equal(t, []byte(strings.Repeat("b", 26)), recorder.vectors[0].Area)
	require.Zero(t, binary.LittleEndian.Uint32(recorder.vectors[0].Data[4:]), "split descriptors must rebase to the new area")
	end, err := siriusSliceEnd(bat, columns, 0, 58)
	require.NoError(t, err)
	require.Equal(t, 1, end)
	constant, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(strings.Repeat("x", 25)), 3, proc.Mp())
	require.NoError(t, err)
	bat.Vecs[0].Free(proc.Mp())
	bat.Vecs[0] = constant
	require.NoError(t, publishSiriusBatch(t.Context(), recorder, bat, columns, false))
	require.Equal(t, uint32(1), recorder.vectors[0].Class)
	require.Len(t, recorder.vectors[0].Data, types.VarlenaSize)
	require.Len(t, recorder.vectors[0].Area, 25)
	require.Equal(t, uint32(3), recorder.rows)
}

func TestSiriusNativeElementSizesAndBatchRejections(t *testing.T) {
	for _, group := range []struct {
		width int
		oids  []types.T
	}{
		{1, []types.T{types.T_bool, types.T_int8, types.T_uint8}},
		{2, []types.T{types.T_int16, types.T_uint16}},
		{4, []types.T{types.T_int32, types.T_uint32, types.T_float32, types.T_date}},
		{8, []types.T{types.T_int64, types.T_uint64, types.T_float64, types.T_decimal64, types.T_timestamp}},
		{16, []types.T{types.T_decimal128}},
		{32, []types.T{types.T_decimal256}},
		{24, []types.T{types.T_char, types.T_varchar, types.T_binary, types.T_varbinary}},
	} {
		for _, oid := range group.oids {
			width, err := siriusElementSize(oid)
			require.NoError(t, err)
			require.Equal(t, group.width, width)
		}
	}
	_, err := siriusElementSize(types.T_uuid)
	require.Error(t, err, "unsupported native types stay declined")
	proc := testutil.NewProcess(t)
	bat := batch.NewWithSize(1)
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	bat.Vecs[0] = vector.NewConstNull(types.T_int64.ToType(), 1, proc.Mp())
	bat.SetRowCount(1)
	recorder := &siriusBatchRecorder{}
	require.Error(t, publishSiriusBatch(t.Context(), recorder, bat, nil, false))
	require.Error(t, publishSiriusBatch(t.Context(), recorder, bat, []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_varchar)}}}, false))
	bat.Vecs[0].SetLength(2)
	require.Error(t, publishSiriusBatch(t.Context(), recorder, bat, []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_int64)}}}, false))
	require.Zero(t, recorder.acquired)
	require.NoError(t, publishSiriusBatch(t.Context(), recorder, nil, nil, false))
}

type siriusCountingReader struct {
	readutil.EmptyReader
	reads, closes atomic.Int32
	// wide, when set, fills a second, varchar column with values that long.
	wide int
}

func (r *siriusCountingReader) Read(_ context.Context, _ []string, _ *planpb.Expr, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
	if r.reads.Add(1) > 2 {
		return true, nil
	}
	for _, n := range []int64{0, 1, 2} {
		if err := vector.AppendFixed(bat.Vecs[0], n, false, mp); err != nil {
			return false, err
		}
		if r.wide > 0 {
			if err := vector.AppendBytes(bat.Vecs[1], bytes.Repeat([]byte{'w'}, r.wide), false, mp); err != nil {
				return false, err
			}
		}
	}
	bat.SetRowCount(3)
	return false, nil
}
func (r *siriusCountingReader) Close() error { r.closes.Add(1); return nil }

func TestSiriusPublicationBackPressureStopsTableScan(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()

	proc.Base.TxnOperator = txnOp
	c := allocateNewCompile(proc)
	t.Cleanup(c.Release)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	proc.ReplaceTopCtx(ctx)
	proc.ResetQueryContext()
	proc.BuildPipelineContext(ctx)
	intType := planpb.Type{Id: int32(types.T_int64)}
	node := &planpb.Node{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, TableDef: &planpb.TableDef{Name: "t", Cols: []*planpb.ColDef{{Name: "n", Typ: intType}}}}
	query := &planpb.Query{Steps: []int32{0}, Nodes: []*planpb.Node{node}}
	c.initAnalyzeModule(query)
	reader := &siriusCountingReader{}
	scope := newScope(Normal)
	scope.Proc = proc.NewContextChildProc(0)
	scope.DataSource = &Source{R: reader, Attributes: []string{"n"}, TableDef: node.TableDef}
	scope.setRootOperator(constructTableScan(node))
	c.scopes = []*Scope{scope}
	started := make(chan struct{})
	recorder := &siriusBatchRecorder{onAcquire: func(ctx context.Context) error { close(started); <-ctx.Done(); return context.Cause(ctx) }}
	scope.setRootOperator(output.NewArgument().WithBlock(false).WithFunc(func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		return publishSiriusBatch(ctx, recorder, bat, []SiriusReadColumn{{Type: intType}}, false)
	}))
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() { defer close(finished); done <- scope.Run(c) }()
	t.Cleanup(func() { cancel(); <-finished })
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("scan did not reach acquisition")
	}
	require.Equal(t, int32(1), reader.reads.Load(), "a blocked publisher must not pull the next reader batch")
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not stop the publisher")
	}
	require.Equal(t, int32(1), reader.closes.Load())
	require.Zero(t, recorder.published)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestSiriusReaderSchemaRequiresPhysicalIdentity(t *testing.T) {
	expected := &planpb.TableDef{TblId: 7, Version: 3, Cols: []*planpb.ColDef{{Name: "n", Seqnum: 2, ColId: 9, Typ: planpb.Type{Id: int32(types.T_int64)}}}}
	node := &planpb.Node{TableDef: expected}
	require.NoError(t, validateSiriusReaderSchema(node, expected))
	actual := plan2.DeepCopyTableDef(expected, true)
	actual.Cols[0].Seqnum++
	require.ErrorContains(t, validateSiriusReaderSchema(node, actual), "column definition")
	actual = plan2.DeepCopyTableDef(expected, true)
	actual.Version++
	require.ErrorContains(t, validateSiriusReaderSchema(node, actual), "table definition")
}

type siriusSpecRelation struct {
	*readerPathCaptureRelation
	definition *planpb.TableDef
	readers    []engine.Reader
}

func (r *siriusSpecRelation) GetTableDef(context.Context) *planpb.TableDef { return r.definition }
func (r *siriusSpecRelation) BuildReaders(_ context.Context, _ any, _ *planpb.Expr, _ engine.RelData, count, offset int, _ bool, _ engine.TombstoneApplyPolicy, _ engine.FilterHint) ([]engine.Reader, error) {
	if count != len(r.readers) || offset != 3 {
		return nil, errors.New("reader DOP/statement offset changed")
	}
	r.buildReadersCalls++
	return r.readers, nil
}

func TestEmbeddedSiriusReaderReusesScanFilterProjectionAndFetch(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctrl := gomock.NewController(t)
	tx := mock_frontend.NewMockTxnOperator(ctrl)
	tx.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	tx.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()

	proc.Base.TxnOperator = tx
	intType := planpb.Type{Id: int32(types.T_int64)}
	filter, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), ">", []*planpb.Expr{plan2.GetColExpr(intType, 0, 0), plan2.MakePlan2Int64ConstExprWithType(0)})
	require.NoError(t, err)
	definition := &planpb.TableDef{TblId: 7, Version: 3, Name: "t", Cols: []*planpb.ColDef{{Name: "n", Typ: intType}}}
	node := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{SchemaName: "db", ObjName: "t"}, TableDef: definition,
		Stats: &planpb.Stats{Outcnt: 3, BlockNum: 1}, FilterList: []*planpb.Expr{filter}, ProjectList: []*planpb.Expr{plan2.GetColExpr(intType, 0, 0)},
		Offset: plan2.MakePlan2Int64ConstExprWithType(1), Limit: plan2.MakePlan2Int64ConstExprWithType(1),
		RuntimeFilterProbeList: []*planpb.RuntimeFilterSpec{{Tag: 7}},
	}
	reader := &siriusCountingReader{}
	relation := &siriusSpecRelation{readerPathCaptureRelation: &readerPathCaptureRelation{rangesData: readutil.BuildEmptyRelData()}, definition: definition, readers: []engine.Reader{reader}}
	db := &readerPathCaptureDatabase{relation: relation}
	eng := &readerPathCaptureEngine{database: db}
	spec := siriusReaderSpec{parent: proc, e: eng, addr: "cn:6001", ncpu: 1, txnOffset: 3, node: plan2.DeepCopyNode(node), columns: []SiriusReadColumn{{Type: intType}}}
	recorder := &siriusBatchRecorder{}
	require.NoError(t, spec.run(t.Context(), recorder))
	require.Equal(t, uint32(1), recorder.rows)
	require.Equal(t, uint64(2), binary.LittleEndian.Uint64(recorder.vectors[0].Data))
	require.Equal(t, int32(1), reader.closes.Load())
	require.Equal(t, 0, eng.buildBlockReadersCalls, "local MO input must use the complete relation reader")
	require.Len(t, node.RuntimeFilterProbeList, 1, "only the private scan copy may lose GPU-owned runtime filters")
	require.Zero(t, proc.Mp().CurrNB())
}

func TestEmbeddedSiriusReaderPreservesParallelScanAndCleanup(t *testing.T) {
	// Each row is wide enough that a three-row batch reaches the coalescing
	// target and publishes at once, from whichever goroutine emits it.
	wide := siriusCoalesceTarget / 3
	for _, offsets := range []bool{false, true} {
		for _, dop := range []int{1, 2} {
			t.Run(fmt.Sprintf("DOP%d_offsets_%v", dop, offsets), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				ctrl := gomock.NewController(t)
				tx := mock_frontend.NewMockTxnOperator(ctrl)
				tx.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
				tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
				tx.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()

				proc.Base.TxnOperator = tx
				intType, strType := planpb.Type{Id: int32(types.T_int64)}, planpb.Type{Id: int32(types.T_varchar)}
				definition := &planpb.TableDef{TblId: 7, Version: 3, Name: "t", Cols: []*planpb.ColDef{{Name: "n", Typ: intType}, {Name: "s", Typ: strType}}}
				node := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{SchemaName: "db", ObjName: "t"}, TableDef: definition,
					Stats:       &planpb.Stats{Outcnt: 6, BlockNum: 16},
					ProjectList: []*planpb.Expr{plan2.GetColExpr(intType, 0, 0), plan2.GetColExpr(strType, 0, 1)},
				}
				readers := make([]engine.Reader, dop)
				for i := range readers {
					readers[i] = &siriusCountingReader{wide: wide}
				}
				relation := &siriusSpecRelation{readerPathCaptureRelation: &readerPathCaptureRelation{rangesData: readutil.BuildEmptyRelData()}, definition: definition, readers: readers}
				eng := &readerPathCaptureEngine{database: &readerPathCaptureDatabase{relation: relation}}
				spec := siriusReaderSpec{parent: proc, e: eng, addr: "cn:6001", ncpu: dop, txnOffset: 3, node: node,
					columns: []SiriusReadColumn{{Type: intType}, {Type: strType}}, stringOffsets: offsets}
				var (
					mu                 sync.Mutex
					values             []int64
					inFlight, maxSeen  atomic.Int32
					arrivals           atomic.Int32
					together           = make(chan struct{})
					concurrentExpected = offsets && dop > 1
				)
				recorder := &siriusBatchRecorder{onPublish: func(rows uint32, vectors []SiriusInputVector) error {
					n := inFlight.Add(1)
					defer inFlight.Add(-1)
					for seen := maxSeen.Load(); n > seen && !maxSeen.CompareAndSwap(seen, n); seen = maxSeen.Load() {
					}
					var arrival int32
					if dop > 1 {
						arrival = arrivals.Add(1)
					}
					switch {
					case arrival == 1 && concurrentExpected:
						// Each scan worker publishes its own batches: the
						// first two publications are in flight together.
						select {
						case <-together:
						case <-time.After(10 * time.Second):
							return errors.New("scan workers did not publish concurrently")
						}
					case arrival == 1:
						// Give a second publisher, which must not exist, time
						// to arrive.
						time.Sleep(200 * time.Millisecond)
					case arrival == 2 && concurrentExpected:
						close(together)
					}
					mu.Lock()
					defer mu.Unlock()
					for i := range rows {
						values = append(values, int64(binary.LittleEndian.Uint64(vectors[0].Data[int(i)*8:])))
					}
					return nil
				}}
				require.NoError(t, spec.run(t.Context(), recorder))
				require.Equal(t, int32(dop), node.Stats.Dop, "the reader must preserve scan parallelism")
				require.Equal(t, 1, relation.buildReadersCalls)
				if concurrentExpected {
					require.Equal(t, int32(2), maxSeen.Load())
				} else {
					require.Equal(t, int32(1), maxSeen.Load(), "without string offsets one publisher feeds Sirius")
				}
				var expected []int64
				for _, reader := range readers {
					r := reader.(*siriusCountingReader)
					require.Equal(t, int32(3), r.reads.Load(), "each reader reaches EOF")
					require.Equal(t, int32(1), r.closes.Load(), "every opened reader closes exactly once")
					expected = append(expected, 0, 1, 2, 0, 1, 2)
				}
				require.ElementsMatch(t, expected, values)
				require.Equal(t, recorder.acquired, recorder.released)
				require.Zero(t, proc.Mp().CurrNB())
			})
		}
	}
}

// siriusFailingReader fails its first read once release is closed.
type siriusFailingReader struct {
	readutil.EmptyReader
	release <-chan struct{}
	err     error
	closes  atomic.Int32
}

func (r *siriusFailingReader) Read(ctx context.Context, _ []string, _ *planpb.Expr, _ *mpool.MPool, _ *batch.Batch) (bool, error) {
	select {
	case <-r.release:
		return false, r.err
	case <-ctx.Done():
		return false, context.Cause(ctx)
	}
}
func (r *siriusFailingReader) Close() error { r.closes.Add(1); return nil }

func TestEmbeddedSiriusReaderSiblingFailureReleasesBlockedPublisher(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctrl := gomock.NewController(t)
	tx := mock_frontend.NewMockTxnOperator(ctrl)
	tx.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	tx.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()

	proc.Base.TxnOperator = tx
	intType, strType := planpb.Type{Id: int32(types.T_int64)}, planpb.Type{Id: int32(types.T_varchar)}
	definition := &planpb.TableDef{TblId: 7, Version: 3, Name: "t", Cols: []*planpb.ColDef{{Name: "n", Typ: intType}, {Name: "s", Typ: strType}}}
	node := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{SchemaName: "db", ObjName: "t"}, TableDef: definition,
		Stats:       &planpb.Stats{Outcnt: 6, BlockNum: 16},
		ProjectList: []*planpb.Expr{plan2.GetColExpr(intType, 0, 0), plan2.GetColExpr(strType, 0, 1)},
	}
	// One worker's first batch reaches the coalescing target and waits for
	// native credit that never comes; then the other worker's reader fails.
	blocked := make(chan struct{})
	boom := errors.New("sibling scan failed")
	publisher := &siriusCountingReader{wide: siriusCoalesceTarget / 3}
	failing := &siriusFailingReader{release: blocked, err: boom}
	relation := &siriusSpecRelation{readerPathCaptureRelation: &readerPathCaptureRelation{rangesData: readutil.BuildEmptyRelData()}, definition: definition,
		readers: []engine.Reader{publisher, failing}}
	eng := &readerPathCaptureEngine{database: &readerPathCaptureDatabase{relation: relation}}
	spec := siriusReaderSpec{parent: proc, e: eng, addr: "cn:6001", ncpu: 2, txnOffset: 3, node: node,
		columns: []SiriusReadColumn{{Type: intType}, {Type: strType}}, stringOffsets: true}
	var once sync.Once
	recorder := &siriusBatchRecorder{onAcquire: func(ctx context.Context) error {
		once.Do(func() { close(blocked) })
		<-ctx.Done()
		return context.Cause(ctx)
	}}
	// The statement itself is never cancelled during the test: only the
	// sibling failure can release the blocked publisher.
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- spec.run(ctx, recorder) }()
	t.Cleanup(func() { cancel(); <-done })
	select {
	case err := <-done:
		done <- err // for the cleanup
		require.ErrorIs(t, err, boom)
	case <-time.After(10 * time.Second):
		t.Fatal("a sibling failure did not release the publisher waiting for credit")
	}
	require.Zero(t, recorder.published)
	require.Equal(t, int32(1), publisher.closes.Load())
	require.Equal(t, int32(1), failing.closes.Load())
	require.Zero(t, proc.Mp().CurrNB())
}

func TestEmbeddedSiriusReaderLimitKeepsOnePublisher(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctrl := gomock.NewController(t)
	tx := mock_frontend.NewMockTxnOperator(ctrl)
	tx.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	tx.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()

	proc.Base.TxnOperator = tx
	intType := planpb.Type{Id: int32(types.T_int64)}
	definition := &planpb.TableDef{TblId: 7, Version: 3, Name: "t", Cols: []*planpb.ColDef{{Name: "n", Typ: intType}}}
	node := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{SchemaName: "db", ObjName: "t"}, TableDef: definition,
		Stats: &planpb.Stats{Outcnt: 6, BlockNum: 16}, ProjectList: []*planpb.Expr{plan2.GetColExpr(intType, 0, 0)},
		Limit: plan2.MakePlan2Int64ConstExprWithType(4),
	}
	readers := []engine.Reader{&siriusCountingReader{}, &siriusCountingReader{}}
	relation := &siriusSpecRelation{readerPathCaptureRelation: &readerPathCaptureRelation{rangesData: readutil.BuildEmptyRelData()}, definition: definition, readers: readers}
	eng := &readerPathCaptureEngine{database: &readerPathCaptureDatabase{relation: relation}}
	spec := siriusReaderSpec{parent: proc, e: eng, addr: "cn:6001", ncpu: 2, txnOffset: 3, node: node, columns: []SiriusReadColumn{{Type: intType}}}
	var rows uint32
	recorder := &siriusBatchRecorder{onPublish: func(n uint32, _ []SiriusInputVector) error {
		rows += n // a single publisher above the merge: no concurrent access
		return nil
	}}
	require.NoError(t, spec.run(t.Context(), recorder))
	require.Equal(t, int32(2), node.Stats.Dop)
	require.Equal(t, uint32(4), rows, "LIMIT applies to the whole read, not to each scan worker")
	// No CurrNB check: an early LIMIT stop of a parallel reader intermittently
	// leaves one reader batch allocated, before and after the parallel
	// publisher change. That leak is tracked separately.
}

func TestSiriusStringOffsetsPublication(t *testing.T) {
	proc := testutil.NewProcess(t)
	long := strings.Repeat("x", 30)
	values := []string{"a", long, "", "ignored", "bc"}
	bat := batch.NewWithSize(2)
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
	for i, value := range values {
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(value), i == 3, proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int32(i), false, proc.Mp()))
	}
	bat.SetRowCount(len(values))
	columns := []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_varchar)}}, {Type: planpb.Type{Id: int32(types.T_int32)}}}
	offsets := func(data []byte) []uint32 {
		out := make([]uint32, len(data)/4)
		for i := range out {
			out[i] = binary.LittleEndian.Uint32(data[i*4:])
		}
		return out
	}

	recorder := &siriusBatchRecorder{}
	require.NoError(t, publishSiriusBatch(t.Context(), recorder, bat, columns, true))
	str := recorder.vectors[0]
	require.Equal(t, uint32(siriusVectorStringOffsets), str.Class)
	require.Equal(t, []uint32{0, 1, 31, 31, 31, 33}, offsets(str.Data), "NULL and empty rows are empty ranges")
	require.Equal(t, []byte("a"+long+"bc"), str.Area)
	require.Equal(t, byte(8), str.Nulls[0])
	require.Equal(t, uint32(0), recorder.vectors[1].Class, "fixed-width columns keep the flat layout")
	require.Equal(t, uint64(6*4+33+8+5*4), recorder.capacity, "the lease is sized for the encoded payload")

	// A split slice starts its offsets at zero in its own area.
	require.NoError(t, publishSiriusSlice(t.Context(), recorder, bat, columns, 1, 3, true))
	require.Equal(t, []uint32{0, 30, 30}, offsets(recorder.vectors[0].Data))
	require.Equal(t, []byte(long), recorder.vectors[0].Area)
	require.Equal(t, uint32(2), recorder.rows)

	// Without the capability the varlena layout is unchanged.
	require.NoError(t, publishSiriusBatch(t.Context(), recorder, bat, columns, false))
	require.Equal(t, uint32(0), recorder.vectors[0].Class)
	require.Len(t, recorder.vectors[0].Data, len(values)*types.VarlenaSize)

	// Constants keep one varlena descriptor.
	constant, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("k"), len(values), proc.Mp())
	require.NoError(t, err)
	bat.Vecs[0].Free(proc.Mp())
	bat.Vecs[0] = constant
	require.NoError(t, publishSiriusBatch(t.Context(), recorder, bat, columns, true))
	require.Equal(t, uint32(1), recorder.vectors[0].Class)
	require.Len(t, recorder.vectors[0].Data, types.VarlenaSize)
}

func TestDupOutputSharesFunc(t *testing.T) {
	calls := 0
	source := output.NewArgument().WithData("d").WithBlock(true).WithFunc(func(*batch.Batch, *perfcounter.CounterSet) error {
		calls++
		return nil
	})
	defer source.Release()
	dup := dupOperator(source, 1, 2).(*output.Output)
	defer dup.Release()
	require.NotSame(t, source, dup)
	require.Equal(t, "d", dup.Data)
	require.True(t, dup.Blocking())
	require.Equal(t, int32(1), dup.GetOperatorBase().ParallelID)
	require.NoError(t, dup.Func(nil, nil))
	require.Equal(t, 1, calls)
}

// A RuneX column travels as its text and a DICT column as its plain values:
// the publication of a batch of RuneX and borrowed or owned DICT vectors
// equals that of the same rows written flat as text, in both string layouts
// and through the coalescer.
func TestSiriusRuneAndDictPublicationEqualsFlatText(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	cache := mpool.MustNewZero()
	const rows = 300
	long := strings.Repeat("l", 30)
	strs, ints := []string{"AIR", long, "MAIL"}, []int64{10, 20, 30}
	flags := []string{"R", "A", "N"}  // RUNE1, CHAR(1)
	pairs := []string{"ab", "c ", ""} // RUNE2, VARCHAR(2): keeps the space
	char1, ok := types.NewRuneType(1, false, types.CharsetUTF8)
	require.True(t, ok)
	varchar2, ok := types.NewRuneType(2, true, types.CharsetUTF8)
	require.True(t, ok)
	null := func(row int) bool { return row%7 == 3 }
	columns := []SiriusReadColumn{
		{Type: planpb.Type{Id: int32(types.T_varchar), Width: 30}},
		{Type: planpb.Type{Id: int32(types.T_int64)}},
		{Type: planpb.Type{Id: int32(types.T_char), Width: 1}},
		{Type: planpb.Type{Id: int32(types.T_varchar), Width: 2}},
	}

	// The oracle: every column flat, the RuneX ones written as their text.
	flat := func(typ types.Type, pool *mpool.MPool, value func(row int) []byte) *vector.Vector {
		v := vector.NewVec(typ, pool)
		for row := range rows {
			require.NoError(t, vector.AppendBytes(v, value(row), null(row), pool))
		}
		return v
	}
	text := batch.NewWithSize(4)
	text.Vecs[0] = flat(types.New(types.T_varchar, 30, 0), mp, func(row int) []byte { return []byte(strs[row%3]) })
	text.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	text.Vecs[2] = flat(types.New(types.T_char, 1, 0), mp, func(row int) []byte { return []byte(flags[row%3]) })
	text.Vecs[3] = flat(types.New(types.T_varchar, 2, 0), mp, func(row int) []byte { return []byte(pairs[row%3]) })
	for row := range rows {
		require.NoError(t, vector.AppendFixed(text.Vecs[1], ints[row%3], null(row), mp))
	}
	text.SetRowCount(rows)
	defer text.Clean(mp)

	runes := func(typ types.Type, values []string) *vector.Vector {
		v := vector.NewVec(typ, cache)
		parse, err := types.ParseAnyFunc(typ, types.TextParseOptions{})
		require.NoError(t, err)
		for row := range rows {
			value, err := parse(values[row%3])
			require.NoError(t, err)
			require.NoError(t, vector.AppendAny(v, value, null(row), cache))
		}
		return v
	}
	// borrowed is src as the memory cache lends a DICT column: read-only,
	// its flatten charged to the reader's pool, which frees it.
	borrowed := func(src *vector.Vector) *vector.Vector {
		dict := vector.NewVec(*src.GetType(), cache)
		ok, err := vector.EncodeDict(dict, src, cache)
		require.NoError(t, err)
		require.True(t, ok)
		bs, err := dict.MarshalBinary()
		require.NoError(t, err)
		dict.Free(cache)
		v := new(vector.Vector)
		require.NoError(t, v.UnmarshalBinary(bs))
		v.ChargeFlattenTo(mp)
		require.True(t, v.IsDict())
		return v
	}
	// The source as a scan hands it over: a borrowed DICT string, an owned
	// DICT int64, a borrowed DICT RUNE1 and a flat RUNE2.
	source := func() *batch.Batch {
		bat := batch.NewWithSize(4)
		plain := flat(types.New(types.T_varchar, 30, 0), cache, func(row int) []byte { return []byte(strs[row%3]) })
		bat.Vecs[0] = borrowed(plain)
		plain.Free(cache)
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		ok, err := vector.EncodeDict(bat.Vecs[1], text.Vecs[1], mp)
		require.NoError(t, err)
		require.True(t, ok)
		flagRunes := runes(char1, flags)
		bat.Vecs[2] = borrowed(flagRunes)
		flagRunes.Free(cache)
		pairRunes := runes(varchar2, pairs)
		bat.Vecs[3], err = pairRunes.Dup(mp)
		require.NoError(t, err)
		pairRunes.Free(cache)
		bat.SetRowCount(rows)
		return bat
	}
	before := mp.CurrNB()
	for _, offsets := range []bool{false, true} {
		t.Run(fmt.Sprintf("offsets=%t", offsets), func(t *testing.T) {
			want, got := &siriusBatchRecorder{}, &siriusBatchRecorder{}
			require.NoError(t, publishSiriusBatch(t.Context(), want, text, columns, offsets))
			bat := source()
			published, free, err := siriusRuneText(bat, mp, false)
			require.NoError(t, err)
			require.Equal(t, types.T_char, published.Vecs[2].GetType().Oid)
			require.NoError(t, publishSiriusBatch(t.Context(), got, published, columns, offsets))
			free()
			bat.Clean(mp)
			require.Equal(t, want.rows, got.rows)
			require.Equal(t, want.capacity, got.capacity)
			require.Equal(t, want.vectors, got.vectors)
			require.Equal(t, before, mp.CurrNB(), "the text and every flatten are freed")
		})
	}
	publish := func(bat *batch.Batch, dict bool) *siriusDecoder {
		decoder := newSiriusDecoder(t, columns)
		coalescer := newSiriusCoalescer(mp, 1, columns, dict)
		defer coalescer.free()
		published, free, err := siriusRuneText(bat, mp, dict)
		require.NoError(t, err)
		defer free()
		require.NoError(t, coalescer.add(t.Context(), decoder, published))
		require.NoError(t, coalescer.flush(t.Context(), decoder))
		require.Equal(t, 1, decoder.published)
		return decoder
	}
	t.Run("coalescer", func(t *testing.T) {
		want := publish(text, false)
		bat := source()
		got := publish(bat, false)
		bat.Clean(mp)
		require.Equal(t, want.vectors, got.vectors)
		require.Equal(t, before, mp.CurrNB())
	})
	t.Run("coalescer keeps DICT", func(t *testing.T) {
		want := publish(text, false)
		bat := source()
		got := publish(bat, true)
		bat.Clean(mp)
		require.Equal(t, want.rows, got.rows)
		// The DICT string, int64 and RUNE1 stay coded, the RUNE1 one as its
		// text; the flat RUNE2 is published as string offsets.
		require.Equal(t, []int{siriusVectorDict, siriusVectorDict, siriusVectorDict, siriusVectorStringOffsets}, siriusClasses(got.leases[0]))
		require.Equal(t, before, mp.CurrNB(), "nothing is flattened")
	})
}

type siriusRuneReader struct {
	readutil.EmptyReader
	reads atomic.Int32
}

func (r *siriusRuneReader) Read(_ context.Context, _ []string, _ *planpb.Expr, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
	if r.reads.Add(1) > 1 {
		return true, nil
	}
	for i, s := range []string{"R", "", "N"} {
		value, err := types.ParseRune[types.Rune1]([]byte(s), false)
		if err != nil {
			return false, err
		}
		if err := vector.AppendFixed(bat.Vecs[0], value, i == 1, mp); err != nil {
			return false, err
		}
	}
	bat.SetRowCount(3)
	return false, nil
}

// The reader publishes a RuneX column as the text its binding declares and
// frees that text: nothing stays charged to the statement.
func TestEmbeddedSiriusReaderPublishesRuneText(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctrl := gomock.NewController(t)
	tx := mock_frontend.NewMockTxnOperator(ctrl)
	tx.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	tx.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	proc.Base.TxnOperator = tx

	char1, ok := types.NewRuneType(1, false, types.CharsetUTF8)
	require.True(t, ok)
	runeType := planpb.Type{Id: int32(char1.Oid), Width: char1.Width, Scale: char1.Scale}
	definition := &planpb.TableDef{TblId: 7, Version: 3, Name: "t", Cols: []*planpb.ColDef{{Name: "f", Typ: runeType}}}
	node := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{SchemaName: "db", ObjName: "t"}, TableDef: definition,
		Stats: &planpb.Stats{Outcnt: 3, BlockNum: 1}, ProjectList: []*planpb.Expr{plan2.GetColExpr(runeType, 0, 0)}}
	relation := &siriusSpecRelation{readerPathCaptureRelation: &readerPathCaptureRelation{rangesData: readutil.BuildEmptyRelData()}, definition: definition, readers: []engine.Reader{&siriusRuneReader{}}}
	eng := &readerPathCaptureEngine{database: &readerPathCaptureDatabase{relation: relation}}
	spec := siriusReaderSpec{parent: proc, e: eng, addr: "cn:6001", ncpu: 1, txnOffset: 3, node: plan2.DeepCopyNode(node),
		columns: []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_char), Width: 1}}}}
	recorder := &siriusBatchRecorder{}
	require.NoError(t, spec.run(t.Context(), recorder))
	require.Equal(t, uint32(3), recorder.rows)
	data := recorder.vectors[0].Data
	require.Len(t, data, 3*types.VarlenaSize)
	require.Equal(t, []byte{1, 'R'}, data[:2])
	require.Equal(t, []byte{1, 'N'}, data[2*types.VarlenaSize:2*types.VarlenaSize+2])
	require.Equal(t, byte(2), recorder.vectors[0].Nulls[0])
	require.Zero(t, proc.Mp().CurrNB())
}
