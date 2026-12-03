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

package table_function

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type ivfSearchTestCase struct {
	arg  *TableFunction
	proc *process.Process
}

type firstIVFPageInput struct {
	*colexec.MockOperator
	result vm.CallResult
	err    error
	onCall func()
	calls  int
}

func (in *firstIVFPageInput) Call(_ *process.Process) (vm.CallResult, error) {
	in.calls++
	if in.onCall != nil {
		in.onCall()
	}
	return in.result, in.err
}

func TestIVFPageRefillFirstProbe(t *testing.T) {
	for _, tc := range []struct {
		name   string
		rows   int
		status vm.ExecStatus
	}{
		{"full", 3, vm.ExecStop}, {"short", 1, vm.ExecStop}, {"empty", 0, vm.ExecStop},
		{"zero-limit", 0, vm.ExecStop}, {"error", 0, vm.ExecStop},
		{"canceled-at-eof", 0, vm.ExecStop}, {"nonterminal", 1, vm.ExecNext},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			input := &firstIVFPageInput{MockOperator: colexec.NewMockOperator(), result: vm.CallResult{Status: tc.status}}
			input.OpAnalyzer = process.NewAnalyzer(0, true, false, "test-probe")
			if tc.rows != 0 {
				input.result.Batch = batch.NewWithSize(0)
				input.result.Batch.SetRowCount(tc.rows)
			}
			if tc.name == "error" {
				input.err = context.DeadlineExceeded
			}
			if tc.name == "canceled-at-eof" {
				var cancel context.CancelFunc
				proc.Ctx, cancel = context.WithCancel(proc.Ctx)
				defer cancel()
				input.onCall = cancel
			}
			tf := &TableFunction{}
			tf.OpAnalyzer = process.NewAnalyzer(0, false, false, "test-refill")
			tf.SetChildren([]vm.Operator{input})
			st := &ivfSearchState{limit: 3}
			if tc.name == "zero-limit" {
				st.limit, st.emptyResult = 0, true
			}
			for generation := 1; generation <= 2; generation++ {
				out, handled, err := st.checkFirstPage(tf, proc)
				if tc.name == "error" || tc.name == "canceled-at-eof" || tc.name == "nonterminal" {
					require.Error(t, err)
					require.True(t, handled, "must not retry a failed first probe as a sparse page")
					return
				}
				require.NoError(t, err)
				full := tc.name == "full" || tc.name == "zero-limit"
				require.Equal(t, full, handled)
				if full {
					require.Same(t, input.result.Batch, out.Batch)
				}
				out, handled, err = st.checkFirstPage(tf, proc)
				require.NoError(t, err)
				require.Equal(t, full, handled)
				require.Nil(t, out.Batch)
				require.Equal(t, generation, input.calls)
				st.reset(tf, proc)
			}
		})
	}
}

func TestWaitRuntimeFilterDataForTableFunctionRequiredMembership(t *testing.T) {
	tests := []struct {
		name      string
		mustApply bool
		message   message.RuntimeFilterMessage
		wantData  bool
		wantErr   bool
	}{
		{
			name:      "required exact payload",
			mustApply: true,
			message: message.RuntimeFilterMessage{
				Typ: message.RuntimeFilter_UNIQUEJOINKEYS,
			},
			wantData: true,
		},
		{
			name:      "required pass",
			mustApply: true,
			message:   message.RuntimeFilterMessage{Typ: message.RuntimeFilter_PASS},
			wantErr:   true,
		},
		{
			name:      "required empty payload",
			mustApply: true,
			message:   message.RuntimeFilterMessage{Typ: message.RuntimeFilter_UNIQUEJOINKEYS},
			wantErr:   true,
		},
		{
			name:      "required empty build",
			mustApply: true,
			message:   message.RuntimeFilterMessage{Typ: message.RuntimeFilter_DROP},
		},
		{
			name:    "optional pass",
			message: message.RuntimeFilterMessage{Typ: message.RuntimeFilter_PASS},
		},
	}

	for i := range tests {
		test := tests[i]
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			board := message.NewMessageBoard()
			defer board.Reset()
			proc.SetMessageBoard(board)
			spec := &plan.RuntimeFilterSpec{
				Tag:                 77,
				UseMembershipFilter: true,
				MustApply:           test.mustApply,
			}
			if test.wantData {
				vec := testutil.MakeInt64Vector([]int64{11, 22}, nil, proc.Mp())
				defer vec.Free(proc.Mp())
				encoded, err := vec.MarshalBinary()
				require.NoError(t, err)
				test.message.Keys = testutil.RuntimeKeyPayload(t, encoded)
			}
			test.message.Tag = spec.Tag
			message.SendMessage(test.message, board)

			data, err := waitRuntimeFilterDataForTableFunction(
				&TableFunction{RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{spec}}, proc)
			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				if test.wantData {
					require.Same(t, test.message.Keys, data)
					data.Release()
				} else {
					require.Nil(t, data)
				}
			}
		})
	}
}

func TestIvfRuntimeFilterLeaseReleasedOnResetAndFree(t *testing.T) {
	for _, reset := range []bool{false, true} {
		t.Run(fmt.Sprintf("reset=%v", reset), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			board := message.NewMessageBoard()
			defer board.Reset()
			proc.SetMessageBoard(board)
			vec := testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp())
			defer vec.Free(proc.Mp())
			data, err := vec.MarshalBinary()
			require.NoError(t, err)
			released := 0
			keys, err := keycodec.NewKeyPayload(proc.Ctx, [][]byte{data, data}, 0, func() { released++ })
			require.NoError(t, err)
			msg := message.RuntimeFilterMessage{Tag: 77, Typ: message.RuntimeFilter_UNIQUEJOINKEYS, Keys: keys}
			msg.SetMemoryRelease(keys.Release)
			message.SendMessage(msg, board)
			tf := &TableFunction{RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{{Tag: 77, UseMembershipFilter: true, MustApply: true}}}
			retained, err := waitRuntimeFilterDataForTableFunction(tf, proc)
			require.NoError(t, err)
			st := &ivfSearchState{inited: true, runtimeFilterData: retained}
			defer st.free(tf, proc, false, nil)
			board.Reset()
			require.Zero(t, released, "TVF must survive board cleanup")
			require.EqualValues(t, 2, retained.Rows())
			if reset {
				st.reset(tf, proc)
				require.False(t, st.inited, "the next query must receive its own keys")
			}
			st.free(tf, proc, false, nil)
			require.Nil(t, st.runtimeFilterData)
			require.Equal(t, 1, released)
			require.False(t, keys.Retain())
		})
	}
}

var (
	ivfsearchdefaultAttrs = []string{"pkid", "score"}

	ivfsearchdefaultColdefs = []*plan.ColDef{
		// row_id type should be same as index type
		{
			Name: "pkid",
			Typ: plan.Type{
				Id:          int32(types.T_int64),
				NotNullable: false,
			},
		},
		{
			Name: "score",
			Typ: plan.Type{
				Id:          int32(types.T_float64),
				NotNullable: false,
				Width:       8,
			},
		},
	}
)

func TestIvfSearchCacheKeyUsesPartitionWhenPresent(t *testing.T) {
	require.Equal(t, "idx_entries:7", ivfSearchCacheKey("idx_entries", 7, nil))
	require.Equal(t, "idx_entries:7", ivfSearchCacheKey("idx_entries", 7, &plan.IndexReaderParam{
		PartitionCnCnt: 1,
		PartitionCnIdx: 0,
	}))
	require.Equal(t, "idx_entries:7:1/2", ivfSearchCacheKey("idx_entries", 7, &plan.IndexReaderParam{
		PartitionCnCnt: 2,
		PartitionCnIdx: 1,
	}))
}

func TestIvfSearchDetectsRemoteRunContext(t *testing.T) {
	proc := testutil.NewProcess(t)
	require.False(t, isRemoteRunContext(proc))

	proc.Ctx = context.WithValue(proc.Ctx, defines.RemoteRunContext{}, true)
	require.True(t, isRemoteRunContext(proc))
}

func TestIvfSearchRecordsBackgroundQueriesOnlyOnCoordinator(t *testing.T) {
	proc := testutil.NewProcess(t)
	require.True(t, shouldRecordIvfSearchBackgroundQueries(proc, nil))
	require.True(t, shouldRecordIvfSearchBackgroundQueries(proc, &plan.IndexReaderParam{PartitionCnCnt: 1}))
	require.True(t, shouldRecordIvfSearchBackgroundQueries(proc, &plan.IndexReaderParam{PartitionCnCnt: 2, PartitionCnIdx: 0}))
	require.True(t, shouldRecordIvfSearchBackgroundQueries(proc, &plan.IndexReaderParam{PartitionCnCnt: 2, PartitionCnIdx: 1}))

	proc.Ctx = context.WithValue(proc.Ctx, defines.RemoteRunContext{}, true)
	require.False(t, shouldRecordIvfSearchBackgroundQueries(proc, nil))
	require.False(t, shouldRecordIvfSearchBackgroundQueries(proc, &plan.IndexReaderParam{PartitionCnCnt: 2, PartitionCnIdx: 0}))
	require.False(t, shouldRecordIvfSearchBackgroundQueries(proc, &plan.IndexReaderParam{PartitionCnCnt: 2, PartitionCnIdx: 1}))
}

func newIvfSearchTestCase(t *testing.T, m *mpool.MPool, attrs []string, param string) ivfSearchTestCase {
	proc := testutil.NewProcessWithMPool(t, "", m)
	colDefs := make([]*plan.ColDef, len(attrs))
	for i := range attrs {
		for j := range ivfsearchdefaultColdefs {
			if attrs[i] == ivfsearchdefaultColdefs[j].Name {
				colDefs[i] = ivfsearchdefaultColdefs[j]
				break
			}
		}
	}

	ret := ivfSearchTestCase{
		proc: proc,
		arg: &TableFunction{
			Attrs:    attrs,
			Rets:     colDefs,
			FuncName: "ivf_search",
			OperatorBase: vm.OperatorBase{
				OperatorInfo: vm.OperatorInfo{
					Idx:     0,
					IsFirst: false,
					IsLast:  false,
				},
			},
			Params: []byte(param),
		},
	}
	return ret
}

func mock_ivf_runSql(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
	proc := sqlproc.Proc
	return executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{}}, nil
}

func mockVersion(sqlproc *sqlexec.SqlProcess, tblcfg vectorindex.IndexTableConfig) (int64, error) {
	return 0, nil
}

type MockIvfSearch[T types.RealNumbers] struct {
	Idxcfg   vectorindex.IndexConfig
	Tblcfg   vectorindex.IndexTableConfig
	searchFn func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error)
}

func (m *MockIvfSearch[T]) Search(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
	if m.searchFn != nil {
		return m.searchFn(sqlproc, query, rt)
	}
	return []any{int64(1)}, []float64{2.0}, nil
}

func (m *MockIvfSearch[T]) Destroy() {
}

func (m *MockIvfSearch[T]) Load(*sqlexec.SqlProcess) error {
	//time.Sleep(6 * time.Second)
	return nil
}

func (m *MockIvfSearch[T]) SearchFloat32(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error {
	return nil
}

func newMockIvfAlgoFn(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
	return &MockIvfSearch[float32]{Idxcfg: idxcfg, Tblcfg: tblcfg}, nil
}

func makeConstInputExprsIvfSearchWithConfig(tblcfg string) []*plan.Expr {
	return []*plan.Expr{
		{
			Typ: plan.Type{
				Id:    int32(types.T_varchar),
				Width: 512,
			},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_Sval{
						Sval: tblcfg,
					},
				},
			},
		},
		plan2.MakePlan2Vecf32ConstExprWithType("[0,1,2]", 3),
	}
}

func TestIvfSearch(t *testing.T) {

	newIvfAlgo = newMockIvfAlgoFn
	getVersion = mockVersion

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)

	inbat := makeBatchIvfSearch(ut.proc)

	ut.arg.Args = makeConstInputExprsIvfSearch()

	// Prepare
	err := ut.arg.Prepare(ut.proc)
	require.Nil(t, err)

	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.Nil(t, err)
	}

	// start
	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
	require.Nil(t, err)

	// first call receive data
	result, err := ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.Nil(t, err)

	require.Equal(t, result.Status, vm.ExecNext)

	err = ut.arg.ctr.state.end(ut.arg, ut.proc)
	require.Nil(t, err)

	// reset
	ut.arg.ctr.state.reset(ut.arg, ut.proc)

	// free
	ut.arg.ctr.state.free(ut.arg, ut.proc, false, nil)
}

var failedivfsearchparam []string = []string{"{",
	"{\"op_type\": \"vector_xxx_ops\"}",
	"{\"op_type\": \"vector_l2_ops\", \"lists\":\"\"}",
	"{\"op_type\": \"vector_l2_ops\", \"lists\":\"notnumber\"}",
}

func TestIvfSearchParamFail(t *testing.T) {

	newIvfAlgo = newMockIvfAlgoFn
	getVersion = mockVersion

	for _, param := range failedivfsearchparam {
		ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)

		inbat := makeBatchIvfSearch(ut.proc)

		ut.arg.Args = makeConstInputExprsIvfSearch()

		// Prepare
		err := ut.arg.Prepare(ut.proc)
		require.Nil(t, err)

		for i := range ut.arg.ctr.executorsForArgs {
			ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
			require.Nil(t, err)
		}

		// start
		err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
		require.NotNil(t, err)
	}

	/*
		// first call receive data
		result, err := ut.arg.ctr.state.call(ut.arg, ut.proc)
		require.Nil(t, err)

		require.Equal(t, result.Status, vm.ExecStop)

		err = ut.arg.ctr.state.end(ut.arg, ut.proc)
		require.Nil(t, err)

		// reset
		ut.arg.ctr.state.reset(ut.arg, ut.proc)

		// free
		ut.arg.ctr.state.free(ut.arg, ut.proc, false, nil)
	*/
}

func TestIvfSearchIndexTableConfigFail(t *testing.T) {

	ivf_runSql = mock_ivf_runSql
	getVersion = mockVersion
	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"

	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)
	failbatches := makeBatchIvfSearchFail(ut.proc)
	for _, b := range failbatches {

		inbat := b.bat
		ut.arg.Args = b.args

		// Prepare
		err := ut.arg.Prepare(ut.proc)
		require.Nil(t, err)

		for i := range ut.arg.ctr.executorsForArgs {
			ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
			require.Nil(t, err)
		}

		// start
		err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
		require.NotNil(t, err)
	}

	/*
	   // first call receive data
	   result, err := ut.arg.ctr.state.call(ut.arg, ut.proc)
	   require.Nil(t, err)

	   require.Equal(t, result.Status, vm.ExecStop)

	   err = ut.arg.ctr.state.end(ut.arg, ut.proc)
	   require.Nil(t, err)

	   // reset
	   ut.arg.ctr.state.reset(ut.arg, ut.proc)

	   // free
	   ut.arg.ctr.state.free(ut.arg, ut.proc, false, nil)
	*/
}

func makeConstInputExprsIvfSearch() []*plan.Expr {

	tblcfg := fmt.Sprintf(`{"db":"db", "src":"src", "metadata":"__metadata", "index":"__index", "entries":"__entries", "parttype": %d}`, int32(types.T_array_float32))
	return makeConstInputExprsIvfSearchWithConfig(tblcfg)
}
func makeBatchIvfSearch(proc *process.Process) *batch.Batch {

	bat := batch.NewWithSize(2)

	bat.Vecs[0] = vector.NewVec(types.New(types.T_varchar, 128, 0))     // index table config
	bat.Vecs[1] = vector.NewVec(types.New(types.T_array_float32, 3, 0)) // float32 array [3]float32

	tblcfg := fmt.Sprintf(`{"db":"db", "src":"src", "metadata":"__metadata", "index":"__index", "entries":"__entries", "parttype": %d}`, int32(types.T_array_float32))
	vector.AppendBytes(bat.Vecs[0], []byte(tblcfg), false, proc.Mp())

	v := []float32{0, 1, 2}
	vector.AppendArray(bat.Vecs[1], v, false, proc.Mp())

	bat.SetRowCount(1)
	return bat

}

func collectIvfIncludeBucketCounts(total, probe, maxBatch uint) []uint {
	if total == 0 {
		return nil
	}
	first := probe
	if first == 0 {
		first = 1
	}
	if first > total {
		first = total
	}

	counts := []uint{first}
	current := first
	for remaining := total - first; remaining > 0; {
		next := nextIvfIncludeBucketCount(current, remaining, maxBatch)
		if next == 0 {
			break
		}
		counts = append(counts, next)
		remaining -= next
		current = next
	}
	return counts
}

func makeRankedCentroidIDsForTest(n uint) []int64 {
	ids := make([]int64, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	return ids
}

func TestNextIvfIncludeBucketCountUsesGeometricExpansion(t *testing.T) {
	require.Equal(t, []uint{10, 20, 40, 80, 160, 320, 370}, collectIvfIncludeBucketCounts(1000, 10, ivfIncludeCentroidBatchCap()))
	require.Equal(t, []uint{10, 15}, collectIvfIncludeBucketCounts(25, 10, ivfIncludeCentroidBatchCap()))
	require.Equal(t, []uint{1, 2, 4, 1}, collectIvfIncludeBucketCounts(8, 0, ivfIncludeCentroidBatchCap()))

	capped := collectIvfIncludeBucketCounts(20000, 10, ivfIncludeCentroidBatchCap())
	require.Contains(t, capped, ivfIncludeCentroidBatchCap())
	for _, count := range capped[1:] {
		require.LessOrEqual(t, count, ivfIncludeCentroidBatchCap())
	}

	largerThanCap := collectIvfIncludeBucketCounts(20000, 8192, ivfIncludeCentroidBatchCap())
	require.GreaterOrEqual(t, len(largerThanCap), 2)
	require.Equal(t, uint(8192), largerThanCap[1])

	noCap := collectIvfIncludeBucketCounts(1000, 10, 0)
	require.Equal(t, []uint{10, 20, 40, 80, 160, 320, 370}, noCap)

	var visited uint
	for _, count := range collectIvfIncludeBucketCounts(25, 10, ivfIncludeCentroidBatchCap()) {
		visited += count
	}
	require.Equal(t, uint(25), visited)
}

func TestIvfSearchAdvanceCursorUsesPreviousActualBatchSize(t *testing.T) {
	cursor := &vectorindex.IvfSearchCursor{
		RankedCentroidIDs:  makeRankedCentroidIDsForTest(200),
		Round:              1,
		NextBucketOffset:   0,
		CurrentBucketCount: 10,
	}
	state := &ivfSearchState{
		multiRoundEnabled: true,
		cursor:            cursor,
		bucketExpandStep:  50,
	}

	round, nextOffset, bucketCount, exhausted := state.cursorProgress()
	state.advanceCursor()

	require.False(t, state.cursorSameProgress(round, nextOffset, bucketCount, exhausted))
	require.Equal(t, uint(10), cursor.NextBucketOffset)
	require.Equal(t, uint(20), cursor.CurrentBucketCount)
	require.False(t, cursor.Exhausted)
}

func TestIvfSearchCallReturnsIncludeColumnsAndLazyFetchesMoreRounds(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		if rt.SearchCursor != nil {
			if len(rt.SearchCursor.RankedCentroidIDs) == 0 {
				rt.SearchCursor.RankedCentroidIDs = []int64{11, 22}
			}
			if rt.SearchCursor.CurrentBucketCount == 0 {
				rt.SearchCursor.CurrentBucketCount = 1
			}
			rt.SearchCursor.Round++
			rt.SearchCursor.Exhausted = rt.SearchCursor.NextBucketOffset+rt.SearchCursor.CurrentBucketCount >= uint(len(rt.SearchCursor.RankedCentroidIDs))
		}
		if rt.IncludeResult != nil {
			rt.IncludeResult.ColNames = []string{"rank"}
			rt.IncludeResult.Data = map[string][]any{"rank": nil}
			rt.IncludeResult.Nulls = map[string][]bool{"rank": nil}
		}

		if rt.SearchCursor.Round == 1 {
			rt.IncludeResult.Data["rank"] = []any{int32(7)}
			rt.IncludeResult.Nulls["rank"] = []bool{false}
			return []any{int64(1)}, []float64{2.0}, nil
		}
		rt.IncludeResult.Data["rank"] = []any{int32(9)}
		rt.IncludeResult.Nulls["rank"] = []bool{false}
		return []any{int64(2)}, []float64{3.0}, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	attrs := []string{"pkid", "score", catalog.SystemSI_IVFFLAT_IncludeColPrefix + "rank"}
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), attrs, param)
	ut.arg.Rets = []*plan.ColDef{
		{Name: "pkid", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "score", Typ: plan.Type{Id: int32(types.T_float64)}},
		{Name: catalog.SystemSI_IVFFLAT_IncludeColPrefix + "rank", Typ: plan.Type{Id: int32(types.T_int32)}},
	}

	tblcfg := fmt.Sprintf(
		`{"db":"db","src":"src","metadata":"__metadata","index":"__index_include_rounds","entries":"__entries","parttype":%d,"include_columns":["rank"],"include_column_types":[%d]}`,
		int32(types.T_array_float32),
		int32(types.T_int32),
	)
	inbat := makeBatchIvfSearch(ut.proc)
	ut.arg.Args = makeConstInputExprsIvfSearchWithConfig(tblcfg)
	ut.arg.Args = append(
		ut.arg.Args,
		plan2.MakePlan2StringConstExprWithType(""),
		plan2.MakePlan2Uint64ConstExprWithType(2),
		plan2.MakePlan2Uint64ConstExprWithType(1),
	)

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}

	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
	require.NoError(t, err)

	result, err := ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Equal(t, 2, result.Batch.RowCount())
	require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](result.Batch.Vecs[0], 0))
	require.Equal(t, int64(2), vector.GetFixedAtNoTypeCheck[int64](result.Batch.Vecs[0], 1))
	require.Equal(t, int32(7), vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[2], 0))
	require.Equal(t, int32(9), vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[2], 1))
}

func TestIvfSearchManyDisjointRoundsStopAtCandidateBudget(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	const (
		centroidCount = uint(200000)
		rowsPerRound  = 256
	)
	var searchCalls int
	var nextPK int64
	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		if len(rt.SearchCursor.RankedCentroidIDs) == 0 {
			rt.SearchCursor.RankedCentroidIDs = makeRankedCentroidIDsForTest(centroidCount)
		}
		if rt.SearchCursor.CurrentBucketCount == 0 {
			rt.SearchCursor.CurrentBucketCount = 1
		}
		rt.SearchCursor.Round++
		rt.SearchCursor.Exhausted = rt.SearchCursor.NextBucketOffset+rt.SearchCursor.CurrentBucketCount >= centroidCount

		roundKeys := make([]any, rowsPerRound)
		roundDistances := make([]float64, rowsPerRound)
		for i := range roundKeys {
			nextPK++
			roundKeys[i] = nextPK
			roundDistances[i] = float64(nextPK)
		}
		searchCalls++
		return roundKeys, roundDistances, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion
	cache.Cache = cache.NewVectorIndexCache()

	param := `{"op_type":"vector_l2_ops","lists":"200000"}`
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)
	inbat := makeBatchIvfSearch(ut.proc)
	ut.arg.Args = append(
		makeConstInputExprsIvfSearchWithConfig(
			fmt.Sprintf(`{"db":"db","src":"src","metadata":"__metadata","index":"__index_many_rounds","entries":"__entries","parttype":%d}`, int32(types.T_array_float32)),
		),
		plan2.MakePlan2StringConstExprWithType(""),
		plan2.MakePlan2Uint64ConstExprWithType(rowsPerRound),
		plan2.MakePlan2Uint64ConstExprWithType(1),
	)
	const candidateBudget = uint64(1024)
	ut.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(candidateBudget)
	ut.arg.IndexReaderParam = &plan.IndexReaderParam{Limit: plan2.MakePlan2Uint64ConstExprWithType(candidateBudget)}

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}
	require.NoError(t, ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil))

	state := ut.arg.ctr.state.(*ivfSearchState)
	totalRows := 0
	for {
		result, callErr := state.call(ut.arg, ut.proc)
		require.NoError(t, callErr)
		if result.Status == vm.ExecStop {
			break
		}
		totalRows += result.Batch.RowCount()
		// Centroid slices are disjoint, so only the current SQL round needs to
		// remain resident regardless of how many rows earlier rounds returned.
		require.LessOrEqual(t, len(state.keys), rowsPerRound)
		require.LessOrEqual(t, cap(state.keys), 2*rowsPerRound)
	}

	require.Equal(t, 4, searchCalls)
	require.Equal(t, int(candidateBudget), totalRows)
	require.Equal(t, searchCalls*rowsPerRound, totalRows)
	require.True(t, state.cursor.Exhausted)
}

func TestIvfSearchCallPreservesNullableIncludeColumn(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		rt.IncludeResult.ColNames = []string{"rank"}
		rt.IncludeResult.Data = map[string][]any{"rank": {nil}}
		rt.IncludeResult.Nulls = map[string][]bool{"rank": {true}}
		return []any{int64(1)}, []float64{2.0}, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion
	cache.Cache = cache.NewVectorIndexCache()

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	attrs := []string{"pkid", "score", catalog.SystemSI_IVFFLAT_IncludeColPrefix + "rank"}
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), attrs, param)
	ut.arg.Rets = []*plan.ColDef{
		{Name: "pkid", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "score", Typ: plan.Type{Id: int32(types.T_float64)}},
		{Name: catalog.SystemSI_IVFFLAT_IncludeColPrefix + "rank", Typ: plan.Type{Id: int32(types.T_int32)}},
	}

	tblcfg := fmt.Sprintf(
		`{"db":"db","src":"src","metadata":"__metadata","index":"__index_include_null","entries":"__entries","parttype":%d,"include_columns":["rank"],"include_column_types":[%d]}`,
		int32(types.T_array_float32),
		int32(types.T_int32),
	)
	inbat := makeBatchIvfSearch(ut.proc)
	ut.arg.Args = makeConstInputExprsIvfSearchWithConfig(tblcfg)

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}

	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
	require.NoError(t, err)

	result, err := ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Equal(t, 1, result.Batch.RowCount())
	require.True(t, result.Batch.Vecs[2].IsNull(0))
}

func TestIvfSearchStartReadsOptionalQueryScopedArgs(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		require.Equal(t, "`__mo_index_include_category` >= 20", rt.PushdownFilterSQL)
		require.Equal(t, uint(12), rt.SearchRoundLimit)
		require.Equal(t, uint(10), rt.BucketExpandStep)
		return []any{int64(1)}, []float64{2.0}, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)
	inbat := makeBatchIvfSearch(ut.proc)

	ut.arg.Args = append(
		makeConstInputExprsIvfSearch(),
		plan2.MakePlan2StringConstExprWithType("`__mo_index_include_category` >= 20"),
		plan2.MakePlan2Uint64ConstExprWithType(12),
		plan2.MakePlan2Uint64ConstExprWithType(10),
	)

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}

	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
	require.NoError(t, err)
}

func TestIvfSearchStartKeepsLegacyRuntimePathWithoutIncludeArgs(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		require.Nil(t, rt.IncludeResult)
		require.Nil(t, rt.RequestedIncludeColumns)
		require.Empty(t, rt.PushdownFilterSQL)
		require.Zero(t, rt.SearchRoundLimit)
		require.Zero(t, rt.BucketExpandStep)
		require.Nil(t, rt.SearchCursor)
		return []any{int64(1)}, []float64{1.0}, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion
	cache.Cache = cache.NewVectorIndexCache()

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)
	inbat := makeBatchIvfSearch(ut.proc)

	ut.arg.Args = makeConstInputExprsIvfSearchWithConfig(
		fmt.Sprintf(`{"db":"db","src":"src","metadata":"__metadata","index":"__index_legacy_runtime_path","entries":"__entries","parttype": %d}`, int32(types.T_array_float32)),
	)
	ut.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(3)
	ut.arg.IndexReaderParam = &plan.IndexReaderParam{
		Limit: plan2.MakePlan2Uint64ConstExprWithType(12),
	}

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}

	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
	require.NoError(t, err)
}

func TestIvfSearchIncludeLimitZeroSkipsAllSearchWork(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	var algoCalls, versionCalls int
	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		algoCalls++
		return &MockIvfSearch[float32]{}, nil
	}
	getVersion = func(sqlproc *sqlexec.SqlProcess, tblcfg vectorindex.IndexTableConfig) (int64, error) {
		versionCalls++
		return 0, nil
	}

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"100\"}"
	includeAttr := catalog.SystemSI_IVFFLAT_IncludeColPrefix + "rank"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), []string{"pkid", "score", includeAttr}, param)
	ut.arg.Rets = []*plan.ColDef{
		{Name: "pkid", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "score", Typ: plan.Type{Id: int32(types.T_float64)}},
		{Name: includeAttr, Typ: plan.Type{Id: int32(types.T_int32)}},
	}
	ut.arg.Args = append(
		makeConstInputExprsIvfSearch(),
		plan2.MakePlan2StringConstExprWithType(""),
		plan2.MakePlan2Uint64ConstExprWithType(1),
		plan2.MakePlan2Uint64ConstExprWithType(1),
	)
	ut.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(0)

	require.NoError(t, ut.arg.Prepare(ut.proc))
	inbat := makeBatchIvfSearch(ut.proc)
	for i := range ut.arg.ctr.executorsForArgs {
		var err error
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}

	require.NoError(t, ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil))
	result, err := ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Zero(t, algoCalls)
	require.Zero(t, versionCalls)
	state := ut.arg.ctr.state.(*ivfSearchState)
	require.True(t, state.emptyResult)
	require.Zero(t, state.emittedCandidates)
	require.Nil(t, state.cursor)
}

func TestIvfSearchStartResetsRoundStatePerNthRow(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	type searchCall struct {
		query            []float32
		searchRoundLimit uint
		nextBucketOffset uint
		currentBucketCnt uint
	}
	var calls []searchCall

	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		q := append([]float32(nil), query.([]float32)...)
		call := searchCall{query: q, searchRoundLimit: rt.SearchRoundLimit}
		if rt.SearchCursor != nil {
			call.nextBucketOffset = rt.SearchCursor.NextBucketOffset
			call.currentBucketCnt = rt.SearchCursor.CurrentBucketCount
			if len(rt.SearchCursor.RankedCentroidIDs) == 0 {
				rt.SearchCursor.RankedCentroidIDs = []int64{11, 22, 33}
			}
			if rt.SearchCursor.CurrentBucketCount == 0 {
				rt.SearchCursor.CurrentBucketCount = 1
			}
			rt.SearchCursor.Round++
			rt.SearchCursor.Exhausted = rt.SearchCursor.NextBucketOffset+rt.SearchCursor.CurrentBucketCount >= uint(len(rt.SearchCursor.RankedCentroidIDs))
		}
		calls = append(calls, call)

		if len(q) > 0 && q[0] == 0 {
			if rt.SearchCursor != nil && rt.SearchCursor.Round == 1 {
				return []any{}, []float64{}, nil
			}
			return []any{int64(1)}, []float64{1.0}, nil
		}
		return []any{int64(2)}, []float64{2.0}, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion
	cache.Cache = cache.NewVectorIndexCache()

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)
	inbat := makeBatchIvfSearch(ut.proc)
	ut.arg.Args = append(
		makeConstInputExprsIvfSearchWithConfig(
			fmt.Sprintf(`{"db":"db","src":"src","metadata":"__metadata","index":"__index_nthrow_reset","entries":"__entries","parttype": %d}`, int32(types.T_array_float32)),
		),
		plan2.MakePlan2StringConstExprWithType(""),
		plan2.MakePlan2Uint64ConstExprWithType(2),
		plan2.MakePlan2Uint64ConstExprWithType(1),
	)

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}

	queryVec := vector.NewVec(types.New(types.T_array_float32, 3, 0))
	require.NoError(t, vector.AppendArray(queryVec, []float32{0, 1, 2}, false, ut.proc.Mp()))
	require.NoError(t, vector.AppendArray(queryVec, []float32{9, 9, 9}, false, ut.proc.Mp()))
	ut.arg.ctr.argVecs[1] = queryVec

	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
	require.NoError(t, err)
	_, err = ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.NoError(t, err)

	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 1, nil)
	require.NoError(t, err)

	require.Len(t, calls, 3)
	require.Equal(t, []float32{0, 1, 2}, calls[0].query)
	require.Equal(t, uint(2), calls[0].searchRoundLimit)
	require.Equal(t, uint(0), calls[0].nextBucketOffset)
	require.Equal(t, uint(0), calls[0].currentBucketCnt)

	require.Equal(t, []float32{0, 1, 2}, calls[1].query)
	require.Equal(t, uint(2), calls[1].searchRoundLimit)
	require.Equal(t, uint(1), calls[1].nextBucketOffset)
	require.Equal(t, uint(2), calls[1].currentBucketCnt)

	require.Equal(t, []float32{9, 9, 9}, calls[2].query)
	require.Equal(t, uint(2), calls[2].searchRoundLimit)
	require.Equal(t, uint(0), calls[2].nextBucketOffset)
	require.Equal(t, uint(0), calls[2].currentBucketCnt)
}

func TestIvfSearchStartFailsWhenIncludeDataMisaligns(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		rt.IncludeResult.ColNames = []string{"rank"}
		rt.IncludeResult.Data = map[string][]any{"rank": nil}
		return []any{int64(1)}, []float64{2.0}, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	attrs := []string{"pkid", "score", catalog.SystemSI_IVFFLAT_IncludeColPrefix + "rank"}
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), attrs, param)
	ut.arg.Rets = []*plan.ColDef{
		{Name: "pkid", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "score", Typ: plan.Type{Id: int32(types.T_float64)}},
		{Name: catalog.SystemSI_IVFFLAT_IncludeColPrefix + "rank", Typ: plan.Type{Id: int32(types.T_int32)}},
	}
	tblcfg := fmt.Sprintf(
		`{"db":"db","src":"src","metadata":"__metadata","index":"__index_include_mismatch","entries":"__entries","parttype":%d,"include_columns":["rank"],"include_column_types":[%d]}`,
		int32(types.T_array_float32),
		int32(types.T_int32),
	)
	inbat := makeBatchIvfSearch(ut.proc)
	ut.arg.Args = makeConstInputExprsIvfSearchWithConfig(tblcfg)

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}

	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "include data length mismatch")
}

func TestIvfSearchCallContinuesAfterManyEmptyRounds(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	var calls int
	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		calls++
		if rt.SearchCursor != nil {
			if len(rt.SearchCursor.RankedCentroidIDs) == 0 {
				rt.SearchCursor.RankedCentroidIDs = make([]int64, 200)
				for i := range rt.SearchCursor.RankedCentroidIDs {
					rt.SearchCursor.RankedCentroidIDs[i] = int64(i + 1)
				}
			}
			if rt.SearchCursor.CurrentBucketCount == 0 {
				rt.SearchCursor.CurrentBucketCount = 1
			}
			rt.SearchCursor.Round++
			rt.SearchCursor.Exhausted = rt.SearchCursor.NextBucketOffset+rt.SearchCursor.CurrentBucketCount >= uint(len(rt.SearchCursor.RankedCentroidIDs))
			if rt.SearchCursor.Round >= 7 {
				return []any{int64(99)}, []float64{9.9}, nil
			}
		}
		return []any{}, []float64{}, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)
	inbat := makeBatchIvfSearch(ut.proc)
	ut.arg.Args = makeConstInputExprsIvfSearchWithConfig(
		fmt.Sprintf(`{"db":"db","src":"src","metadata":"__metadata","index":"__index_empty_rounds","entries":"__entries","parttype": %d}`, int32(types.T_array_float32)),
	)
	ut.arg.Args = append(
		ut.arg.Args,
		plan2.MakePlan2StringConstExprWithType(""),
		plan2.MakePlan2Uint64ConstExprWithType(1),
		plan2.MakePlan2Uint64ConstExprWithType(1),
	)

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}

	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
	require.NoError(t, err)

	state := ut.arg.ctr.state.(*ivfSearchState)
	result, err := state.call(ut.arg, ut.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Equal(t, 1, result.Batch.RowCount())
	require.GreaterOrEqual(t, calls, 7)
}

func TestIvfSearchUnfilteredStopsAfterInitialProbeSatisfiesBudget(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	var calls int
	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		calls++
		if rt.SearchCursor != nil {
			if len(rt.SearchCursor.RankedCentroidIDs) == 0 {
				rt.SearchCursor.RankedCentroidIDs = []int64{11, 22, 33}
			}
			if rt.SearchCursor.CurrentBucketCount == 0 {
				rt.SearchCursor.CurrentBucketCount = 1
			}
			rt.SearchCursor.Round++
		}
		return []any{int64(1), int64(2)}, []float64{1.0, 2.0}, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion
	cache.Cache = cache.NewVectorIndexCache()

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)
	inbat := makeBatchIvfSearch(ut.proc)
	ut.arg.Args = append(
		makeConstInputExprsIvfSearchWithConfig(
			fmt.Sprintf(`{"db":"db","src":"src","metadata":"__metadata","index":"__index_limit_stop","entries":"__entries","parttype": %d}`, int32(types.T_array_float32)),
		),
		plan2.MakePlan2StringConstExprWithType(""),
		plan2.MakePlan2Uint64ConstExprWithType(2),
		plan2.MakePlan2Uint64ConstExprWithType(1),
	)
	ut.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(2)

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}

	err = ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil)
	require.NoError(t, err)

	result, err := ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Equal(t, 2, result.Batch.RowCount())

	result, err = ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Equal(t, 1, calls)
}

func TestIvfSearchPushdownExpandsOnlyUntilCandidateBudget(t *testing.T) {
	oldNewIvfAlgo := newIvfAlgo
	oldGetVersion := getVersion
	defer func() {
		newIvfAlgo = oldNewIvfAlgo
		getVersion = oldGetVersion
	}()

	var calls int
	mock := &MockIvfSearch[float32]{}
	mock.searchFn = func(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
		calls++
		require.NotEmpty(t, rt.PushdownFilterSQL)
		if len(rt.SearchCursor.RankedCentroidIDs) == 0 {
			rt.SearchCursor.RankedCentroidIDs = makeRankedCentroidIDsForTest(100)
		}
		if rt.SearchCursor.CurrentBucketCount == 0 {
			rt.SearchCursor.CurrentBucketCount = 1
		}
		rt.SearchCursor.Round++
		if calls == 1 {
			return []any{int64(1)}, []float64{1.0}, nil
		}
		return []any{int64(2), int64(3), int64(4), int64(5)}, []float64{2.0, 3.0, 4.0, 5.0}, nil
	}

	newIvfAlgo = func(idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (cache.VectorIndexSearchIf, error) {
		return mock, nil
	}
	getVersion = mockVersion
	cache.Cache = cache.NewVectorIndexCache()

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"100\"}"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)
	inbat := makeBatchIvfSearch(ut.proc)
	ut.arg.Args = append(
		makeConstInputExprsIvfSearchWithConfig(
			fmt.Sprintf(`{"db":"db","src":"src","metadata":"__metadata","index":"__index_pushdown_stop","entries":"__entries","parttype": %d}`, int32(types.T_array_float32)),
		),
		plan2.MakePlan2StringConstExprWithType("`_mo_index_include_category` = 7"),
		plan2.MakePlan2Uint64ConstExprWithType(13),
		plan2.MakePlan2Uint64ConstExprWithType(1),
	)
	ut.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(3)

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	for i := range ut.arg.ctr.executorsForArgs {
		ut.arg.ctr.argVecs[i], err = ut.arg.ctr.executorsForArgs[i].Eval(ut.proc, []*batch.Batch{inbat}, nil)
		require.NoError(t, err)
	}
	require.NoError(t, ut.arg.ctr.state.start(ut.arg, ut.proc, 0, nil))

	result, err := ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Equal(t, 3, result.Batch.RowCount())

	result, err = ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Equal(t, 2, result.Batch.RowCount())

	result, err = ut.arg.ctr.state.call(ut.arg, ut.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Equal(t, 2, calls)
	require.True(t, ut.arg.ctr.state.(*ivfSearchState).cursor.Exhausted)
}

func TestIvfSearchPreparePrefersLargerIndexReaderLimit(t *testing.T) {
	newIvfAlgo = newMockIvfAlgoFn
	getVersion = mockVersion

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)

	ut.arg.Args = makeConstInputExprsIvfSearchWithConfig(
		fmt.Sprintf(`{"db":"db","src":"src","metadata":"__metadata","index":"__index_limit_precedence","entries":"__entries","parttype": %d}`, int32(types.T_array_float32)),
	)
	ut.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(3)
	ut.arg.IndexReaderParam = &plan.IndexReaderParam{
		Limit: plan2.MakePlan2Uint64ConstExprWithType(15),
	}
	ut.arg.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{UseMembershipFilter: true}}

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	state := ut.arg.ctr.state.(*ivfSearchState)
	require.Equal(t, uint64(15), state.limit)
}

func TestIvfSearchPrepareUsesIndexReaderLimitWithoutRuntimeFilter(t *testing.T) {
	newIvfAlgo = newMockIvfAlgoFn
	getVersion = mockVersion

	param := "{\"op_type\": \"vector_l2_ops\", \"lists\": \"3\"}"
	ut := newIvfSearchTestCase(t, mpool.MustNewZero(), ivfsearchdefaultAttrs, param)

	ut.arg.Args = makeConstInputExprsIvfSearchWithConfig(
		fmt.Sprintf(`{"db":"db","src":"src","metadata":"__metadata","index":"__index_limit_no_runtime_filter","entries":"__entries","parttype": %d}`, int32(types.T_array_float32)),
	)
	ut.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(3)
	ut.arg.IndexReaderParam = &plan.IndexReaderParam{
		Limit: plan2.MakePlan2Uint64ConstExprWithType(15),
	}

	err := ut.arg.Prepare(ut.proc)
	require.NoError(t, err)
	state := ut.arg.ctr.state.(*ivfSearchState)
	require.Equal(t, uint64(15), state.limit)
}

func makeBatchIvfSearchFail(proc *process.Process) []failBatch {

	failBatches := make([]failBatch, 0, 3)

	{
		tblcfg := ``
		ret := []*plan.Expr{
			{
				Typ: plan.Type{
					Id:    int32(types.T_varchar),
					Width: 512,
				},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_Sval{
							Sval: tblcfg,
						},
					},
				},
			},

			plan2.MakePlan2Vecf32ConstExprWithType("[0,1,2]", 3),
		}

		bat := batch.NewWithSize(2)

		bat.Vecs[0] = vector.NewVec(types.New(types.T_varchar, 128, 0))     // index table config
		bat.Vecs[1] = vector.NewVec(types.New(types.T_array_float32, 3, 0)) // float32 array [3]float32

		vector.AppendBytes(bat.Vecs[0], []byte(tblcfg), false, proc.Mp())

		v := []float32{0, 1, 2}
		vector.AppendArray(bat.Vecs[1], v, false, proc.Mp())

		bat.SetRowCount(1)

		failBatches = append(failBatches, failBatch{ret, bat})

	}
	{
		//tblcfg := `{"db":"db", "src":"src", "metadata":"__metadata", "index":"__index"}`
		ret := []*plan.Expr{
			{

				Typ: plan.Type{
					Id: int32(types.T_int64),
				},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_I64Val{
							I64Val: 1,
						},
					},
				},
			},

			plan2.MakePlan2Vecf32ConstExprWithType("[0,1,2]", 3),
		}

		bat := batch.NewWithSize(2)

		bat.Vecs[0] = vector.NewVec(types.New(types.T_int64, 8, 0))         // index table config
		bat.Vecs[1] = vector.NewVec(types.New(types.T_array_float32, 3, 0)) // float32 array [3]float32

		vector.AppendFixed(bat.Vecs[0], int64(1), false, proc.Mp())

		v := []float32{0, 1, 2}
		vector.AppendArray(bat.Vecs[1], v, false, proc.Mp())

		bat.SetRowCount(1)

		failBatches = append(failBatches, failBatch{ret, bat})

	}
	{
		tblcfg := `{"db":"db", "src":"src", "metadata":"__metadata", "index":"__index"}`
		ret := []*plan.Expr{
			{
				Typ: plan.Type{
					Id:    int32(types.T_varchar),
					Width: 512,
				},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_Sval{
							Sval: tblcfg,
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
							I64Val: 1,
						},
					},
				},
			},
		}

		bat := batch.NewWithSize(2)

		bat.Vecs[0] = vector.NewVec(types.New(types.T_varchar, 128, 0)) // index table config
		bat.Vecs[1] = vector.NewVec(types.New(types.T_int64, 8, 0))     // pkid int64

		vector.AppendBytes(bat.Vecs[0], []byte(tblcfg), false, proc.Mp())
		vector.AppendFixed(bat.Vecs[1], int64(1), false, proc.Mp())

		bat.SetRowCount(1)

		failBatches = append(failBatches, failBatch{ret, bat})

	}
	return failBatches
}

func (m *MockIvfSearch[T]) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, _ *vectorindex.SearchOutput) error {
	return nil
}
