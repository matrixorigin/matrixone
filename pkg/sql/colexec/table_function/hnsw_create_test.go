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
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/hnsw"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// hnswSource is the source table an hnsw_create test reads: the rows its streamed SELECT
// returns, with the type of their vector column.
type hnswSource struct {
	typ    types.T
	dim    int32
	rows   [][]float64
	sample [][]float64 // when set, SAMPLE returns just these rows
	// streamErr fails the streamed SELECT after its rows.
	streamErr error
	// failInsert injects a failure at the borrowed transaction boundary.
	failInsert func(string) error
	// untilCanceled streams the rows until the SELECT is canceled, then fails it as the SQL
	// executor does: the error is sent on the error channel and also returned.
	untilCanceled bool
	// cancelCaller cancels the caller's context after the first rows are streamed.
	cancelCaller bool
}

type hnswCreateRun struct {
	tf      *TableFunction
	proc    *process.Process
	sqls    []string
	state   *hnswCreateState
	lookups *int
}

func hnswCfg(src hnswSource, dict bool) string {
	cfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__meta", IndexTable: "__index",
		PKey: "id", KeyPart: "v", KeyPartType: int32(src.typ), KeyPartWidth: src.dim}
	if dict {
		cfg.DictTable = "__dict"
	}
	b, _ := json.Marshal(cfg)
	return string(b)
}

func (src hnswSource) batch(t *testing.T, mp *mpool.MPool) *batch.Batch {
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.New(src.typ, src.dim, 0), mp)
	for i, row := range src.rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i), false, mp))
		var b []byte
		switch src.typ {
		case types.T_array_float64:
			b = types.ArrayToBytes(row)
		case types.T_array_int8:
			v := make([]int8, len(row))
			for j, x := range row {
				v[j] = int8(x)
			}
			b = types.ArrayToBytes(v)
		default:
			v := make([]float32, len(row))
			for j, x := range row {
				v[j] = float32(x)
			}
			if src.typ == types.T_array_float16 {
				b = types.ArrayToBytes(types.Float32ToFloat16Slice(v))
			} else {
				b = types.ArrayToBytes(v)
			}
		}
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], b, false, mp))
	}
	bat.SetRowCount(len(src.rows))
	return bat
}

func int64Result(t *testing.T, mp *mpool.MPool, n int64) executor.Result {
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], n, false, mp))
	bat.SetRowCount(1)
	return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
}

// runHnswCreate prepares hnsw_create with params and cfg, then starts and ends it over src.
func runHnswCreate(t *testing.T, params, cfg string, src hnswSource) (*hnswCreateRun, error) {
	mp := mpool.MustNewZero()
	run := &hnswCreateRun{proc: testutil.NewProcessWithMPool(t, "", mp)}
	run.lookups = installOrdinaryMaintenanceRelations(t, run.proc)
	run.tf = &TableFunction{
		Attrs:    []string{"status"},
		Rets:     []*plan.ColDef{{Name: "status", Typ: plan.Type{Id: int32(types.T_int32)}}},
		FuncName: "hnsw_create",
		Params:   []byte(params),
		Args: []*plan.Expr{{
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: 512},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: cfg}}},
		}},
	}
	query := func(sql string) (executor.Result, error) {
		run.sqls = append(run.sqls, sql)
		if src.failInsert != nil && strings.HasPrefix(sql, "INSERT INTO ") {
			if err := src.failInsert(sql); err != nil {
				return executor.Result{}, err
			}
		}
		switch {
		case strings.HasPrefix(sql, "SELECT count(*)"):
			return int64Result(t, mp, int64(len(src.rows))), nil
		case strings.HasPrefix(sql, "SELECT SAMPLE("):
			sample := src
			if src.sample != nil {
				sample.rows = src.sample
			}
			bat := sample.batch(t, mp)
			bat.Vecs[0].Free(mp)
			bat.Vecs = bat.Vecs[1:]
			return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
		}
		return executor.Result{Mp: mp}, nil
	}
	mockIndexTxn(t, run.proc, func(sql string, _ executor.StatementOption) (executor.Result, error) { return query(sql) })
	oldSql, oldStream := hnsw_runSql, hnsw_runStreamingSql
	t.Cleanup(func() { hnsw_runSql, hnsw_runStreamingSql = oldSql, oldStream })
	hnsw_runSql = func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) { return query(sql) }
	callerCtx, cancelCaller := context.WithCancel(run.proc.Ctx)
	t.Cleanup(cancelCaller)
	run.proc.Ctx = callerCtx
	hnsw_runStreamingSql = func(ctx context.Context, _ *sqlexec.SqlProcess, sql string, ch chan executor.Result, errCh chan error) (executor.Result, error) {
		run.sqls = append(run.sqls, sql)
		if !src.untilCanceled {
			ch <- executor.Result{Mp: mp, Batches: []*batch.Batch{src.batch(t, mp)}}
			return executor.Result{}, src.streamErr
		}
		for {
			select {
			case <-ctx.Done():
				err := context.Cause(ctx)
				errCh <- err
				return executor.Result{}, err
			case ch <- executor.Result{Mp: mp, Batches: []*batch.Batch{src.batch(t, mp)}}:
				if src.cancelCaller {
					cancelCaller()
				}
			}
		}
	}

	require.NoError(t, run.tf.Prepare(run.proc))
	run.state = run.tf.ctr.state.(*hnswCreateState)
	for i := range run.tf.ctr.executorsForArgs {
		vec, err := run.tf.ctr.executorsForArgs[i].Eval(run.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
		run.tf.ctr.argVecs[i] = vec
	}
	t.Cleanup(func() { run.state.free(run.tf, run.proc, false, nil) })
	if err := run.state.start(run.tf, run.proc, 0, nil); err != nil {
		return run, err
	}
	res, err := run.state.call(run.tf, run.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, res.Status)
	return run, run.state.end(run.tf, run.proc)
}

func (r *hnswCreateRun) find(prefix string) []string {
	var out []string
	for _, sql := range r.sqls {
		if strings.HasPrefix(sql, prefix) {
			out = append(out, sql)
		}
	}
	return out
}

func hnswRows(n, dim int) [][]float64 {
	rows := make([][]float64, n)
	for i := range rows {
		rows[i] = make([]float64, dim)
		for d := range rows[i] {
			rows[i][d] = float64((i*7+d*3)%11) - 5
		}
	}
	return rows
}

const hnswL2 = `{"op_type": "vector_l2_ops"}`

// hnsw_create reads the source itself: it counts the vectors, streams every one into the
// build, then clears the hidden tables and persists the models.
func TestHnswCreateBuildsFromSource(t *testing.T) {
	for _, typ := range []types.T{types.T_array_float32, types.T_array_float64, types.T_array_float16} {
		t.Run(typ.String(), func(t *testing.T) {
			src := hnswSource{typ: typ, dim: 3, rows: hnswRows(20, 3)}
			run, err := runHnswCreate(t, hnswL2, hnswCfg(src, false), src)
			require.NoError(t, err)
			require.Equal(t, []string{"SELECT count(*) FROM `db`.`src` WHERE `v` IS NOT NULL"}, run.find("SELECT count"))
			require.Equal(t, []string{"SELECT `id`, `v` FROM `db`.`src` WHERE `v` IS NOT NULL"}, run.find("SELECT `id`"))
			require.Empty(t, run.find("SELECT SAMPLE"), "a float index trains no range")
			require.Equal(t, []string{
				"DELETE FROM `db`.`__meta` WHERE TRUE",
				"DELETE FROM `db`.`__index` WHERE TRUE",
			}, run.find("DELETE"))
			require.Len(t, run.find("INSERT INTO `db`.`__meta`"), 1)

			var rows int64
			for _, m := range run.models() {
				rows += m.len
			}
			require.EqualValues(t, 20, rows)
		})
	}
}

// max_index_capacity splits the build into models, the last sized to the rows left.
func TestHnswCreateCapacity(t *testing.T) {
	src := hnswSource{typ: types.T_array_float32, dim: 3, rows: hnswRows(5, 3)}
	run, err := runHnswCreate(t, `{"op_type": "vector_l2_ops", "max_index_capacity": "2"}`, hnswCfg(src, false), src)
	require.NoError(t, err)
	models := run.models()
	caps := make([]uint, 0, len(models))
	for _, m := range models {
		caps = append(caps, m.maxCapacity)
	}
	require.Equal(t, []uint{2, 2, 1}, caps)
}

func TestHnswCreateRolloverPersistenceFailure(t *testing.T) {
	for _, failAt := range []string{"second model", "metadata"} {
		t.Run(failAt, func(t *testing.T) {
			src := hnswSource{typ: types.T_array_float32, dim: 4, rows: hnswRows(32, 4)}
			fail := moerr.NewInternalErrorNoCtx("failed writing " + failAt)
			chunks := 0
			src.failInsert = func(sql string) error {
				if strings.HasPrefix(sql, "INSERT INTO `db`.`__index`") {
					chunks++
					if chunks == 2 && failAt == "second model" {
						return fail
					}
				} else if strings.HasPrefix(sql, "INSERT INTO `db`.`__meta`") {
					require.Equal(t, 2, chunks)
					return fail
				}
				return nil
			}
			// Registered before the run so this checks the TVF's own free path.
			var paths []string
			t.Cleanup(func() {
				for _, path := range paths {
					require.NoFileExists(t, path)
				}
			})
			run, err := runHnswCreate(t, `{"op_type":"vector_l2_ops","max_index_capacity":"16"}`, hnswCfg(src, false), src)
			require.ErrorIs(t, err, fail)
			require.Equal(t, 2, chunks)
			if failAt == "second model" {
				require.Empty(t, run.find("INSERT INTO `db`.`__meta`"))
			}
			models := run.state.build.(typedHnswBuilder[float32]).GetIndexes()
			require.Len(t, models, 2)
			for _, m := range models {
				require.Nil(t, m.Index)
				require.FileExists(t, m.Path)
			}
			paths = []string{models[0].Path, models[1].Path}
		})
	}
}

// An int8 index on a float column trains its range from a sample and writes it to its dict
// table; on a vecint8 column it writes the column type's range without sampling.
func TestHnswCreateDict(t *testing.T) {
	src := hnswSource{typ: types.T_array_float32, dim: 3, rows: hnswRows(20, 3)}
	run, err := runHnswCreate(t, `{"op_type": "vector_l2_ops", "quantization": "int8"}`, hnswCfg(src, true), src)
	require.NoError(t, err)
	require.Len(t, run.find("SELECT SAMPLE(`v`, 100.000000 PERCENT) FROM `db`.`src`"), 1)
	require.Contains(t, run.find("DELETE"), "DELETE FROM `db`.`__dict` WHERE TRUE")
	dict := run.find("INSERT INTO `db`.`__dict`")
	require.Len(t, dict, 1)
	require.Contains(t, dict[0], "('quantize_min', '-5'), ('quantize_max', '5')")
	require.True(t, run.state.bounds.Set)
	for _, m := range run.models() {
		require.Equal(t, run.state.bounds, m.bounds)
	}

	src = hnswSource{typ: types.T_array_int8, dim: 3, rows: hnswRows(20, 3)}
	run, err = runHnswCreate(t, `{"op_type": "vector_l2_ops", "quantization": "int8"}`, hnswCfg(src, true), src)
	require.NoError(t, err)
	require.Empty(t, run.find("SELECT SAMPLE"))
	dict = run.find("INSERT INTO `db`.`__dict`")
	require.Len(t, dict, 1)
	require.Contains(t, dict[0], "('quantize_min', '-128'), ('quantize_max', '127')")
}

// A row left out of the index must not contribute even its finite coordinates to the range.
func TestHnswCreateQuantizedIgnoredRows(t *testing.T) {
	for _, kind := range []string{"int8", "uint8"} {
		for _, tc := range []struct {
			name   string
			rows   [][]float64
			sample [][]float64
			max    float64
		}{
			{"tiny", [][]float64{{0, 0, 0}, {1e100, 1e-38, 1e-38}}, nil, 1},
			{"outlier", [][]float64{{100000, -1e100, 100000}, {1, 0, 0}, {255, 255, 0}}, nil, 255},
			{"miss", [][]float64{{1e100, 0, 0}, {7, 7, 0}}, [][]float64{{1e100, 0, 0}}, 7},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				src := hnswSource{typ: types.T_array_float64, dim: 3, rows: tc.rows, sample: tc.sample}
				var cfg vectorindex.IndexTableConfig
				require.NoError(t, json.Unmarshal([]byte(hnswCfg(src, true)), &cfg))
				cfg.IgnoredTable, cfg.MaxBadRecords = "__ignored", 1
				b, err := json.Marshal(cfg)
				require.NoError(t, err)
				params := fmt.Sprintf(`{"op_type":"vector_l2_ops","quantization":%q}`, kind)
				run, err := runHnswCreate(t, params, string(b), src)
				require.NoError(t, err)
				want := hnsw.QuantizeBounds{Min: 0, Max: tc.max, Set: true}
				require.Equal(t, want, run.state.bounds)
				require.Len(t, run.find("REPLACE INTO `db`.`__ignored`"), 1)
				require.Contains(t, run.sqls, hnsw.DictBoundsSql("db", "__dict", want))
				require.NotEmpty(t, run.models())
				for _, model := range run.models() {
					require.Equal(t, want, model.bounds)
				}
			})
		}
	}
}

// An empty source still clears every hidden table and builds nothing.
func TestHnswCreateEmptySource(t *testing.T) {
	src := hnswSource{typ: types.T_array_float32, dim: 3}
	run, err := runHnswCreate(t, `{"op_type": "vector_l2_ops", "quantization": "int8"}`, hnswCfg(src, true), src)
	require.NoError(t, err)
	require.Empty(t, run.find("SELECT `id`"), "nothing to read")
	require.Empty(t, run.find("SELECT SAMPLE"))
	require.Equal(t, []string{
		"DELETE FROM `db`.`__meta` WHERE TRUE",
		"DELETE FROM `db`.`__index` WHERE TRUE",
		"DELETE FROM `db`.`__dict` WHERE TRUE",
	}, run.find("DELETE"))
	require.Empty(t, run.find("INSERT"), "an index built empty trains its range on its first sync")
}

func TestHnswCreateReadmitsConfigAfterReset(t *testing.T) {
	src := hnswSource{typ: types.T_array_float32, dim: 3}
	run, err := runHnswCreate(t, hnswL2, hnswCfg(src, false), src)
	require.NoError(t, err)
	checkVectorMaintenanceReuse(t, run.tf, run.proc, run.state, run.lookups, &run.state.policy)
}

func TestHnswCreateStreamError(t *testing.T) {
	src := hnswSource{typ: types.T_array_float32, dim: 3, rows: hnswRows(4, 3), streamErr: moerr.NewInternalErrorNoCtx("scan failed")}
	_, err := runHnswCreate(t, hnswL2, hnswCfg(src, false), src)
	require.ErrorContains(t, err, "scan failed")
}

// A build error or a canceled caller ends a live stream: hnsw_create returns the error
// instead of blocking on the executor, which reports a failed SELECT both on the error
// channel and as its result.
func TestHnswCreateStreamStopsOnError(t *testing.T) {
	overflow := hnswSource{typ: types.T_array_float32, dim: 3, rows: [][]float64{{1, 2, 3}, {100000, 1, 1}}, untilCanceled: true}
	canceled := hnswSource{typ: types.T_array_float32, dim: 3, rows: hnswRows(4, 3), untilCanceled: true, cancelCaller: true}
	for _, tc := range []struct {
		name, params string
		src          hnswSource
	}{
		{"build error", `{"op_type": "vector_l2_ops", "quantization": "float16"}`, overflow},
		{"caller canceled", hnswL2, canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, err := runHnswCreate(t, tc.params, hnswCfg(tc.src, false), tc.src)
				done <- err
			}()
			select {
			case err := <-done:
				require.Error(t, err)
			case <-time.After(30 * time.Second):
				t.Fatal("hnsw_create blocked after the stream failed")
			}
		})
	}
}

func TestHnswCreateBadInput(t *testing.T) {
	src := hnswSource{typ: types.T_array_float32, dim: 3, rows: hnswRows(4, 3)}
	for _, params := range []string{"{",
		`{"op_type": "vector_cos_ops"}`,
		`{"op_type": "vector_l2_ops", "m":"notnumber"}`,
		`{"op_type": "vector_l2_ops", "ef_construction":"notnumber"}`,
		`{"op_type": "vector_l2_ops", "ef_search":"notnumber"}`,
		`{"op_type": "vector_l2_ops", "quantization":"bad"}`,
	} {
		_, err := runHnswCreate(t, params, hnswCfg(src, false), src)
		require.Error(t, err, params)
	}

	noColumns, _ := json.Marshal(vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__meta", IndexTable: "__index"})
	for _, cfg := range []string{"", "{", string(noColumns)} {
		_, err := runHnswCreate(t, hnswL2, cfg, src)
		require.Error(t, err, cfg)
	}

	// a vector of the wrong dimension
	wrong := hnswSource{typ: types.T_array_float32, dim: 3, rows: [][]float64{{1, 2}}}
	_, err := runHnswCreate(t, hnswL2, hnswCfg(src, false), wrong)
	require.Error(t, err)
}

// Without table names end() runs no SQL rather than an invalid "DELETE FROM ".
func TestHnswCreateEndNoConfigSkips(t *testing.T) {
	var called bool
	old := hnsw_runSql
	defer func() { hnsw_runSql = old }()
	hnsw_runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		called = true
		return executor.Result{}, nil
	}
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	st := &hnswCreateState{}
	require.Nil(t, st.end(&TableFunction{}, proc))
	require.False(t, called, "no SQL must run without a valid table config")
}

type hnswModelInfo struct {
	len         int64
	maxCapacity uint
	bounds      hnsw.QuantizeBounds
}

// models reports the models a run built.
func (r *hnswCreateRun) models() []hnswModelInfo {
	switch b := r.state.build.(type) {
	case typedHnswBuilder[float32]:
		return modelInfos(b.GetIndexes())
	case typedHnswBuilder[float64]:
		return modelInfos(b.GetIndexes())
	case typedHnswBuilder[types.Float16]:
		return modelInfos(b.GetIndexes())
	case typedHnswBuilder[types.BF16]:
		return modelInfos(b.GetIndexes())
	case typedHnswBuilder[int8]:
		return modelInfos(b.GetIndexes())
	case typedHnswBuilder[uint8]:
		return modelInfos(b.GetIndexes())
	}
	return nil
}

func modelInfos[T types.ArrayElement](models []*hnsw.HnswModel[T]) []hnswModelInfo {
	out := make([]hnswModelInfo, 0, len(models))
	for _, m := range models {
		out = append(out, hnswModelInfo{m.Len.Load(), m.MaxCapacity, m.Bounds})
	}
	return out
}

// A row the index cannot store fails the build of an index without an ignored table. Otherwise
// the build leaves out and records up to max_bad_records such rows and fails on one more, or
// when it can store none of its rows.
func TestHnswCreateIgnoresUnstorableRows(t *testing.T) {
	src := hnswSource{typ: types.T_array_float32, dim: 2, rows: [][]float64{{1, 1}, {100000, 1}, {2, 2}}}
	twoBad := hnswSource{typ: types.T_array_float32, dim: 2, rows: [][]float64{{1, 1}, {100000, 1}, {2, 2}, {-100000, 3}}}
	params := `{"op_type": "vector_l2_ops", "quantization": "float16"}`
	cfg := func(ignored bool, maxBadRecords int64) string {
		c := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__meta", IndexTable: "__index",
			PKey: "id", KeyPart: "v", KeyPartType: int32(src.typ), KeyPartWidth: src.dim,
			MaxBadRecords: maxBadRecords}
		if ignored {
			c.IgnoredTable = "__ignored"
		}
		b, _ := json.Marshal(c)
		return string(b)
	}
	ignoredSqls := func(sqls []string) []string {
		var out []string
		for _, sql := range sqls {
			if strings.Contains(sql, "`__ignored`") {
				out = append(out, sql)
			}
		}
		return out
	}

	_, err := runHnswCreate(t, params, cfg(false, 10), src)
	require.ErrorContains(t, err, "cannot be stored as F16")

	_, err = runHnswCreate(t, params, cfg(true, 0), src)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexTooManyBadRecords), "%v", err)
	require.ErrorContains(t, err, "max_bad_records = 0 rows; row 1: ")
	require.ErrorContains(t, err, "cannot be stored as F16")

	run, err := runHnswCreate(t, params, cfg(true, 1), src)
	require.NoError(t, err)
	recorded := ignoredSqls(run.sqls)
	require.Len(t, recorded, 2, "the clear and the record of the ignored row")
	require.Contains(t, recorded[0], "DELETE FROM `db`.`__ignored`")
	require.Contains(t, recorded[1], "REPLACE INTO `db`.`__ignored`")
	require.Contains(t, recorded[1], fmt.Sprintf("(1, %d, ", moerr.ErrIndexVectorOutOfRange))

	_, err = runHnswCreate(t, params, cfg(true, 1), twoBad)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexTooManyBadRecords), "%v", err)
	require.ErrorContains(t, err, "row 3: ")

	// a build that can store none of its rows fails within the limit
	allBad := hnswSource{typ: types.T_array_float32, dim: 2, rows: [][]float64{{100000, 1}, {-100000, 3}}}
	_, err = runHnswCreate(t, params, cfg(true, 10), allBad)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexAllRowsBad), "%v", err)
	require.ErrorContains(t, err, "any of the 2 rows; row 0: ")
}
