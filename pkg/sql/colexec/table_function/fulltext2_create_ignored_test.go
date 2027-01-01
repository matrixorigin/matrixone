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

package table_function

import (
	"errors"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

func ft2IgnoredCfgWithOpts(t *testing.T, cfg fulltext2.TableConfig) string {
	t.Helper()
	b, err := json.Marshal(cfg)
	require.NoError(t, err)
	return string(b)
}

func ft2IgnoredCfg(t *testing.T, ignored string, limit int64, pkey string) string {
	return ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
		ThreadsBuild:  1,
		DbName:        "db",
		IndexTable:    "__idx",
		MetadataTable: "__meta",
		Parser:        "json",
		IgnoredTable:  ignored,
		MaxBadRecords: limit,
		PKey:          pkey,
	})
}

func ft2CreateVarcharPkArgVecs(t *testing.T, mp *mpool.MPool, cfg, pk string, texts ...string) (*TableFunction, []*vector.Vector) {
	t.Helper()
	pkVec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(pkVec, []byte(pk), false, mp))
	vecs := make([]*vector.Vector, 0, 2+len(texts))
	vecs = append(vecs, ft2ConstStr(t, mp, cfg), pkVec)
	args := make([]*plan.Expr, 0, 2+len(texts))
	args = append(args, makeStrConstExpr(cfg), makeStrConstExpr("pk"))
	for _, s := range texts {
		tv := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(tv, []byte(s), false, mp))
		vecs = append(vecs, tv)
		args = append(args, makeStrConstExpr("col"))
	}
	tf := newFT2TF([]string{"status"}, ft2StatusRets())
	tf.Args = args
	tf.ctr.argVecs = vecs
	return tf, vecs
}

func freeVecsOnCleanup(t *testing.T, mp *mpool.MPool, vecs []*vector.Vector) {
	t.Helper()
	t.Cleanup(func() {
		for _, v := range vecs {
			v.Free(mp)
		}
	})
}

// A row whose text is not JSON is left out and recorded within the limit; one more fails the build.
func TestFulltext2CreateLeavesOutInvalidJSON(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	lookups := installOrdinaryMaintenanceRelations(t, proc)
	mockIndexTxn(t, proc, func(string, executor.StatementOption) (executor.Result, error) {
		return executor.Result{}, nil
	})
	var sqls []string
	var policies []*executor.IndexRelationPolicy
	prev := fulltext2_runSql
	t.Cleanup(func() { fulltext2_runSql = prev })
	fulltext2_runSql = func(p *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		sqls = append(sqls, sql)
		policies = append(policies, p.IndexRelationPolicy)
		return executor.Result{}, nil
	}

	cfg := ft2IgnoredCfg(t, "__ign", 1, "id")
	st := &fulltext2CreateState{}
	tfGood, goodVecs := ft2CreateArgVecs(t, mp, cfg, 1, `{"a":"ok"}`)
	freeVecsOnCleanup(t, mp, goodVecs)
	tf, badVecs := ft2CreateArgVecs(t, mp, cfg, 3, "{bad")
	freeVecsOnCleanup(t, mp, badVecs)
	t.Cleanup(func() { st.free(tf, proc, false, nil) })
	require.NoError(t, st.start(tfGood, proc, 0, nil))
	require.NoError(t, st.start(tf, proc, 0, nil))
	require.Equal(t, 3, *lookups, "the store, metadata and ignored tables are admitted")
	require.Equal(t, int64(1), st.ignored.spill.Len())
	admitted := st.policy

	require.NoError(t, st.end(tf, proc))
	joined := strings.Join(sqls, ";")
	require.Contains(t, joined, "REPLACE INTO `db`.`__ign`")
	require.Contains(t, joined, "(3, 20351, 'the text the index parses as JSON is not valid JSON: ")
	for i, sql := range sqls {
		if strings.Contains(sql, "`__ign`") {
			require.Same(t, admitted, policies[i], "the ignored rows are written under the admitted policy")
		}
	}

	tf2, badVecs2 := ft2CreateArgVecs(t, mp, cfg, 4, "[worse")
	freeVecsOnCleanup(t, mp, badVecs2)
	err := st.start(tf2, proc, 0, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexTooManyBadRecords), "%v", err)
	st.free(tf, proc, false, nil)
	require.Nil(t, st.ignored)
}

func TestFulltext2CreateWithoutIgnoredTable(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	installOrdinaryMaintenanceRelations(t, proc)
	st := &fulltext2CreateState{}
	tf, _ := ft2CreateArgVecs(t, mp, ft2IgnoredCfg(t, "", 0, "id"), 3, "{bad")
	err := st.start(tf, proc, 0, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexInvalidJSON), "%v", err)
}

// A composite primary key, the serial of its parts, is recorded in hex.
func TestFulltext2CreateLeaveOutCompositeKey(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	st := &fulltext2CreateState{tblcfg: fulltext2.TableConfig{PKey: catalog.CPrimaryKeyColName}, ignored: newIgnoredBuild(st0Cfg(), "")}
	t.Cleanup(st.ignored.close)
	pk := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(pk, []byte{0x01, 0xff}, false, mp))
	tf := newFT2TF([]string{"status"}, ft2StatusRets())
	tf.ctr.argVecs = []*vector.Vector{nil, pk}
	require.NoError(t, st.leaveOut(tf, proc, 0, moerr.NewIndexInvalidJSONNoCtx("x")))
	require.Equal(t, "X'01FF'", st.ignored.firstPk)
	require.ErrorContains(t, st.leaveOut(tf, proc, 0, moerr.NewInternalErrorNoCtx("io")), "io", "not a reason a row cannot be stored")
}

func st0Cfg() vectorindex.IndexTableConfig {
	return vectorindex.IndexTableConfig{IgnoredTable: "__ign", MaxBadRecords: 5}
}

func TestFulltext2CreateAllBadAndEdgeCases(t *testing.T) {
	for _, threads := range []int64{1, 4} {
		mode := "serial"
		if threads > 1 {
			mode = "parallel"
		}
		t.Run(mode, func(t *testing.T) {
			t.Run("all bad rows fail before writing ignored table", func(t *testing.T) {
				mp := mpool.MustNewZero()
				proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
				installOrdinaryMaintenanceRelations(t, proc)
				var sqls []string
				prev := fulltext2_runSql
				t.Cleanup(func() { fulltext2_runSql = prev })
				fulltext2_runSql = func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
					sqls = append(sqls, sql)
					return executor.Result{}, nil
				}

				cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
					ThreadsBuild: threads, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
					Parser: "json", IgnoredTable: "__ign", MaxBadRecords: 10, PKey: "id",
				})
				st := &fulltext2CreateState{}
				tf1, vecs1 := ft2CreateArgVecs(t, mp, cfg, 1, "{x")
				freeVecsOnCleanup(t, mp, vecs1)
				tf2, vecs2 := ft2CreateArgVecs(t, mp, cfg, 2, "[y")
				freeVecsOnCleanup(t, mp, vecs2)
				t.Cleanup(func() { st.free(tf1, proc, false, nil) })
				require.NoError(t, st.start(tf1, proc, 0, nil))
				require.NoError(t, st.start(tf2, proc, 0, nil))
				err := st.end(tf2, proc)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexAllRowsBad), "%v", err)
				require.Contains(t, err.Error(), "any of the 2 rows; row 1:")
				require.Empty(t, sqls, "all-bad build must fail without persisting ignored rows")
			})

			t.Run("NULL row does not mask all-bad rows", func(t *testing.T) {
				mp := mpool.MustNewZero()
				proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
				installOrdinaryMaintenanceRelations(t, proc)
				prev := fulltext2_runSql
				t.Cleanup(func() { fulltext2_runSql = prev })
				fulltext2_runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
					return executor.Result{}, nil
				}

				cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
					ThreadsBuild: threads, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
					Parser: "json", IgnoredTable: "__ign", MaxBadRecords: 10, PKey: "id",
				})
				st := &fulltext2CreateState{}
				tfNull, nullVecs := ft2CreateNullableArgVecs(t, mp, cfg, 1, nil)
				freeVecsOnCleanup(t, mp, nullVecs)
				tfBad, badVecs := ft2CreateNullableArgVecs(t, mp, cfg, 2, "{bad")
				freeVecsOnCleanup(t, mp, badVecs)
				t.Cleanup(func() { st.free(tfBad, proc, false, nil) })
				require.NoError(t, st.start(tfNull, proc, 0, nil))
				require.NoError(t, st.start(tfBad, proc, 0, nil))
				err := st.end(tfBad, proc)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexAllRowsBad), "%v", err)
				require.Contains(t, err.Error(), "any of the 1 rows; row 2:")
			})

			t.Run("valid zero-token JSON row counts as kept row", func(t *testing.T) {
				mp := mpool.MustNewZero()
				proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
				installOrdinaryMaintenanceRelations(t, proc)
				var sqls []string
				prev := fulltext2_runSql
				t.Cleanup(func() { fulltext2_runSql = prev })
				fulltext2_runSql = func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
					sqls = append(sqls, sql)
					return executor.Result{}, nil
				}

				cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
					ThreadsBuild: threads, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
					Parser: "json", IgnoredTable: "__ign", MaxBadRecords: 1, PKey: "id",
				})
				st := &fulltext2CreateState{}
				tfEmptyObj, emptyVecs := ft2CreateArgVecs(t, mp, cfg, 1, "{}")
				freeVecsOnCleanup(t, mp, emptyVecs)
				tfBad, badVecs := ft2CreateArgVecs(t, mp, cfg, 2, "{bad")
				freeVecsOnCleanup(t, mp, badVecs)
				t.Cleanup(func() { st.free(tfBad, proc, false, nil) })
				require.NoError(t, st.start(tfEmptyObj, proc, 0, nil))
				require.NoError(t, st.start(tfBad, proc, 0, nil))
				require.NoError(t, st.end(tfBad, proc))
				require.Len(t, sqls, 1)
				require.Contains(t, sqls[0], "REPLACE INTO `db`.`__ign`")
			})

			t.Run("valid zero-token json_value row counts as kept row", func(t *testing.T) {
				mp := mpool.MustNewZero()
				proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
				installOrdinaryMaintenanceRelations(t, proc)
				var sqls []string
				prev := fulltext2_runSql
				t.Cleanup(func() { fulltext2_runSql = prev })
				fulltext2_runSql = func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
					sqls = append(sqls, sql)
					return executor.Result{}, nil
				}

				cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
					ThreadsBuild: threads, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
					Parser: "json_value", IgnoredTable: "__ign", MaxBadRecords: 1, PKey: "id",
				})
				st := &fulltext2CreateState{}
				tfEmptyObj, emptyVecs := ft2CreateArgVecs(t, mp, cfg, 1, "{}")
				freeVecsOnCleanup(t, mp, emptyVecs)
				tfBad, badVecs := ft2CreateArgVecs(t, mp, cfg, 2, "{bad")
				freeVecsOnCleanup(t, mp, badVecs)
				t.Cleanup(func() { st.free(tfBad, proc, false, nil) })
				require.NoError(t, st.start(tfEmptyObj, proc, 0, nil))
				require.NoError(t, st.start(tfBad, proc, 0, nil))
				require.NoError(t, st.end(tfBad, proc))
				require.Len(t, sqls, 1)
				require.Contains(t, sqls[0], "REPLACE INTO `db`.`__ign`")
			})

			t.Run("stopword-only non-NULL text row counts as kept row", func(t *testing.T) {
				mp := mpool.MustNewZero()
				proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
				installOrdinaryMaintenanceRelations(t, proc)
				prev := fulltext2_runSql
				t.Cleanup(func() { fulltext2_runSql = prev })
				fulltext2_runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
					return executor.Result{}, nil
				}

				cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
					ThreadsBuild: threads, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
					Parser: "ngram", TokenFilters: []string{"stop"}, IgnoredTable: "__ign", MaxBadRecords: 1, PKey: "id",
				})
				st := &fulltext2CreateState{}
				tfStop, stopVecs := ft2CreateArgVecs(t, mp, cfg, 1, "the")
				freeVecsOnCleanup(t, mp, stopVecs)
				t.Cleanup(func() { st.free(tfStop, proc, false, nil) })
				require.NoError(t, st.start(tfStop, proc, 0, nil))
				require.Equal(t, int64(1), st.ignored.kept)
				require.NoError(t, st.end(tfStop, proc))
			})

			t.Run("non-NULL INCLUDE column with all-NULL text does not mask all-bad", func(t *testing.T) {
				mp := mpool.MustNewZero()
				proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
				installOrdinaryMaintenanceRelations(t, proc)
				prev := fulltext2_runSql
				t.Cleanup(func() { fulltext2_runSql = prev })
				fulltext2_runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
					return executor.Result{}, nil
				}

				cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
					ThreadsBuild: threads, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
					Parser: "json", IgnoredTable: "__ign", MaxBadRecords: 10, PKey: "id",
					IncludeTypes: []int32{int32(types.T_varchar)},
				})
				st := &fulltext2CreateState{}
				// 2 text cols (both NULL) + 1 INCLUDE col ("inc")
				tfNullTexts, nullVecs := ft2CreateNullableArgVecs(t, mp, cfg, 1, nil, nil, "inc")
				freeVecsOnCleanup(t, mp, nullVecs)
				// 2 text cols (first valid JSON, second invalid JSON) + 1 INCLUDE col ("inc")
				tfMixedBad, badVecs := ft2CreateNullableArgVecs(t, mp, cfg, 2, `{"a":"ok"}`, "{bad", "inc")
				freeVecsOnCleanup(t, mp, badVecs)
				t.Cleanup(func() { st.free(tfMixedBad, proc, false, nil) })
				require.NoError(t, st.start(tfNullTexts, proc, 0, nil))
				require.NoError(t, st.start(tfMixedBad, proc, 0, nil))
				err := st.end(tfMixedBad, proc)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexAllRowsBad), "%v", err)
				require.Contains(t, err.Error(), "any of the 1 rows; row 2:")
			})

			t.Run("all-NULL table succeeds with zero SQL", func(t *testing.T) {
				mp := mpool.MustNewZero()
				proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
				installOrdinaryMaintenanceRelations(t, proc)
				var sqls []string
				prev := fulltext2_runSql
				t.Cleanup(func() { fulltext2_runSql = prev })
				fulltext2_runSql = func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
					sqls = append(sqls, sql)
					return executor.Result{}, nil
				}

				cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
					ThreadsBuild: threads, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
					Parser: "json", IgnoredTable: "__ign", MaxBadRecords: 10, PKey: "id",
				})
				st := &fulltext2CreateState{}
				tfNull, nullVecs := ft2CreateNullableArgVecs(t, mp, cfg, 1, nil)
				freeVecsOnCleanup(t, mp, nullVecs)
				t.Cleanup(func() { st.free(tfNull, proc, false, nil) })
				require.NoError(t, st.start(tfNull, proc, 0, nil))
				require.NoError(t, st.end(tfNull, proc))
				require.Empty(t, sqls)
			})
		})
	}
}

func TestFulltext2CreateAllBadVarcharPkAndBoundedReason(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	installOrdinaryMaintenanceRelations(t, proc)
	var sqls []string
	prev := fulltext2_runSql
	t.Cleanup(func() { fulltext2_runSql = prev })
	fulltext2_runSql = func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		sqls = append(sqls, sql)
		return executor.Result{}, nil
	}

	cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
		ThreadsBuild: 1, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
		Parser: "json", IgnoredTable: "__ign", MaxBadRecords: 10, PKey: "doc_id",
	})
	st := &fulltext2CreateState{}
	longBad := "{" + strings.Repeat("中", 600)
	tf, vecs := ft2CreateVarcharPkArgVecs(t, mp, cfg, `o'reilly\中文`, longBad)
	freeVecsOnCleanup(t, mp, vecs)
	t.Cleanup(func() { st.free(tf, proc, false, nil) })
	require.NoError(t, st.start(tf, proc, 0, nil))
	err := st.end(tf, proc)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexAllRowsBad), "%v", err)
	require.Contains(t, err.Error(), `row o'reilly\中文: `, "display PK must match CAST(pk AS VARCHAR) without SQL quotes")
	require.True(t, strings.HasSuffix(err.Error(), "..."), "long JSON error must be bounded")
	require.Empty(t, sqls)
}

func TestFulltext2CreateResetClearsIgnoredState(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	installOrdinaryMaintenanceRelations(t, proc)
	mockIndexTxn(t, proc, func(string, executor.StatementOption) (executor.Result, error) {
		return executor.Result{}, nil
	})
	var sqls []string
	prev := fulltext2_runSql
	t.Cleanup(func() { fulltext2_runSql = prev })
	fulltext2_runSql = func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		sqls = append(sqls, sql)
		return executor.Result{}, nil
	}

	cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
		ThreadsBuild: 1, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
		Parser: "json", IgnoredTable: "__ign", MaxBadRecords: 1, PKey: "id",
	})
	st := &fulltext2CreateState{}
	tfBad, badVecs := ft2CreateArgVecs(t, mp, cfg, 1, "{bad")
	freeVecsOnCleanup(t, mp, badVecs)
	tfGood, goodVecs := ft2CreateArgVecs(t, mp, cfg, 2, `{"a":"hello"}`)
	freeVecsOnCleanup(t, mp, goodVecs)
	t.Cleanup(func() { st.free(tfGood, proc, false, nil) })

	// First run: only bad row -> fails with all-bad, then operator resets.
	require.NoError(t, st.start(tfBad, proc, 0, nil))
	err := st.end(tfBad, proc)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexAllRowsBad), "%v", err)
	st.reset(tfBad, proc)

	// Second run: only good row -> must succeed without stale bad row from first run.
	require.NoError(t, st.start(tfGood, proc, 0, nil))
	require.NoError(t, st.end(tfGood, proc))
	require.NotContains(t, strings.Join(sqls, ";"), "REPLACE INTO `db`.`__ign`")
}

func TestFulltext2CreatePipelineErrorNotMaskedByAllBad(t *testing.T) {
	boom := errors.New("chunk write failed")
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	installOrdinaryMaintenanceRelations(t, proc)
	mockIndexTxn(t, proc, func(string, executor.StatementOption) (executor.Result, error) {
		return executor.Result{}, boom
	})
	prev := fulltext2_runSql
	t.Cleanup(func() { fulltext2_runSql = prev })
	fulltext2_runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{}, nil
	}

	cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
		ThreadsBuild: 1, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
		Parser: "json", IgnoredTable: "__ign", MaxBadRecords: 5, PKey: "id",
	})
	st := &fulltext2CreateState{}
	tfGood, goodVecs := ft2CreateArgVecs(t, mp, cfg, 1, `{"a":"hello"}`)
	freeVecsOnCleanup(t, mp, goodVecs)
	tfBad, badVecs := ft2CreateArgVecs(t, mp, cfg, 2, "{bad")
	freeVecsOnCleanup(t, mp, badVecs)
	t.Cleanup(func() { st.free(tfBad, proc, false, nil) })
	require.NoError(t, st.start(tfGood, proc, 0, nil))
	require.NoError(t, st.start(tfBad, proc, 0, nil))
	// Even if kept were 0, sealSegment write failure must propagate rather than be masked by allBad.
	st.ignored.kept = 0
	err := st.end(tfBad, proc)
	require.ErrorIs(t, err, boom)
}

func TestFulltext2CreateOversizedJSONValueRejectedAtAdmission(t *testing.T) {
	for _, threads := range []int64{1, 2} {
		t.Run("threads="+map[int64]string{1: "1", 2: "2"}[threads], func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			installOrdinaryMaintenanceRelations(t, proc)
			cfg := ft2IgnoredCfgWithOpts(t, fulltext2.TableConfig{
				ThreadsBuild: threads, DbName: "db", IndexTable: "__idx", MetadataTable: "__meta",
				Parser: "json_value", IgnoredTable: "__ign", MaxBadRecords: 5, PKey: "id",
			})
			st := &fulltext2CreateState{}
			tfOk, okVecs := ft2CreateArgVecs(t, mp, cfg, 1, `{"a":"`+strings.Repeat("x", fulltext2.MaxTermDictKeyBytes)+`"}`)
			freeVecsOnCleanup(t, mp, okVecs)
			tfBig, bigVecs := ft2CreateArgVecs(t, mp, cfg, 2, `{"a":"`+strings.Repeat("z", fulltext2.MaxTermDictKeyBytes+1)+`"}`)
			freeVecsOnCleanup(t, mp, bigVecs)
			t.Cleanup(func() { st.free(tfOk, proc, false, nil) })

			require.NoError(t, st.start(tfOk, proc, 0, nil))
			err := st.start(tfBig, proc, 0, nil)
			require.True(t, fulltext2.IsTermDictKeyTooLarge(err), "%v", err)
			require.False(t, moerr.IsMoErrCode(err, moerr.ErrIndexInvalidJSON), "%v", err)
			require.Zero(t, st.ignored.spill.Len(), "oversized key must fail explicitly rather than be ignored as invalid JSON")
		})
	}
}
