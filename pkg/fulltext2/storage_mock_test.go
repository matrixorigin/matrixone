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

package fulltext2

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	executortest "github.com/matrixorigin/matrixone/pkg/util/executor/test"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	cuvscdc "github.com/matrixorigin/matrixone/pkg/vectorindex/cuvs"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

func installPersistenceExecutor(t *testing.T, sp *sqlexec.SqlProcess, execFn func(string, executor.StatementOption) (executor.Result, error)) {
	t.Helper()
	ctrl := gomock.NewController(t)
	sqlExec := executortest.NewMockSQLExecutor(ctrl)
	txnExec := executortest.NewMockTxnExecutor(ctrl)
	rt := moruntime.ServiceRuntime(sp.GetService())
	prev, exists := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, prev)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
		}
	})
	sqlExec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, fn func(executor.TxnExecutor) error, _ executor.Options) error {
		return fn(txnExec)
	}).AnyTimes()
	sqlExec.EXPECT().Exec(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string, opts executor.Options) (executor.Result, error) {
		return execFn(sql, opts.StatementOption())
	}).AnyTimes()
	txnExec.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(execFn).AnyTimes()
	txnExec.EXPECT().Txn().Return(nil).AnyTimes()
}

// swapRunSql / swapRunStreamingSql install a mock and return a restore func. The engine
// indirects sqlexec.RunSql / RunStreamingSql through these package vars so DB round-trips
// are mockable.
func swapRunSql(t *testing.T, fn func(*sqlexec.SqlProcess, string) (executor.Result, error)) {
	prev := runSql
	runSql = fn
	t.Cleanup(func() { runSql = prev })
}

func swapRunStreamingSql(t *testing.T, fn func(context.Context, *sqlexec.SqlProcess, string, chan executor.Result, chan error) (executor.Result, error)) {
	prev := runStreamingSql
	runStreamingSql = fn
	t.Cleanup(func() { runStreamingSql = prev })
}

// docsAndBytesBatch is what baseDocCountAndBytes reads: SUM(nrow), SUM(filesize).
func docsAndBytesBatch(mp *mpool.MPool, ndoc, bytes int64) *batch.Batch {
	b := batch.NewWithSize(2)
	b.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	b.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	_ = vector.AppendFixed[int64](b.Vecs[0], ndoc, false, mp)
	_ = vector.AppendFixed[int64](b.Vecs[1], bytes, false, mp)
	b.SetRowCount(1)
	return b
}

func metaBatch(mp *mpool.MPool, checksum string, filesize, recency int64) *batch.Batch {
	b := batch.NewWithSize(3)
	b.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	b.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	b.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	_ = vector.AppendBytes(b.Vecs[0], []byte(checksum), false, mp)
	_ = vector.AppendFixed[int64](b.Vecs[1], filesize, false, mp)
	_ = vector.AppendFixed[int64](b.Vecs[2], recency, false, mp)
	b.SetRowCount(1)
	return b
}

// chunkBatch splits buf into (chunk_id, data) rows of <= MaxChunkSize bytes, the shape
// the base-chunk streaming reader consumes.
func chunkBatch(mp *mpool.MPool, buf []byte) *batch.Batch {
	nchunks := (len(buf) + vectorindex.MaxChunkSize - 1) / vectorindex.MaxChunkSize
	if nchunks == 0 {
		nchunks = 0
	}
	b := batch.NewWithSize(2)
	b.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	b.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < nchunks; i++ {
		off := i * vectorindex.MaxChunkSize
		end := off + vectorindex.MaxChunkSize
		if end > len(buf) {
			end = len(buf)
		}
		_ = vector.AppendFixed[int64](b.Vecs[0], int64(i), false, mp)
		_ = vector.AppendBytes(b.Vecs[1], buf[off:end], false, mp)
	}
	b.SetRowCount(nchunks)
	return b
}

func mockSqlProc(t *testing.T) (*sqlexec.SqlProcess, *mpool.MPool) {
	proc := testutil.NewProc(t)
	return sqlexec.NewSqlProcess(proc), proc.Mp()
}

func TestReadMetadata(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()

	// found row.
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{metaBatch(mp, "chk", 42, 7)}}, nil
	})
	checksum, filesize, recency, found, err := readMetadata(sp, cfg, "id0")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "chk", checksum)
	require.Equal(t, int64(42), filesize)
	require.Equal(t, int64(7), recency)

	// no rows → found=false.
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: nil}, nil
	})
	_, _, _, found, err = readMetadata(sp, cfg, "id0")
	require.NoError(t, err)
	require.False(t, found)

	// runSql error is surfaced.
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{}, moerr.NewInternalErrorNoCtx("boom")
	})
	_, _, _, _, err = readMetadata(sp, cfg, "id0")
	require.Error(t, err)
}

func TestScanHelpers(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()

	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 13, 0)}}, nil
	})

	n, err := CountTailChunks(sp, cfg)
	require.NoError(t, err)
	require.Equal(t, int64(13), n)

	n, err = SumBaseNrow(sp, cfg)
	require.NoError(t, err)
	require.Equal(t, int64(13), n)

	n, err = NextTailChunkId(sp, cfg)
	require.NoError(t, err)
	require.Equal(t, int64(13), n)

	// error path.
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{}, moerr.NewInternalErrorNoCtx("boom")
	})
	_, err = SumBaseNrow(sp, cfg)
	require.Error(t, err)
}

func TestLoadBudgetGates(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()

	// small doc/byte counts fit comfortably → nil.
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 100, 0)}}, nil
	})
	require.NoError(t, checkBaseLoadBudget(sp, cfg))
	require.NoError(t, checkTailLoadBudget(sp, cfg, 0))

	// an enormous count exceeds the CN budget → actionable error (no int64 overflow).
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, int64(1)<<40, 0)}}, nil
	})
	require.Error(t, checkBaseLoadBudget(sp, cfg))
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, int64(1)<<50, 0)}}, nil
	})
	require.Error(t, checkTailLoadBudget(sp, cfg, 0))
}

func TestLoadAllBasesEmpty(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()

	// enumerate returns no ids → no bases (never touches LoadFromStorage).
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: nil}, nil
	})
	bases, err := LoadAllBases(sp, cfg)
	require.NoError(t, err)
	require.Empty(t, bases)
}

func TestLoadTailSegmentsEmpty(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()

	// dispatch by SQL: the budget gate is a SUM(LENGTH(...)) 1-col scan; the tail SELECT
	// (chunk_id, data) returns no rows → empty tail.
	swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		if strings.Contains(sql, "LENGTH(") {
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 0, 0)}}, nil
		}
		return executor.Result{Mp: mp, Batches: nil}, nil
	})
	segs, deletes, err := LoadTailSegments(sp, cfg)
	require.NoError(t, err)
	require.Empty(t, segs)
	require.Empty(t, deletes)
}

func TestLoadAllBasesRunSqlError(t *testing.T) {
	sp, _ := mockSqlProc(t)
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{}, moerr.NewInternalErrorNoCtx("base enumeration failed")
	})

	_, err := LoadAllBases(sp, testStorageCfg())
	require.ErrorContains(t, err, "base enumeration failed")
}

func TestLoadFromStorageOpenError(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{metaBatch(mp, "chk", 1, 0)}}, nil
	})
	files := swapIndexFiles(t)
	files.openErr = moerr.NewInternalErrorNoCtx("open failed")

	_, err := LoadFromStorage(sp, cfg, "seg0")
	require.ErrorContains(t, err, "open failed")
}

func TestLoadTailSegmentsErrorPaths(t *testing.T) {
	// loadFrames serves rows as the tail's frame metadata and files as their index files.
	loadFrames := func(t *testing.T, rows []frameRow, files map[int64][]byte) ([]*Segment, map[any]int64, error) {
		t.Helper()
		sp, mp := mockSqlProc(t)
		var stored, chunks int64
		for _, r := range rows {
			stored += int64(len(r.frame))
			chunks += FrameChunkCount(len(r.frame))
		}
		fake := swapIndexFiles(t)
		swapTailSql(t, mp, stored, chunks, chunks, rows, fake.storeFrames(files))
		return LoadTailSegments(sp, testStorageCfg())
	}
	loadFrame := func(t *testing.T, start int64, frame []byte) ([]*Segment, map[any]int64, error) {
		return loadFrames(t, []frameRow{{start: start, frame: frame}}, map[int64][]byte{start: frame})
	}

	t.Run("budget", func(t *testing.T) {
		sp, _ := mockSqlProc(t)
		swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
			return executor.Result{}, moerr.NewInternalErrorNoCtx("tail budget failed")
		})
		_, _, err := LoadTailSegments(sp, testStorageCfg())
		require.ErrorContains(t, err, "tail budget failed")
	})

	t.Run("frame query", func(t *testing.T) {
		sp, mp := mockSqlProc(t)
		swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
			if strings.Contains(sql, "ORDER BY") {
				return executor.Result{}, moerr.NewInternalErrorNoCtx("tail query failed")
			}
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 0, 0)}}, nil
		})
		_, _, err := LoadTailSegments(sp, testStorageCfg())
		require.ErrorContains(t, err, "tail query failed")
	})

	t.Run("missing frame file", func(t *testing.T) {
		frame, err := FrameDeletes(int32(types.T_int64), []DeleteRecord{{Pk: int64(7)}})
		require.NoError(t, err)
		_, _, err = loadFrames(t, []frameRow{{start: 0, frame: frame}}, nil)
		require.ErrorContains(t, err, "missing chunk")
	})

	t.Run("bad frame", func(t *testing.T) {
		frame := []byte("bad frame")
		_, _, err := loadFrames(t, []frameRow{{start: 0, frame: frame, checksum: "00000000"}}, map[int64][]byte{0: frame})
		require.Error(t, err)
	})

	t.Run("checksum mismatch", func(t *testing.T) {
		frame, err := FrameDeletes(int32(types.T_int64), []DeleteRecord{{Pk: int64(7)}})
		require.NoError(t, err)
		_, _, err = loadFrames(t, []frameRow{{start: 0, frame: frame, checksum: "00000000"}}, map[int64][]byte{0: frame})
		require.ErrorContains(t, err, "checksum mismatch")
	})

	t.Run("invalid insert payload", func(t *testing.T) {
		_, _, err := loadFrame(t, 0, cuvscdc.FrameCdcChunk([]byte{1}, nil, 1, 0, 0))
		require.Error(t, err)
	})

	t.Run("invalid delete payload", func(t *testing.T) {
		_, _, err := loadFrame(t, 0, cuvscdc.FrameCdcChunk([]byte{1}, nil, 0, 1, 0))
		require.Error(t, err)
	})

	t.Run("valid delete", func(t *testing.T) {
		frame, err := FrameDeletes(int32(types.T_int64), []DeleteRecord{{Pk: int64(7)}})
		require.NoError(t, err)
		segs, deletes, err := loadFrame(t, 4, frame)
		require.NoError(t, err)
		require.Empty(t, segs)
		require.Equal(t, int64(4), deletes[int64(7)])
	})
}

// swapTailSql answers a tail load: stored bytes and chunks covered by frame rows, the tail's
// chunk count, its frame rows and its chunk rows.
func swapTailSql(t *testing.T, mp *mpool.MPool, stored, covered, total int64, rows []frameRow, chunks []TailChunk) {
	swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "SUM("):
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, stored, covered)}}, nil
		case strings.Contains(sql, "COUNT("):
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, total, 0)}}, nil
		case strings.Contains(sql, "ORDER BY"):
			return executor.Result{Mp: mp, Batches: []*batch.Batch{frameRowsBatch(t, mp, rows)}}, nil
		default:
			return executor.Result{Mp: mp, Batches: []*batch.Batch{tailChunkBatch(mp, chunks)}}, nil
		}
	})
}

// A tail whose chunks frame rows do not all account for, written before every frame had a
// metadata row, is read from its chunk rows; no index file is opened.
func TestLoadTailSegmentsWithoutFrameRows(t *testing.T) {
	ins := NewBuilder("t", int32(types.T_int64))
	feed(t, ins, int64(1), "hello")
	seg, err := ins.Finish()
	require.NoError(t, err)
	insFrame, err := FrameSegment(seg)
	require.NoError(t, err)
	delFrame, err := FrameDeletes(int32(types.T_int64), []DeleteRecord{{Pk: int64(9)}})
	require.NoError(t, err)
	chunks := append(splitFrameChunks(3, insFrame), splitFrameChunks(3+FrameChunkCount(len(insFrame)), delFrame)...)
	total := int64(len(chunks))

	for name, covered := range map[string][]frameRow{
		"no frame rows":          nil,
		"older frames have none": {{start: 3 + FrameChunkCount(len(insFrame)), frame: delFrame}},
	} {
		t.Run(name, func(t *testing.T) {
			sp, mp := mockSqlProc(t)
			var stored, n int64
			for _, r := range covered {
				stored += int64(len(r.frame))
				n += FrameChunkCount(len(r.frame))
			}
			swapTailSql(t, mp, stored, n, total, covered, chunks)
			files := swapIndexFiles(t)
			segs, deletes, err := LoadTailSegments(sp, testStorageCfg())
			require.NoError(t, err)
			t.Cleanup(func() { freeSegs(segs) })
			require.Len(t, segs, 1)
			require.Equal(t, int64(3), segs[0].Recency)
			require.False(t, segs[0].isStoredBase)
			require.Equal(t, 3+FrameChunkCount(len(insFrame)), deletes[int64(9)])
			require.Zero(t, files.opens, "the chunk rows are read, not index files")
		})
	}

	t.Run("gap", func(t *testing.T) {
		sp, mp := mockSqlProc(t)
		swapTailSql(t, mp, 0, 0, 2, nil, []TailChunk{{ChunkId: 1, Data: []byte("x")}, {ChunkId: 3, Data: []byte("x")}})
		_, _, err := LoadTailSegments(sp, testStorageCfg())
		require.ErrorContains(t, err, "gap or duplicate")
	})
}

// TestLoadFromStorageRoundTrip mocks the metadata read and the index file with a REAL
// serialized segment, exercising the full decode path (open → mmap → decode).
func TestLoadFromStorageRoundTrip(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()

	b := NewBuilder("seg0", int32(types.T_int64))
	feed(t, b, int64(1), "hello", "world")
	feed(t, b, int64(2), "hello", "matrix")
	seg, err := b.Finish()
	require.NoError(t, err)
	seg.Id = "seg0"
	seg.Recency = 5
	buf, err := seg.Serialize()
	require.NoError(t, err)
	checksum := vectorindex.CheckSumFromBuffer(buf)
	filesize := int64(len(buf))

	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{metaBatch(mp, checksum, filesize, 5)}}, nil
	})
	files := swapIndexFiles(t)
	files.put("seg0", 0, 0, buf)

	loaded, err := LoadFromStorage(sp, cfg, "seg0")
	require.NoError(t, err)
	t.Cleanup(loaded.Free)
	require.Equal(t, "seg0", loaded.Id)
	require.Equal(t, int64(5), loaded.Recency)
	require.True(t, loaded.isStoredBase)
	require.Equal(t, seg.N, loaded.N)
	df, ok := loaded.lookupLoadedDF("hello")
	require.True(t, ok)
	require.Equal(t, 2, df)

	// A checksum authenticates bytes, not their internal structure. Persist a
	// matching checksum for a blob whose "hello" entry has a valid DF header but
	// an invalid block directory. Load does not validate all directories: header DF
	// remains readable, while search rejects the corrupted entry independently.
	badDirectory := corruptSerializedTermDirectory(t, buf, "hello")
	badDirectoryChecksum := vectorindex.CheckSumFromBuffer(badDirectory)
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{metaBatch(mp, badDirectoryChecksum, int64(len(badDirectory)), 5)}}, nil
	})
	files.put("seg0", 0, 0, badDirectory)
	loaded, err = LoadFromStorage(sp, cfg, "seg0")
	require.NoError(t, err)
	t.Cleanup(loaded.Free)
	df, ok = loaded.lookupLoadedDF("hello")
	require.True(t, ok)
	require.Equal(t, 2, df)
	_, ok = loaded.LookupLoaded("hello")
	require.False(t, ok)
	_, ok = loaded.LookupLoaded("world")
	require.True(t, ok)

	// the index file is opened with the metadata checksum; a file that does not match it
	// is rejected.
	bad := append([]byte(nil), badDirectory...)
	bad[0] ^= 0xFF
	files.put("seg0", 0, 0, bad)
	_, err = LoadFromStorage(sp, cfg, "seg0")
	require.ErrorContains(t, err, "checksum mismatch")

	// missing metadata → clear error.
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: nil}, nil
	})
	_, err = LoadFromStorage(sp, cfg, "seg0")
	require.ErrorContains(t, err, "metadata not found")
}

// TestCompactSegmentsFoldsTail drives the full MERGE: no bases + a forged tag=1 tail
// insert frame ⇒ the tail is folded into a fresh base. runSql dispatches by SQL text
// (the user's "different runSql for different SQLs") and DELETE/INSERT writes succeed.
func TestCompactSegmentsFoldsTail(t *testing.T) {
	sp, mp := mockSqlProc(t)
	sp.Proc.Base.SessionInfo.Account = "tenant"
	sp.Proc.Base.SessionInfo.Role = "accountadmin"
	cfg := testStorageCfg()

	// forge a tail insert frame carrying two docs.
	tb := NewBuilder("tail", int32(types.T_int64))
	feed(t, tb, int64(1), "hello", "world")
	feed(t, tb, int64(2), "hello", "matrix")
	tseg, err := tb.Finish()
	require.NoError(t, err)
	framed, err := FrameSegment(tseg)
	require.NoError(t, err)

	var deleteAllRan, insertRan bool
	swapRunSql(t, func(execProc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		account, role := execProc.StatementOption().SessionIdentity()
		require.Equal(t, "tenant", account)
		require.Equal(t, "accountadmin", role)

		switch {
		case strings.Contains(sql, "GREATEST"): // NextTailChunkId
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 100, 0)}}, nil
		// Scalar sums come first: the tail-size and base-total queries both mention the tail
		// id (one selects those rows, the other excludes them), so matching on the id alone
		// would hand them a batch of chunk data.
		case strings.Contains(sql, "SUM("):
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 1, 0)}}, nil
		case strings.Contains(sql, "ORDER BY"): // the tail's frame rows
			return executor.Result{Mp: mp, Batches: []*batch.Batch{frameRowsBatch(t, mp, []frameRow{{start: 1, frame: framed}})}}, nil
		case strings.Contains(sql, " IN ("): // the one-chunk frame's chunk row
			return executor.Result{Mp: mp, Batches: []*batch.Batch{tailChunkBatch(mp, []TailChunk{{ChunkId: 1, Data: framed}})}}, nil
		case strings.HasPrefix(strings.TrimSpace(sql), "SELECT"): // LoadAllBases enumerate → no bases
			return executor.Result{Mp: mp, Batches: nil}, nil
		default: // DELETE / INSERT writes succeed
			// The bases' metadata delete is the one that SPARES the tail frame rows;
			// DeleteTailSqls' own delete names the same prefix without the negation.
			if strings.HasPrefix(sql, "DELETE") && strings.Contains(sql, notTailFrame()) {
				deleteAllRan = true
			}
			if strings.HasPrefix(sql, "INSERT") {
				insertRan = true
			}
			return executor.Result{Mp: mp}, nil
		}
	})

	installPersistenceExecutor(t, sp, func(sql string, opts executor.StatementOption) (executor.Result, error) { return runSql(sp, sql) })
	files := swapIndexFiles(t)

	nlive, err := CompactSegments(sp, cfg, 0, 0)
	require.NoError(t, err)
	require.Equal(t, 2, nlive) // both docs are live → folded into the fresh base
	require.True(t, deleteAllRan, "MERGE must clear prior bases first")
	require.True(t, insertRan, "MERGE must persist the rebuilt base")
	require.Len(t, files.files, 1, "MERGE writes the rebuilt base as one index file")
	account, role := sp.StatementOption().SessionIdentity()
	require.Equal(t, "tenant", account)
	require.Equal(t, "accountadmin", role)
}

// twoIdBatch renders a 2-row index_id enumerate result.
func twoIdBatch(mp *mpool.MPool, a, b string) *batch.Batch {
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	_ = vector.AppendBytes(bat.Vecs[0], []byte(a), false, mp)
	_ = vector.AppendBytes(bat.Vecs[0], []byte(b), false, mp)
	bat.SetRowCount(2)
	return bat
}

// loadOneBase round-trips a real serialized segment through LoadFromStorage (mocked
// metadata + chunk stream), returning the mapped segment.
func loadOneBase(t *testing.T, sp *sqlexec.SqlProcess, mp *mpool.MPool, cfg TableConfig, id string) *Segment {
	t.Helper()
	b := NewBuilder(id, int32(types.T_int64))
	feed(t, b, int64(1), "hello")
	seg, err := b.Finish()
	require.NoError(t, err)
	seg.Id = id
	buf, err := seg.Serialize()
	require.NoError(t, err)
	swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		return executor.Result{Mp: mp, Batches: []*batch.Batch{metaBatch(mp, vectorindex.CheckSumFromBuffer(buf), int64(len(buf)), 0)}}, nil
	})
	swapIndexFiles(t).put(id, 0, 0, buf)
	m, err := LoadFromStorage(sp, cfg, id)
	require.NoError(t, err)
	return m
}

// TestFreeSegsReleasesMmap pins that freeSegs munmaps a loaded segment (nils mmapData),
// the primitive LoadAllBases now uses to avoid leaking on a partial load.
func TestFreeSegsReleasesMmap(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()
	m := loadOneBase(t, sp, mp, cfg, "s0")
	require.NotNil(t, m.mmapData) // mapped
	freeSegs([]*Segment{m, nil})  // nil entry must be a no-op
	require.Nil(t, m.mmapData)    // munmapped
}

// TestLoadAllBasesFreesOnPartialFailure: enumerate returns two ids; base "s0" maps, then
// base "s1" fails (metadata missing). LoadAllBases must free the already-mapped s0 before
// returning the error rather than leaking its mmap (+ spill file) — the #4 fix.
func TestLoadAllBasesFreesOnPartialFailure(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()

	b := NewBuilder("s0", int32(types.T_int64))
	feed(t, b, int64(1), "hello")
	seg, err := b.Finish()
	require.NoError(t, err)
	buf, err := seg.Serialize()
	require.NoError(t, err)

	swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "'s1'"): // readMetadata for s1 → missing → LoadFromStorage errors
			return executor.Result{Mp: mp, Batches: nil}, nil
		case strings.Contains(sql, "checksum"): // readMetadata for s0
			return executor.Result{Mp: mp, Batches: []*batch.Batch{metaBatch(mp, vectorindex.CheckSumFromBuffer(buf), int64(len(buf)), 0)}}, nil
		default: // enumerate index_id → [s0, s1]
			return executor.Result{Mp: mp, Batches: []*batch.Batch{twoIdBatch(mp, "s0", "s1")}}, nil
		}
	})
	swapRunStreamingSql(t, func(_ context.Context, _ *sqlexec.SqlProcess, _ string, sc chan executor.Result, _ chan error) (executor.Result, error) {
		sc <- executor.Result{Mp: mp, Batches: []*batch.Batch{chunkBatch(mp, buf)}}
		return executor.Result{}, nil
	})

	bases, err := LoadAllBases(sp, cfg)
	require.Error(t, err, "s1 fails to load")
	require.Nil(t, bases, "no partial slice is returned (s0 was freed)")
}

// TestCompactSegmentsNoDelta covers the early-out: empty bases + empty tail ⇒ nothing to
// compact.
func TestCompactSegmentsEmptyGeneration(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()
	frame, err := FrameDeletes(int32(types.T_int64), []DeleteRecord{{Pk: int64(101)}})
	require.NoError(t, err)
	var writes []string
	var failMeta bool
	swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		var b *batch.Batch
		switch {
		case strings.Contains(sql, "GREATEST"):
			b = docsAndBytesBatch(mp, 43, 0)
		case strings.Contains(sql, "SUM("):
			b = docsAndBytesBatch(mp, int64(len(frame)), 1)
		case strings.Contains(sql, "COUNT("):
			b = docsAndBytesBatch(mp, 1, 0)
		case strings.Contains(sql, "ORDER BY"):
			b = frameRowsBatch(t, mp, []frameRow{{start: 42, frame: frame}})
		case strings.Contains(sql, " IN ("):
			b = tailChunkBatch(mp, []TailChunk{{ChunkId: 42, Data: frame}})
		case strings.HasPrefix(sql, "SELECT"):
			return executor.Result{}, nil
		default:
			writes = append(writes, sql)
			if failMeta && strings.HasPrefix(sql, "INSERT INTO `db`.`__meta`") {
				return executor.Result{}, moerr.NewInternalErrorNoCtx("marker metadata failed")
			}
			return executor.Result{}, nil
		}
		return executor.Result{Mp: mp, Batches: []*batch.Batch{b}}, nil
	})

	n, err := CompactSegments(sp, cfg, 0, 0)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Len(t, writes, 6)
	require.Contains(t, writes[4], "'cdc_tail', 43")
	require.Contains(t, writes[5], "'cdc_tail:43'")

	failMeta = true
	_, err = CompactSegments(sp, cfg, 0, 0)
	require.ErrorContains(t, err, "marker metadata failed")
}

func TestCompactSegmentsNoDelta(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()

	swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		if strings.Contains(sql, "LENGTH(") {
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 0, 0)}}, nil
		}
		return executor.Result{Mp: mp, Batches: nil}, nil // empty enumerate + empty tail
	})
	nlive, err := CompactSegments(sp, cfg, 0, 0)
	require.NoError(t, err)
	require.Equal(t, 0, nlive)
}

// tailChunkBatch renders forged (chunk_id, data) rows as the tail-data result batch.
func tailChunkBatch(mp *mpool.MPool, chunks []TailChunk) *batch.Batch {
	b := batch.NewWithSize(2)
	b.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	b.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	for _, c := range chunks {
		_ = vector.AppendFixed[int64](b.Vecs[0], c.ChunkId, false, mp)
		_ = vector.AppendBytes(b.Vecs[1], c.Data, false, mp)
	}
	b.SetRowCount(len(chunks))
	return b
}

func TestLoadBudgetOverflowSafe(t *testing.T) {
	cfg := testStorageCfg()
	// Near-MaxUint64 memTotal must divide before multiplying and never wrap negative.
	avail := availHeapBudget(math.MaxUint64, 1<<20)
	require.Positive(t, avail)
	require.Equal(t, int64(math.MaxInt64)-(1<<20), avail)

	// Zero memTotal must produce non-positive budget and reject positive doc loads.
	require.LessOrEqual(t, availHeapBudget(0, 1<<20), int64(0))
	require.Error(t, checkBaseLoadBudgetWithMem(context.Background(), cfg, 1, 0, 1<<20))
	require.NoError(t, checkBaseLoadBudgetWithMem(context.Background(), cfg, 0, 0, 0))

	// Negative or overflowing ndoc must never wrap below avail and admit a doomed load.
	require.Error(t, checkBaseLoadBudgetWithMem(context.Background(), cfg, -1, 16<<30, 0))
	require.Error(t, checkBaseLoadBudgetWithMem(context.Background(), cfg, math.MaxInt64/estBytesPerDocLoad+1, 16<<30, 0))
	require.Error(t, checkBaseLoadBudgetWithMem(context.Background(), cfg, math.MaxInt64, 16<<30, 0))

	// Normal within-budget and over-budget base loads behave as expected.
	require.NoError(t, checkBaseLoadBudgetWithMem(context.Background(), cfg, 1000, 8<<30, 1<<30))
	require.Error(t, checkBaseLoadBudgetWithMem(context.Background(), cfg, (8<<30)/estBytesPerDocLoad, 8<<30, 0))

	// Tail budget with huge reservedAhead or MaxUint64 memTotal must not overflow.
	sp, mp := mockSqlProc(t)
	swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		if strings.Contains(sql, "COUNT(*)") {
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 1, 0)}}, nil
		}
		return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 1<<20, 1)}}, nil
	})
	origTotal, origGo := memTotalFn, memGolangFn
	t.Cleanup(func() { memTotalFn, memGolangFn = origTotal, origGo })

	memTotalFn = func() uint64 { return math.MaxUint64 }
	memGolangFn = func() int { return 0 }
	require.NoError(t, checkTailLoadBudget(sp, cfg, 0))
	require.Error(t, checkTailLoadBudget(sp, cfg, math.MaxInt64))

	memTotalFn = func() uint64 { return 0 }
	memGolangFn = func() int { return 1 << 20 }
	require.Error(t, checkTailLoadBudget(sp, cfg, 0))
}
