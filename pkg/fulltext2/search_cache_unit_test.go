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
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

func newSearchProc(t *testing.T) *sqlexec.SqlProcess {
	return sqlexec.NewSqlProcess(testutil.NewProc(t))
}

// loadedSearch builds a Fulltext2Search whose Index is assembled in memory (via the
// serialize→deserialize loadedSeg path), bypassing Load/DB.
func loadedSearch(t *testing.T) *Fulltext2Search {
	bb := NewBuilder("base", int32(types.T_int64))
	feed(t, bb, int64(0), "quick", "brown", "fox")
	feed(t, bb, int64(1), "quick", "brown", "dog")
	feed(t, bb, int64(2), "lazy", "fox", "sleeps")
	seg := loadedSeg(t, bb)
	s := NewFulltext2Search(TableConfig{IndexTable: "__store", Parser: ParserDefault})
	s.idx = NewIndex([]*Segment{seg}, nil)
	s.loaded = true
	return s
}

// Unlimited normal MATCH searches emit every live document once, including
// zero/negative scores. A repeated PK in the CDC tail must replace its base
// copy, and repeated terms in one document must not multiply output rows.
func TestFulltext2SearchUnlimitedCompleteUniqueScores(t *testing.T) {
	baseBuilder := NewBuilder("base", int32(types.T_int64))
	feed(t, baseBuilder, int64(1), "common", "rare")
	feed(t, baseBuilder, int64(2), "common")
	feed(t, baseBuilder, int64(3), "common")
	base := loadedSeg(t, baseBuilder)
	t.Cleanup(func() { require.NoError(t, base.dict.Close()) })

	tailBuilder := NewBuilder("tail", int32(types.T_int64))
	feed(t, tailBuilder, int64(1), "common", "rare", "rare")
	feed(t, tailBuilder, int64(4), "common")
	tail := loadedSeg(t, tailBuilder)
	t.Cleanup(func() { require.NoError(t, tail.dict.Close()) })
	tail.Recency = 1

	s := NewFulltext2Search(TableConfig{IndexTable: "__store", Parser: ParserDefault})
	s.idx = NewIndex([]*Segment{base, tail}, nil)
	s.loaded = true
	require.Equal(t, int64(4), s.idx.NumDocs(), "duplicate PK has one live copy")

	for _, algo := range []ScoreAlgo{TfIdf, BM25} {
		for _, tc := range []struct {
			name      string
			pattern   string
			boolean   bool
			bag       bool
			signAtPK1 int
		}{
			{"natural language", "common", false, false, 0},
			{"boolean disjunction", "common rare", true, false, 1},
			{"boolean penalty", "+common ~rare", true, false, -1},
			{"bm25 mode", "common rare", false, true, 1},
		} {
			t.Run(fmt.Sprintf("%s/algo=%d", tc.name, algo), func(t *testing.T) {
				query := Fulltext2Query{Pattern: []byte(tc.pattern), Boolean: tc.boolean, BagOfWords: tc.bag, Algo: algo}
				got := make(map[int64]float32)
				keys, scores, err := s.Search(newSearchProc(t), query, vectorindex.RuntimeConfig{
					Limit: 0,
					Emit: func(out *vectorindex.SearchOutput) error {
						defer PutColumnBuffer(out.Keys)
						require.Equal(t, out.Keys.N, len(out.Dists))
						require.Empty(t, out.Keys.Nulls, "document IDs are non-NULL")
						for i, pk := range int64ColumnBuffer(out.Keys) {
							require.NotContains(t, got, pk, "one result per live document across segments")
							got[pk] = out.Dists[i]
						}
						return nil
					},
				})
				require.NoError(t, err)
				require.Empty(t, keys, "unlimited results are emitted rather than materialized")
				require.Empty(t, scores)
				require.ElementsMatch(t, []int64{1, 2, 3, 4}, keysOf(got), "complete, independently labeled live PK set")
				for _, pk := range []int64{2, 3, 4} {
					require.Equal(t, float32(0), got[pk], "ubiquitous common term has zero IDF")
				}
				// Independent scorer oracle: four live docs, rare df=1 and
				// tf=2 in the winning tail copy, docLen=3, avgDocLen=1.5.
				wantRare := 2 * math.Pow(math.Log10(4), 2)
				if algo == BM25 {
					wantRare = math.Pow(math.Log10(4), 2) * (2 * 2.5 / (2 + 1.5*(0.25+0.75*(3/1.5))))
				}
				require.InDelta(t, float64(tc.signAtPK1)*wantRare, got[1], 1e-6)
				switch tc.signAtPK1 {
				case -1:
					require.Less(t, got[1], float32(0), "penalty is retained")
				case 0:
					require.Equal(t, float32(0), got[1])
				case 1:
					require.Greater(t, got[1], float32(0), "rare repeated term contributes relevance")
				}
			})
		}
	}
}

func TestFulltext2SearchNewAndUnloaded(t *testing.T) {
	proc := newSearchProc(t)
	s := NewFulltext2Search(TableConfig{IndexTable: "__store"})
	require.Equal(t, "__store", s.cfg.IndexTable)
	require.False(t, s.loaded)

	// Search before Load → "not loaded".
	_, _, err := s.Search(proc, Fulltext2Query{Pattern: []byte("fox")}, vectorindex.RuntimeConfig{})
	require.ErrorContains(t, err, "not loaded")

	// SearchFloat32 is unsupported.
	require.ErrorContains(t, s.SearchFloat32(proc, nil, vectorindex.RuntimeConfig{}, nil, nil), "not supported")

	// Generic cache cleanup destroys failed loads too. An unloaded FULLTEXT2
	// handle therefore has to be safe to destroy.
	s.Destroy()
	require.Nil(t, s.idx)
	require.False(t, s.loaded)
}

func TestFulltext2SearchLoad(t *testing.T) {
	sp, mp := mockSqlProc(t)
	cfg := testStorageCfg()
	// Dispatch on the SQL, not on call ORDER: a stub keyed by sequence renumbers every case
	// the moment the load path gains or drops a query, which is how it breaks for reasons
	// unrelated to what it asserts.
	swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "MAX(timestamp"):
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 11, 0)}}, nil
		case strings.Contains(sql, "MAX(chunk_id"):
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 22, 0)}}, nil
		case strings.Contains(sql, "SUM(") || strings.Contains(sql, "COUNT(*)"):
			// base doc/byte sums, the tail frame sum, and the chunk-count fallback
			return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 0, 0)}}, nil
		default:
			// base id enumeration and tail chunk data: neither has rows here
			return executor.Result{Mp: mp}, nil
		}
	})

	s := NewFulltext2Search(cfg)
	require.NoError(t, s.Load(sp))
	require.True(t, s.loaded)
	require.NotNil(t, s.idx)
	require.True(t, s.genValid)
	require.Equal(t, int64(11), s.loadedTs)
	require.Equal(t, int64(22), s.loadedTail)
	s.Destroy()
}

func TestFulltext2SearchLoadErrors(t *testing.T) {
	t.Run("base budget", func(t *testing.T) {
		sp, _ := mockSqlProc(t)
		swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
			return executor.Result{}, moerr.NewInternalErrorNoCtx("base budget failed")
		})

		s := NewFulltext2Search(testStorageCfg())
		require.ErrorContains(t, s.Load(sp), "base budget failed")
	})

	t.Run("base enumeration", func(t *testing.T) {
		sp, mp := mockSqlProc(t)
		calls := 0
		swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
			calls++
			if calls == 1 {
				return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 0, 0)}}, nil
			}
			return executor.Result{}, moerr.NewInternalErrorNoCtx("base enumeration failed")
		})

		s := NewFulltext2Search(testStorageCfg())
		require.ErrorContains(t, s.Load(sp), "base enumeration failed")
	})

	t.Run("tail query", func(t *testing.T) {
		sp, mp := mockSqlProc(t)
		calls := 0
		swapRunSql(t, func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
			calls++
			switch calls {
			case 1, 3:
				return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 0, 0)}}, nil
			case 2:
				return executor.Result{Mp: mp}, nil // no base ids
			default:
				return executor.Result{}, moerr.NewInternalErrorNoCtx("tail query failed")
			}
		})

		s := NewFulltext2Search(testStorageCfg())
		require.ErrorContains(t, s.Load(sp), "tail query failed")
	})

	t.Run("generation capture", func(t *testing.T) {
		sp, mp := mockSqlProc(t)
		// Only the generation reads fail; everything the load itself needs succeeds. Keyed on
		// the SQL rather than call order, which renumbers whenever the load path changes.
		swapRunSql(t, func(_ *sqlexec.SqlProcess, sql string) (executor.Result, error) {
			switch {
			case strings.Contains(sql, "MAX("):
				return executor.Result{}, moerr.NewInternalErrorNoCtx("generation capture failed")
			case strings.Contains(sql, "SUM(") || strings.Contains(sql, "COUNT(*)"):
				return executor.Result{Mp: mp, Batches: []*batch.Batch{docsAndBytesBatch(mp, 0, 0)}}, nil
			default:
				return executor.Result{Mp: mp}, nil // no base ids and no tail chunks
			}
		})

		s := NewFulltext2Search(testStorageCfg())
		require.NoError(t, s.Load(sp))
		require.True(t, s.loaded)
		require.False(t, s.genValid)
		s.Destroy()
	})
}

// TestStaleGenSqls pins the cache-freshness generation queries: MAX(timestamp) over the
// metadata table (REBUILD/MERGE signal) and MAX(chunk_id) over the tag=1 CdcTail (CDC-append
// signal), scoped to (CdcTailId, tag=1) so a base sub-index cannot mask a fresh append.
func TestStaleGenSqls(t *testing.T) {
	cfg := TableConfig{DbName: "db", IndexTable: "__store", MetadataTable: "__meta"}
	tsSQL, tailSQL := StaleGenSqls(cfg)
	require.Contains(t, tsSQL, "MAX(timestamp)")
	require.Contains(t, tsSQL, "`db`.`__meta`")
	require.Contains(t, tailSQL, "MAX(chunk_id)")
	require.Contains(t, tailSQL, "`db`.`__store`")
	require.Contains(t, tailSQL, "tag = 1")             // tag=Tag_CdcEvents
	require.Contains(t, tailSQL, vectorindex.CdcTailId) // scoped to the single CDC tail
}

// TestIsStaleUncheckableEvicts: the index loaded fine (loadedSearch assembles segments in memory)
// but no generation was captured (genValid=false — the load-time capture failed). IsStale must
// report stale, NOT a no-op: an uncheckable entry whose TTL keeps sliding on every search would
// otherwise serve pre-CDC/rebuild data forever. Reporting stale forces a bounded evict+reload
// that retries capture and self-heals once it succeeds.
func TestIsStaleUncheckableEvicts(t *testing.T) {
	s := loadedSearch(t)
	require.False(t, s.genValid) // loaded, but generation never captured
	stale, err := s.IsStale()
	require.NoError(t, err)
	require.True(t, stale, "an entry that can't self-check freshness must be evicted, not pinned")
}

func TestFulltext2SearchEmptyIndex(t *testing.T) {
	proc := newSearchProc(t)
	s := NewFulltext2Search(TableConfig{IndexTable: "__store", Parser: ParserDefault})
	s.idx = NewIndex(nil, nil) // loaded but doc-less
	s.loaded = true

	keys, dists, err := s.Search(proc, Fulltext2Query{Pattern: []byte("fox")}, vectorindex.RuntimeConfig{})
	require.NoError(t, err)
	require.Empty(t, keys)
	require.Empty(t, dists)
}

func TestFulltext2SearchInvalidPayload(t *testing.T) {
	proc := newSearchProc(t)
	s := loadedSearch(t)
	defer s.Destroy()

	_, _, err := s.Search(proc, "not a query", vectorindex.RuntimeConfig{})
	require.ErrorContains(t, err, "invalid query payload")
}

func TestFulltext2SearchTopK(t *testing.T) {
	proc := newSearchProc(t)
	s := loadedSearch(t)
	defer s.Destroy()

	// single-term NL query with a pushed LIMIT.
	keys, dists, err := s.Search(proc, Fulltext2Query{Pattern: []byte("fox"), Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 10})
	require.NoError(t, err)
	ks, ok := keys.([]any)
	require.True(t, ok)
	require.Len(t, dists, len(ks))
	require.NotEmpty(t, ks) // "fox" hits docs 0 and 2

	// k <= 0 (no pushed LIMIT) falls back to NumDocs.
	keys, _, err = s.Search(proc, Fulltext2Query{Pattern: []byte("fox"), Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 0})
	require.NoError(t, err)
	require.NotEmpty(t, keys.([]any))

	// an absurd LIMIT past MaxInt32 is clamped, not wrapped negative.
	keys, _, err = s.Search(proc, Fulltext2Query{Pattern: []byte("fox"), Algo: BM25},
		vectorindex.RuntimeConfig{Limit: uint(math.MaxInt32) + 100})
	require.NoError(t, err)
	require.NotEmpty(t, keys.([]any))

	// bag-of-words (IN BM25 MODE) path.
	keys, _, err = s.Search(proc, Fulltext2Query{Pattern: []byte("quick fox"), BagOfWords: true, Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 10})
	require.NoError(t, err)
	require.NotEmpty(t, keys.([]any))
}

func TestFulltext2SearchStreamingEmit(t *testing.T) {
	proc := newSearchProc(t)
	s := loadedSearch(t)
	defer s.Destroy()

	// Emit set + no pushed LIMIT → streaming: results handed off via Emit, empty return.
	for _, bagOfWords := range []bool{false, true} {
		emitted := 0
		emit := func(o *vectorindex.SearchOutput) error {
			emitted += o.Keys.N
			PutColumnBuffer(o.Keys) // recycle like the real consumer
			return nil
		}
		keys, dists, err := s.Search(proc,
			Fulltext2Query{Pattern: []byte("fox"), BagOfWords: bagOfWords, Algo: BM25},
			vectorindex.RuntimeConfig{Emit: emit})
		require.NoError(t, err)
		require.Empty(t, keys)
		require.Empty(t, dists)
		require.Positive(t, emitted, "bagOfWords=%v should emit docs", bagOfWords)
	}
}

func TestFulltext2SearchDestroy(t *testing.T) {
	s := loadedSearch(t)

	// The cached config is immutable for the entry's lifetime (no UpdateConfig hook —
	// a config change evicts the entry), so Search is pure-read; here we just pin that
	// the constructed cfg is what Load queries with and that Destroy tears down cleanly.
	require.Equal(t, ParserDefault, s.cfg.Parser)

	// Destroy frees and clears the loaded index.
	s.Destroy()
	require.Nil(t, s.idx)
	require.False(t, s.loaded)
}

// TestLoadGenerationHappy stubs the package runSql to cover the fulltext2 generation reader
// (StaleGenSqls + resultScalarInt64 + the two-read LoadGeneration body).
func TestLoadGenerationHappy(t *testing.T) {
	mp := mpool.MustNewZero()
	old := runSql
	defer func() { runSql = old }()
	n := 0
	runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		n++
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		v := int64(11)
		if n == 2 {
			v = 22
		}
		require.NoError(t, vector.AppendFixed[int64](bat.Vecs[0], v, false, mp))
		bat.SetRowCount(1)
		return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
	}
	ts, tail, err := LoadGeneration(nil, TableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"})
	require.NoError(t, err)
	require.Equal(t, int64(11), ts)   // MAX(timestamp)
	require.Equal(t, int64(22), tail) // MAX(chunk_id) tag=1
}

// TestLoadGenerationRecover: if the generation read panics (e.g. a background housekeeping call
// hits a torn-down executor), LoadGeneration must recover it into an error — never let it crash
// the caller. The caller then leaves genValid=false, and IsStale evicts to retry (see
// TestIsStaleUncheckableEvicts).
func TestLoadGenerationRecover(t *testing.T) {
	old := runSql
	defer func() { runSql = old }()
	runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		panic("simulated executor teardown")
	}
	_, _, err := LoadGeneration(nil, TableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "LoadGeneration recovered")
}

// TestFulltext2IsStaleQueryError: with a captured generation and an unresolvable CN service,
// the background QueryGeneration read returns a transient/runtime error, and IsStale honors
// the StaleChecker contract by returning (false, err) so transient outages do not trigger a
// reload storm.
func TestFulltext2IsStaleQueryError(t *testing.T) {
	s := NewFulltext2Search(TableConfig{DbName: "db", MetadataTable: "m", IndexTable: "s"})
	s.genValid = true
	s.cnUUID = "no-such-cn-uuid"
	stale, err := s.IsStale()
	require.Error(t, err)
	require.False(t, stale)
}

func TestFulltext2IsStaleClassificationAndGenReset(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	int64Res := func(v int64) (executor.Result, error) {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		if err := vector.AppendFixed[int64](bat.Vecs[0], v, false, mp); err != nil {
			bat.Clean(mp)
			return executor.Result{}, err
		}
		bat.SetRowCount(1)
		return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
	}

	orig := runSqlAutoCommit
	t.Cleanup(func() { runSqlAutoCommit = orig })

	makeSearch := func() *Fulltext2Search {
		s := NewFulltext2Search(TableConfig{DbName: "db", MetadataTable: "__meta", IndexTable: "__store"})
		s.cnUUID = "cn-1"
		s.accountID = 7
		s.loadedTs = 100
		s.loadedTail = 5
		s.genValid = true
		s.buildTS = 999
		return s
	}

	t.Run("generation_unchanged_and_changed", func(t *testing.T) {
		s := makeSearch()
		var qTs, qTail int64
		call := 0
		runSqlAutoCommit = func(context.Context, string, uint32, string, string) (executor.Result, error) {
			call++
			if call%2 == 1 {
				return int64Res(qTs)
			}
			return int64Res(qTail)
		}

		qTs, qTail = 100, 5
		stale, err := s.IsStale()
		require.NoError(t, err)
		require.False(t, stale)

		qTs, qTail = 101, 5
		stale, err = s.IsStale()
		require.NoError(t, err)
		require.True(t, stale)

		qTs, qTail = 100, 6
		stale, err = s.IsStale()
		require.NoError(t, err)
		require.True(t, stale)
	})

	t.Run("drop_table_evicts_even_when_errors_joined", func(t *testing.T) {
		s := makeSearch()
		noSuchTbl := moerr.NewNoSuchTableNoCtx("db", "__meta")
		for _, injected := range []error{
			noSuchTbl,
			errors.Join(noSuchTbl, nil),
			fmt.Errorf("wrapped: %w", noSuchTbl),
		} {
			runSqlAutoCommit = func(context.Context, string, uint32, string, string) (executor.Result, error) {
				return executor.Result{}, injected
			}
			stale, err := s.IsStale()
			require.Error(t, err)
			require.True(t, stale, "ErrNoSuchTable must mark stale for %v", injected)
		}
	})

	t.Run("transient_and_bad_db_errors_do_not_evict", func(t *testing.T) {
		s := makeSearch()
		for _, injected := range []error{
			moerr.NewRPCTimeoutNoCtx(),
			errors.Join(moerr.NewRPCTimeoutNoCtx(), nil),
			moerr.NewInternalErrorNoCtx("catalog unavailable"),
			moerr.NewBadDBNoCtx("db"),
			errors.Join(moerr.NewBadDBNoCtx("db"), nil),
			context.DeadlineExceeded,
			context.Canceled,
		} {
			runSqlAutoCommit = func(context.Context, string, uint32, string, string) (executor.Result, error) {
				return executor.Result{}, injected
			}
			stale, err := s.IsStale()
			require.Error(t, err)
			require.False(t, stale, "transient/ErrBadDB error must not mark stale: %v", injected)
		}

		// Metadata read succeeds, tail read fails transiently -> keep cached entry.
		call := 0
		runSqlAutoCommit = func(context.Context, string, uint32, string, string) (executor.Result, error) {
			call++
			if call == 1 {
				return int64Res(100)
			}
			return executor.Result{}, errors.Join(moerr.NewRPCTimeoutNoCtx(), nil)
		}
		stale, err := s.IsStale()
		require.Error(t, err)
		require.False(t, stale)
	})

	t.Run("destroy_resets_generation_fields_unless_diagnostic_snapshot", func(t *testing.T) {
		s := makeSearch()
		s.Destroy()
		require.False(t, s.genValid)
		require.Empty(t, s.cnUUID)
		require.Zero(t, s.accountID)
		require.Zero(t, s.loadedTs)
		require.Zero(t, s.loadedTail)
		require.Zero(t, s.buildTS)

		diag := makeSearch()
		diag.diagnosticSnapshot = true
		diag.Destroy()
		require.True(t, diag.genValid, "diagnosticSnapshot must preserve verified generation on retry")
		require.Equal(t, int64(100), diag.loadedTs)
		require.Equal(t, int64(5), diag.loadedTail)
	})

	t.Run("is_stale_concurrent_with_destroy_is_race_free", func(t *testing.T) {
		runSqlAutoCommit = func(context.Context, string, uint32, string, string) (executor.Result, error) {
			return int64Res(100)
		}
		errCh := make(chan error, 32)
		for range 32 {
			s := makeSearch()
			var wg sync.WaitGroup
			start := make(chan struct{})
			wg.Add(3)
			go func() {
				defer wg.Done()
				<-start
				if _, err := s.IsStale(); err != nil {
					select {
					case errCh <- err:
					default:
					}
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = s.BuildTS()
			}()
			go func() {
				defer wg.Done()
				<-start
				s.Destroy()
			}()
			close(start)
			wg.Wait()
		}
		select {
		case err := <-errCh:
			require.NoError(t, err)
		default:
		}
	})
}

// TestFulltext2SearchInto pins the box-free LIMIT path: SearchInto fills the caller-owned
// SearchOutput (pk column, float32 scores, one nullable ColumnBuffer per FULL INCLUDE column)
// — box-free and reused across calls. incIdx has 5 docs all matching "x", includes
// [status varchar, prio int64] with a NULL status (pk4).
func TestFulltext2SearchInto(t *testing.T) {
	proc := newSearchProc(t)
	idx := incIdx(t)
	s := &Fulltext2Search{idx: idx, loaded: true, cfg: TableConfig{IndexTable: "__store", Parser: ParserDefault}}
	mp := mpool.MustNewZero()

	out := &vectorindex.SearchOutput{}
	rt := vectorindex.RuntimeConfig{Limit: 10, RequestedIncludeColumns: []string{"status", "prio"}}
	require.NoError(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x"), Algo: BM25}, rt, out))

	require.Equal(t, 5, out.Keys.N) // all 5 docs contain "x"
	require.Len(t, out.Dists, 5)
	require.Len(t, out.Include, 2) // status, prio (FULL include order)

	// Decode the box-free buffers into vectors and zip by row (Keys[i] <-> Include[*][i]) into
	// a pk -> (status, prio) map (result order is score-desc; equal scores are unspecified).
	keyVec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vectorindex.AppendColumnBuffer(out.Keys, keyVec, mp))
	statusVec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vectorindex.AppendColumnBuffer(out.Include[0], statusVec, mp))
	prioVec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vectorindex.AppendColumnBuffer(out.Include[1], prioVec, mp))

	pks := vector.MustFixedColWithTypeCheck[int64](keyVec)
	prios := vector.MustFixedColWithTypeCheck[int64](prioVec)
	require.Len(t, pks, 5)
	type sv struct {
		status any
		prio   int64
	}
	got := map[int64]sv{}
	for i := range pks {
		var st any
		if !statusVec.IsNull(uint64(i)) {
			st = statusVec.GetStringAt(i)
		}
		got[pks[i]] = sv{st, prios[i]}
	}
	require.Equal(t, sv{"active", int64(10)}, got[1])
	require.Equal(t, sv{"inactive", int64(20)}, got[2])
	require.Equal(t, sv{"active", int64(30)}, got[3])
	require.Equal(t, sv{nil, int64(40)}, got[4]) // NULL status preserved
	require.Equal(t, sv{"archived", int64(5)}, got[5])

	// Reuse: a second SearchInto Resets out and refills (no stale rows accumulated).
	require.NoError(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x"), Algo: BM25}, rt, out))
	require.Equal(t, 5, out.Keys.N)
	require.Len(t, out.Dists, 5)

	// No requested INCLUDE columns → out.Include emptied.
	require.NoError(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x"), Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 10}, out))
	require.Equal(t, 5, out.Keys.N)
	require.Empty(t, out.Include)

	// nil out → error, not a nil-deref.
	require.Error(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x")}, rt, nil))
}

// TestFulltext2SearchIntoNotLoaded / empty: the two prepare() early-outs on the SearchInto path.
func TestFulltext2SearchIntoNotLoadedAndEmpty(t *testing.T) {
	proc := newSearchProc(t)
	out := &vectorindex.SearchOutput{}

	// not loaded → error.
	s := NewFulltext2Search(TableConfig{IndexTable: "__store"})
	require.ErrorContains(t, s.SearchInto(proc, Fulltext2Query{Pattern: []byte("x")}, vectorindex.RuntimeConfig{Limit: 10}, out), "not loaded")

	// loaded but empty index → no rows, no error, out emptied.
	s2 := &Fulltext2Search{idx: NewIndex(nil, nil), loaded: true, cfg: TableConfig{IndexTable: "__store"}}
	require.NoError(t, s2.SearchInto(proc, Fulltext2Query{Pattern: []byte("x")}, vectorindex.RuntimeConfig{Limit: 10}, out))
}

func TestFulltext2SearchLimitAboveMaxInt32FallsBackToUnbounded(t *testing.T) {
	proc := newSearchProc(t)
	seg, err := BuildSegmentFromDocs("s0", int32(types.T_int64), []Doc{
		{Pk: int64(1), Text: []byte("needle alpha")},
		{Pk: int64(2), Text: []byte("needle needle beta")},
		{Pk: int64(3), Text: []byte("needle needle needle gamma")},
	}, tokenizer.NewSimpleTokenizer())
	require.NoError(t, err)
	s := &Fulltext2Search{idx: NewIndex([]*Segment{seg}, nil), loaded: true, cfg: TableConfig{IndexTable: "__store"}}
	q := Fulltext2Query{Pattern: []byte("needle"), Algo: BM25}

	_, k, _, free, _, err := s.prepare(proc, q, vectorindex.RuntimeConfig{Limit: uint(math.MaxInt32) + 1})
	defer free()
	require.NoError(t, err)
	require.Equal(t, int(s.idx.NumDocs()), k, "limit > MaxInt32 must fall back to unbounded NumDocs instead of clamping to MaxInt32")

	out := &vectorindex.SearchOutput{}
	require.NoError(t, s.SearchInto(proc, q, vectorindex.RuntimeConfig{Limit: uint(math.MaxInt32) + 1}, out))
	require.Equal(t, 3, out.Keys.N)
}
