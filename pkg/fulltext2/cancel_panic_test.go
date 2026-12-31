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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/indexfile"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

type cancelAfterFilter struct {
	docfilter.MembershipFilter
	limit  int64
	admit  bool
	probes atomic.Int64
	once   sync.Once
	cancel func()
}

func (f *cancelAfterFilter) Test(_ []byte) bool {
	if f.probes.Add(1) >= f.limit {
		f.once.Do(f.cancel)
	}
	return f.admit
}

func buildMultiSegCancelCorpus(t *testing.T, nseg, docsPerSeg int) *Index {
	t.Helper()
	segs := make([]*Segment, nseg)
	for si := range segs {
		docs := make([]daatTestDoc, docsPerSeg)
		for i := range docs {
			pk := int64(si*docsPerSeg + i + 1)
			docs[i] = daatTestDoc{
				pk,
				fmt.Sprintf("alpha beta gamma delta alpine bark%d 北京市 上海市", i%8),
				pk,
			}
		}
		segs[si] = loadDAATTestSegment(t, buildDAATTestSegment(t, ParserNgram, docs))
	}
	return NewIndex(segs, nil)
}

func TestTopKAndStreamCancellationMatrix(t *testing.T) {
	baseIdx := buildMultiSegCancelCorpus(t, 4, 600)

	t.Run("pre_canceled_returns_zero_partial_results_across_all_paths", func(t *testing.T) {
		closed := make(chan struct{})
		close(closed)

		for _, threads := range []int{1, 4} {
			idx := *baseIdx
			idx.threadsSearch = threads
			idx.streamDone = closed

			cases := []struct {
				name string
				run  func() ([]Result, error)
			}{
				{
					name: "WAND_disjunction",
					run: func() ([]Result, error) {
						return idx.SearchQuery([]byte("alpha beta"), true, ParserNgram, BM25, 10, nil)
					},
				},
				{
					name: "BM25_bag_of_words_with_cutoff",
					run: func() ([]Result, error) {
						return idx.SearchBagOfWords([]byte("alpha beta gamma"), ParserNgram, BM25, 10, nil, 0.5)
					},
				},
				{
					name: "pure_MUST_conjunction",
					run: func() ([]Result, error) {
						return idx.SearchQuery([]byte("+alpha +beta"), true, ParserNgram, BM25, 10, nil)
					},
				},
				{
					name: "DAAT_boolean",
					run: func() ([]Result, error) {
						return idx.SearchQuery([]byte(`+alpha "beta gamma" -zzqx`), true, ParserNgram, BM25, 10, nil)
					},
				},
				{
					name: "dense_group_boolean",
					run: func() ([]Result, error) {
						return idx.SearchQuery([]byte(`+(alpha beta) +gamma -zzqx`), true, ParserNgram, BM25, 10, nil)
					},
				},
				{
					name: "dense_prefix_boolean",
					run:  func() ([]Result, error) { return idx.SearchQuery([]byte(`alp*`), true, ParserNgram, BM25, 10, nil) },
				},
				{
					name: "NL_single_phrase",
					run: func() ([]Result, error) {
						return idx.SearchQuery([]byte("alpha beta"), false, ParserNgram, BM25, 10, nil)
					},
				},
				{
					name: "boolean_single_phrase",
					run: func() ([]Result, error) {
						return idx.SearchQuery([]byte(`+"alpha beta"`), true, ParserNgram, BM25, 10, nil)
					},
				},
				{
					name: "single_prefix_MUST",
					run: func() ([]Result, error) {
						return idx.SearchQuery([]byte("+北 +上"), true, ParserNgram, BM25, 10, nil)
					},
				},
				{
					name: "mixed_positional_prefix",
					run: func() ([]Result, error) {
						return idx.SearchQuery([]byte(`+"alpha 北"`), true, ParserNgram, BM25, 10, nil)
					},
				},
				{
					name: "JSON_probe_topK",
					run: func() ([]Result, error) {
						payload := EncodeJSONProbePayload([]string{"alpha"}, [][2]string{{"bark0", "bark7"}})
						return idx.SearchJSONProbe([]byte(payload), BM25, 10, nil)
					},
				},
			}

			for _, tc := range cases {
				t.Run(fmt.Sprintf("threads=%d/%s", threads, tc.name), func(t *testing.T) {
					res, err := tc.run()
					require.ErrorIs(t, err, errStreamStopped)
					require.Empty(t, res, "cancelled Top-K must never return silent partial results")
				})
			}
		}
	})

	t.Run("mid_flight_cancellation_aborts_and_drops_partial_results", func(t *testing.T) {
		for _, threads := range []int{1, 4} {
			cases := []struct {
				name string
				run  func(idx *Index, pf *prefilter) ([]Result, error)
			}{
				{
					name: "WAND_disjunction",
					run: func(idx *Index, pf *prefilter) ([]Result, error) {
						return idx.SearchQuery([]byte("alpha beta"), true, ParserNgram, BM25, 10, pf)
					},
				},
				{
					name: "pure_MUST_conjunction",
					run: func(idx *Index, pf *prefilter) ([]Result, error) {
						return idx.SearchQuery([]byte("+alpha +beta"), true, ParserNgram, BM25, 10, pf)
					},
				},
				{
					name: "DAAT_boolean",
					run: func(idx *Index, pf *prefilter) ([]Result, error) {
						return idx.SearchQuery([]byte(`+alpha "beta gamma" -zzqx`), true, ParserNgram, BM25, 10, pf)
					},
				},
				{
					name: "dense_group_boolean",
					run: func(idx *Index, pf *prefilter) ([]Result, error) {
						return idx.SearchQuery([]byte(`+(alpha beta) +gamma`), true, ParserNgram, BM25, 10, pf)
					},
				},
				{
					name: "NL_single_phrase",
					run: func(idx *Index, pf *prefilter) ([]Result, error) {
						return idx.SearchQuery([]byte("alpha beta"), false, ParserNgram, BM25, 10, pf)
					},
				},
				{
					name: "single_prefix_MUST",
					run: func(idx *Index, pf *prefilter) ([]Result, error) {
						return idx.SearchQuery([]byte("+北 +上"), true, ParserNgram, BM25, 10, pf)
					},
				},
			}

			for _, tc := range cases {
				t.Run(fmt.Sprintf("threads=%d/%s", threads, tc.name), func(t *testing.T) {
					done := make(chan struct{})
					var closeOnce sync.Once
					cf := &cancelAfterFilter{
						limit:  5,
						admit:  true,
						cancel: func() { closeOnce.Do(func() { close(done) }) },
					}
					idx := *baseIdx
					idx.threadsSearch = threads
					idx.streamDone = done

					res, err := tc.run(&idx, &prefilter{docFilter: cf})
					require.ErrorIs(t, err, errStreamStopped)
					require.Empty(t, res, "mid-flight cancelled Top-K must discard partial results")
					// Must stop well before scanning the whole 2400-doc corpus.
					require.Less(t, cf.probes.Load(), int64(2400), "cancellation did not stop scan early")
				})
			}
		}
	})

	t.Run("streaming_dense_and_json_probe_cancel_without_emit_flush", func(t *testing.T) {
		// 1. Streaming dense BOOLEAN cancels mid-segment and recycles sink.keys.
		done := make(chan struct{})
		cf := &cancelAfterFilter{
			limit:  5,
			admit:  false, // reject all docs so streamBatch (8192) never flushes via emit
			cancel: func() { close(done) },
		}
		idx := *baseIdx
		idx.streamDone = done
		err := idx.StreamQuery([]byte(`+(alpha beta) +gamma`), true, ParserNgram, BM25, &prefilter{docFilter: cf}, false, func(o *vectorindex.SearchOutput) error {
			PutColumnBuffer(o.Keys)
			return nil
		})
		require.ErrorIs(t, err, errStreamStopped)
		require.Less(t, cf.probes.Load(), int64(2400))

		// 2. Streaming JSON Probe cancels mid-segment even when allow rejects 100% of rows
		//    (so emit is never called and sink.stopped stays false).
		done2 := make(chan struct{})
		cf2 := &cancelAfterFilter{
			limit:  5,
			admit:  false,
			cancel: func() { close(done2) },
		}
		idx2 := *baseIdx
		idx2.streamDone = done2
		payload := EncodeJSONProbePayload([]string{"alpha"}, [][2]string{{"bark0", "bark7"}})
		err = idx2.StreamJSONProbe([]byte(payload), BM25, &prefilter{docFilter: cf2}, false, func(o *vectorindex.SearchOutput) error {
			PutColumnBuffer(o.Keys)
			return nil
		})
		require.ErrorIs(t, err, errStreamStopped)
		require.Less(t, cf2.probes.Load(), int64(2400))
	})

	t.Run("wide_prefix_materialization_honors_stop", func(t *testing.T) {
		// Build a segment with >1024 distinct terms sharing prefix "wp" so it enters widePrefixCursor.
		docs := make([]daatTestDoc, maxPrefixPostingCursors+100)
		for i := range docs {
			docs[i] = daatTestDoc{pk: int64(i + 1), text: fmt.Sprintf("wp%04d anchor", i)}
		}
		seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, docs))
		var checks atomic.Int64
		stop := func() bool {
			return checks.Add(1) >= 20
		}
		wide := seg.newWidePrefixCursorUntil("wp", nil, stop)
		require.Zero(t, wide.df, "stopped wide prefix cursor must clear partial bitmap")
		require.Nil(t, wide.docs)
	})
}

func TestCancelledDFDoesNotPolluteCaches(t *testing.T) {
	// 1. collectPrefixPhrase cancelled during overflow walk must NOT write gs.phraseDfCache.
	docs := make([]daatTestDoc, 128)
	for i := range docs {
		docs[i] = daatTestDoc{pk: int64(i + 1), text: "foo bark"}
	}
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, docs))
	idx := NewIndex([]*Segment{seg}, nil)
	q := prefixBoolean(prefixPhraseCases(t)[1].slots)
	q.should, q.must = q.must, nil
	gs := idx.newGlobalStats()
	h := newTopKHeap(5, idx.globalN)
	var checks atomic.Int64
	handled, err := idx.collectPrefixPhrase(q.should[0], TfIdf, nil, gs, 1, func() bool {
		return checks.Add(1) >= 10
	}, h)
	require.ErrorIs(t, err, errStreamStopped)
	require.False(t, handled)
	require.Empty(t, gs.phraseDfCache, "cancelled collectPrefixPhrase must not write partial DF to phraseDfCache")

	// 2. gs.dfUntil cancelled mid-walk on a dirty segment must NOT write gs.dfCache.
	dirtySeg := buildDAATTestSegment(t, ParserDefault, docs)
	dirtyIdx := NewIndex([]*Segment{dirtySeg}, nil)
	// Force a live bitmap so liveTermDFUntil scans postings.
	live := newDocBitset(dirtySeg.numDocs())
	for i := 0; i < dirtySeg.numDocs(); i++ {
		live.set(i)
	}
	dirtyIdx.liveOrd[0] = live
	dirtyGS := dirtyIdx.newGlobalStats()
	var dfChecks atomic.Int64
	df, ok := dirtyGS.dfUntil("foo", func() bool { return dfChecks.Add(1) >= 5 })
	require.False(t, ok)
	require.Zero(t, df)
	require.Empty(t, dirtyGS.dfCache, "cancelled dfUntil must not write partial DF to dfCache")
}

func TestFulltext2SearchPreservesCtxErrAndClearsOutOnCancel(t *testing.T) {
	s := loadedSearch(t)
	defer s.Destroy()

	// 1. DeadlineExceeded is preserved (not overwritten with context.Canceled or raw errStreamStopped).
	dlCtx, dlCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer dlCancel()
	dlProc := testutil.NewProc(t)
	dlProc.Ctx = dlCtx
	dlSp := sqlexec.NewSqlProcess(dlProc)

	// Pre-fill reusable SearchOutput with stale rows and retained capacity to verify
	// SearchInto clears logical output while preserving reusable capacity and original error.
	incCol := &vectorindex.ColumnBuffer{
		Type:  types.T_int64,
		Data:  make([]byte, 8, 64),
		Nulls: make([]bool, 1, 8),
		N:     1,
	}
	out := &vectorindex.SearchOutput{
		Keys:    &vectorindex.ColumnBuffer{Type: types.T_int64, Data: make([]byte, 8, 64), Nulls: make([]bool, 1, 8), N: 1},
		Dists:   make([]float32, 1, 16),
		Include: []*vectorindex.ColumnBuffer{incCol},
	}
	out.Dists[0] = 9.9
	err := s.SearchInto(dlSp, Fulltext2Query{Pattern: []byte("fox"), Boolean: true, Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 10, EmitDone: dlCtx.Done()}, out)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, out.Keys.N, "cancelled SearchInto must clear stale Keys")
	require.Empty(t, out.Keys.Data)
	require.Equal(t, 64, cap(out.Keys.Data), "cancelled SearchInto must preserve Keys capacity")
	require.Empty(t, out.Keys.Nulls)
	require.Equal(t, 8, cap(out.Keys.Nulls), "cancelled SearchInto must preserve Keys Nulls capacity")
	require.Empty(t, out.Dists, "cancelled SearchInto must clear stale Dists")
	require.Equal(t, 16, cap(out.Dists), "cancelled SearchInto must preserve Dists capacity")
	require.Empty(t, out.Include, "cancelled SearchInto must clear stale Include")
	require.Equal(t, 1, cap(out.Include), "cancelled SearchInto must preserve Include slice capacity")
	require.Zero(t, incCol.N, "cancelled SearchInto must reset retained Include ColumnBuffer")
	require.Empty(t, incCol.Data)
	require.Equal(t, 64, cap(incCol.Data), "cancelled SearchInto must preserve Include ColumnBuffer capacity")
	require.Empty(t, incCol.Nulls)
	require.Equal(t, 8, cap(incCol.Nulls))

	_, _, err = s.Search(dlSp, Fulltext2Query{Pattern: []byte("fox"), Boolean: true, Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 10, EmitDone: dlCtx.Done()})
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// 2. context.Canceled is preserved on both Top-K and streaming paths.
	cCtx, cCancel := context.WithCancel(context.Background())
	cCancel()
	cProc := testutil.NewProc(t)
	cProc.Ctx = cCtx
	cSp := sqlexec.NewSqlProcess(cProc)

	err = s.SearchInto(cSp, Fulltext2Query{Pattern: []byte("fox"), Algo: BM25},
		vectorindex.RuntimeConfig{Limit: 10, EmitDone: cCtx.Done()}, out)
	require.ErrorIs(t, err, context.Canceled)

	_, _, err = s.Search(cSp, Fulltext2Query{Pattern: []byte("fox"), Algo: BM25},
		vectorindex.RuntimeConfig{
			Emit:     func(*vectorindex.SearchOutput) error { return nil },
			EmitDone: cCtx.Done(),
		})
	require.ErrorIs(t, err, context.Canceled)

	// 3. prepare() failure exits (unloaded, invalid payload, invalid include preds, empty-index
	//    invalid BOOLEAN / cancellation) must also clear logical output while preserving capacity
	//    and the original error.
	assertClearedWithCap := func(t *testing.T, out *vectorindex.SearchOutput, inc *vectorindex.ColumnBuffer) {
		t.Helper()
		require.Zero(t, out.Keys.N)
		require.Empty(t, out.Keys.Data)
		require.Equal(t, 64, cap(out.Keys.Data))
		require.Empty(t, out.Dists)
		require.Equal(t, 16, cap(out.Dists))
		require.Empty(t, out.Include)
		require.Equal(t, 2, cap(out.Include))
		require.Zero(t, inc.N)
		require.Empty(t, inc.Data)
		require.Equal(t, 64, cap(inc.Data))
		require.Empty(t, inc.Nulls)
		require.Equal(t, 8, cap(inc.Nulls))
	}
	makeDirtyOut := func() (*vectorindex.SearchOutput, *vectorindex.ColumnBuffer) {
		inc := &vectorindex.ColumnBuffer{
			Type:  types.T_int64,
			Data:  make([]byte, 8, 64),
			Nulls: make([]bool, 1, 8),
			N:     1,
		}
		incSlice := make([]*vectorindex.ColumnBuffer, 1, 2)
		incSlice[0] = inc
		dists := make([]float32, 1, 16)
		dists[0] = 7.5
		return &vectorindex.SearchOutput{
			Keys:    &vectorindex.ColumnBuffer{Type: types.T_int64, Data: make([]byte, 8, 64), N: 1},
			Dists:   dists,
			Include: incSlice,
		}, inc
	}

	t.Run("prepare_unloaded_clears_out", func(t *testing.T) {
		dirty, inc := makeDirtyOut()
		unloaded := NewFulltext2Search(TableConfig{IndexTable: "__unloaded"})
		err := unloaded.SearchInto(newSearchProc(t), Fulltext2Query{Pattern: []byte("fox")}, vectorindex.RuntimeConfig{Limit: 10}, dirty)
		require.ErrorContains(t, err, "not loaded")
		assertClearedWithCap(t, dirty, inc)
	})

	t.Run("prepare_invalid_payload_clears_out", func(t *testing.T) {
		dirty, inc := makeDirtyOut()
		err := s.SearchInto(newSearchProc(t), "bad payload", vectorindex.RuntimeConfig{Limit: 10}, dirty)
		require.ErrorContains(t, err, "invalid query payload")
		assertClearedWithCap(t, dirty, inc)
	})

	t.Run("prepare_invalid_include_preds_clears_out", func(t *testing.T) {
		dirty, inc := makeDirtyOut()
		err := s.SearchInto(newSearchProc(t), Fulltext2Query{Pattern: []byte("fox"), IncludePredsJSON: []byte("{bad")}, vectorindex.RuntimeConfig{Limit: 10}, dirty)
		require.Error(t, err)
		assertClearedWithCap(t, dirty, inc)
	})

	t.Run("prepare_empty_index_invalid_boolean_clears_out", func(t *testing.T) {
		dirty, inc := makeDirtyOut()
		emptyS := NewFulltext2Search(TableConfig{IndexTable: "__empty", Parser: ParserDefault})
		emptyS.idx = NewIndex(nil, nil)
		emptyS.loaded = true
		deep := make([]byte, MaxBooleanNestingDepth+1)
		for i := range deep {
			deep[i] = '('
		}
		err := emptyS.SearchInto(newSearchProc(t), Fulltext2Query{Pattern: deep, Boolean: true}, vectorindex.RuntimeConfig{Limit: 10}, dirty)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
		assertClearedWithCap(t, dirty, inc)
	})

	t.Run("fill_include_error_clears_partial_out_and_preserves_cap", func(t *testing.T) {
		dirty, inc := makeDirtyOut()
		incS := &Fulltext2Search{idx: incIdx(t), loaded: true, cfg: TableConfig{IndexTable: "__inc", Parser: ParserDefault}}
		// Force encodePk failure in fillInclude after out.Keys/out.Dists and column 0 are partially populated.
		incS.idx.segments[0].includeTypes[1] = int32(types.T_any)
		err := incS.SearchInto(newSearchProc(t), Fulltext2Query{Pattern: []byte("x"), Algo: BM25},
			vectorindex.RuntimeConfig{Limit: 10, RequestedIncludeColumns: []string{"status", "prio"}}, dirty)
		require.Error(t, err)
		assertClearedWithCap(t, dirty, inc)
	})
}

func TestLoadAllBasesPanicFreesMappedSegments(t *testing.T) {
	fake := swapIndexFiles(t)
	seg1 := buildDAATTestSegment(t, ParserDefault, []daatTestDoc{{1, "alpha", nil}})
	raw1, err := seg1.Serialize()
	require.NoError(t, err)
	fake.put("base-1", 0, 0, raw1)
	csum1 := indexfile.Checksum(raw1)

	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	prevRun := runSql
	t.Cleanup(func() { runSql = prevRun })
	call := 0
	runSql = func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		call++
		switch call {
		case 1:
			// SELECT index_id FROM metadata -> two base ids.
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
			if err := vector.AppendBytes(bat.Vecs[0], []byte("base-1"), false, mp); err != nil {
				bat.Clean(mp)
				return executor.Result{}, err
			}
			if err := vector.AppendBytes(bat.Vecs[0], []byte("base-2"), false, mp); err != nil {
				bat.Clean(mp)
				return executor.Result{}, err
			}
			bat.SetRowCount(2)
			return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
		case 2:
			// readMetadata for base-1: checksum, filesize, timestamp.
			bat := batch.NewWithSize(3)
			bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
			if err := vector.AppendBytes(bat.Vecs[0], []byte(csum1), false, mp); err != nil {
				bat.Clean(mp)
				return executor.Result{}, err
			}
			if err := vector.AppendFixed[int64](bat.Vecs[1], int64(len(raw1)), false, mp); err != nil {
				bat.Clean(mp)
				return executor.Result{}, err
			}
			if err := vector.AppendFixed[int64](bat.Vecs[2], int64(100), false, mp); err != nil {
				bat.Clean(mp)
				return executor.Result{}, err
			}
			bat.SetRowCount(1)
			return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
		default:
			// Simulate panic while loading base-2 AFTER base-1 was already mmap'd.
			panic("synthetic base-2 metadata panic")
		}
	}

	cfg := TableConfig{DbName: "db", MetadataTable: "__meta", IndexTable: "__store"}
	require.PanicsWithValue(t, "synthetic base-2 metadata panic", func() {
		_, _ = LoadAllBases(nil, cfg)
	})
	require.Zero(t, fake.holds("base-1", 0, 0),
		"base-1 mmap hold must be released when loading base-2 panics")
}

func TestEmptyIndexCancellationConsistency(t *testing.T) {
	closed := make(chan struct{})
	close(closed)

	emptyIdx := NewIndex(nil, nil)
	emptyIdx.streamDone = closed

	err := emptyIdx.StreamBagOfWords([]byte("alpha"), ParserDefault, BM25, nil, false, func(*vectorindex.SearchOutput) error { return nil }, 0)
	require.ErrorIs(t, err, errStreamStopped)

	err = emptyIdx.StreamQuery([]byte("alpha"), true, ParserDefault, BM25, nil, false, func(*vectorindex.SearchOutput) error { return nil })
	require.ErrorIs(t, err, errStreamStopped)

	dlCtx, dlCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer dlCancel()
	proc := testutil.NewProc(t)
	proc.Ctx = dlCtx
	sp := sqlexec.NewSqlProcess(proc)

	s := NewFulltext2Search(TableConfig{IndexTable: "__empty", Parser: ParserDefault})
	s.idx = NewIndex(nil, nil)
	s.loaded = true

	incCol := &vectorindex.ColumnBuffer{Type: types.T_int64, Data: make([]byte, 8, 32), Nulls: make([]bool, 1, 4), N: 1}
	out := &vectorindex.SearchOutput{
		Keys:    &vectorindex.ColumnBuffer{Type: types.T_int64, Data: make([]byte, 8, 32), N: 1},
		Dists:   make([]float32, 1, 8),
		Include: []*vectorindex.ColumnBuffer{incCol},
	}
	out.Dists[0] = 4.2
	err = s.SearchInto(sp, Fulltext2Query{Pattern: []byte("alpha"), Boolean: true}, vectorindex.RuntimeConfig{Limit: 10, EmitDone: dlCtx.Done()}, out)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, out.Keys.N)
	require.Empty(t, out.Keys.Data)
	require.Equal(t, 32, cap(out.Keys.Data))
	require.Empty(t, out.Dists)
	require.Equal(t, 8, cap(out.Dists))
	require.Empty(t, out.Include)
	require.Equal(t, 1, cap(out.Include))
	require.Zero(t, incCol.N)
	require.Empty(t, incCol.Data)
	require.Equal(t, 32, cap(incCol.Data))

	_, _, err = s.Search(sp, Fulltext2Query{Pattern: []byte("alpha"), Boolean: true}, vectorindex.RuntimeConfig{Limit: 10, EmitDone: dlCtx.Done()})
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestRunRecoveredPreservesPanicAndNormalErrors(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, RunRecovered(ctx, "ok", func() error { return nil }))

	sentinel := moerr.NewInvalidInputNoCtx("bad input")
	require.ErrorIs(t, RunRecovered(ctx, "err", func() error { return sentinel }), sentinel)

	err := RunRecovered(ctx, "panic", func() error {
		panic("synthetic producer boom")
	})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
	require.Contains(t, err.Error(), "synthetic producer boom")
}
