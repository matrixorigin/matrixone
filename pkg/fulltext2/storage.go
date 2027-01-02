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
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	cuvscdc "github.com/matrixorigin/matrixone/pkg/vectorindex/cuvs"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/indexfile"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

// MORPCVersionProbeTail is the MORPC protocol version that introduced the probe_tail TableConfig
// contract (the self-completing fulltext2 json index probe). It is named here, next to the
// contract it gates, so a future MORPC renumber collision changes only this one line rather than
// every plan-time gate, sender fence, and test that references it.
const MORPCVersionProbeTail = defines.MORPCVersion82

// TableConfig locates a fulltext2 index's persistent segment store + metadata
// table; it is the JSON config of the fulltext2_create TVF and the fulltext2
// search scan. Mirrors bm25.wand.TableConfig.
type TableConfig struct {
	DbName        string `json:"db"`
	SrcTable      string `json:"src"`
	IndexTable    string `json:"index"`    // chunk store (FullText2Index_TblType_Storage)
	MetadataTable string `json:"metadata"` // metadata (FullText2Index_TblType_Metadata)
	PKey          string `json:"pkey"`
	// IgnoredTable is the table of the rows the index cannot read, "" when the index has none;
	// MaxBadRecords is the number of rows it may hold.
	IgnoredTable  string `json:"ignored,omitempty"`
	MaxBadRecords int64  `json:"max_bad_records,omitempty"`
	Parser        string `json:"parser,omitempty"`
	// TokenFilters is the ordered token_filter chain (currently only "stop"),
	// sourced from the persisted token_filter algo_param so the build (create, CDC
	// tail, compact) and the BM25 query strip the SAME tokens. It is a bag-of-words
	// analyzer: NL / BOOLEAN phrase queries against a token_filter index are rejected
	// at plan time (a dropped stopword's bytes stay in the surviving positions).
	// gojieba parser only. nil ⇒ no filters.
	TokenFilters []string `json:"token_filter,omitempty"`
	// Capacity is max_index_capacity: the create build splits the tag=0 base into
	// sub-indexes of at most Capacity docs each (0 => DefaultBuildCapacity).
	Capacity int64 `json:"capacity,omitempty"`
	// PostingCapacity is max_postings_capacity: a segment also seals once it holds
	// this many postings (term occurrences), whichever comes first with Capacity.
	// Bounds per-segment build memory regardless of doc size (0 => DefaultPostingCapacity).
	PostingCapacity int64 `json:"posting_capacity,omitempty"`
	// ThreadsBuild is the fulltext2_threads_build parallelism of the create build (0 => the
	// effective GOMAXPROCS). The built segments are identical at any value.
	ThreadsBuild int64 `json:"threads_build,omitempty"`
	// PositionFree builds segments without the positional payload (bag-of-words
	// retrieval only; ~half the footprint, FST kept). Sourced from the persisted
	// position_free algo_param so every build path (create, CDC tail, compact) agrees.
	PositionFree bool `json:"position_free,omitempty"`
	// JSONNoKeys is the json word breaker's term shape, sourced from the
	// persisted algo params so every build path (create, CDC tail, compact)
	// emits identical terms.
	//
	// It is INVERTED on purpose. Keys are ON by default, so the zero value of a
	// TableConfig has to mean "keys on": a plain `bool IncludeKeys` would make
	// any config that forgot to set it silently emit no tuple terms at all,
	// which is exactly the kind of half-built index this design guards against.
	JSONNoKeys bool `json:"json_no_keys,omitempty"`
	FromSource bool `json:"from_source,omitempty"`
	// IncludeTypes is the INCLUDE columns' types.T in column order. The build SQL passes the
	// INCLUDE source columns as the trailing fulltext2_create args (after the text columns),
	// so the TVF knows how many trailing argVecs are INCLUDE values (vs text) and their types
	// to store the actual per-doc value in the docmap. nil ⇒ no INCLUDE columns.
	IncludeTypes []int32 `json:"include_types,omitempty"`
	// IncludeColumns is the INCLUDE columns' NAMES in column order — carried in the SEARCH
	// cfg so Fulltext2Search.Search can map a covering query's RequestedIncludeColumns (by
	// name) to each result's positional Include values. nil ⇒ no INCLUDE columns.
	IncludeColumns []string `json:"include_columns,omitempty"`
	// ProbeTail marks a MANDATORY json_extract probe that the fulltext2 search reader must
	// self-complete: after searching the bulk index it binds the generation it actually searched
	// (BuildTS) and emits a table_changes(searched, snapshot] tail so no row committed after the
	// index's generation is dropped. Set by the planner for an async json probe (current or
	// snapshot). false = ordinary MATCH / a synchronous covered probe, which needs no tail.
	ProbeTail bool `json:"probe_tail,omitempty"`
	// ProbeTailWhere is the json predicate the operator pushes into BOTH its table_changes tail and its
	// base-table fallback, rendered with the public json_extract_string / json_extract_float64
	// (json_extract_string(`col`, '$.path') <op> <lit>). The fallback/tail SQL runs with
	// applyIndices=1 (set by the operator via StatementOption.WithOptimizerHints), so its base-table
	// scan skips the mandatory-filter rewrite and cannot re-trigger the probe and recurse. It filters
	// both queries to matching rows -- no index. Empty ⇒ the planner declined the probe (never emitted
	// with ProbeTail).
	ProbeTailWhere string `json:"probe_tail_where,omitempty"`
	// ProbeTailBar / ProbeTailBarLogical are the max source commit as of the read (SourceCommitTS),
	// carried as its physical and logical halves, computed once at plan time. The operator compares the
	// searched generation (a physical-only build_ts) against this FULL timestamp to decide, at runtime,
	// whether the index is caught up (no tail) or behind (→ tail). The logical half MUST be carried:
	// build_ts is physical-only, so a bar of (P, L>0) with a generation at physical P is NOT caught up
	// (it may miss the (P, L) commit); comparing physical-only would drop that row at the mandatory
	// join. It is the plan's only generation-related input; the searched generation is read at execution
	// so the tail/no-tail/fallback choice is bound to what was searched, not to a plan-time guess.
	ProbeTailBar        int64  `json:"probe_tail_bar,omitempty"`
	ProbeTailBarLogical uint32 `json:"probe_tail_bar_logical,omitempty"`
}

// MaintenanceOperands returns the relations fulltext2_create writes: the chunk store, the
// metadata table and, when cfg has one, the ignored table.
func MaintenanceOperands(cfg TableConfig) []vectorindex.MaintenanceOperand {
	operands := []vectorindex.MaintenanceOperand{
		{Role: catalog.FullText2Index_TblType_Storage, Name: cfg.IndexTable},
		{Role: catalog.FullText2Index_TblType_Metadata, Name: cfg.MetadataTable},
	}
	if cfg.IgnoredTable != "" {
		operands = append(operands, vectorindex.MaintenanceOperand{Role: catalog.IndexIgnored_TblType, Name: cfg.IgnoredTable})
	}
	return operands
}

// runSql / runStreamingSql indirect the sqlexec executor entry points so unit tests can
// mock the DB round-trips (metadata reads, base/tail chunk loads, budget gates,
// compaction). Production points them at the real executor; tests swap them for fakes
// that return synthetic result batches, optionally dispatching by SQL text.
var (
	runSql          = sqlexec.RunSql
	runStreamingSql = sqlexec.RunStreamingSql
)

// SubIndexId is the index_id for the i-th tag=0 base sub-index of a build
// identified by uid (which must carry a per-build-unique component so concurrent
// builds never collide). Load enumerates ids from the metadata table.
func SubIndexId(uid string, i int) string { return fmt.Sprintf("%s:%d", uid, i) }

// maxInsertTuples bounds the (index_id, chunk_id, data, tag) rows per INSERT (base-segment and
// batched CDC-tail persist). Its primary job is cutting RunSql round-trips — many tiny frames become
// a few multi-row INSERTs. It is kept MODERATE (500, well below hnsw's 2000 in
// pkg/vectorindex/hnsw/model.go) because each row's binary data flows into the storage engine's
// ASYNC object writer (file/S3), which buffers-and-flushes and thus accumulates memory as rows are
// pushed; fulltext2 CDC persist is a BACKGROUND op, so a smaller batch hands that writer a bounded
// slice (<= maxInsertTuples*MaxChunkSize ≈ 32 MiB) per statement instead of a large burst. NOTE: this is only
// a secondary throttle — the dominant memory bound is the TOTAL data pushed per iteration (the whole
// tail delta), which the per-iteration work bound (not batch size) is what actually caps.
const maxInsertTuples = 500

// Persist writes one sealed segment in the caller's existing transaction.
// The segment owns its spill; SQL receives binary values with caller identity.
func (s *Segment) Persist(sqlproc *sqlexec.SqlProcess, cfg TableConfig, ts int64, tag int, buildTS int64) error {
	spilled, err := s.Spill(localSpillDir(sqlproc))
	if err != nil {
		return err
	}
	defer spilled.Discard()
	return spilled.Write(sqlproc, cfg, ts, tag, buildTS)
}

// SpilledSegment is a serialized segment staged in a local file. It keeps only the fields
// its metadata row needs, so the in-memory segment can be released before the write.
type SpilledSegment struct {
	Id       string
	Recency  int64
	N        int64
	fp       *os.File
	checksum string
	size     int64
}

// Spill serializes the segment into a temp file under dir ("" = the OS temp dir). It uses
// no SQL process or transaction, so it may run off the operator goroutine.
func (s *Segment) Spill(dir string) (*SpilledSegment, error) {
	buf, err := s.Serialize()
	if err != nil {
		return nil, err
	}
	fp, err := os.CreateTemp(dir, "ft2build")
	if err != nil {
		return nil, err
	}
	// Unlinked at once: reads go through fp, and a crash leaves no file behind.
	os.Remove(fp.Name())
	if _, err = fp.Write(buf); err == nil {
		err = fp.Sync()
	}
	if err != nil {
		fp.Close()
		return nil, err
	}
	return &SpilledSegment{
		Id:       s.Id,
		Recency:  s.Recency,
		N:        s.N,
		fp:       fp,
		checksum: indexfile.Checksum(buf),
		size:     int64(len(buf)),
	}, nil
}

// Write inserts the spilled segment's metadata row and, through the index-file layer, its
// chunk rows in sqlproc's transaction.
func (p *SpilledSegment) Write(sqlproc *sqlexec.SqlProcess, cfg TableConfig, ts int64, tag int, buildTS int64) error {
	metadata := metadataInsertSQL(sqlproc, cfg, p.Id, ts, p.checksum, p.size, p.Recency, p.N, buildTS)
	return sqlexec.RunTxn(sqlproc, func(exec executor.TxnExecutor) error {
		stmt := sqlproc.StatementOption()
		run := func(sql string) error {
			res, err := exec.Exec(sql, stmt)
			res.Close()
			return err
		}
		if err := run(metadata); err != nil {
			return err
		}
		ref := baseRef(cfg, p.Id, p.size, "")
		ref.Tag = int64(tag)
		size, sum, err := writeIndexFile(sqlproc, nil, exec.Txn(), ref, io.NewSectionReader(p.fp, 0, p.size), localSpillDir(sqlproc), run)
		if err != nil {
			return err
		}
		if size != p.size || sum != p.checksum {
			return moerr.NewInternalErrorNoCtxf("fulltext2 index %s: wrote %d bytes with checksum %s, want %d bytes with %s",
				p.Id, size, sum, p.size, p.checksum)
		}
		return nil
	})
}

// Discard closes the spill file, releasing its storage. It is idempotent.
func (p *SpilledSegment) Discard() {
	if p == nil || p.fp == nil {
		return
	}
	p.fp.Close()
	p.fp = nil
}

func metadataInsertSQL(sqlproc *sqlexec.SqlProcess, cfg TableConfig, id string, ts int64, checksum string,
	filesize, recency, n, buildTS int64) (sql string) {
	metaTbl := sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable)
	// build_ts is named only when the table has it. A fulltext2 index created before the column
	// existed keeps the narrower shape until its tenant's v4_0_7 migration runs, and that
	// migration is asynchronous while this CN already serves the tenant -- so naming the column
	// unconditionally fails the whole write on a table this CN did not create. Omitting it
	// leaves the documented 0 = unknown.
	if sqlexec.HasProvenanceColumns(sqlproc, cfg.DbName, cfg.MetadataTable,
		catalog.FullText2Index_TblCol_Metadata_Build_Ts) {
		sql = fmt.Sprintf("INSERT INTO %s (%s, %s, %s, %s, %s, %s, %s) VALUES (%s, %d, %s, %d, %d, %d, %d)",
			metaTbl,
			catalog.FullText2Index_TblCol_Metadata_Index_Id, catalog.FullText2Index_TblCol_Metadata_Timestamp,
			catalog.FullText2Index_TblCol_Metadata_Checksum, catalog.FullText2Index_TblCol_Metadata_Filesize,
			catalog.FullText2Index_TblCol_Metadata_Recency, catalog.FullText2Index_TblCol_Metadata_Nrow,
			catalog.FullText2Index_TblCol_Metadata_Build_Ts,
			sqlquote.String(id), ts, sqlquote.String(checksum), filesize, recency, n,
			buildTS)
	} else {
		sql = fmt.Sprintf("INSERT INTO %s (%s, %s, %s, %s, %s, %s) VALUES (%s, %d, %s, %d, %d, %d)",
			metaTbl,
			catalog.FullText2Index_TblCol_Metadata_Index_Id, catalog.FullText2Index_TblCol_Metadata_Timestamp,
			catalog.FullText2Index_TblCol_Metadata_Checksum, catalog.FullText2Index_TblCol_Metadata_Filesize,
			catalog.FullText2Index_TblCol_Metadata_Recency, catalog.FullText2Index_TblCol_Metadata_Nrow,
			sqlquote.String(id), ts, sqlquote.String(checksum), filesize, recency, n)
	}
	return sql
}

// TailFrameMetaId / TailFrameMetaPrefix name a tail frame's metadata row. Defined once in
// pkg/vectorindex because cagra and ivfpq key their tail rows the same way.
var (
	TailFrameMetaId     = vectorindex.TailFrameMetaId
	TailFrameMetaPrefix = vectorindex.TailFrameMetaPrefix
)

// notTailFrame excludes the per-frame tail rows from a metadata query, for every reader that
// means "the bases".
func notTailFrame() string {
	return vectorindex.NotTailFrameSQL(catalog.FullText2Index_TblCol_Metadata_Index_Id)
}

// tailFrameMetaSqls writes the frames' rows, BATCHED at maxInsertTuples rows per statement the
// same way the chunk rows are. One statement per frame would undo the batching the chunk writer
// exists to do: a flush of many small frames would cost one round trip each.
//
// nrow is 0: a frame's doc count is not known at persist time (TailBuilder seals by byte
// capacity), and the tail's cost is estimated from its bytes, not its docs.
func tailFrameMetaSqls(sqlproc *sqlexec.SqlProcess, cfg TableConfig, startChunkId int64, frames []TailSegment, buildTS int64) []string {
	if len(frames) == 0 {
		return nil
	}
	// Every frame has a metadata row: readers list the tail's frames from them. build_ts is
	// named only when the table has it.
	provenance := sqlexec.HasProvenanceColumns(sqlproc, cfg.DbName, cfg.MetadataTable,
		catalog.FullText2Index_TblCol_Metadata_Build_Ts)
	cols := fmt.Sprintf("(%s, %s, %s, %s, %s, %s",
		catalog.FullText2Index_TblCol_Metadata_Index_Id, catalog.FullText2Index_TblCol_Metadata_Timestamp,
		catalog.FullText2Index_TblCol_Metadata_Checksum, catalog.FullText2Index_TblCol_Metadata_Filesize,
		catalog.FullText2Index_TblCol_Metadata_Recency, catalog.FullText2Index_TblCol_Metadata_Nrow)
	if provenance {
		cols += ", " + catalog.FullText2Index_TblCol_Metadata_Build_Ts
	}
	cols += ")"
	prefix := fmt.Sprintf("INSERT INTO %s %s VALUES ",
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable), cols)

	now := time.Now().UnixMicro()
	var out []string
	values := make([]string, 0, min(len(frames), maxInsertTuples))
	chunkId := startChunkId
	for _, f := range frames {
		// The frame's own CRC32, read back from the footer it was sealed with rather than
		// recomputed -- so a tail frame is verifiable from the catalog like a base sub-index.
		checksum := vectorindex.CdcChunkSetChecksum([]uint32{f.Checksum})
		row := fmt.Sprintf("(%s, %d, %s, %d, %d, %d",
			sqlquote.String(TailFrameMetaId(chunkId)), now, sqlquote.String(checksum),
			int64(f.FrameLen), chunkId, 0)
		if provenance {
			row += fmt.Sprintf(", %d", buildTS)
		}
		values = append(values, row+")")
		chunkId += FrameChunkCount(f.FrameLen)
		if len(values) == maxInsertTuples {
			out = append(out, prefix+strings.Join(values, ", "))
			values = values[:0]
		}
	}
	if len(values) > 0 {
		out = append(out, prefix+strings.Join(values, ", "))
	}
	return out
}

// DeleteSqls removes one index id's chunks + metadata row (rebuild idempotency).
func DeleteSqls(cfg TableConfig, id string) []string {
	return []string{
		fmt.Sprintf("DELETE FROM %s WHERE %s = %s", sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
			catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(id)),
		fmt.Sprintf("DELETE FROM %s WHERE %s = %s", sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable),
			catalog.FullText2Index_TblCol_Metadata_Index_Id, sqlquote.String(id)),
	}
}

// DeleteAllBasesSqls removes every tag=0 base (all sub-index chunk rows + their
// metadata rows); the tag=1 CdcTail is untouched. Makes CREATE idempotent.
//
// "Untouched" has to include the tail's frame rows. A REBUILD (fulltext2_create's
// sealSegment) calls this WITHOUT DeleteTailSqls, deliberately keeping the tail's
// bytes -- so deleting the frame rows here would strip the provenance off chunks
// that are still there, and leave the tail described by the rows of whichever
// frames a later flush happens to append. tailPeakBytes sums the frame rows and
// only falls back to the chunk count when there are NONE, so that mixed state
// reports one new frame as the size of the whole tail and under-reserves the
// load this budget exists to refuse.
//
// The predicate also keeps this a DELETE: a bare "DELETE FROM t" is rewritten to
// TRUNCATE, which swaps the table id out from under the statement's snapshot.
func DeleteAllBasesSqls(cfg TableConfig) []string {
	return []string{
		fmt.Sprintf("DELETE FROM %s WHERE %s = %d", sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
			catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_ModelChunk)),
		fmt.Sprintf("DELETE FROM %s WHERE %s",
			sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable),
			notTailFrame()),
	}
}

// DeleteTailSqls removes the entire tag=1 CdcTail (a REINDEX discards the delta log).
func DeleteTailSqls(cfg TableConfig) []string {
	return []string{
		fmt.Sprintf("DELETE FROM %s WHERE %s = %d", sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
			catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents)),
		// The frames' metadata rows go with their bytes. Leaving them would report a tail that
		// no longer exists: the next load would reserve memory for it, and its build_ts would
		// claim coverage the folded generation now carries instead.
		fmt.Sprintf("DELETE FROM %s WHERE %s", sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable),
			vectorindex.TailFrameSQL(catalog.FullText2Index_TblCol_Metadata_Index_Id)),
	}
}

// readMetadata fetches an index id's metadata (checksum + filesize + recency).
func readMetadata(sqlproc *sqlexec.SqlProcess, cfg TableConfig, id string) (checksum string, filesize, recency int64, found bool, err error) {
	sql := fmt.Sprintf("SELECT %s, %s, %s FROM %s WHERE %s = %s",
		catalog.FullText2Index_TblCol_Metadata_Checksum, catalog.FullText2Index_TblCol_Metadata_Filesize,
		catalog.FullText2Index_TblCol_Metadata_Recency,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable),
		catalog.FullText2Index_TblCol_Metadata_Index_Id, sqlquote.String(id))
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return "", 0, 0, false, err
	}
	for _, bat := range res.Batches {
		if bat == nil || bat.RowCount() == 0 {
			continue
		}
		checksum = bat.Vecs[0].GetStringAt(0)
		filesize = vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], 0)
		recency = vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[2], 0)
		found = true
		break
	}
	res.Close()
	return checksum, filesize, recency, found, nil
}

// estBytesPerDocLoad approximates the Go-heap peak of loading ONE document's
// index-level metadata: the docmap tables kept resident plus the transient live-copy
// map NewIndex builds (about 100 B per document measured over 128 segments). Base
// posting blocks are mmap'd (reclaimable OS page cache) and are excluded — they
// cannot OOM-kill the CN. It keeps a margin so checkBaseLoadBudget fails a doomed load
// fast rather than letting it crash the node; a modest over-estimate only rejects a
// borderline load (recoverable via compaction / more memory), never silently OOMs.
// After the load the cache charges the resident tables themselves (residentBytes).
const estBytesPerDocLoad = 128

// checkBaseLoadBudget fails fast if loading every tag=0 base's per-doc metadata into
// the Go heap would blow the CN memory budget — the base analogue of
// checkTailLoadBudget (which guards the tail). It gates on SUM(nrow) (doc count), NOT
// filesize: the bulk of a base (posting blocks) is mmap'd and reclaimable, so only the
// O(docs) docmap + NewIndex liveness maps land on the Go heap. Budget = MemoryTotal*0.8
// - live Go heap (cgroup-aware). Turns a node-killing OOM into a clear, actionable
// error suggesting compaction.
func checkBaseLoadBudget(sqlproc *sqlexec.SqlProcess, cfg TableConfig) error {
	ndoc, err := baseDocCount(sqlproc, cfg)
	if err != nil {
		return err
	}
	return checkBaseLoadBudgetFor(sqlproc, cfg, ndoc)
}

// baseDocCount sums the doc count over every tag=0 base, the quantity both the load budget and
// the index cache's size estimate are derived from. Split out so Preload can read it before any
// base is loaded.
func baseDocCount(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (int64, error) {
	ndoc, _, err := baseDocCountAndBytes(sqlproc, cfg)
	return ndoc, err
}

// baseDocCountAndBytes reads both figures the cache charges for, in one round trip: the doc
// count that sizes the heap, and the total on-disk size of the bases.
//
// The FILESIZE matters as much as the docs. LoadFromStorage spills each base to a fresh LOCAL
// file and mmaps it whole, and that mapping belongs to ONE cache entry -- a second
// named-snapshot key of the same index maps its own copy. Charging the doc heap alone reported
// a few hundred bytes for a multi-megabyte mapping, so N snapshot generations could pin N full
// files while the governor saw almost nothing. This is the same shape hnsw charges:
// rows x per-row heap, plus the file it maps.
func baseDocCountAndBytes(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (ndoc int64, bytes int64, err error) {
	// CAST AS SIGNED so the sums read back as int64 regardless of how SUM types its
	// result (GetFixedAtNoTypeCheck[int64] would misread a decimal vector).
	sql := fmt.Sprintf("SELECT CAST(COALESCE(SUM(%s), 0) AS SIGNED), CAST(COALESCE(SUM(%s), 0) AS SIGNED) FROM %s WHERE %s",
		catalog.FullText2Index_TblCol_Metadata_Nrow, catalog.FullText2Index_TblCol_Metadata_Filesize,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable), notTailFrame())
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return 0, 0, err
	}
	defer res.Close()
	for _, bat := range res.Batches {
		if bat == nil || bat.RowCount() == 0 || len(bat.Vecs) < 2 {
			continue
		}
		ndoc = vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0)
		bytes = vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], 0)
	}
	return ndoc, bytes, nil
}

// availHeapBudget returns 80% of memTotal minus current Go heap usage without
// signed int64 multiplication overflow even if memTotal is near MaxUint64.
func availHeapBudget(memTotal uint64, goHeap int) int64 {
	budget := memTotal / 10 * 8
	if budget > math.MaxInt64 {
		budget = math.MaxInt64
	}
	if goHeap < 0 {
		goHeap = 0
	}
	return int64(budget) - int64(goHeap)
}

func checkBaseLoadBudgetWithMem(ctx context.Context, cfg TableConfig, ndoc int64, memTotal uint64, goHeap int) error {
	avail := availHeapBudget(memTotal, goHeap)
	// Compare before multiplying: an overflowing or negative doc count must
	// never wrap below avail and admit a doomed load.
	if ndoc < 0 || (ndoc > 0 && (avail <= 0 || ndoc > avail/estBytesPerDocLoad)) {
		var needMB int64
		if ndoc > 0 {
			if ndoc > math.MaxInt64/estBytesPerDocLoad {
				needMB = math.MaxInt64 >> 20
			} else {
				needMB = (ndoc * estBytesPerDocLoad) >> 20
			}
		}
		return moerr.NewInternalError(ctx, fmt.Sprintf(
			"fulltext2 index %s.%s needs ~%d MB of heap for %d docs' metadata but only ~%d MB is free "+
				"(MemoryTotal*0.8 - Go heap). If the index has many deleted rows, MERGE "+
				"(ALTER TABLE ... ALTER REINDEX ... MERGE) reclaims them and may bring it under budget; "+
				"otherwise the live index is too large for this CN — add memory",
			cfg.DbName, cfg.IndexTable, needMB, ndoc, avail>>20))
	}
	return nil
}

// checkBaseLoadBudgetFor is the budget decision itself, over an already-counted ndoc.
func checkBaseLoadBudgetFor(sqlproc *sqlexec.SqlProcess, cfg TableConfig, ndoc int64) error {
	return checkBaseLoadBudgetWithMem(sqlproc.GetContext(), cfg, ndoc, memTotalFn(), memGolangFn())
}

// LoadAllBases loads every tag=0 base sub-index listed in the metadata table.
// Returns nil when no base was built (empty-table create → CDC-only index).
//
// NOTE: the heap-budget guard (checkBaseLoadBudget) is deliberately NOT called here.
// This is shared by the query load path AND CompactSegments (MERGE). Guarding it here
// would make the guard self-blocking — MERGE is the very remedy the guard's error
// suggests, but MERGE must load the bases to reclaim dead docs. The query path calls
// the guard itself (Fulltext2Search.Load); MERGE stays exempt so it can always run.
func LoadAllBases(sqlproc *sqlexec.SqlProcess, cfg TableConfig) ([]*Segment, error) {
	idSQL := fmt.Sprintf("SELECT %s FROM %s WHERE %s",
		catalog.FullText2Index_TblCol_Metadata_Index_Id,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable), notTailFrame())
	res, err := runSql(sqlproc, idSQL)
	if err != nil {
		return nil, err
	}
	var ids []string
	func() {
		defer res.Close()
		for _, bat := range res.Batches {
			if bat == nil {
				continue
			}
			for i := 0; i < bat.RowCount(); i++ {
				ids = append(ids, bat.Vecs[0].GetStringAt(i))
			}
		}
	}()

	bases := make([]*Segment, 0, len(ids))
	handedOff := false
	defer func() {
		if !handedOff {
			// Free segments already mapped this call on error OR panic: each owns an
			// mmap (+ a linked /tmp spill file on the fallback path), so returning or
			// unwinding without freeing leaks them.
			freeSegs(bases)
		}
	}()
	for _, id := range ids {
		m, lerr := LoadFromStorage(sqlproc, cfg, id)
		if lerr != nil {
			return nil, lerr
		}
		bases = append(bases, m)
	}
	handedOff = true
	return bases, nil
}

// LoadFromStorage reads an index id's metadata, opens its index file (verified against the
// metadata checksum by the index-file layer) and maps it.
func LoadFromStorage(sqlproc *sqlexec.SqlProcess, cfg TableConfig, id string) (*Segment, error) {
	checksum, filesize, recency, found, err := readMetadata(sqlproc, cfg, id)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, moerr.NewInternalError(sqlproc.GetContext(), fmt.Sprintf("fulltext2 index %s metadata not found", id))
	}
	if filesize <= 0 {
		return nil, moerr.NewInternalError(sqlproc.GetContext(), fmt.Sprintf("fulltext2 index %s has empty filesize", id))
	}

	f, err := openIndexFile(sqlproc, baseRef(cfg, id, filesize, checksum))
	if err != nil {
		return nil, err
	}
	data, err := mmapReadOnly(f.File())
	release := f.Keep().Release
	f.Close()
	if err != nil {
		release()
		return nil, err
	}
	// The Segment owns the mapping and the hold on its cache entry: Free() releases both.
	m := &Segment{Id: id, mmapData: data, release: release}
	handedOff := false
	defer func() {
		if !handedOff {
			m.Free()
		}
	}()
	if err := m.decodeSegment(data); err != nil {
		return nil, err
	}
	m.Recency = recency
	m.isStoredBase = true
	handedOff = true
	return m, nil
}

// ft2LocalDir is fulltext2's own subdir under the LOCAL fileservice (on the SSD
// data-dir) for segment spill / mmap files — sibling to the JOIN spill's "__spill".
// EVERY fulltext2 temp file (the build-side segment spill, the CDC tail spill, and
// the query-side mmap materialization) lives here so it lands on the fast SSD mount,
// not /tmp (128 MB/s on AWS).
const ft2LocalDir = "__fulltext2"

// localSpillDir returns the on-disk __fulltext2 scratch directory under the LOCAL
// (SSD) fileservice, creating it if absent. Returns "" when no LOCAL fileservice is
// attached (tests / one-shot tools) so callers fall back to the OS temp dir via
// os.CreateTemp("", …)/os.MkdirTemp("", …). Used by the build-side spill (binary
// needs a real path) — the query mmap path uses the anonymous createLocalTempFile.
func localSpillDir(sqlproc *sqlexec.SqlProcess) string {
	if sqlproc == nil || sqlproc.Proc == nil {
		return ""
	}
	return LocalSpillDir(sqlproc.GetContext(), sqlproc.Proc.Base.FileService)
}

// LocalSpillDir resolves the __fulltext2 dir under the LOCAL fileservice of rootFS
// (the CN's root FileService), creating it. Engine-agnostic so the ISCP CDC tail can
// resolve it from the engine's FileService without a sqlproc. Returns "" when rootFS
// has no LOCAL fileservice.
func LocalSpillDir(ctx context.Context, rootFS fileservice.FileService) string {
	if rootFS == nil {
		return ""
	}
	local, err := fileservice.Get[*fileservice.LocalFS](rootFS, defines.LocalFileServiceName)
	if err != nil {
		return ""
	}
	dir := filepath.Join(local.RootPath(), ft2LocalDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return ""
	}
	return dir
}

// checkTailLoadBudget fails fast when the CDC tail's stored bytes exceed the CN memory
// budget, returning a clear, actionable error instead of letting the tail load OOM-kill
// the CN (which would take down EVERY query on the node, not just this one). The tail
// chunks are read into the Go HEAP (append([]byte)) and each frame Deserialized into a
// Go-heap segment, so SUM(LENGTH(data)) — the ACTUAL stored bytes — approximates the load
// footprint. The mmap'd base is reclaimable OS page cache and is deliberately NOT counted
// (it cannot cause an OOM-kill). Budget = MemoryTotal*0.8 - live Go heap; MemoryTotal is
// cgroup-aware, and MemoryGolang already includes any tails currently resident, so this
// gates an INCREMENTAL load. The 0.8 headroom absorbs the (small) transient query-mpool
// usage the formula omits.
// tailLoadPeakFactor scales stored tail bytes to the peak the load actually holds.
//
// LoadTailSegments holds SEVERAL full copies at once -- the raw per-chunk []byte copies, the
// reassembled per-frame buffers, and the deserialized segments -- so the peak is a multiple of
// the stored bytes, not 1x. Conservative on purpose: rejecting a borderline load beats an OOM.
const tailLoadPeakFactor = 3

// memTotalFn/memGolangFn are the machine's figures, indirected so a test can put the budget
// where it needs it.
var (
	memTotalFn  = system.MemoryTotal
	memGolangFn = system.MemoryGolang
)

// tailPeakBytes is what loading the CDC tail costs at its peak.
//
// It COUNTS the chunks; it does not read them. Every chunk is written at <= MaxChunkSize (see
// framesInsertSqls), so count x MaxChunkSize bounds the stored bytes from above -- and a budget
// wants its error in that direction.
//
// The obvious query, SUM(LENGTH(data)), is not obvious at all: data is a blob, so evaluating
// LENGTH makes the scan project that column and read the ENTIRE tail off storage -- a gigabyte
// read to answer "how big is it". COUNT(*) references only the predicate columns, so the blob
// never leaves disk. That is what makes this figure cheap enough to take in Preload, where
// admission needs it, instead of only at load time where it is too late to serialize anything.
func tailPeakBytes(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (peak int64, uncoveredChunks int64, err error) {
	stored, coveredChunks, err := tailFrameCoverage(sqlproc, cfg)
	if err != nil {
		return 0, 0, err
	}
	totalChunks, err := tailChunkCount(sqlproc, cfg)
	if err != nil {
		return 0, 0, err
	}

	// COVERAGE, not "are there any rows". A tail can be described by frame rows in part and by
	// nothing at all in the rest, and summing only the rows then reports the covered part as the
	// whole. Two ways in, neither exotic: a legacy tail that already had chunks when its tenant
	// was migrated gains the columns but no rows for the frames already on disk, and the next
	// flush appends ONE frame that does have a row; or a shape probe fails transiently and one
	// flush in the middle writes its chunks without rows. A 100 MiB tail plus a new 1 MiB frame
	// would be charged as 1 MiB -- and LoadTailSegments still loads all 101 MiB.
	//
	// So: the frames that DID record their size are counted exactly, and every chunk no frame
	// row accounts for is bounded by the cap it was written under. Exact where it can be, an
	// upper bound where it cannot, and never a figure below what the load will hold.
	uncovered := totalChunks - coveredChunks
	if uncovered < 0 {
		// More rows than chunks: rows outliving their bytes. Nothing to bound, and the sum
		// already overstates the tail, which is the safe direction.
		uncovered = 0
	}
	bytes := stored
	if uncovered > 0 {
		if uncovered > (math.MaxInt64-bytes)/int64(vectorindex.MaxChunkSize) {
			return math.MaxInt64, uncovered, nil
		}
		bytes += uncovered * int64(vectorindex.MaxChunkSize)
	}
	if bytes <= 0 {
		return 0, uncovered, nil
	}
	// Saturate rather than wrap: a corrupt total would otherwise go negative, compare below
	// the budget, and admit the load the check exists to refuse.
	if bytes > math.MaxInt64/tailLoadPeakFactor {
		return math.MaxInt64, uncovered, nil
	}
	return bytes * tailLoadPeakFactor, uncovered, nil
}

// tailFrameCoverage returns the bytes the frame rows account for and how many chunks those bytes
// occupy. A frame of n bytes was written as ceil(n / MaxChunkSize) chunks, contiguously, so the
// chunk count is what makes the rows comparable with the chunks actually stored.
func tailFrameCoverage(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (stored, chunks int64, err error) {
	sql := fmt.Sprintf("SELECT CAST(COALESCE(SUM(%s), 0) AS SIGNED), %s FROM %s WHERE %s",
		catalog.FullText2Index_TblCol_Metadata_Filesize, tailFrameChunksSQL(),
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable),
		vectorindex.TailFrameSQL(catalog.FullText2Index_TblCol_Metadata_Index_Id))
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return 0, 0, err
	}
	defer res.Close()
	for _, bat := range res.Batches {
		if bat == nil || bat.RowCount() == 0 || len(bat.Vecs) < 2 {
			continue
		}
		return vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0),
			vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], 0), nil
	}
	return 0, 0, nil
}

func tailFrameChunksSQL() string {
	return fmt.Sprintf("CAST(COALESCE(SUM((%s + %d) DIV %d), 0) AS SIGNED)",
		catalog.FullText2Index_TblCol_Metadata_Filesize, vectorindex.MaxChunkSize-1, vectorindex.MaxChunkSize)
}

// tailChunkCount counts the tag=1 chunks actually stored.
//
// The obvious query for the size, SUM(LENGTH(data)), is not obvious at all: data is a blob, so
// evaluating LENGTH makes the scan project that column and read the ENTIRE tail off storage -- a
// gigabyte read to answer "how big is it". COUNT(*) references only the predicate columns, so the
// blob never leaves disk.
func tailChunkCount(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (int64, error) {
	sql := fmt.Sprintf("SELECT CAST(COUNT(*) AS SIGNED) FROM %s WHERE %s = %s AND %s = %d",
		sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
		catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(vectorindex.CdcTailId),
		catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents))
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return 0, err
	}
	defer res.Close()
	return resultScalarInt64(res), nil
}

// checkTailLoadBudget refuses a tail that cannot fit in the memory left for it.
//
// reservedAhead is what OTHER in-flight loads have already promised, from the governor. Free
// memory ALONE is not a bound when two loads sample it at once: both read the same
// pre-allocation figure, both see room for one tail, and both then allocate. Subtracting the
// arrivals ahead of this one is what makes the second refuse instead of joining the first.
func checkTailLoadBudget(sqlproc *sqlexec.SqlProcess, cfg TableConfig, reservedAhead int64) error {
	_, err := tailLoadBudget(sqlproc, cfg, reservedAhead)
	return err
}

// tailLoadBudget is checkTailLoadBudget; it also returns how many tail chunks no frame metadata
// row accounts for.
func tailLoadBudget(sqlproc *sqlexec.SqlProcess, cfg TableConfig, reservedAhead int64) (int64, error) {
	need, uncoveredChunks, err := tailPeakBytes(sqlproc, cfg)
	if err != nil {
		return 0, err
	}
	promised := max(reservedAhead, 0)
	baseAvail := availHeapBudget(memTotalFn(), memGolangFn())
	var avail int64
	if baseAvail < 0 && promised > baseAvail-math.MinInt64 {
		avail = math.MinInt64
	} else {
		avail = baseAvail - promised
	}
	if need < 0 || (need > 0 && (avail <= 0 || need > avail)) {
		// The figure is EXACT for frames that recorded their size and an UPPER BOUND for any
		// chunk no frame row covers -- a tail written before the rows existed is bounded at the
		// cap each chunk was written under, which overstates a tail of many small frames. That
		// is the safe direction, and it is not permanent: compaction rewrites the tail as frames
		// that do record their size, after which this figure is exact. Say so, or an operator
		// reads a number they cannot reconcile with the bytes on disk.
		return uncoveredChunks, moerr.NewInternalError(sqlproc.GetContext(), fmt.Sprintf(
			"fulltext2 CDC tail for %s.%s needs ~%d MB to load but only ~%d MB is free "+
				"(MemoryTotal*0.8 - Go heap - %d MB promised to loads already in flight); "+
				"%d of its chunks predate per-frame sizes and are counted at the %d KB chunk cap, "+
				"so the estimate is an upper bound -- compact it (ALTER ... REINDEX), which makes "+
				"the figure exact, or increase CN memory",
			cfg.DbName, cfg.IndexTable, need>>20, avail>>20, promised>>20,
			uncoveredChunks, vectorindex.MaxChunkSize>>10))
	}
	return uncoveredChunks, nil
}

// LoadTailSegments loads the tag=1 CdcTail: the SELECTed chunk rows are ordered,
// reassembled into frames, and each insert frame decoded into a segment (its
// Recency = the frame's first chunk_id). Delete frames are folded into the pk
// tombstone map. Empty tail → (nil, nil, nil).
func LoadTailSegments(sqlproc *sqlexec.SqlProcess, cfg TableConfig) ([]*Segment, map[any]int64, error) {
	return LoadTailSegmentsWithin(sqlproc, cfg, 0)
}

// LoadTailSegmentsWithin is LoadTailSegments with the bytes other in-flight loads have already
// promised, so the budget check can refuse a tail that only fits if it pretends it is alone.
func LoadTailSegmentsWithin(sqlproc *sqlexec.SqlProcess, cfg TableConfig, reservedAhead int64) ([]*Segment, map[any]int64, error) {
	// Fail fast if the tail can't fit in the memory budget, rather than letting it
	// OOM-kill the CN as it decodes into the Go heap.
	uncovered, err := tailLoadBudget(sqlproc, cfg, reservedAhead)
	if err != nil {
		return nil, nil, err
	}
	frames, err := loadTailFrames(sqlproc, cfg, uncovered > 0)
	if err != nil {
		return nil, nil, err
	}
	var segs []*Segment
	deletes := make(map[any]int64)
	for _, f := range frames {
		if segs, deletes, err = addTailFrame(segs, deletes, f.ChunkId, f.Data); err != nil {
			freeSegs(segs)
			return nil, nil, err
		}
	}
	if len(segs) == 0 && len(deletes) == 0 {
		return nil, nil, nil
	}
	return segs, deletes, nil
}

// loadTailFrames returns the tail's frames in chunk order, each with its starting chunk: a
// frame that fits in one chunk from its row, read with the others in one scan, a larger one
// from its index file; or all from the chunk rows when some chunk has no frame metadata row
// (legacy).
func loadTailFrames(sqlproc *sqlexec.SqlProcess, cfg TableConfig, legacy bool) ([]TailFrame, error) {
	if legacy {
		return legacyTailFrames(sqlproc, cfg)
	}
	rows, err := readTailFrames(sqlproc, cfg)
	if err != nil {
		return nil, err
	}
	small, err := readSmallTailFrames(sqlproc, cfg, rows)
	if err != nil {
		return nil, err
	}
	frames := make([]TailFrame, 0, len(rows))
	for _, r := range rows {
		data, ok := small[r.start]
		if !ok {
			if data, err = readTailFrameFile(sqlproc, cfg, r); err != nil {
				return nil, err
			}
		}
		frames = append(frames, TailFrame{ChunkId: r.start, Data: data})
	}
	return frames, nil
}

// readSmallTailFrames reads the frames of rows that fit in one chunk from their chunk rows,
// maxTailFramesPerRead frames per scan, checks each against its row, and returns them by
// starting chunk.
func readSmallTailFrames(sqlproc *sqlexec.SqlProcess, cfg TableConfig, rows []tailFrame) (map[int64][]byte, error) {
	var starts []string
	for _, r := range rows {
		if smallTailFrame(r.size) {
			starts = append(starts, strconv.FormatInt(r.start, 10))
		}
	}
	if len(starts) == 0 {
		return nil, nil
	}
	chunks := make(map[int64][]byte, len(starts))
	for len(starts) > 0 {
		n := min(len(starts), maxTailFramesPerRead)
		sql := fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s = %s AND %s = %d AND %s IN (%s)",
			catalog.FullText2Index_TblCol_Storage_Chunk_Id, catalog.FullText2Index_TblCol_Storage_Data,
			sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
			catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(vectorindex.CdcTailId),
			catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents),
			catalog.FullText2Index_TblCol_Storage_Chunk_Id, strings.Join(starts[:n], ", "))
		starts = starts[n:]
		if err := readTailChunks(sqlproc, sql, chunks); err != nil {
			return nil, err
		}
	}
	for _, r := range rows {
		if !smallTailFrame(r.size) {
			continue
		}
		data, ok := chunks[r.start]
		if !ok {
			return nil, moerr.NewInternalErrorNoCtxf("fulltext2 tail frame at chunk %d: missing chunk", r.start)
		}
		if int64(len(data)) != r.size {
			return nil, moerr.NewInternalErrorNoCtxf("fulltext2 tail frame at chunk %d: %d bytes, want %d", r.start, len(data), r.size)
		}
		if err := indexfile.VerifyTailFrameBytes(data, r.checksum); err != nil {
			return nil, err
		}
	}
	return chunks, nil
}

// maxTailFramesPerRead bounds the frames one statement of readSmallTailFrames reads.
const maxTailFramesPerRead = 1000

// readTailChunks adds the chunk rows sql returns to chunks.
func readTailChunks(sqlproc *sqlexec.SqlProcess, sql string, chunks map[int64][]byte) error {
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return err
	}
	defer res.Close()
	for _, bat := range res.Batches {
		if bat == nil {
			continue
		}
		cids := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		for i := 0; i < bat.RowCount(); i++ {
			chunks[cids[i]] = append([]byte(nil), bat.Vecs[1].GetRawBytesAt(i)...)
		}
	}
	return nil
}

// legacyTailFrames reads a tail written before every frame had a metadata row from its chunk
// rows, finding its frames by their headers. Remove it once no such tail remains: compaction
// and REINDEX rewrite a tail with a row for every frame.
func legacyTailFrames(sqlproc *sqlexec.SqlProcess, cfg TableConfig) ([]TailFrame, error) {
	sql := fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s = %s AND %s = %d",
		catalog.FullText2Index_TblCol_Storage_Chunk_Id, catalog.FullText2Index_TblCol_Storage_Data,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
		catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(vectorindex.CdcTailId),
		catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents))
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return nil, err
	}
	var chunks []TailChunk
	for _, bat := range res.Batches {
		if bat == nil {
			continue
		}
		cids := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		for i := 0; i < bat.RowCount(); i++ {
			chunks = append(chunks, TailChunk{ChunkId: cids[i], Data: append([]byte(nil), bat.Vecs[1].GetRawBytesAt(i)...)})
		}
	}
	res.Close()
	if len(chunks) == 0 {
		return nil, nil
	}
	ordered, err := orderTailChunks(chunks)
	if err != nil {
		return nil, err
	}
	return reassembleFrames(ordered)
}

// addTailFrame decodes the frame that starts at chunk start into a segment or into deletes.
func addTailFrame(segs []*Segment, deletes map[any]int64, start int64, data []byte) ([]*Segment, map[any]int64, error) {
	records, _, nInserts, nDeletes, _, err := cuvscdc.UnframeCdcChunk(data)
	if err != nil {
		return segs, deletes, err
	}
	switch {
	case nInserts > 0:
		seg, err := Deserialize(fmt.Sprintf("tail-%d", start), bytes.NewReader(records))
		if err != nil {
			return segs, deletes, err
		}
		seg.Recency = start
		segs = append(segs, seg)
	case nDeletes > 0:
		recs, err := DecodeDeleteLog(records)
		if err != nil {
			return segs, deletes, err
		}
		deletes = foldDeleteFrame(deletes, recs, start)
	}
	return segs, deletes, nil
}

// tailFrame is a CDC tail frame as its metadata row records it.
type tailFrame struct {
	start, size int64
	checksum    string
}

// readTailFrames lists the tail's frames in chunk order.
func readTailFrames(sqlproc *sqlexec.SqlProcess, cfg TableConfig) ([]tailFrame, error) {
	sql := fmt.Sprintf("SELECT %s, %s, %s FROM %s WHERE %s ORDER BY %s",
		catalog.FullText2Index_TblCol_Metadata_Recency, catalog.FullText2Index_TblCol_Metadata_Filesize,
		catalog.FullText2Index_TblCol_Metadata_Checksum,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable),
		vectorindex.TailFrameSQL(catalog.FullText2Index_TblCol_Metadata_Index_Id),
		catalog.FullText2Index_TblCol_Metadata_Recency)
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var frames []tailFrame
	for _, bat := range res.Batches {
		if bat == nil {
			continue
		}
		for i := 0; i < bat.RowCount(); i++ {
			frames = append(frames, tailFrame{
				start:    vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], i),
				size:     vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], i),
				checksum: bat.Vecs[2].GetStringAt(i),
			})
		}
	}
	return frames, nil
}

// readTailFrameFile reads a tail frame's bytes from its index file.
func readTailFrameFile(sqlproc *sqlexec.SqlProcess, cfg TableConfig, f tailFrame) ([]byte, error) {
	file, err := openIndexFile(sqlproc, tailRef(cfg, f.start, f.size, f.checksum))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data := make([]byte, f.size)
	if _, err := file.File().ReadAt(data, 0); err != nil {
		return nil, err
	}
	return data, nil
}

// NextTailChunkIdSql returns a SELECT for the next free tag=1 CdcTail chunk_id —
// the monotonic append position (= recency) the sinker frames at. It is
// GREATEST(MAX tail chunk_id, MAX tag=0 base recency) + 1, so an appended tail is
// always newer than every remaining base. A replacement without a base
// retains its position in a zero-record tail frame.
func NextTailChunkIdSql(cfg TableConfig) string {
	tailMax := fmt.Sprintf("COALESCE((SELECT MAX(%s) FROM %s WHERE %s = %s AND %s = %d), 0)",
		catalog.FullText2Index_TblCol_Storage_Chunk_Id, sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
		catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(vectorindex.CdcTailId),
		catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents))
	baseMax := fmt.Sprintf("COALESCE((SELECT MAX(%s) FROM %s), 0)",
		catalog.FullText2Index_TblCol_Metadata_Recency, sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable))
	return fmt.Sprintf("SELECT GREATEST(%s, %s) + 1", tailMax, baseMax)
}

// NextTailChunkId runs NextTailChunkIdSql — the next append position for the CDC
// sinker.
func NextTailChunkId(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (int64, error) {
	return ReadNextTailChunkId(cfg, func(sql string) (executor.Result, error) {
		return runSql(sqlproc, sql)
	})
}

// ReadNextTailChunkId captures the watermark before MERGE or REBUILD removes
// the old rows. Never start over at zero on an empty or invalid query result.
func ReadNextTailChunkId(cfg TableConfig, query func(string) (executor.Result, error)) (int64, error) {
	res, err := query(NextTailChunkIdSql(cfg))
	if err != nil {
		return 0, err
	}
	defer res.Close()
	next := resultScalarInt64(res)
	if next <= 0 {
		return 0, moerr.NewInternalErrorNoCtx("fulltext2: invalid next tail chunk id")
	}
	return next, nil
}

// RebuildRecencySqls checks for newly built bases and gives all of them the
// same recency. Internal UPDATE may report zero affected rows even when it
// updated the metadata, so probe the metadata directly, never the source.
func RebuildRecencySqls(cfg TableConfig, recency int64) (probe, update string) {
	meta := sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable)
	probe = fmt.Sprintf("SELECT 1 FROM %s WHERE %s LIMIT 1", meta, notTailFrame())
	update = fmt.Sprintf("UPDATE %s SET %s = %d WHERE %s",
		meta, catalog.FullText2Index_TblCol_Metadata_Recency, recency, notTailFrame())
	return
}

func emptyTailFrame() []byte {
	return cuvscdc.FrameCdcChunk(nil, nil, 0, 0, 0)
}

// EmptyTailSqls preserves a generation when no new base can carry recency.
// addTailFrame ignores the zero-record frame. Give it a normal frame row too,
// so it is checksummed and subsequent CDC appends stay on the indexed read path.
func EmptyTailSqls(sqlproc *sqlexec.SqlProcess, cfg TableConfig, recency, buildTS int64) []string {
	frame := emptyTailFrame()
	sum, _ := cuvscdc.CdcChunkChecksum(frame)
	chunk := fmt.Sprintf("INSERT INTO %s VALUES (%s, %d, unhex('%x'), %d)",
		sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable), sqlquote.String(vectorindex.CdcTailId),
		recency, frame, vectorindex.Tag_CdcEvents)
	frames := []TailSegment{{FrameLen: len(frame), Checksum: sum}}
	return append([]string{chunk}, tailFrameMetaSqls(sqlproc, cfg, recency, frames, buildTS)...)
}

// StaleGenSqls returns the two queries whose results form the cache-freshness generation
// used by Fulltext2Search.IsStale: MAX(metadata.timestamp) (bumped by a REBUILD/MERGE that
// writes a new base model row) and MAX(storage.chunk_id) of the tag=1 CdcTail (bumped by a
// CDC append). A change in EITHER means the loaded index is stale. Two reads because
// timestamp and tag live in different tables (metadata has no tag; storage has no
// timestamp). The tail read is scoped to (CdcTailId, tag=1) — the exact CDC delta — so an
// unrelated base sub-index's higher chunk_id can't mask a fresh append.
func StaleGenSqls(cfg TableConfig) (tsSQL, tailSQL string) {
	// BASE rows only. The tail's own freshness is the chunk-id watermark below; letting a tail
	// frame's row bump this one too would report a new base generation on every CDC flush.
	tsSQL = fmt.Sprintf("SELECT COALESCE(MAX(%s), 0) FROM %s WHERE %s",
		catalog.FullText2Index_TblCol_Metadata_Timestamp,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable), notTailFrame())
	tailSQL = fmt.Sprintf("SELECT COALESCE(MAX(%s), -1) FROM %s WHERE %s = %s AND %s = %d",
		catalog.FullText2Index_TblCol_Storage_Chunk_Id,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
		catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(vectorindex.CdcTailId),
		catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents))
	return
}

func resultScalarInt64(res executor.Result) int64 {
	for _, bat := range res.Batches {
		if bat == nil || bat.RowCount() == 0 {
			continue
		}
		return scalarInt64(bat.Vecs[0])
	}
	return 0
}

// LoadGeneration reads the current (timestamp, tailChunk) generation using the caller's
// LIVE sqlproc/txn — called at load time so the captured generation reflects exactly the
// txn snapshot the cached index was built from.
func LoadGeneration(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (ts int64, tail int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			ts, tail, err = 0, 0, moerr.NewInternalErrorNoCtx(fmt.Sprintf("LoadGeneration recovered: %v", r))
		}
	}()
	tsSQL, tailSQL := StaleGenSqls(cfg)
	res, err := runSql(sqlproc, tsSQL)
	if err != nil {
		return 0, 0, err
	}
	ts = resultScalarInt64(res)
	res.Close()
	res, err = runSql(sqlproc, tailSQL)
	if err != nil {
		return 0, 0, err
	}
	tail = resultScalarInt64(res)
	res.Close()
	return ts, tail, nil
}

// MaxBuildTS returns the greatest base-table version this index reflects:
// MAX(metadata.build_ts) across base segments and, unless baseOnly, the cdc_tail
// frames. build_ts records the source commit each segment/frame was built from (a
// merge preserves the max of its inputs), so this is the coverage point the async
// freshness gate compares against the query's source commit.
//
// Returns 0 (= unknown) when the column is absent (an index predating the build_ts
// migration) or on any read error. 0 is a safe under-report: it only makes a caller
// treat the index as less current, never more.
func MaxBuildTS(sqlproc *sqlexec.SqlProcess, cfg TableConfig, baseOnly bool) int64 {
	if !sqlexec.HasProvenanceColumns(sqlproc, cfg.DbName, cfg.MetadataTable,
		catalog.FullText2Index_TblCol_Metadata_Build_Ts) {
		return 0
	}
	sql := fmt.Sprintf("SELECT COALESCE(MAX(%s), 0) FROM %s",
		catalog.FullText2Index_TblCol_Metadata_Build_Ts,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable))
	if baseOnly {
		sql += " WHERE " + notTailFrame()
	}
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return 0
	}
	defer res.Close()
	return resultScalarInt64(res)
}

// runSqlAutoCommit is indirected for unit testing background generation queries.
var runSqlAutoCommit = sqlexec.RunSqlAutoCommit

// QueryGeneration reads the current (timestamp, tailChunk) generation in the BACKGROUND
// (housekeeping goroutine, no live sqlproc) via an executor-managed auto-commit txn, keyed
// by the CN UUID + tenant captured at load. Used by IsStale.
func QueryGeneration(ctx context.Context, cnUUID string, accountID uint32, cfg TableConfig) (ts int64, tail int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			ts, tail, err = 0, 0, moerr.NewInternalErrorNoCtx(fmt.Sprintf("QueryGeneration recovered: %v", r))
		}
	}()
	tsSQL, tailSQL := StaleGenSqls(cfg)
	res, err := runSqlAutoCommit(ctx, cnUUID, accountID, cfg.DbName, tsSQL)
	if err != nil {
		return 0, 0, err
	}
	ts = resultScalarInt64(res)
	res.Close()
	res, err = runSqlAutoCommit(ctx, cnUUID, accountID, cfg.DbName, tailSQL)
	if err != nil {
		return 0, 0, err
	}
	tail = resultScalarInt64(res)
	res.Close()
	return ts, tail, nil
}

func cdcTailFilter() string {
	return fmt.Sprintf("%s = %s AND %s = %d", catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(vectorindex.CdcTailId), catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents))
}

// A marker is one header/footer-only frame. Check the whole frame size in
// metadata: a real frame may end in a chunk of that size, and nrow is zero
// even for real CDC frames. Legacy chunks without metadata still count.
func emptyTailFrameFilter() string {
	return fmt.Sprintf("%s = %d", catalog.FullText2Index_TblCol_Metadata_Filesize, len(emptyTailFrame()))
}

// CountTailChunks counts pending CDC chunks for the scheduler without reading
// payloads. Count chunks and markers in the same snapshot.
func CountTailChunks(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (int64, error) {
	if cfg.MetadataTable == "" {
		return tailChunkCount(sqlproc, cfg)
	}
	query := fmt.Sprintf(`SELECT (SELECT COUNT(*) FROM %s WHERE %s) -
		(SELECT COUNT(*) FROM %s WHERE %s AND %s)`,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable), cdcTailFilter(),
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable),
		vectorindex.TailFrameSQL(catalog.FullText2Index_TblCol_Metadata_Index_Id), emptyTailFrameFilter())
	return scanInt64(sqlproc, query)
}

type TailUsage struct {
	Chunks, Bytes int64
	Frames        *int64 // nil when legacy chunks lack frame metadata
	EmptyFrames   int64  // physical chunks that only preserve a generation
}

// ReadTailUsage compares physical chunks with the spans of logical frames in
// the same snapshot. Legacy frames without metadata still contribute bytes.
func ReadTailUsage(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (TailUsage, error) {
	query := fmt.Sprintf(`SELECT chunks, bytes, IF(chunks = covered, frames, NULL), markers
		FROM (SELECT COUNT(*) AS chunks FROM %s WHERE %s) AS storage
		CROSS JOIN (SELECT COUNT(*) AS frames, %s AS covered, COUNT(IF(%s, 1, NULL)) AS markers,
		    CAST(COALESCE(SUM(%s), 0) AS SIGNED) AS bytes FROM %s WHERE %s) AS meta`,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable), cdcTailFilter(), tailFrameChunksSQL(), emptyTailFrameFilter(),
		catalog.FullText2Index_TblCol_Metadata_Filesize, sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable),
		vectorindex.TailFrameSQL(catalog.FullText2Index_TblCol_Metadata_Index_Id))
	var usage TailUsage
	err := sqlexec.RunTxn(sqlproc, func(tx executor.TxnExecutor) error {
		stmt := sqlproc.StatementOption()
		result, err := tx.Exec(query, stmt)
		if err != nil {
			return err
		}
		defer result.Close()
		for _, bat := range result.Batches {
			if bat.RowCount() == 0 {
				continue
			}
			usage.Chunks = scalarInt64(bat.Vecs[0])
			usage.EmptyFrames = scalarInt64(bat.Vecs[3])
			if !bat.Vecs[2].IsNull(0) {
				usage.Bytes = scalarInt64(bat.Vecs[1])
				frames := scalarInt64(bat.Vecs[2])
				usage.Frames = &frames
				return nil
			}

			// Legacy tail chunks have no recorded length. Read their exact total
			// only on this path, in the same snapshot as the coverage check.
			fallback := fmt.Sprintf("SELECT CAST(COALESCE(SUM(LENGTH(%s)), 0) AS SIGNED) FROM %s WHERE %s",
				catalog.FullText2Index_TblCol_Storage_Data, sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable), cdcTailFilter())
			payload, err := tx.Exec(fallback, stmt)
			if err != nil {
				return err
			}
			defer payload.Close()
			usage.Bytes = resultScalarInt64(payload)
			return nil
		}
		return moerr.NewInternalErrorNoCtx("missing Fulltext2 tail usage")
	})
	return usage, err
}

// SumBaseNrow sums metadata.nrow over the tag=0 bases — the base doc count for the
// dead-doc estimate (compared to the live source row count).
func SumBaseNrow(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (int64, error) {
	// CAST AS SIGNED: SUM yields DECIMAL128, and scanInt64 reads an int64.
	sql := fmt.Sprintf("SELECT CAST(COALESCE(SUM(%s), 0) AS SIGNED) FROM %s WHERE %s",
		catalog.FullText2Index_TblCol_Metadata_Nrow,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable), notTailFrame())
	return scanInt64(sqlproc, sql)
}

func scanInt64(sqlproc *sqlexec.SqlProcess, sql string) (int64, error) {
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return 0, err
	}
	defer res.Close()
	return resultScalarInt64(res), nil
}

// scalarInt64 reads a one-row aggregate as an int64 without trusting the result
// type. COUNT is int64 but SUM is DECIMAL128, and every call site here casts in
// SQL to keep them uniform — this is the backstop for the one that forgets,
// because the NoTypeCheck read it replaces reinterprets the bytes instead of
// failing, and panics outright in a type-checked build.
func scalarInt64(vec *vector.Vector) int64 {
	if vec == nil || vec.Length() == 0 || vec.IsNull(0) {
		return 0
	}
	switch vec.GetType().Oid {
	case types.T_int64:
		return vector.GetFixedAtNoTypeCheck[int64](vec, 0)
	case types.T_decimal128:
		d := vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, 0)
		// the aggregates read here are byte/row counts with scale 0; a value
		// beyond int64 is not a real budget, so saturate rather than wrap
		if d.B64_127 != 0 || d.B0_63 > math.MaxInt64 {
			return math.MaxInt64
		}
		return int64(d.B0_63)
	default:
		return 0
	}
}

// FrameChunkCount is how many MaxChunkSize storage rows a frame of frameLen bytes
// occupies (>= 1) — the streaming sinker advances chunk_id past each spilled
// segment by this without holding the framed bytes. Mirrors bm25's FrameChunkCount.
func FrameChunkCount(frameLen int) int64 {
	n := int64((frameLen + vectorindex.MaxChunkSize - 1) / vectorindex.MaxChunkSize)
	if n < 1 {
		n = 1
	}
	return n
}
