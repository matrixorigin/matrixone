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
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	cuvscdc "github.com/matrixorigin/matrixone/pkg/vectorindex/cuvs"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

// TableConfig locates a fulltext2 index's persistent segment store + metadata
// table; it is the JSON const arg passed to the fulltext2_create / fulltext2_search
// TVFs. Mirrors bm25.wand.TableConfig.
type TableConfig struct {
	DbName        string `json:"db"`
	SrcTable      string `json:"src"`
	IndexTable    string `json:"index"`    // chunk store (FullText2Index_TblType_Storage)
	MetadataTable string `json:"metadata"` // metadata (FullText2Index_TblType_Metadata)
	PKey          string `json:"pkey"`
	Parser        string `json:"parser,omitempty"`
	// Capacity is max_index_capacity: the create build splits the tag=0 base into
	// sub-indexes of at most Capacity docs each (0 => DefaultBuildCapacity).
	Capacity int64 `json:"capacity,omitempty"`
	// PostingCapacity is max_postings_capacity: a segment also seals once it holds
	// this many postings (term occurrences), whichever comes first with Capacity.
	// Bounds per-segment build memory regardless of doc size (0 => DefaultPostingCapacity).
	PostingCapacity int64 `json:"posting_capacity,omitempty"`
	// PositionFree builds segments without the positional payload (bag-of-words
	// retrieval only; ~half the footprint, FST kept). Sourced from the persisted
	// position_free algo_param so every build path (create, CDC tail, compact) agrees.
	PositionFree bool `json:"position_free,omitempty"`
	FromSource   bool `json:"from_source,omitempty"`
	// IncludeTypes is the INCLUDE columns' types.T in column order. The build SQL passes the
	// INCLUDE source columns as the trailing fulltext2_create args (after the text columns),
	// so the TVF knows how many trailing argVecs are INCLUDE values (vs text) and their types
	// to store the actual per-doc value in the docmap. nil ⇒ no INCLUDE columns.
	IncludeTypes []int32 `json:"include_types,omitempty"`
	// IncludeColumns is the INCLUDE columns' NAMES in column order — carried in the SEARCH
	// cfg so Fulltext2Search.Search can map a covering query's RequestedIncludeColumns (by
	// name) to each result's positional Include values. nil ⇒ no INCLUDE columns.
	IncludeColumns []string `json:"include_columns,omitempty"`
}

// runSql / runStreamingSql indirect the sqlexec executor entry points so unit tests can
// mock the DB round-trips (metadata reads, base/tail chunk loads, budget gates,
// compaction). Production points them at the real executor; tests swap them for fakes
// that return synthetic result batches, optionally dispatching by SQL text.
var (
	runSql           = sqlexec.RunSql
	runStreamingSql  = sqlexec.RunStreamingSql
	runSqlAutoCommit = sqlexec.RunSqlAutoCommit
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
func (s *Segment) Persist(sqlproc *sqlexec.SqlProcess, cfg TableConfig, ts int64, tag int) error {
	fp, checksum, size, err := s.spill(sqlproc)
	if err != nil {
		return err
	}
	defer func() { fp.Close(); os.Remove(fp.Name()) }()
	metadata := s.metadataInsertSQL(cfg, ts, checksum, size)
	return sqlexec.RunTxn(sqlproc, func(exec executor.TxnExecutor) error {
		stmt := sqlproc.StatementOption()
		res, err := exec.Exec(metadata, stmt)
		res.Close()
		if err != nil {
			return err
		}
		writer, err := sqlexec.NewChunkInserter(sqlproc.GetContext(), exec, stmt, cfg.DbName, cfg.IndexTable, maxInsertTuples)
		if err != nil {
			return err
		}
		if _, err = writer.WriteRange(fp, 0, size, s.Id, 0, tag); err != nil {
			return err
		}
		return writer.Flush()
	})
}

// End serialization-buffer lifetime before SQL parameter/expression allocation.
func (s *Segment) spill(sqlproc *sqlexec.SqlProcess) (*os.File, string, int64, error) {
	buf, err := s.Serialize()
	if err != nil {
		return nil, "", 0, err
	}
	fp, err := createLocalSpillFile(sqlproc, "ft2build")
	if err != nil {
		return nil, "", 0, err
	}
	if _, err = fp.Write(buf); err == nil {
		err = fp.Sync()
	}
	if err != nil {
		fp.Close()
		os.Remove(fp.Name())
		return nil, "", 0, err
	}
	return fp, vectorindex.CheckSumFromBuffer(buf), int64(len(buf)), nil
}

func (s *Segment) metadataInsertSQL(cfg TableConfig, ts int64, checksum string, filesize int64) (sql string) {
	metaTbl := sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable)
	sql = fmt.Sprintf("INSERT INTO %s (%s, %s, %s, %s, %s, %s) VALUES (%s, %d, %s, %d, %d, %d)",
		metaTbl,
		catalog.FullText2Index_TblCol_Metadata_Index_Id, catalog.FullText2Index_TblCol_Metadata_Timestamp,
		catalog.FullText2Index_TblCol_Metadata_Checksum, catalog.FullText2Index_TblCol_Metadata_Filesize,
		catalog.FullText2Index_TblCol_Metadata_Recency, catalog.FullText2Index_TblCol_Metadata_Nrow,
		sqlquote.String(s.Id), ts, sqlquote.String(checksum), filesize, s.Recency, s.N)
	return sql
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

// DeleteAllBasesSqls removes every tag=0 base (all sub-index chunk rows + all
// metadata rows); the tag=1 CdcTail is untouched. Makes CREATE idempotent.
func DeleteAllBasesSqls(cfg TableConfig) []string {
	return []string{
		fmt.Sprintf("DELETE FROM %s WHERE %s = %d", sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
			catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_ModelChunk)),
		fmt.Sprintf("DELETE FROM %s WHERE TRUE", sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable)),
	}
}

// DeleteTailSqls removes the entire tag=1 CdcTail (a REINDEX discards the delta log).
func DeleteTailSqls(cfg TableConfig) []string {
	return []string{
		fmt.Sprintf("DELETE FROM %s WHERE %s = %d", sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
			catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents)),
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
	defer res.Close()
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
	return checksum, filesize, recency, found, nil
}

// estBytesPerDocHeap approximates the Go-heap cost of loading ONE document's
// index-level metadata: the docmap slot (pk `any` + docLen) plus the per-doc
// liveness structures NewIndex builds from it (liveLoc/top map entries + a liveOrd
// bit). Base posting blocks are mmap'd (reclaimable OS page cache) and are excluded —
// they cannot OOM-kill the CN. It is deliberately generous so checkBaseLoadBudget
// fails a doomed load fast rather than letting it crash the node; a modest
// over-estimate only rejects a borderline load (recoverable via compaction / more
// memory), never silently OOMs.
const estBytesPerDocHeap = 256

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
	if ndoc < 0 || (ndoc > 0 && (avail <= 0 || ndoc > avail/estBytesPerDocHeap)) {
		var needMB int64
		if ndoc > 0 {
			if ndoc > math.MaxInt64/estBytesPerDocHeap {
				needMB = math.MaxInt64 >> 20
			} else {
				needMB = (ndoc * estBytesPerDocHeap) >> 20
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

// checkBaseLoadBudget fails fast if loading every tag=0 base's per-doc metadata into
// the Go heap would blow the CN memory budget — the base analogue of
// checkTailLoadBudget (which guards the tail). It gates on SUM(nrow) (doc count), NOT
// filesize: the bulk of a base (posting blocks) is mmap'd and reclaimable, so only the
// O(docs) docmap + NewIndex liveness maps land on the Go heap. Budget = MemoryTotal*0.8
// - live Go heap (cgroup-aware). Turns a node-killing OOM into a clear, actionable
// error suggesting compaction.
func checkBaseLoadBudget(sqlproc *sqlexec.SqlProcess, cfg TableConfig) error {
	// CAST AS SIGNED so the sum reads back as int64 regardless of how SUM types its
	// result (GetFixedAtNoTypeCheck[int64] would misread a decimal vector).
	sql := fmt.Sprintf("SELECT CAST(COALESCE(SUM(%s), 0) AS SIGNED) FROM %s",
		catalog.FullText2Index_TblCol_Metadata_Nrow, sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable))
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return err
	}
	defer res.Close()
	var ndoc int64
	for _, bat := range res.Batches {
		if bat == nil || bat.RowCount() == 0 {
			continue
		}
		ndoc = vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0)
	}
	return checkBaseLoadBudgetWithMem(sqlproc.GetContext(), cfg, ndoc, system.MemoryTotal(), system.MemoryGolang())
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
	return loadAllBasesUncached(sqlproc, cfg, nil)
}

func loadAllBasesUncached(sqlproc *sqlexec.SqlProcess, cfg TableConfig, trace *loadTrace) ([]*Segment, error) {
	idSQL := fmt.Sprintf("SELECT %s FROM %s",
		catalog.FullText2Index_TblCol_Metadata_Index_Id, sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable))
	var sqlStart time.Time
	if trace != nil {
		sqlStart = time.Now()
	}
	res, err := runSql(sqlproc, idSQL)
	if trace != nil {
		trace.addInternalSQL(time.Since(sqlStart))
	}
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
	transferred := false
	defer func() {
		if !transferred {
			freeSegs(bases)
		}
	}()
	for _, id := range ids {
		m, lerr := loadFromStorage(sqlproc, cfg, id, trace)
		if lerr != nil {
			return nil, lerr
		}
		bases = append(bases, m)
	}
	transferred = true
	return bases, nil
}

func loadAllBases(sqlproc *sqlexec.SqlProcess, cfg TableConfig, trace *loadTrace, generation loadGeneration) ([]*Segment, error) {
	indexKey := cfg.DbName + "." + cfg.IndexTable
	idSQL := fmt.Sprintf("SELECT %s FROM %s",
		catalog.FullText2Index_TblCol_Metadata_Index_Id, sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable))
	var sqlStart time.Time
	if trace != nil {
		sqlStart = time.Now()
	}
	res, err := runSql(sqlproc, idSQL)
	if trace != nil {
		trace.addInternalSQL(time.Since(sqlStart))
	}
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
	committed := false
	defer func() {
		if !committed {
			freeSegs(bases)
			// A later base can fail after earlier segments have been acquired.
			// Roll back only claims held by this load; another generation may have
			// reused or committed the same immutable base in the meantime.
			loadedBasePool.rollback(generation.owner)
		}
	}()
	used := make(map[baseKey]struct{}, len(ids))
	for _, id := range ids {
		var metaStart time.Time
		if trace != nil {
			metaStart = time.Now()
		}
		checksum, filesize, recency, found, lerr := readMetadata(sqlproc, cfg, id)
		if trace != nil {
			trace.addInternalSQL(time.Since(metaStart))
		}
		if lerr != nil {
			return nil, lerr
		}
		if !found {
			return nil, moerr.NewInternalError(sqlproc.GetContext(), fmt.Sprintf("fulltext2 index %s metadata not found", id))
		}
		if filesize <= 0 {
			return nil, moerr.NewInternalError(sqlproc.GetContext(), fmt.Sprintf("fulltext2 index %s has empty filesize", id))
		}
		key := baseKey{index: indexKey, id: id, checksum: checksum, filesize: filesize}
		m, lerr := loadedBasePool.acquireOwned(sqlproc.GetContext(), key, func() (*Segment, error) {
			return loadFromStorageMetadata(sqlproc, cfg, id, checksum, filesize, recency, trace)
		}, recency, generation.owner)
		if lerr != nil {
			// Free the segments already mapped this call before bailing: each owns an
			// mmap (+ a linked /tmp spill file on the fallback path), so returning without
			// freeing leaks them, and a retrying caller (query reload / MERGE) accumulates
			// both. Mirrors LoadTailSegments' freeSegs(bases) on its own error path.
			return nil, lerr
		}
		bases = append(bases, m)
		used[key] = struct{}{}
	}
	if !loadGenerationCurrent(generation) {
		loadedBasePool.rollback(generation.owner)
	} else {
		published := loadedBasePool.commitOwnedIfCurrent(indexKey, used, generation.owner, func() bool {
			return loadGenerationCurrent(generation)
		})
		if !published {
			loadedBasePool.rollback(generation.owner)
		}
	}
	committed = true
	return bases, nil
}

// LoadFromStorage reads an index id's metadata + chunks, verifies the checksum,
// and deserializes it. Chunks stream by chunk_id offset into a temp file so the
// mpool never holds the whole index.
func LoadFromStorage(sqlproc *sqlexec.SqlProcess, cfg TableConfig, id string) (*Segment, error) {
	return loadFromStorage(sqlproc, cfg, id, nil)
}

func loadFromStorage(sqlproc *sqlexec.SqlProcess, cfg TableConfig, id string, trace *loadTrace) (*Segment, error) {
	var sqlStart time.Time
	if trace != nil {
		sqlStart = time.Now()
	}
	checksum, filesize, recency, found, err := readMetadata(sqlproc, cfg, id)
	if trace != nil {
		trace.addInternalSQL(time.Since(sqlStart))
	}
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, moerr.NewInternalError(sqlproc.GetContext(), fmt.Sprintf("fulltext2 index %s metadata not found", id))
	}
	if filesize <= 0 {
		return nil, moerr.NewInternalError(sqlproc.GetContext(), fmt.Sprintf("fulltext2 index %s has empty filesize", id))
	}
	return loadFromStorageMetadata(sqlproc, cfg, id, checksum, filesize, recency, trace)
}

func loadFromStorageMetadata(sqlproc *sqlexec.SqlProcess, cfg TableConfig, id, checksum string, filesize, recency int64, trace *loadTrace) (*Segment, error) {
	if trace != nil {
		trace.addBaseBytes(filesize)
	}

	// Materialize the segment on the fast LOCAL (SSD) fileservice so mmap page faults
	// come off the 2 GB/s mount, not /tmp (128 MB/s on AWS). path=="" means an
	// anonymous SSD file (unlinked; munmap frees the inode) — the same
	// CreateAndRemoveFile the JOIN/mergeorder spill uses.
	fp, path, err := createLocalTempFile(sqlproc, "ft2idx")
	if err != nil {
		return nil, err
	}
	var data []byte
	transferred := false
	defer func() {
		if fp != nil {
			_ = fp.Close()
		}
		if !transferred {
			if data != nil {
				_ = munmap(data)
			}
			if path != "" {
				_ = os.Remove(path)
			}
		}
	}()
	if err = fp.Truncate(filesize); err != nil {
		return nil, err
	}
	if err = streamChunksToFile(sqlproc, cfg, id, filesize, fp, trace); err != nil {
		return nil, err
	}
	// mmap the file read-only (shared across queries; FST + positions are views into
	// it, page-cache-backed). The fd is not needed once mapped.
	var mmapStart time.Time
	if trace != nil {
		mmapStart = time.Now()
	}
	data, err = mmapReadOnly(fp)
	if trace != nil {
		trace.addMmap(time.Since(mmapStart))
	}
	_ = fp.Close()
	fp = nil
	if err != nil {
		return nil, err
	}
	// Checksum the mapped bytes (the anonymous SSD file has no path to CheckSum).
	var checksumStart time.Time
	if trace != nil {
		checksumStart = time.Now()
	}
	actualChecksum := vectorindex.CheckSumFromBuffer(data)
	if trace != nil {
		trace.addChecksum(time.Since(checksumStart))
	}
	if actualChecksum != checksum {
		return nil, moerr.NewInternalError(sqlproc.GetContext(), fmt.Sprintf("fulltext2 index %s checksum mismatch", id))
	}
	// The Segment OWNS the mapping (+ path for the /tmp fallback): Free() munmaps and,
	// if linked, deletes it.
	m := &Segment{Id: id, mmapData: data, mmapPath: path}
	if err := m.decodeSegment(data); err != nil {
		return nil, err
	}
	m.Recency = recency
	transferred = true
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

// createLocalSpillFile creates a NAMED temp file (prefix) under the LOCAL fileservice's
// __fulltext2 dir — its handle is read by the segment owner. Falls back
// to the OS temp dir when no LOCAL fileservice is attached (localSpillDir=="").
func createLocalSpillFile(sqlproc *sqlexec.SqlProcess, prefix string) (*os.File, error) {
	return os.CreateTemp(localSpillDir(sqlproc), prefix)
}

// createLocalTempFile returns a temp file for the segment's mmap. It prefers the
// LOCAL fileservice's __fulltext2 subdir (on the SSD data-dir) via the same
// CreateAndRemoveFile the JOIN spill uses — an ANONYMOUS file (unlinked; the fd +
// mapping keep the inode alive, Free just munmaps, no os.Remove). Falls back to
// os.CreateTemp (/tmp, linked → Free deletes by path) when no process/fileservice
// is attached (tests / one-shot tools). Returns (file, path, err); path=="" for the
// anonymous SSD file. name is the caller-chosen file-name prefix.
func createLocalTempFile(sqlproc *sqlexec.SqlProcess, name string) (*os.File, string, error) {
	if sqlproc != nil && sqlproc.Proc != nil {
		ctx := sqlproc.GetContext()
		// LOCAL fileservice (SSD data-dir) -> ensure our __fulltext2 subdir -> a
		// MutableFileService rooted there (mirrors process.GetSpillFileService).
		if local, e := fileservice.Get[fileservice.MutableFileService](
			sqlproc.Proc.Base.FileService, defines.LocalFileServiceName); e == nil {
			if e2 := local.EnsureDir(ctx, ft2LocalDir); e2 == nil {
				if sub, ok := fileservice.SubPath(local, ft2LocalDir).(fileservice.MutableFileService); ok {
					if f, e3 := sub.CreateAndRemoveFile(ctx, name+"_"+uuid.NewString()); e3 == nil {
						return f, "", nil
					}
				}
			}
		}
	}
	f, err := os.CreateTemp("", name)
	if err != nil {
		return nil, "", err
	}
	return f, f.Name(), nil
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
func checkTailLoadBudget(sqlproc *sqlexec.SqlProcess, cfg TableConfig) error {
	return checkTailLoadBudgetAfter(sqlproc, cfg, -1, nil)
}

func checkTailLoadBudgetAfter(sqlproc *sqlexec.SqlProcess, cfg TableConfig, after int64, trace *loadTrace) error {
	where := fmt.Sprintf("%s = %s AND %s = %d",
		catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(vectorindex.CdcTailId),
		catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents))
	if after >= 0 {
		where += fmt.Sprintf(" AND %s > %d", catalog.FullText2Index_TblCol_Storage_Chunk_Id, after)
	}
	sql := fmt.Sprintf("SELECT CAST(COALESCE(SUM(LENGTH(%s)), 0) AS SIGNED) FROM %s WHERE %s",
		catalog.FullText2Index_TblCol_Storage_Data, sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
		where)
	var sqlStart time.Time
	if trace != nil {
		sqlStart = time.Now()
	}
	res, err := runSql(sqlproc, sql)
	if trace != nil {
		trace.addInternalSQL(time.Since(sqlStart))
	}
	if err != nil {
		return err
	}
	defer res.Close()
	var need int64
	for _, bat := range res.Batches {
		if bat == nil || bat.RowCount() == 0 {
			continue
		}
		need = vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0)
	}
	// LoadTailSegments holds SEVERAL full copies of the tail bytes at once — the raw
	// per-chunk []byte copies, the reassembled per-frame buffers, and the Deserialized
	// segments — so the real peak is a multiple of the stored bytes, not 1x. Scale the
	// estimate up so the guard fails BEFORE that peak OOM-kills the CN rather than after
	// the SUM passes. Conservative (may reject a borderline load that would just fit); a
	// clear "compact/add memory" error beats a node-killing OOM.
	const tailLoadPeakFactor = 3
	avail := availHeapBudget(system.MemoryTotal(), system.MemoryGolang())
	// Compare before multiplying: an overflowing estimate must never admit a load.
	if need < 0 || (need > 0 && (avail <= 0 || need > avail/tailLoadPeakFactor)) {
		return moerr.NewInternalError(sqlproc.GetContext(), fmt.Sprintf(
			"fulltext2 CDC tail for %s.%s has ~%d MB of stored bytes (up to %dx while loading) but only ~%d MB is free "+
				"(MemoryTotal*0.8 - Go heap); compact it (ALTER ... REINDEX) or increase CN memory",
			cfg.DbName, cfg.IndexTable, need>>20, tailLoadPeakFactor, avail>>20))
	}
	return nil
}

// LoadTailSegments loads the tag=1 CdcTail: the SELECTed chunk rows are ordered,
// reassembled into frames, and each insert frame decoded into a segment (its
// Recency = the frame's first chunk_id). Delete frames are folded into the pk
// tombstone map. Empty tail → (nil, nil, nil).
func LoadTailSegments(sqlproc *sqlexec.SqlProcess, cfg TableConfig) ([]*Segment, map[any]int64, error) {
	return loadTailSegments(sqlproc, cfg, nil)
}

func loadTailSegments(sqlproc *sqlexec.SqlProcess, cfg TableConfig, trace *loadTrace) ([]*Segment, map[any]int64, error) {
	segs, deletes, _, err := loadTailSegmentsAfter(sqlproc, cfg, -1, trace)
	return segs, deletes, err
}

func loadTailSegmentsAfter(sqlproc *sqlexec.SqlProcess, cfg TableConfig, after int64, trace *loadTrace) ([]*Segment, map[any]int64, int64, error) {
	// Fail fast if the tail can't fit in the memory budget, rather than letting it
	// OOM-kill the CN as it decodes into the Go heap.
	if err := checkTailLoadBudgetAfter(sqlproc, cfg, after, trace); err != nil {
		return nil, nil, 0, err
	}
	where := fmt.Sprintf("%s = %s AND %s = %d",
		catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(vectorindex.CdcTailId),
		catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents))
	if after >= 0 {
		where += fmt.Sprintf(" AND %s > %d", catalog.FullText2Index_TblCol_Storage_Chunk_Id, after)
	}
	sql := fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s",
		catalog.FullText2Index_TblCol_Storage_Chunk_Id, catalog.FullText2Index_TblCol_Storage_Data,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
		where)
	var sqlStart time.Time
	if trace != nil {
		sqlStart = time.Now()
	}
	res, err := runSql(sqlproc, sql)
	if trace != nil {
		trace.addInternalSQL(time.Since(sqlStart))
	}
	if err != nil {
		return nil, nil, 0, err
	}
	var chunks []TailChunk
	maxChunk := after
	func() {
		defer res.Close()
		for _, bat := range res.Batches {
			if bat == nil {
				continue
			}
			cids := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
			for i := 0; i < bat.RowCount(); i++ {
				data := bat.Vecs[1].GetRawBytesAt(i)
				if trace != nil {
					trace.addTailBytes(int64(len(data)))
				}
				if cids[i] > maxChunk {
					maxChunk = cids[i]
				}
				chunks = append(chunks, TailChunk{ChunkId: cids[i], Data: append([]byte(nil), data...)})
			}
		}
	}()
	if len(chunks) == 0 {
		return nil, nil, maxChunk, nil
	}

	ordered, err := orderTailChunks(chunks)
	if err != nil {
		return nil, nil, 0, err
	}
	frames, err := reassembleFrames(ordered)
	if err != nil {
		return nil, nil, 0, err
	}

	var segs []*Segment
	deletes := make(map[any]int64)
	for _, f := range frames {
		records, _, nInserts, nDeletes, _, uerr := cuvscdc.UnframeCdcChunk(f.Data)
		if uerr != nil {
			freeSegs(segs)
			return nil, nil, 0, uerr
		}
		switch {
		case nInserts > 0:
			seg, derr := Deserialize(fmt.Sprintf("tail-%d", f.ChunkId), bytes.NewReader(records))
			if derr != nil {
				freeSegs(segs)
				return nil, nil, 0, derr
			}
			seg.Recency = f.ChunkId
			seg.isTail = true
			segs = append(segs, seg)
		case nDeletes > 0:
			recs, derr := DecodeDeleteLog(records)
			if derr != nil {
				freeSegs(segs)
				return nil, nil, 0, derr
			}
			deletes = foldDeleteFrame(deletes, recs, f.ChunkId)
		}
	}
	return segs, deletes, maxChunk, nil
}

// streamChunksToFile streams a tag=0 index's chunk rows, writing each at
// chunk_id*MaxChunkSize into fp; the assembled bytes must fill filesize exactly.
func streamChunksToFile(sqlproc *sqlexec.SqlProcess, cfg TableConfig, id string, filesize int64, fp *os.File, trace *loadTrace) error {
	sql := fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s = %s",
		catalog.FullText2Index_TblCol_Storage_Chunk_Id, catalog.FullText2Index_TblCol_Storage_Data,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
		catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(id))
	written, _, err := streamChunkRowsToFile(sqlproc, sql, 0, filesize, fp, trace)
	if err != nil {
		return err
	}
	if written != filesize {
		return moerr.NewInternalError(sqlproc.GetContext(),
			fmt.Sprintf("fulltext2 index %s incomplete: wrote %d of %d bytes", id, written, filesize))
	}
	return nil
}

// streamChunkRowsToFile streams the (chunk_id, data) rows of sql and writes each
// at (chunk_id-baseChunk)*MaxChunkSize into fp, bounding the mpool to the stream
// buffer. Returns bytes written + chunk-row count.
func streamChunkRowsToFile(sqlproc *sqlexec.SqlProcess, sql string, baseChunk, bound int64, fp *os.File, trace *loadTrace) (written, nchunks int64, err error) {
	streamCh := make(chan executor.Result, 2)
	errorCh := make(chan error, 2)
	ctx, cancel := context.WithCancelCause(sqlproc.GetTopContext())
	defer cancel(nil)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer func() {
			if p := recover(); p != nil {
				errorCh <- moerr.ConvertPanicError(ctx, p)
			}
			close(streamCh)
			wg.Done()
		}()
		var sqlStart time.Time
		if trace != nil {
			sqlStart = time.Now()
		}
		if _, e := runStreamingSql(ctx, sqlproc, sql, streamCh, errorCh); e != nil {
			errorCh <- e
		}
		if trace != nil {
			trace.addInternalSQL(time.Since(sqlStart))
		}
	}()

	drained := false
	defer func() {
		if !drained {
			cancel(nil)
			for res := range streamCh {
				res.Close()
			}
			wg.Wait()
		}
	}()
	var loopErr error
	closed := false
	seen := make(map[int64]struct{}) // chunk_ids already written, to catch duplicates
	for !closed {
		select {
		case res, ok := <-streamCh:
			if !ok {
				closed = true
				break
			}
			func() {
				defer res.Close()
				for _, bat := range res.Batches {
					if bat == nil || bat.RowCount() == 0 {
						continue
					}
					cids := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
					for i, cid := range cids {
						data := bat.Vecs[1].GetRawBytesAt(i)
						off := (cid - baseChunk) * int64(vectorindex.MaxChunkSize)
						if off < 0 || off+int64(len(data)) > bound {
							loopErr = moerr.NewInternalError(sqlproc.GetContext(),
								fmt.Sprintf("fulltext2 chunk_id %d out of range [base %d, bound %d]", cid, baseChunk, bound))
							break
						}
						// A duplicate (index_id, chunk_id) row would write its region twice and
						// inflate `written`, letting the caller's written==filesize check pass while
						// a DIFFERENT chunk's region is never filled (a hole the CRC only catches
						// after a full stream+mmap). Reject the duplicate here, fail-fast.
						if _, dup := seen[cid]; dup {
							loopErr = moerr.NewInternalError(sqlproc.GetContext(),
								fmt.Sprintf("fulltext2 duplicate chunk_id %d", cid))
							break
						}
						seen[cid] = struct{}{}
						var writeStart time.Time
						if trace != nil {
							writeStart = time.Now()
						}
						if _, e := fp.WriteAt(data, off); e != nil {
							loopErr = e
							break
						}
						if trace != nil {
							trace.addTempWrite(time.Since(writeStart))
						}
						written += int64(len(data))
						nchunks++
					}
					if loopErr != nil {
						break
					}
				}
			}()
			if loopErr != nil {
				closed = true
			}
		case e := <-errorCh:
			loopErr = e
			closed = true
		case <-ctx.Done():
			loopErr = context.Cause(ctx)
			closed = true
		}
	}
	if loopErr != nil {
		cancel(loopErr)
	}
	for res := range streamCh {
		res.Close()
	}
	wg.Wait()
	drained = true
	if loopErr == nil {
		select {
		case e := <-errorCh:
			loopErr = e
		default:
		}
	}
	if loopErr != nil {
		return 0, 0, loopErr
	}
	return written, nchunks, nil
}

// NextTailChunkIdSql returns a SELECT for the next free tag=1 CdcTail chunk_id —
// the monotonic append position (= recency) the sinker frames at. It is
// GREATEST(MAX tail chunk_id, MAX tag=0 base recency) + 1, so an appended tail is
// always newer than every base under Index liveness, and the sequence never
// resets after a compaction folds the tail into a base. Mirrors bm25's
// NextTailChunkIdSql.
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
	res, err := runSql(sqlproc, NextTailChunkIdSql(cfg))
	if err != nil {
		return 0, err
	}
	defer res.Close()
	for _, bat := range res.Batches {
		if bat == nil || bat.RowCount() == 0 {
			continue
		}
		return vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0), nil
	}
	return 0, nil
}

// StaleGenSqls returns the two queries whose results form the cache-freshness generation
// used by Fulltext2Search.IsStale: MAX(metadata.timestamp) (bumped by a REBUILD/MERGE that
// writes a new base model row) and MIN/MAX(storage.chunk_id) of the tag=1 CdcTail.
// A changed minimum prevents retaining replaced tail data; an advancing maximum
// with the same minimum permits delta reuse. Any changed component is stale. Two reads because
// timestamp and tag live in different tables (metadata has no tag; storage has no
// timestamp). The tail read is scoped to (CdcTailId, tag=1) — the exact CDC delta — so an
// unrelated base sub-index's higher chunk_id can't mask a fresh append.
func StaleGenSqls(cfg TableConfig) (tsSQL, tailSQL string) {
	tsSQL = fmt.Sprintf("SELECT COALESCE(MAX(%s), 0) FROM %s",
		catalog.FullText2Index_TblCol_Metadata_Timestamp,
		sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable))
	tailSQL = fmt.Sprintf("SELECT COALESCE(MIN(%s), -1), COALESCE(MAX(%s), -1) FROM %s WHERE %s = %s AND %s = %d",
		catalog.FullText2Index_TblCol_Storage_Chunk_Id,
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
		return vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0)
	}
	return 0
}

func consumeScalarInt64(res executor.Result) int64 {
	defer res.Close()
	return resultScalarInt64(res)
}

func consumeTailBounds(res executor.Result) (int64, int64) {
	defer res.Close()
	for _, bat := range res.Batches {
		if bat != nil && bat.RowCount() > 0 {
			return vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0), vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], 0)
		}
	}
	return -1, -1
}

// LoadGeneration reads the current (timestamp, tailMin, tailMax) generation using the caller's
// LIVE sqlproc/txn — called at load time so the captured generation reflects exactly the
// txn snapshot the cached index was built from.
func LoadGeneration(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (ts int64, tailMin int64, tailMax int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			ts, tailMin, tailMax, err = 0, 0, 0, moerr.NewInternalErrorNoCtx(fmt.Sprintf("LoadGeneration recovered: %v", r))
		}
	}()
	tsSQL, tailSQL := StaleGenSqls(cfg)
	res, err := runSql(sqlproc, tsSQL)
	if err != nil {
		return 0, 0, 0, err
	}
	ts = consumeScalarInt64(res)
	res, err = runSql(sqlproc, tailSQL)
	if err != nil {
		return 0, 0, 0, err
	}
	tailMin, tailMax = consumeTailBounds(res)
	return ts, tailMin, tailMax, nil
}

// QueryGeneration reads freshness in the background via two auto-commit queries,
// keyed by the CN UUID and tenant captured at load. Tail MIN/MAX share one query
// and snapshot; the base timestamp is a separate observation. Used by IsStale.
func QueryGeneration(ctx context.Context, cnUUID string, accountID uint32, cfg TableConfig) (ts int64, tailMin int64, tailMax int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			ts, tailMin, tailMax, err = 0, 0, 0, moerr.NewInternalErrorNoCtx(fmt.Sprintf("QueryGeneration recovered: %v", r))
		}
	}()
	tsSQL, tailSQL := StaleGenSqls(cfg)
	res, err := runSqlAutoCommit(ctx, cnUUID, accountID, cfg.DbName, tsSQL)
	if err != nil {
		return 0, 0, 0, err
	}
	ts = consumeScalarInt64(res)
	res, err = runSqlAutoCommit(ctx, cnUUID, accountID, cfg.DbName, tailSQL)
	if err != nil {
		return 0, 0, 0, err
	}
	tailMin, tailMax = consumeTailBounds(res)
	return ts, tailMin, tailMax, nil
}

// CountTailChunks returns the number of tag=1 CdcTail chunk rows — the idxcron
// tail-growth gate (fold once the delta is large enough).
func CountTailChunks(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (int64, error) {
	sql := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s = %s AND %s = %d",
		sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable),
		catalog.FullText2Index_TblCol_Storage_Index_Id, sqlquote.String(vectorindex.CdcTailId),
		catalog.FullText2Index_TblCol_Storage_Tag, int(vectorindex.Tag_CdcEvents))
	return scanInt64(sqlproc, sql)
}

// SumBaseNrow sums metadata.nrow over the tag=0 bases — the base doc count for the
// dead-doc estimate (compared to the live source row count).
func SumBaseNrow(sqlproc *sqlexec.SqlProcess, cfg TableConfig) (int64, error) {
	sql := fmt.Sprintf("SELECT CAST(COALESCE(SUM(%s), 0) AS SIGNED) FROM %s",
		catalog.FullText2Index_TblCol_Metadata_Nrow, sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable))
	return scanInt64(sqlproc, sql)
}

func scanInt64(sqlproc *sqlexec.SqlProcess, sql string) (int64, error) {
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return 0, err
	}
	defer res.Close()
	for _, bat := range res.Batches {
		if bat != nil && bat.RowCount() > 0 {
			return vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0), nil
		}
	}
	return 0, nil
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

// EmptyTailSQL retains a replacement's recency without adding documents or
// tombstones. Future appends cannot reuse a generation held by a remote cache.
func EmptyTailSQL(cfg TableConfig, recency int64) string {
	frame := cuvscdc.FrameCdcChunk(nil, nil, 0, 0, 0)
	return fmt.Sprintf("INSERT INTO %s VALUES (%s,%d,unhex(%s),%d)", sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable), sqlquote.String(vectorindex.CdcTailId), recency, sqlquote.String(hex.EncodeToString(frame)), vectorindex.Tag_CdcEvents)
}

func PersistEmptyTail(proc *sqlexec.SqlProcess, cfg TableConfig, recency int64) error {
	res, err := runSql(proc, EmptyTailSQL(cfg, recency))
	res.Close()
	return err
}
