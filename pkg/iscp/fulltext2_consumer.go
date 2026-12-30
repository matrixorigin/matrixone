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

package iscp

import (
	"context"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	veccache "github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

// RunFulltext2 is the ISCP consumer loop for the fulltext2 positional index — the
// direct analogue of RunWand. It STREAMS each flush's CDC blob into a fulltext2
// TailBuilder (tokenizing insert rows per the index parser into capacity-capped
// segments, spilling each sealed segment to a temp file as it fills), so peak
// memory is one open segment, not the whole stream. On channel close it appends
// the spilled segments (+ one delete batch, delete-first) as tag=1 CdcTail frames
// at the next chunk_id, in one txn, advancing the watermark.
//
// CDC/txn-coupled: not exercised by package unit tests (needs a live mo_ctl + CDC
// pipeline); the engine primitives it calls (Cdc, TailBuilder, NextTailChunkId,
// TailFileInsertSqls) are unit-tested in pkg/fulltext2.
func RunFulltext2(c *IndexConsumer, ctx context.Context, errch chan error, r DataRetriever) {
	w, ok := c.sqlWriter.(*Fulltext2SqlWriter)
	if !ok {
		reportIndexConsumerErr(errch, moerr.NewInternalError(ctx, "fulltext2 iscp Run: unexpected writer type"))
		return
	}

	// Parser-aware tokenize (ngram/gojieba/json) so build and query tokens match.
	tokenize, err := fulltext2.CdcTokenizer(w.cfg.Parser)
	if err != nil {
		reportIndexConsumerErr(errch, err)
		return
	}
	var bopts []fulltext2.BuildOpt
	if w.cfg.PositionFree {
		bopts = append(bopts, fulltext2.WithPositionFree())
	}
	// Route the CDC tail's segment spills onto the LOCAL (SSD) fileservice's __fulltext2
	// dir — the same fast mount the sync build uses — so tail mmap page faults come off
	// the SSD, not /tmp. The CN root FileService is published on the ISCP executor by
	// ISCPTaskExecutorFactory; resolve it by this CN's UUID. spillDir="" (no LOCAL
	// attached / executor not found) falls back to the OS temp dir, unchanged behavior.
	var spillDir string
	if exec, ok := GetExecutorRuntime(c.cnUUID); ok {
		spillDir = fulltext2.LocalSpillDir(ctx, exec.rootFS)
	}
	tb, err := fulltext2.NewTailBuilder(w.pkType, w.capacity, w.postingCap, spillDir, tokenize, bopts...)
	if err != nil {
		reportIndexConsumerErr(errch, err)
		return
	}
	defer tb.Cleanup()

	datatype := r.GetDataType()
	nevents := 0

	for {
		select {
		case <-ctx.Done():
			reportIndexConsumerErr(errch, ctx.Err())
			return
		case e := <-errch:
			reportIndexConsumerErr(errch, e)
			return
		case blob, ok := <-c.sqlBufSendCh:
			if !ok {
				segs, ferr := tb.Finish()
				if ferr != nil {
					reportIndexConsumerErr(errch, ferr)
					return
				}
				err = c.runFulltext2Txn(ctx, r,
					func(sqlproc *sqlexec.SqlProcess) (err error) {
						startChunk, err := fulltext2.NextTailChunkId(sqlproc, w.cfg)
						if err != nil {
							return err
						}
						if datatype == ISCPDataType_Snapshot {
							if err := c.clearSnapshotOutput(sqlproc); err != nil {
								return err
							}
						}
						// The frames are already on disk (TailBuilder spilled them into packed spool
						// files): persist their bytes, batched at maxInsertTuples rows per
						// statement ACROSS frames — so a burst of tiny frames costs ~totalChunks/maxInsertTuples
						// RunSql round-trips in this one txn, not one INSERT per frame. chunk_ids stay
						// contiguous in frame order, so recency is unchanged.
						chunkID, err := tb.PersistFinished(sqlproc, w.cfg, startChunk)
						if err != nil {
							return err
						}
						if datatype == ISCPDataType_Snapshot && chunkID == startChunk {
							if err := fulltext2.PersistEmptyTail(sqlproc, w.cfg, startChunk); err != nil {
								return err
							}
						}

						// Per-flush-cycle sink summary: Debug, not Info — a continuously-ingesting index
						// flushes often, so this would flood production logs at Info (see the 46 GB
						// stdout incident). Available at Debug when diagnosing CDC ingest.
						logutil.Debugf("[ftv2-sink] db=%s index=%s type=%d events=%d frames=%d chunk_id=%d..%d",
							w.cfg.DbName, w.cfg.IndexTable, datatype, nevents, len(segs), startChunk, chunkID)
						sqlctx := sqlproc.SqlCtx
						return r.UpdateWatermark(sqlproc.GetContext(), sqlctx.GetService(), sqlctx.Txn())
					})
				if err != nil {
					reportIndexConsumerErr(errch, err)
					return
				}
				// Evict the cached search index so the next query reloads tag=0 + the
				// freshly-appended tag=1 frames, instead of serving the warm (stale)
				// cache until its idle TTL. Only when frames were actually written.
				// NOTE: this eviction is LOCAL to this CN — cross-CN cache coherence is
				// a known cache-layer gap deferred to a follow-up PR (see the Decision
				// block on veccache.VectorIndexCache.Remove).
				if datatype == ISCPDataType_Snapshot || len(segs) > 0 {
					fulltext2.NewFulltext2Search(w.cfg).OnCacheInvalidated(string(fulltext2.LoadMissCDCFlush))
					veccache.Cache.Remove(w.cfg.IndexTable)
					logutil.Debugf("[ftv2-sink] evicted search cache for index=%s", w.cfg.IndexTable) // per-flush: Debug, not Info
				}
				return
			}

			cdc, derr := fulltext2.DecodeCdc(blob)
			if derr != nil {
				reportIndexConsumerErr(errch, derr)
				return
			}
			nevents += len(cdc.Events)
			if aerr := tb.AddBatch(cdc); aerr != nil {
				reportIndexConsumerErr(errch, aerr)
				return
			}
		}
	}
}

// A cold lock table starts at the service clock, which can be ahead of the
// applied logtail even without concurrent DDL. After rollback, catch up once
// and open a new SI transaction without rebuilding the spooled CDC frames.
// Never replay the write callback or a commit with an uncertain outcome.
func (c *IndexConsumer) runFulltext2Txn(ctx context.Context, r DataRetriever, write func(*sqlexec.SqlProcess) error) error {
	var retryAt timestamp.Timestamp
	flush := func() error {
		return c.RunTxn(ctx, r, time.Hour, func(proc *sqlexec.SqlProcess) error {
			ts, err := c.lockOutputTablesForWrite(proc)
			if err != nil {
				retryAt = ts
				return err
			}
			return write(proc)
		})
	}
	err := flush()
	if err == nil || retryAt.IsEmpty() {
		return err
	}
	// RunTxn joins the callback error with any rollback failure.
	if joined, ok := err.(interface{ Unwrap() []error }); ok && len(joined.Unwrap()) > 1 {
		return err
	}
	if _, err := c.cnTxnClient.WaitLogTailAppliedAt(ctx, retryAt); err != nil {
		return err
	}
	return flush()
}
