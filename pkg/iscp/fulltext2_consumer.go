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
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	"github.com/matrixorigin/matrixone/pkg/fulltext2/tokenfilter"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/indexfile"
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
		errch <- moerr.NewInternalError(ctx, "fulltext2 iscp Run: unexpected writer type")
		return
	}

	// Parser-aware tokenize (ngram/gojieba/json) so build and query tokens match.
	// The json term shape travels with the config so this path and the CREATE
	// build agree on the terms they emit. The token_filter chain (stop) travels the
	// same way so the CDC tail strips the same tokens as create/query.
	filters, err := tokenfilter.Build(w.cfg.TokenFilters)
	if err != nil {
		errch <- err
		return
	}
	tokenize, err := fulltext2.CdcTokenizerWithJSONOptions(w.cfg.Parser, w.cfg.JSONTermOptions(), filters...)
	if err != nil {
		errch <- err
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
	files := &indexfile.Files{Engine: c.cnEngine}
	if exec, ok := GetExecutorRuntime(c.cnUUID); ok {
		spillDir = fulltext2.LocalSpillDir(ctx, exec.rootFS)
		files.Cache = fileservice.GetIndexFileCache(exec.rootFS)
	}
	tb, err := fulltext2.NewTailBuilder(w.pkType, w.capacity, w.postingCap, spillDir, tokenize, bopts...)
	if err != nil {
		errch <- err
		return
	}
	defer tb.Cleanup()

	datatype := r.GetDataType()
	nevents := 0

	for {
		if err := ctx.Err(); err != nil {
			reportIndexConsumerErr(errch, err)
			return
		}
		select {
		case <-ctx.Done():
			reportIndexConsumerErr(errch, ctx.Err())
			return
		case e := <-errch:
			errch <- e
			return
		case blob, ok := <-c.sqlBufSendCh:
			if !ok {
				segs, ferr := tb.Finish()
				if ferr != nil {
					reportIndexConsumerErr(errch, ferr)
					return
				}
				var txnOpts []client.TxnOption
				if c.ignored != nil && c.ignored.count > 0 {
					// A flush that can add ignored rows must serialize with ALTER
					// REINDEX MERGE and read its latest limit, even on optimistic CNs.
					txnOpts = []client.TxnOption{
						client.WithTxnMode(txn.TxnMode_Pessimistic),
						client.WithTxnIsolation(txn.TxnIsolation_RC),
					}
				}
				err = runTxnWithSqlContext(ctx, c.cnEngine, c.cnTxnClient, c.cnUUID, r.GetAccountID(), time.Hour, nil, nil,
					func(sqlproc *sqlexec.SqlProcess, cbdata any) (err error) {
						startChunk, err := fulltext2.NextTailChunkId(sqlproc, w.cfg)
						if err != nil {
							return err
						}
						// The frames are already on disk (TailBuilder spilled them into packed spool
						// files): persist their bytes. Frames of one chunk are batched at
						// maxInsertTuples rows per statement ACROSS frames; each larger frame is
						// written as one index file. chunk_ids stay contiguous in frame order, so
						// recency is unchanged.
						// The frames' rows record the version this flush applied, written in
						// THIS transaction alongside the bytes they describe -- so an index's
						// recorded coverage can never disagree with what it actually stores,
						// which a watermark read from elsewhere cannot promise.
						chunkID, err := tb.PersistFinished(sqlproc, w.cfg, files, startChunk, r.GetToTS().Physical())
						if err != nil {
							return err
						}
						// Flush ignored rows after writing the storage tail and before advancing
						// the watermark; flushIgnored writes ignoredDef first and then checks
						// mo_catalog.mo_indexes with LOCK IN SHARE MODE, preserving the same
						// lock order as ALTER REINDEX (hidden tables -> mo_indexes).
						if err = c.flushIgnored(sqlproc); err != nil {
							return err
						}

						// Per-flush-cycle sink summary: Debug, not Info — a continuously-ingesting index
						// flushes often, so this would flood production logs at Info (see the 46 GB
						// stdout incident). Available at Debug when diagnosing CDC ingest.
						logutil.Debugf("[ftv2-sink] db=%s index=%s type=%d events=%d frames=%d chunk_id=%d..%d",
							w.cfg.DbName, w.cfg.IndexTable, datatype, nevents, len(segs), startChunk, chunkID)
						if datatype == ISCPDataType_Tail {
							sqlctx := sqlproc.SqlCtx
							return r.UpdateWatermark(sqlproc.GetContext(), sqlctx.GetService(), sqlctx.Txn())
						}
						return nil
					}, txnOpts...)
				if err != nil {
					reportIndexConsumerErr(errch, err)
					return
				}
				// The tail this flush committed is now durable, but the querying CN may
				// still serve a warm cache loaded before it (an index created empty has
				// no tag=0 base, so that warm copy is doc-less). Drop it IF idle so the
				// next query reloads the tail; a busy entry stays warm (RemoveIdle is a
				// no-op on it) and refreshes later via the IsStale sweep, so this never
				// thrashes concurrent readers. No-op when nothing was written. Without
				// this, an incremental INSERT/UPDATE/DELETE stays invisible until the
				// ~10-minute housekeeping sweep (#30401); the reloaded object is still
				// read-only, so the read-only-cache contract is unchanged.
				if len(segs) > 0 {
					fulltext2.EvictIdleCache(w.cfg.IndexTable)
				}
				return
			}

			cdc, derr := fulltext2.DecodeCdc(blob)
			if derr != nil {
				errch <- derr
				return
			}
			nevents += len(cdc.Events)
			if aerr := tb.AddBatch(cdc); aerr != nil {
				errch <- aerr
				return
			}
		}
	}
}
