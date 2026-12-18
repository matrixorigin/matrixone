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
	"errors"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	veccache "github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// RunFulltext2 is the ISCP consumer loop for the fulltext2 positional index — the
// direct analogue of RunWand. It STREAMS each flush's CDC blob into a fulltext2
// TailBuilder (tokenizing insert rows per the index parser into capacity-capped
// segments, spilling each sealed segment to a temp file as it fills), so peak
// memory is one open segment, not the whole stream. On channel close it appends
// the spilled segments (+ one delete batch, delete-first) as tag=1 CdcTail frames
// at the next chunk_id, in one txn, advancing the watermark.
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
				writeCtx, cancel := context.WithTimeout(defines.AttachAccountId(ctx, r.GetAccountID()), time.Hour)
				err = runIterationTxn(writeCtx, c.cnEngine, c.cnTxnClient, "iscp fulltext2 output", func(txn client.TxnOperator) error {
					if err := c.validateFulltext2Output(writeCtx, txn); err != nil {
						return err
					}
					proc := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(writeCtx, c.cnUUID, txn, r.GetAccountID(), nil))
					return persistFulltext2Output(proc, w, tb, r)
				})
				cancel()
				// Even on a failed acknowledgement, a new load must see any
				// generation that actually committed.
				if len(segs) > 0 || datatype == ISCPDataType_Snapshot {
					w.invalidateOutputCache()
				}
				if err != nil {
					reportIndexConsumerErr(errch, err)
					return
				}
				logutil.Debugf("[ftv2-sink] db=%s index=%s type=%d events=%d frames=%d",
					w.cfg.DbName, w.cfg.IndexTable, datatype, nevents, len(segs))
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

func persistFulltext2Output(proc *sqlexec.SqlProcess, w *Fulltext2SqlWriter, tb *fulltext2.TailBuilder, r DataRetriever) error {
	snapshot := r.GetDataType() == ISCPDataType_Snapshot
	var start int64
	var err error
	if snapshot {
		start, err = w.ResetSnapshot(proc)
	} else {
		start, err = fulltext2.NextTailChunkId(proc, w.cfg)
	}
	if err != nil {
		return err
	}
	next, err := tb.PersistFinished(proc, w.cfg, start)
	if err != nil {
		return err
	}
	if snapshot && next == start {
		if err := fulltext2.PersistEmptyTail(proc, w.cfg, start); err != nil {
			return err
		}
	}
	if objectio.ISCPIndexWatermarkErrInjected() {
		return injectedISCPIndexErr("watermark")
	}
	return r.UpdateWatermark(proc.GetContext(), proc.SqlCtx.GetService(), proc.SqlCtx.Txn())
}

func (w *Fulltext2SqlWriter) invalidateOutputCache() {
	fulltext2.NewFulltext2Search(w.cfg).OnCacheInvalidated(string(fulltext2.LoadMissCDCFlush))
	veccache.Cache.Remove(w.cfg.IndexTable)
}

func (c *IndexConsumer) ownsSnapshotPublication() bool {
	_, ok := c.sqlWriter.(*Fulltext2SqlWriter)
	return ok
}

func (c *IndexConsumer) captureFulltext2Output(ctx context.Context, db engine.Database) error {
	w := c.sqlWriter.(*Fulltext2SqlWriter)
	for i, name := range [2]string{w.cfg.IndexTable, w.cfg.MetadataTable} {
		rel, err := db.Relation(ctx, name, nil)
		if err != nil {
			return err
		}
		c.fulltext2OutputIDs[i] = rel.GetTableID(ctx)
	}
	return nil
}

func (c *IndexConsumer) validateFulltext2Output(ctx context.Context, txn client.TxnOperator) error {
	db, err := c.cnEngine.Database(ctx, c.jobID.DBName, txn)
	if err != nil {
		return err
	}
	rel, err := db.Relation(ctx, c.jobID.TableName, nil)
	if err != nil {
		return err
	}
	if rel.GetTableID(ctx) != c.tableDef.TblId {
		return moerr.NewInternalError(ctx, "iscp fulltext2 source relation changed")
	}
	w := c.sqlWriter.(*Fulltext2SqlWriter)
	for i, name := range [2]string{w.cfg.IndexTable, w.cfg.MetadataTable} {
		rel, err := db.Relation(ctx, name, nil)
		if err != nil {
			return err
		}
		if c.fulltext2OutputIDs[i] == 0 || rel.GetTableID(ctx) != c.fulltext2OutputIDs[i] {
			return moerr.NewInternalErrorf(ctx, "iscp fulltext2 output table %s changed", name)
		}
	}
	return nil
}

func executeFulltext2Init(ctx context.Context, runtime *ISCPTaskExecutor, cnUUID string,
	eng engine.Engine, tc client.TxnClient, iter *IterationContext, db engine.Database,
	tableDef *plan.TableDef, info *ConsumerInfo,
) error {
	sourceCtx := defines.AttachAccountId(ctx, iter.accountID)
	consumer, err := NewIndexConsumer(cnUUID, eng, tc, tableDef,
		JobID{DBName: info.SrcTable.DBName, TableName: info.SrcTable.TableName, JobName: iter.jobNames[0]}, info)
	if err != nil {
		return err
	}
	c := consumer.(*IndexConsumer)
	w := c.sqlWriter.(*Fulltext2SqlWriter)
	if err := c.captureFulltext2Output(sourceCtx, db); err != nil {
		return err
	}

	cursor := previousWatermark(iter.fromTS)
	status := &JobStatus{LSN: iter.lsn[0], Stage: JobStage_Init, From: iter.fromTS, To: cursor,
		StartAt: types.BuildTS(time.Now().UnixNano(), 0)}
	return runInitSQLWithRuntime(ctx, runtime, iter, func(initCtx context.Context) error {
		if err := admitIteration(initCtx, cnUUID, eng, tc, iter, []*JobStatus{status}, []uint64{iter.lsn[0] - 1}); err != nil {
			if runtime != nil {
				runtime.deferFencedJobRepair(iter, 0)
				return nil
			}
			return err
		}
		completed := *status
		completed.Stage = JobStage_Running
		initCtx = defines.AttachAccountId(initCtx, iter.accountID)
		err := runIterationTxn(initCtx, eng, tc, "iscp fulltext2 init", func(txn client.TxnOperator) error {
			if err := c.validateFulltext2Output(initCtx, txn); err != nil {
				return err
			}
			// A zero cursor starts an initial snapshot. The start-from-now
			// restore initializer instead keeps the already-cloned output.
			if iter.fromTS.IsEmpty() {
				proc := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(initCtx, cnUUID, txn, iter.accountID, nil))
				start, err := w.ResetSnapshot(proc)
				if err != nil {
					return err
				}
				if err := fulltext2.PersistEmptyTail(proc, w.cfg, start); err != nil {
					return err
				}
			}
			if err := processInitSQLInTxn(initCtx, cnUUID, eng, txn, info.InitSQL, info.SrcTable.DBName, info.SrcTable.TableName, info.IndexName); err != nil {
				return err
			}
			if objectio.ISCPIndexWatermarkErrInjected() {
				return injectedISCPIndexErr("watermark")
			}
			sysCtx := defines.AttachAccountId(initCtx, catalog.System_Account)
			return FlushStatus(sysCtx, cnUUID, txn, iter.accountID, iter.tableID, iter.jobNames[0], iter.jobIDs[0],
				&completed, cursor, ISCPJobState_Completed, iter.lsn[0])
		})
		w.invalidateOutputCache()
		if err == nil {
			return nil
		}
		status.SetError(err)
		sysCtx := defines.AttachAccountId(initCtx, catalog.System_Account)
		if publicationErr := flushFinalJobStatusOnIterationState(sysCtx, cnUUID, eng, tc, iter, 0, status, cursor, ISCPJobState_Completed); publicationErr != nil {
			return errors.Join(errIterationNeedsRecovery, err, publicationErr)
		}
		return nil
	})
}
