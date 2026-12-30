// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rpc

import (
	"context"

	"github.com/docker/go-units"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"

	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"go.uber.org/zap"
)

type mItem struct {
	objcnt   int
	did, tid uint64
}

type itemSet []mItem

func (is itemSet) Len() int { return len(is) }

func (is itemSet) Less(i, j int) bool {
	return is[i].objcnt < is[j].objcnt
}

func (is itemSet) Swap(i, j int) {
	is[i], is[j] = is[j], is[i]
}

func (is *itemSet) Push(x any) {
	item := x.(mItem)
	*is = append(*is, item)
}

func (is *itemSet) Pop() any {
	old := *is
	n := len(old)
	item := old[n-1]
	// old[n-1] = nil // avoid memory leak
	*is = old[0 : n-1]
	return item
}

func (is *itemSet) Clear() {
	old := *is
	*is = old[:0]
}

func (h *Handle) prefetchDeleteRowID(
	_ context.Context,
	req *cmd_util.WriteReq,
	txnMeta *txn.TxnMeta,
) error {
	if len(req.TombstoneStats) == 0 {
		return nil
	}

	//start loading jobs asynchronously,should create a new root context.
	for _, stats := range req.TombstoneStats {
		location := stats.BlockLocation(uint16(0), objectio.BlockMaxRows)
		err := ioutil.Prefetch(h.db.Opts.SID, h.db.Runtime.Fs, location)
		if err != nil {
			return err
		}
	}

	logCNCommittedObjects(txnMeta, true, req.TableID, req.TableName, req.TombstoneStats)

	return nil
}

func (h *Handle) prefetchMetadata(
	_ context.Context,
	req *cmd_util.WriteReq,
	txnMeta *txn.TxnMeta,
) error {
	if len(req.DataObjectStats) == 0 {
		return nil
	}

	//start loading jobs asynchronously,should create a new root context.
	for _, stats := range req.DataObjectStats {
		location := stats.BlockLocation(uint16(0), objectio.BlockMaxRows)
		err := ioutil.PrefetchMeta(h.db.Opts.SID, h.db.Runtime.Fs, location)
		if err != nil {
			return err
		}
	}

	logCNCommittedObjects(txnMeta, false, req.TableID, req.TableName, req.DataObjectStats)

	return nil
}

func logCNCommittedObjects(
	txnMeta *txn.TxnMeta,
	isTombstone bool,
	tableId uint64,
	tableName string,
	statsList []objectio.ObjectStats,
) {

	totalBlkCnt := 0
	totalRowCnt := 0
	totalOSize := 0
	totalCSize := 0
	maxPrintObjCnt := 100
	if len(statsList) < maxPrintObjCnt {
		maxPrintObjCnt = len(statsList)
	}
	var objNames = make([]string, 0, maxPrintObjCnt)
	for _, stats := range statsList {
		totalBlkCnt += int(stats.BlkCnt())
		totalRowCnt += int(stats.Rows())
		totalCSize += int(stats.Size())
		totalOSize += int(stats.OriginSize())
		if len(objNames) >= maxPrintObjCnt {
			continue
		}
		objNames = append(objNames, stats.ObjectName().ObjectId().ShortStringEx())
	}

	hint := "CN-COMMIT-S3-Data"
	if isTombstone {
		hint = "CN-COMMIT-S3-Tombstone"
	}

	logutil.Info(
		hint,
		zap.String("txn-id", txnMeta.DebugString()),
		zap.Int("table-id", int(tableId)),
		zap.String("table-name", tableName),
		zap.Int("obj-cnt", len(statsList)),
		zap.String("obj-osize", units.BytesSize(float64(totalOSize))),
		zap.String("obj-size", units.BytesSize(float64(totalCSize))),
		zap.Int("blk-cnt", totalBlkCnt),
		zap.Int("row-cnt", totalRowCnt),
		zap.Strings("names", objNames),
	)
}

// sizesOfOpenTables returns the size of the data in the tables of these accounts that
// are open. It is too small if others are not open. It is only used if mo_table_stats
// does not know the size.
func sizesOfOpenTables(c *catalog.Catalog, accounts []int64) map[uint64]uint64 {
	sizes := make(map[uint64]uint64, len(accounts))
	for _, id := range accounts {
		sizes[uint64(id)] = 0
	}
	if len(sizes) == 0 {
		return sizes
	}
	processor := new(catalog.LoopProcessor)
	processor.DatabaseFn = func(db *catalog.DBEntry) error {
		if _, ok := sizes[uint64(db.GetTenantID())]; !ok || db.HasDropCommitted() {
			return moerr.GetOkStopCurrRecur() // skip the tables
		}
		return nil
	}
	processor.TableFn = func(table *catalog.TableEntry) error {
		if table.HasDropCommitted() {
			return moerr.GetOkStopCurrRecur()
		}
		account := uint64(table.GetDB().GetTenantID())
		add := func(objects *catalog.VisibleCommittedObjectIt) {
			defer objects.Release()
			for objects.Next() {
				// PXU TODO
				if object := objects.Item(); !object.IsAppendable() && !object.HasDropCommitted() && object.IsCommitted() {
					sizes[account] += uint64(object.Size())
				}
			}
		}
		now := txnbase.MockTxnReaderWithNow()
		add(table.MakeDataVisibleObjectIt(now))
		add(table.MakeTombstoneVisibleObjectIt(now))
		return moerr.GetOkStopCurrRecur()
	}
	if err := c.RecurLoop(processor); err != nil {
		logutil.Warn("[storage usage] cannot add up the open tables", zap.Error(err))
	}
	return sizes
}
