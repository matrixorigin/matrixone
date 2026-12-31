// Copyright 2021 - 2022 Matrix Origin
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

package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	querypb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/gc/v3"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/shlex"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	catalog2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/mergesort"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/jobs"
	"go.uber.org/zap"
)

const (
	DefaultTimeout = time.Minute * 3 / 2
)

func contextForBackupCheckpoint(
	ctx context.Context,
	timeout time.Duration,
) (context.Context, context.CancelFunc) {
	// The time needed to flush a backup checkpoint depends on the amount of
	// dirty data. Do not impose the short timeout used by interactive debug
	// commands when the caller did not request one. The request context still
	// provides cancellation and the session-level deadline.
	if timeout == 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

///
///
/// impls TxnStorage:Debug
///
///

func (h *Handle) HandleAddFaultPoint(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.FaultPoint,
	resp *api.SyncLogTailResp) (func(), error) {
	if req.Name == cmd_util.EnableFaultInjection {
		fault.Enable()
		return nil, nil
	} else if req.Name == cmd_util.DisableFaultInjection {
		fault.Disable()
		return nil, nil
	}
	return nil, h.db.AddFaultPoint(ctx, req.Name, req.Freq, req.Action, req.Iarg, req.Sarg, req.Constant)
}

func (h *Handle) HandleTraceSpan(ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.TraceSpan,
	resp *api.SyncLogTailResp) (func(), error) {

	return nil, nil
}

func (h *Handle) HandleSnapshotRead(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.SnapshotReadReq,
	resp *cmd_util.SnapshotReadResp,
) (func(), error) {
	now := time.Now()
	defer func() {
		v2.TaskSnapshotReadReqDurationHistogram.Observe(time.Since(now).Seconds())
	}()
	maxEnd := types.TS{}
	maxCheckpoint := h.db.BGCheckpointRunner.MaxCheckpoint()
	if maxCheckpoint != nil {
		maxEnd = maxCheckpoint.GetEnd()
	}
	snapshot := types.TimestampToTS(*req.Snapshot)
	if snapshot.GT(&maxEnd) {
		resp.Succeed = false
		return nil, nil
	}
	checkpoints, err := checkpoint.ListLatestSnapshotCheckpoint(
		ctx,
		"",
		h.db.Runtime.Fs,
		snapshot,
		h.db.BGCheckpointRunner.GetCheckpointMetaFiles)
	if err != nil {
		resp.Succeed = false
		return nil, err
	}
	resp.Succeed = true
	resp.Entries = make([]*cmd_util.CheckpointEntryResp, 0, len(checkpoints))
	for _, ckp := range checkpoints {
		start := ckp.GetStart().ToTimestamp()
		end := ckp.GetEnd().ToTimestamp()
		resp.Entries = append(resp.Entries, &cmd_util.CheckpointEntryResp{
			Start:     &start,
			End:       &end,
			Location1: ckp.GetLocation(),
			Location2: ckp.GetTNLocation(),
			EntryType: int32(ckp.GetType()),
			Version:   ckp.GetVersion(),
		})
	}
	return nil, nil
}

func (h *Handle) HandleStorageUsage(ctx context.Context, meta txn.TxnMeta,
	req *cmd_util.StorageUsageReq, resp *cmd_util.StorageUsageResp_V3) (func(), error) {
	memo := h.db.GetUsageMemo()

	start := time.Now()
	defer func() {
		v2.TaskStorageUsageReqDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	memo.EnterProcessing()
	defer func() {
		resp.Magic = logtail.StorageUsageMagic
		memo.LeaveProcessing()
	}()

	//specialSize := memo.GatherSpecialTableSize()
	specialSize := uint64(0)
	usages := memo.GatherAllAccSize()
	for accId := range usages {
		if accId != uint64(catalog.System_Account) {
			usages[accId][0] += specialSize
		}
	}

	newIds := make([]uint64, 0)
	for _, id := range req.AccIds {
		if usages != nil {
			if size, exist := usages[uint64(id)]; exist {
				memo.AddReqTrace(uint64(id), size[0], start, "req")
				resp.AccIds = append(resp.AccIds, int64(id))
				resp.Sizes = append(resp.Sizes, size[0])
				resp.SnapshotSizes = append(resp.SnapshotSizes, size[1])
				delete(usages, uint64(id))
				continue
			}
		}
		// new account which haven't been collect
		newIds = append(newIds, uint64(id))
	}

	for accId, size := range usages {
		memo.AddReqTrace(uint64(accId), size[0], start, "oth")
		resp.AccIds = append(resp.AccIds, int64(accId))
		resp.Sizes = append(resp.Sizes, size[0])
		resp.SnapshotSizes = append(resp.SnapshotSizes, size[1])
	}

	//var notReadyNewAcc []uint64

	// new accounts
	traverseCatalogForNewAccounts(h.db.Catalog, memo, newIds)
	for idx := range newIds {
		if size, snapshotSize, exist := memo.GatherNewAccountSize(uint64(newIds[idx])); exist {
			size += specialSize
			resp.AccIds = append(resp.AccIds, int64(newIds[idx]))
			resp.Sizes = append(resp.Sizes, size)
			resp.SnapshotSizes = append(resp.SnapshotSizes, snapshotSize)
			memo.AddReqTrace(uint64(newIds[idx]), size, start, "new, ready")
		}
		//else {
		//	notReadyNewAcc = append(notReadyNewAcc, newIds[idx])
		//}
	}

	memo.ClearNewAccCache()

	//for idx := range notReadyNewAcc {
	//	resp.AccIds = append(resp.AccIds, int64(notReadyNewAcc[idx]))
	//	resp.Sizes = append(resp.Sizes, specialSize)
	//	memo.AddReqTrace(uint64(newIds[idx]), specialSize, start, "new, not ready, only special")
	//}

	abstract := memo.GatherObjectAbstractForAllAccount()
	for _, acc := range resp.AccIds {
		resp.ObjCnts = append(resp.ObjCnts, uint64(abstract[uint64(acc)].TotalObjCnt))
		resp.BlkCnts = append(resp.BlkCnts, uint64(abstract[uint64(acc)].TotalBlkCnt))
		resp.RowCnts = append(resp.RowCnts, uint64(abstract[uint64(acc)].TotalRowCnt))
	}

	resp.Succeed = true

	return nil, nil
}

func getChangedListFromCheckpoints(
	ctx context.Context,
	from types.TS,
	to types.TS,
	h *Handle,
	isTheTblIWant func(exists []uint64, tblId uint64, ts types.TS) bool,
	isTheTblIWantWithTimeRange func(exists []uint64, tblId uint64, start, end types.TS) bool,
) (accIds, dbIds, tblIds []uint64, oldest types.TS, err error) {

	var (
		dbEntry *catalog2.DBEntry
	)

	logErr := func(e error, hint string) {
		logutil.Info("handle get changed table list from ckp failed",
			zap.Error(e),
			zap.String("hint", hint))
	}

	ckp := h.GetDB().BGCheckpointRunner.MaxCheckpoint()
	if ckp == nil {
		return
	}

	tableIDLocation := ckp.GetTableIDLocation()
	checkpointCoverageEnd := ckp.GetEnd().Prev()
	accIds, dbIds, tblIds, oldest, ok := tryGetChangedListFromTableIDBatch(
		ctx, from, checkpointCoverageEnd, tableIDLocation, h, isTheTblIWantWithTimeRange,
	)
	// for ckp with old version,
	// tableIDLocation is empty,
	// read all incremental checkpoints instead
	if ok {
		return
	}

	ckps := h.GetDB().BGCheckpointRunner.GetAllCheckpoints()

	tblIds = make([]uint64, 0)
	readers := make([]*logtail.CKPReader, len(ckps))
	for i := 0; i < len(ckps); i++ {

		if ckps[i] == nil {
			continue
		}
		if !ckps[i].HasOverlap(from, to) {
			continue
		}
		if ckps[i].IsIncremental() {
			ckpStart := ckps[i].GetStart()
			if oldest.GT(&ckpStart) {
				oldest = ckpStart
			}
		}
		ioutil.Prefetch(
			h.GetDB().Runtime.SID(),
			h.GetDB().Runtime.Fs,
			ckps[i].GetLocation(),
		)
	}
	for i := 0; i < len(ckps); i++ {

		if ckps[i] == nil {
			continue
		}
		if !ckps[i].HasOverlap(from, to) {
			continue
		}
		readers[i] = logtail.NewCKPReader(
			ckps[i].GetVersion(),
			ckps[i].GetLocation(),
			common.CheckpointAllocator,
			h.GetDB().Runtime.Fs,
		)
		if err = readers[i].ReadMeta(ctx); err != nil {
			return
		}
		readers[i].PrefetchData(h.GetDB().Runtime.SID())
	}
	for i := 0; i < len(ckps); i++ {

		if ckps[i] == nil {
			continue
		}
		if !ckps[i].HasOverlap(from, to) {
			continue
		}
		if err = readers[i].ForEachRow(
			ctx,
			func(
				accout uint32,
				dbid, tid uint64,
				objectType int8,
				objectStats objectio.ObjectStats,
				create, delete types.TS,
				rowID types.Rowid,
			) error {
				commit := create
				if !delete.IsEmpty() {
					commit = delete
				}
				if !isTheTblIWant(tblIds, tid, commit) {
					return nil
				}
				dbEntry, err = h.GetDB().Catalog.GetDatabaseByID(dbid)
				if err != nil {
					logErr(err, fmt.Sprintf("get db entry failed: %d", dbid))
					return nil
				}

				tblIds = append(tblIds, tid)
				dbIds = append(dbIds, dbid)
				accIds = append(accIds, uint64(dbEntry.GetTenantID()))
				return nil
			},
		); err != nil {
			return
		}
	}
	return
}

func tryGetChangedListFromTableIDBatch(
	ctx context.Context,
	from types.TS,
	requiredHistoryEnd types.TS,
	tableIDLocations objectio.LocationSlice,
	h *Handle,
	isTheTblIWantWithTimeRange func(exists []uint64, tblId uint64, start, end types.TS) bool,
) (accIds, dbIds, tblIds []uint64, oldest types.TS, ok bool) {
	oldest = types.MaxTs()
	if tableIDLocations.Len() == 0 {
		return
	}

	reader, err := logtail.NewSyncTableIDReader(tableIDLocations, common.CheckpointAllocator, h.GetDB().Runtime.Fs)
	if err != nil {
		return
	}

	var historyEnd types.TS
	consumeFn := func(bat *batch.Batch) {
		accounts := vector.MustFixedColNoTypeCheck[uint32](bat.Vecs[0])
		dbids := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[1])
		tids := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[2])
		starts := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[3])
		ends := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[4])

		for i := 0; i < bat.RowCount(); i++ {
			if tids[i] == logtail.CKPTableIDBatch_SpecialTableID {
				if !ok {
					oldest, historyEnd, ok = starts[i], ends[i], true
				} else {
					// Multiple coverage rows are unexpected. Their intersection is
					// the only range all fragments prove is available.
					if oldest.LT(&starts[i]) {
						oldest = starts[i]
					}
					if historyEnd.GT(&ends[i]) {
						historyEnd = ends[i]
					}
				}
				continue
			}
			if !isTheTblIWantWithTimeRange(tblIds, tids[i], starts[i], ends[i]) {
				continue
			}
			tblIds = append(tblIds, tids[i])
			accIds = append(accIds, uint64(accounts[i]))
			dbIds = append(dbIds, dbids[i])
		}

	}

	for {
		release, bat, isEnd, err := reader.Read(ctx)
		if err != nil {
			return nil, nil, nil, types.MaxTs(), false
		}
		if isEnd {
			break
		}
		func() {
			defer release()
			consumeFn(bat)
		}()
	}
	if !ok || oldest.GT(&historyEnd) || oldest.GT(&from) || historyEnd.LT(&requiredHistoryEnd) {
		return nil, nil, nil, types.MaxTs(), false
	}
	return
}

func getChangedListFromDirtyTree(
	ctx context.Context,
	from types.TS,
	to types.TS,
	h *Handle,
	isTheTblIWant func(exists []uint64, tblId uint64, ts types.TS) bool,
) (accIds, dbIds, tblIds []uint64, err error) {

	var (
		dbEntry  *catalog2.DBEntry
		truncate = h.db.LogtailMgr.GetTruncateTS()
		reader   *logtail.Reader
	)

	if truncate.GT(&from) {
		from = truncate
	}

	reader = h.db.LogtailMgr.GetReader(from, to)
	tree, _ := reader.GetDirty()

	for _, v := range tree.Tables {
		if v == nil {
			continue
		}

		// prev() for ut
		if !isTheTblIWant(tblIds, v.ID, types.MaxTs().Prev()) {
			continue
		}

		dbEntry, err = h.GetDB().Catalog.GetDatabaseByID(v.DbID)
		if err != nil {
			continue
		}

		tblIds = append(tblIds, v.ID)
		dbIds = append(dbIds, v.DbID)
		accIds = append(accIds, uint64(dbEntry.GetTenantID()))
	}

	return
}

func (h *Handle) HandleGetChangedTableList(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.GetChangedTableListReq,
	resp *cmd_util.GetChangedTableListResp,
) (func(), error) {

	var (
		to   types.TS
		from types.TS
	)

	defer func() {
		tt := to.ToTimestamp()
		resp.Newest = &tt
	}()

	if len(req.TableIds) == 0 && len(req.TS) == 0 {
		// Use the engine's HLC clock, not wall-clock. HLC can be ahead of
		// wall clock (e.g. on startup after replaying logtail entries with
		// future-dated timestamps); wall-clock-derived `to` would produce
		// an inverted (from, to] window and the dirty-tree query returns
		// nothing. Same issue HandleForceCheckpoint already avoids by using
		// h.db.TxnMgr.Now(). See pkg/iscp post-REINDEX CDC stall.
		to = h.db.TxnMgr.Now()
		return nil, nil
	}

	if req.Type == cmd_util.CheckChanged {
		to = h.db.TxnMgr.Now()
		minFrom := slices.MinFunc(req.TS, func(a, b *timestamp.Timestamp) int {
			return a.Compare(*b)
		})
		from = types.TimestampToTS(*minFrom)
	} else {
		to = types.TimestampToTS(*req.TS[1])
		from = types.TimestampToTS(*req.TS[0])
	}

	var (
		err    error
		accIds []uint64
		dbIds  []uint64
		tblIds []uint64
	)

	isTheTblIWant := func(innerExist []uint64, tblId uint64, commit types.TS) bool {
		if slices.Index(tblIds, tblId) != -1 || slices.Index(innerExist, tblId) != -1 {
			// already exist
			return false
		}

		if req.Type == cmd_util.CheckChanged {
			if idx := slices.Index(req.TableIds, tblId); idx == -1 {
				// not the tbl I want to check
				return false
			} else {
				ts := types.TimestampToTS(*req.TS[idx])
				if commit.LT(&ts) {
					return false
				}
			}

			return true

		} else if req.Type == cmd_util.CollectChanged {
			// collecting changed list
			skip := types.MaxTs().Prev()
			if !commit.Equal(&skip) && (commit.LT(&from) || commit.GT(&to)) {
				return false
			}

			return true
		}

		return false
	}

	isTheTblIWantWithTimeRange := func(innerExist []uint64, tblId uint64, start, end types.TS) bool {
		if slices.Index(tblIds, tblId) != -1 || slices.Index(innerExist, tblId) != -1 {
			// already exist
			return false
		}

		if req.Type == cmd_util.CheckChanged {
			if idx := slices.Index(req.TableIds, tblId); idx == -1 {
				// not the tbl I want to check
				return false
			} else {
				ts := types.TimestampToTS(*req.TS[idx])
				if end.LT(&ts) {
					return false
				}
			}

			return true

		} else if req.Type == cmd_util.CollectChanged {
			return tableIDRangeIntersectsWindow(start, end, from, to)
		}

		return false
	}

	accIds, dbIds, tblIds, oldest, err := getChangedListFromCheckpoints(ctx, from, to, h, isTheTblIWant, isTheTblIWantWithTimeRange)
	if err != nil {
		return nil, err
	}
	oldestTimestamp := oldest.ToTimestamp()
	resp.Oldest = &oldestTimestamp

	accIds2, dbIds2, tblIds2, err := getChangedListFromDirtyTree(ctx, from, to, h, isTheTblIWant)
	if err != nil {
		return nil, err
	}

	accIds = append(accIds, accIds2...)
	dbIds = append(dbIds, dbIds2...)
	tblIds = append(tblIds, tblIds2...)

	resp.TableIds = append(resp.TableIds, tblIds...)
	resp.AccIds = append(resp.AccIds, accIds...)
	resp.DatabaseIds = append(resp.DatabaseIds, dbIds...)

	common.DoIfDebugEnabled(func() {
		buf := bytes.Buffer{}
		for i := range resp.TableIds {
			buf.WriteString(fmt.Sprintf("%d-%d-%d; ",
				resp.AccIds[i], resp.DatabaseIds[i], resp.TableIds[i]))
		}
		logutil.Infof("handle get changed table list ret: %s", buf.String())
	})

	return nil, nil
}

func tableIDRangeIntersectsWindow(start, end, from, to types.TS) bool {
	// The checkpoint index retains older rows, so a valid table range must
	// overlap this request's window before the table is recalculated.
	return !end.LT(&start) && !start.GT(&to) && !end.LT(&from)
}

func (h *Handle) HandleFlushTable(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.FlushTable,
	resp *api.SyncLogTailResp,
) (cb func(), err error) {
	err = h.db.FlushTable(
		ctx,
		req.AccessInfo.AccountID,
		req.DatabaseID,
		req.TableID,
		h.db.TxnMgr.Now(),
	)
	return
}

func (h *Handle) HandleForceGlobalCheckpoint(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.Checkpoint,
	resp *api.SyncLogTailResp,
) (cb func(), err error) {
	var (
		timeout = req.FlushDuration
		now     = h.db.TxnMgr.Now()
	)

	if timeout == 0 {
		timeout = DefaultTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	err = h.db.ForceGlobalCheckpoint(ctx, now, 0)
	return
}

func (h *Handle) HandleForceCheckpoint(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.Checkpoint,
	resp *api.SyncLogTailResp,
) (cb func(), err error) {
	var (
		timeout = req.FlushDuration
		now     = h.db.TxnMgr.Now()
	)

	if timeout == 0 {
		timeout = DefaultTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	err = h.db.ForceCheckpoint(ctx, now)
	return
}

func (h *Handle) HandleBackup(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.Checkpoint,
	resp *api.SyncLogTailResp,
) (cb func(), err error) {
	var (
		// Use the engine's HLC clock for the checkpoint TS, not wall-clock.
		// HLC can be ahead of wall clock (e.g. after replaying logtail entries
		// with future-dated timestamps); a wall-clock currTs could fall behind
		// the latest committed data and back up a stale snapshot. This matches
		// HandleForceCheckpoint, which uses h.db.TxnMgr.Now(). backupTime stays
		// wall-clock only for the human-readable location label.
		backupTime = time.Now().UTC()
		currTs     = h.db.TxnMgr.Now()
		locations  string
		location   string
	)

	locations += backupTime.Format(time.DateTime) + ";"

	ctx, cancel := contextForBackupCheckpoint(ctx, req.FlushDuration)
	defer cancel()

	if location, err = h.db.ForceCheckpointForBackup(ctx, currTs); err != nil {
		return
	}

	compactEntry := h.db.BGCheckpointRunner.GetCompacted()
	entries := h.db.BGCheckpointRunner.GetAllCheckpointsForBackup(compactEntry)
	locations += location + ";"
	for i := range entries {
		locations += entries[i].GetLocation().String()
		locations += ":"
		locations += fmt.Sprintf("%d", entries[i].GetVersion())
		locations += ";"
	}
	resp.CkpLocation = locations
	return
}

// ttlChecker returns a disk-cleaner checker that protects checkpoints whose
// endTS is within ttl of the engine's HLC clock and marks older ones
// consumable. endTS is an HLC timestamp, so the cutoff is derived from the HLC
// clock (h.db.TxnMgr.Now()), not wall-clock — HLC can be ahead of wall clock,
// and a wall-clock cutoff would skew the comparison and keep checkpoints that
// are actually older than the TTL. Now() is read per call so the cutoff slides
// with current time.
func (h *Handle) ttlChecker(ttl time.Duration) func(item any) bool {
	return func(item any) bool {
		ckp := item.(*checkpoint.CheckpointEntry)
		ts := types.BuildTS(h.db.TxnMgr.Now().Physical()-int64(ttl), 0)
		endTS := ckp.GetEnd()
		return !endTS.GE(&ts)
	}
}

func (h *Handle) HandleDiskCleaner(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.DiskCleaner,
	resp *api.TNStringResponse,
) (cb func(), err error) {
	op := req.Op
	key := req.Key
	value := req.Value
	defer func() {
		if err != nil {
			resp.ReturnStr += err.Error()
		} else if resp.ReturnStr == "" {
			resp.ReturnStr += "OK"
		}
	}()
	switch op {
	case cmd_util.RegisterBackupProtection, cmd_util.RenewBackupProtection, cmd_util.UnregisterBackupProtection:
		owner, parseErr := types.ParseUuid(value)
		if parseErr != nil || owner == (types.Uuid{}) {
			return nil, moerr.NewInvalidArgNoCtx(op, value)
		}
		cleaner := h.db.DiskCleaner.GetCleaner()
		switch op {
		case cmd_util.RegisterBackupProtection:
			return nil, cleaner.RegisterBackupLease(owner)
		case cmd_util.RenewBackupProtection:
			return nil, cleaner.RenewBackupLease(owner)
		default:
			cleaner.RemoveBackupLease(owner)
			return nil, nil
		}
	case cmd_util.RemoveChecker:
		if key == cmd_util.CheckerKeyBackup {
			// Remove backup protection
			h.db.DiskCleaner.GetCleaner().RemoveBackupProtection()
			return nil, nil
		}
		return nil, h.db.DiskCleaner.GetCleaner().RemoveChecker(key)
	case cmd_util.StopGC:
		err = h.db.Controller.SwitchTxnMode(ctx, 3, "")
		return
	case cmd_util.StartGC:
		err = h.db.Controller.SwitchTxnMode(ctx, 4, "")
		return
	case cmd_util.ForceGC:
		selector := clusterservice.NewSelectAll()
		client := h.client
		maxTS := types.MaxTs()
		minTS := maxTS
		var reqError error
		clusterservice.GetMOCluster(client.ServiceID()).GetCNService(
			selector,
			func(cn metadata.CNService) bool {
				mintsReq := client.NewRequest(querypb.CmdMethod_MinTimestamp)
				mintsCtx, cancel := context.WithTimeoutCause(ctx, time.Second*10,
					moerr.NewInternalError(ctx, "Get MinTimestamp"))
				defer cancel()

				mintsResp, mintsErr := client.SendMessage(mintsCtx, cn.QueryAddress, mintsReq)
				if mintsErr != nil {
					reqError = moerr.AttachCause(mintsCtx, mintsErr)
					return false
				}
				ts := types.BuildTS(mintsResp.MinTimestampResponse.MinTimestamp.PhysicalTime,
					mintsResp.MinTimestampResponse.MinTimestamp.LogicalTime)
				if !ts.IsEmpty() && ts.LT(&maxTS) && ts.LT(&minTS) {
					minTS = ts
				}
				return false
			})
		if reqError != nil {
			err = reqError
			return
		}
		if minTS.Equal(&maxTS) {
			return
		}
		histroyRetention := time.Now().UTC().UnixNano() - minTS.Physical()
		err = h.db.ForceGlobalCheckpoint(ctx, minTS, time.Duration(histroyRetention))
		if err != nil {
			return
		}
		err = h.db.DiskCleaner.ForceGC(ctx, &minTS)
		return
	case cmd_util.GCDetails:
		var tables map[uint32]*gc.TableStats
		tables, err = h.db.DiskCleaner.GetDetails(ctx)
		if err != nil {
			return
		}
		resp.ReturnStr = "{"
		for accountID, stats := range tables {
			resp.ReturnStr += "{"
			resp.ReturnStr += fmt.Sprintf("'acount': %v, ", accountID)
			resp.ReturnStr += fmt.Sprintf("'sharedCnt': %v, ", stats.SharedCnt)
			resp.ReturnStr += fmt.Sprintf("'sharedSize': %v, ", stats.SharedSize)
			resp.ReturnStr += fmt.Sprintf("'totalCnt': %v, ", stats.TotalCnt)
			resp.ReturnStr += fmt.Sprintf("'totalSize': %v, ", stats.TotalSize)
			resp.ReturnStr += "}"
		}
		resp.ReturnStr += "}"
		return
	case cmd_util.GCVerify:
		resp.ReturnStr = h.db.DiskCleaner.Verify(ctx)
		return
	case cmd_util.RegisterSyncProtection:
		// Register sync protection for cross-cluster sync
		// value format: JSON {"job_id": "xxx", "bf": "base64_encoded_bloomfilter", "valid_ts": 1234567890}
		if value == "" {
			return nil, moerr.NewInvalidArgNoCtx(op, "empty value")
		}

		var req cmd_util.SyncProtection
		if err = json.Unmarshal([]byte(value), &req); err != nil {
			logutil.Error(
				"GC-Sync-Protection-Register-Parse-Error",
				zap.String("value", value),
				zap.Error(err),
			)
			return nil, moerr.NewInvalidArgNoCtx(op, value)
		}

		syncMgr := h.db.DiskCleaner.GetCleaner().GetSyncProtectionManager()
		if err = syncMgr.RegisterSyncProtection(req.JobID, req.BF, req.ValidTS, req.TaskID); err != nil {
			return nil, err
		}
		resp.ReturnStr = `{"status": "ok"}`
		return
	case cmd_util.RenewSyncProtection:
		// Renew sync protection valid timestamp
		// value format: JSON {"job_id": "xxx", "valid_ts": 1234567890}
		if value == "" {
			return nil, moerr.NewInvalidArgNoCtx(op, "empty value")
		}
		var req cmd_util.SyncProtection
		if err = json.Unmarshal([]byte(value), &req); err != nil {
			logutil.Error(
				"GC-Sync-Protection-Renew-Parse-Error",
				zap.String("value", value),
				zap.Error(err),
			)
			return nil, moerr.NewInvalidArgNoCtx(op, value)
		}
		syncMgr := h.db.DiskCleaner.GetCleaner().GetSyncProtectionManager()
		if err = syncMgr.RenewSyncProtection(req.JobID, req.ValidTS); err != nil {
			return nil, err
		}
		resp.ReturnStr = `{"status": "ok"}`
		return
	case cmd_util.UnregisterSyncProtection:
		// Unregister (soft delete) sync protection
		// value format: JSON {"job_id": "xxx"}
		if value == "" {
			return nil, moerr.NewInvalidArgNoCtx(op, "empty value")
		}
		var req cmd_util.SyncProtection
		if err = json.Unmarshal([]byte(value), &req); err != nil {
			logutil.Error(
				"GC-Sync-Protection-Unregister-Parse-Error",
				zap.String("value", value),
				zap.Error(err),
			)
			return nil, moerr.NewInvalidArgNoCtx(op, value)
		}
		syncMgr := h.db.DiskCleaner.GetCleaner().GetSyncProtectionManager()
		if err = syncMgr.UnregisterSyncProtection(req.JobID); err != nil {
			return nil, err
		}
		resp.ReturnStr = `{"status": "ok"}`
		return
	case cmd_util.AddChecker:
		break
	}

	switch key {
	case cmd_util.CheckerKeyTTL:
		// Set a ttl, checkpoints whose endTS is less than this ttl can be consumed
		var ttl time.Duration
		ttl, err = time.ParseDuration(value)
		if err != nil {
			logutil.Errorf("parse ttl failed: %v", err)
			return nil, err
		}
		// ttl should be at least 1 hour,
		if ttl < time.Hour {
			logutil.Errorf("ttl should be at least 1 hour")
			return nil, moerr.NewInvalidArgNoCtx(key, value)
		}
		h.db.DiskCleaner.GetCleaner().AddChecker(
			h.ttlChecker(ttl), cmd_util.CheckerKeyTTL)
		return
	case cmd_util.CheckerKeyMinTS:
		// Set a minTS, checkpoints whose endTS is less than this minTS can be consumed
		var ts types.TS
		var pTime int64
		var lTime uint64
		tmp := strings.Split(value, "-")
		if len(tmp) != 2 {
			return nil, moerr.NewInvalidArgNoCtx(key, value)
		}

		pTime, err = strconv.ParseInt(tmp[0], 10, 64)
		if err != nil {
			return nil, err
		}

		lTime, err = strconv.ParseUint(tmp[1], 10, 32)
		if err != nil {
			return nil, err
		}
		ts = types.BuildTS(pTime, uint32(lTime))
		h.db.DiskCleaner.GetCleaner().AddChecker(
			func(item any) bool {
				ckp := item.(*checkpoint.CheckpointEntry)
				end := ckp.GetEnd()
				return !end.GE(&ts)
			}, cmd_util.CheckerKeyMinTS)
		return
	case cmd_util.CheckerKeyBackup:
		// Set or update backup protection timestamp
		// value format: timestamp string that can be parsed by types.StringToTS
		var ts types.TS
		if value == "" {
			return nil, moerr.NewInvalidArgNoCtx(key, value)
		}
		ts = types.StringToTS(value)
		if ts.IsEmpty() {
			return nil, moerr.NewInvalidArgNoCtx(key, value)
		}
		return nil, h.db.DiskCleaner.GetCleaner().SetBackupProtection(ts)
	default:
		return nil, moerr.NewInvalidArgNoCtx(key, value)
	}
}

func (h *Handle) HandleInterceptCommit(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.InterceptCommit,
	resp *api.SyncLogTailResp) (cb func(), err error) {

	name := req.TableName
	h.UpdateInterceptMatchRegexp(name)
	return nil, err
}

func (h *Handle) HandleInspectTN(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.InspectTN,
	resp *cmd_util.InspectResp) (cb func(), err error) {
	defer func() {
		if e := recover(); e != nil {
			err = moerr.ConvertPanicError(ctx, e)
			logutil.Error(
				"panic in inspect dn",
				zap.String("cmd", req.Operation),
				zap.String("error", err.Error()))
		}
	}()
	args, _ := shlex.Split(req.Operation)
	common.DoIfDebugEnabled(func() {
		logutil.Debug("Inspect", zap.Strings("args", args))
	})
	b := &bytes.Buffer{}

	inspectCtx := &inspectContext{
		db:     h.db,
		acinfo: &req.AccessInfo,
		args:   args,
		out:    b,
		resp:   resp,
	}
	RunInspect(ctx, inspectCtx)
	resp.Message = b.String()
	return nil, nil
}

func (h *Handle) HandleCommitMerge(
	ctx context.Context,
	meta txn.TxnMeta,
	req *api.MergeCommitEntry,
	resp *api.TNStringResponse,
) (err error) {

	defer func() {
		if err != nil {
			e := moerr.DowncastError(err)
			logutil.Error("mergeblocks err handle commit merge",
				zap.String("table", fmt.Sprintf("%v-%v", req.TblId, req.TableName)),
				zap.String("start-ts", req.StartTs.DebugString()),
				zap.String("error", e.Display()))
		}
	}()
	defer func() {
		if err == nil || req.Err != "" {
			return
		}
		resp.ReturnStr = err.Error()
		for _, raw := range req.CreatedObjs {
			if len(raw) >= objectio.ObjectStatsLen {
				stats := objectio.ObjectStats(raw)
				logutil.Warnf("merge request failed; retaining output with uncertain ownership: %s", stats.ObjectName().String())
			}
		}
	}()
	ids := make([]objectio.ObjectId, 0, len(req.MergedObjs))
	for _, o := range req.MergedObjs {
		stat := objectio.ObjectStats(o)
		ids = append(ids, *stat.ObjectName().ObjectId())
	}
	h.GetDB().MergeScheduler.RemoveCNActiveObjects(ids)
	if req.Err != "" {
		resp.ReturnStr = req.Err
		err = moerr.NewInternalErrorf(ctx, "merge err in cn: %s", req.Err)
		return
	}
	if !req.StartTs.Equal(meta.GetSnapshotTS()) {
		return moerr.NewInternalErrorNoCtx("merge output snapshot does not match transaction request")
	}
	txn, err := h.db.GetOrCreateTxnWithMeta(nil, meta.GetID(),
		types.TimestampToTS(meta.GetSnapshotTS()))
	if err != nil {
		return
	}
	producerTS := types.TimestampToTS(req.StartTs)
	txnStart := txn.GetStartTS()
	if txnStart.GT(&producerTS) {
		return moerr.NewInternalErrorNoCtx("transaction started after merge output snapshot")
	}
	txn.GetMemo().Compaction = txnif.CNCompaction

	transferMaps, err := marshalTransferMaps(ctx, req, h.db.Runtime.SID(), h.db.Runtime.Fs)
	if err != nil {
		return err
	}
	_, err = jobs.HandleMergeEntryInTxn(ctx, txn, txn.String(), req, mergesort.NewTransferTableFromMaps(transferMaps), h.db.Runtime, false, true)
	if err != nil {
		return
	}
	b := new(bytes.Buffer)
	b.WriteString("merged success\n")
	for _, o := range req.CreatedObjs {
		stat := objectio.ObjectStats(o)
		b.WriteString(fmt.Sprintf("%v, rows %v, blks %v, osize %v, csize %v",
			stat.ObjectName().String(), stat.Rows(), stat.BlkCnt(),
			common.HumanReadableBytes(int(stat.OriginSize())),
			common.HumanReadableBytes(int(stat.Size())),
		))
		b.WriteByte('\n')
	}
	resp.ReturnStr = b.String()
	return
}

func (h *Handle) HandleGetLatestCheckpoint(
	_ context.Context,
	_ txn.TxnMeta,
	_ *cmd_util.Checkpoint,
	resp *api.CheckpointResp,
) (cb func(), err error) {
	var locations string
	data := h.db.BGCheckpointRunner.GetAllCheckpoints()
	for i := range data {
		locations += data[i].GetLocation().String()
		locations += ":"
		locations += fmt.Sprintf("%d", data[i].GetVersion())
		locations += ";"
		if resp.TruncateLsn < data[i].GetTruncateLsn() {
			resp.TruncateLsn = data[i].GetTruncateLsn()
		}
	}
	resp.Location = locations
	return nil, err
}

func marshalTransferMaps(
	ctx context.Context,
	req *api.MergeCommitEntry,
	sid string,
	fs fileservice.FileService,
) (api.TransferMaps, error) {
	if len(req.BookingLoc) > 0 {
		// load transfer info from s3
		if req.Booking != nil {
			logutil.Error("mergeblocks err booking loc is not empty, but booking is not nil")
		}

		blkCnt := types.DecodeInt32(util.UnsafeStringToBytes(req.BookingLoc[0]))
		booking := make(api.TransferMaps, blkCnt)
		for i := range blkCnt {
			rowCnt := types.DecodeInt32(util.UnsafeStringToBytes(req.BookingLoc[i+1]))
			if rowCnt == 0 {
				// fully-deleted block: leave booking[i] == nil so downstream
				// mapping == nil checks correctly identify it as all-deleted.
				continue
			}
			tm := make(api.TransferMap, rowCnt)
			for j := range tm {
				tm[j].ObjIdx = api.NoTransfer
			}
			booking[i] = tm
		}
		req.BookingLoc = req.BookingLoc[blkCnt+1:]
		locations := req.BookingLoc
		for _, filepath := range locations {
			reader, err := ioutil.NewFileReader(fs, filepath)
			if err != nil {
				return nil, err
			}
			bats, releases, err := reader.LoadAllColumns(ctx, nil, nil)
			if err != nil {
				return nil, err
			}

			for _, bat := range bats {
				for i := range bat.RowCount() {
					srcBlk := vector.GetFixedAtNoTypeCheck[int32](bat.Vecs[0], i)
					srcRow := vector.GetFixedAtNoTypeCheck[uint32](bat.Vecs[1], i)
					destObj := vector.GetFixedAtNoTypeCheck[uint8](bat.Vecs[2], i)
					destBlk := vector.GetFixedAtNoTypeCheck[uint16](bat.Vecs[3], i)
					destRow := vector.GetFixedAtNoTypeCheck[uint32](bat.Vecs[4], i)

					booking[srcBlk][srcRow] = api.TransferDestPos{
						ObjIdx: destObj,
						BlkIdx: destBlk,
						RowIdx: destRow,
					}
				}
			}
			releases()
			_ = fs.Delete(ctx, filepath)
		}
		return booking, nil
	} else if req.Booking != nil {
		booking := make(api.TransferMaps, len(req.Booking.Mappings))
		for i, m := range req.Booking.Mappings {
			// Find the maximum source row key to size the dense slice correctly.
			maxKey := int32(-1)
			for r := range m.M {
				if r > maxKey {
					maxKey = r
				}
			}
			if maxKey < 0 {
				// fully-deleted block: leave booking[i] == nil so downstream
				// mapping == nil checks correctly identify it as all-deleted.
				continue
			}
			sliceLen := int(maxKey) + 1
			tm := make(api.TransferMap, sliceLen)
			for j := range tm {
				tm[j].ObjIdx = api.NoTransfer
			}
			for r, pos := range m.M {
				tm[uint32(r)] = api.TransferDestPos{
					ObjIdx: uint8(pos.ObjIdx),
					BlkIdx: uint16(pos.BlkIdx),
					RowIdx: uint32(pos.RowIdx),
				}
			}
			booking[i] = tm
		}
		return booking, nil
	}
	return nil, nil
}

func (h *Handle) HandleFaultInject(
	ctx context.Context,
	meta txn.TxnMeta,
	req *cmd_util.FaultInjectReq,
	resp *api.TNStringResponse,
) (cb func(), err error) {
	resp.ReturnStr = fault.HandleFaultInject(ctx, req.Method, req.Parameter)
	return nil, nil
}
