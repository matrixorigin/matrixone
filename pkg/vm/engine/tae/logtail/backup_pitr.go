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

package logtail

import (
	"context"
	"slices"
	"time"

	mocatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
)

// BackupPITR is private to one backup cut. Visible policy UUIDs authorize
// historical bindings. A table name alone is never evidence of ownership.
type BackupPITR struct {
	cut, floor       types.TS
	accounts         map[uint32][]types.TS
	catalogSnapshots []types.TS
	policies         *PitrInfo
	bindings         map[types.Uuid]pitrBinding
	policyTable      uint64
	checkpoints      map[string]pitrCheckpoint
	parents          map[uint64]pitrOwnership
}

type pitrCheckpoint struct {
	loc          objectio.Location
	version      uint32
	prefix, scan bool
}

func NewBackupPITR(cut types.TS, policyTable uint64) *BackupPITR {
	return &BackupPITR{
		cut: cut, policyTable: policyTable, policies: NewPitrInfo(),
		bindings:    make(map[types.Uuid]pitrBinding),
		checkpoints: make(map[string]pitrCheckpoint),
		parents:     make(map[uint64]pitrOwnership),
	}
}

func (p *BackupPITR) AddPolicy(
	ctx context.Context, level, unit string, length uint8,
	created int64, id types.Uuid, obj uint64,
) error {
	switch unit {
	case PitrUnitYear, PitrUnitMonth, PitrUnitDay, PitrUnitHour, PitrUnitMinute:
	default:
		return moerr.NewInternalError(ctx, "invalid backup PITR unit")
	}
	start := pitrRangeStart(time.Unix(0, p.cut.Physical()), int(length), unit)
	if level == PitrLevelDatabase || level == PitrLevelTable {
		start = types.BuildTS(max(start.Physical(), created), 0)
	}
	if p.floor.IsEmpty() || start.LT(&p.floor) {
		p.floor = start
	}
	switch level {
	case PitrLevelCluster:
		if prev := p.policies.cluster[0]; prev.IsEmpty() || start.LT(&prev) {
			p.policies.cluster[0] = start
		}
	case PitrLevelAccount:
		if prev := p.policies.account[uint32(obj)]; len(prev) == 0 || start.LT(&prev[0]) {
			p.policies.account[uint32(obj)] = []types.TS{start}
		}
	case PitrLevelDatabase, PitrLevelTable:
		target := p.policies.tables
		if level == PitrLevelDatabase {
			target = p.policies.database
		}
		binding := pitrBinding{target, start}
		p.bindings[id] = binding
		binding.include(obj)
	default:
		return moerr.NewInternalError(ctx, "invalid backup PITR level")
	}
	return nil
}

func (b pitrBinding) include(obj uint64) {
	if prev := b.objects[obj]; len(prev) == 0 || b.start.LT(&prev[0]) {
		b.objects[obj] = []types.TS{b.start}
	}
}

// SetAccountSnapshots takes ownership of points. An account snapshot needs
// the shared catalog as well as the original tenant data. Individual points
// must not enlarge a PITR window over already collected generations.
func (p *BackupPITR) SetAccountSnapshots(points map[uint32][]types.TS) {
	p.accounts = points
	p.catalogSnapshots = nil
	for _, list := range points {
		slices.SortFunc(list, types.CompareTSTSAligned)
		p.catalogSnapshots = append(p.catalogSnapshots, list...)
	}
	slices.SortFunc(p.catalogSnapshots, types.CompareTSTSAligned)
}

func (p *BackupPITR) HistoryStart() types.TS {
	if len(p.catalogSnapshots) > 0 && (p.floor.IsEmpty() || p.catalogSnapshots[0].LT(&p.floor)) {
		return p.catalogSnapshots[0]
	}
	return p.floor
}

type historyObject struct {
	id      objectio.ObjectId
	table   uint64
	kind    int8
	created types.TS
}

// AddCheckpoint receives the TN selection before any additional replay
// prefix. A nil object list denotes a checkpoint omitted by TN.
func (p *BackupPITR) AddCheckpoint(loc objectio.Location, version uint32, objects []*objectio.BackupObject) {
	if _, ok := p.checkpoints[string(loc)]; ok {
		return
	}
	scan := objects == nil || slices.ContainsFunc(objects, func(o *objectio.BackupObject) bool {
		return !o.DropTS.IsEmpty() && o.DropTS.LT(&p.cut)
	})
	p.checkpoints[string(loc)] = pitrCheckpoint{loc: loc, version: version, prefix: objects == nil, scan: scan}
}

// Load only the requested table ranges to resolve policy ownership before
// scanning the prefix. A drop row wins regardless of checkpoint ordering.
func (p *BackupPITR) history(
	ctx context.Context, fs fileservice.FileService, tid uint64,
	cols []uint16, visit func(*batch.Batch, int) error,
) error {
	objects := make(map[objectio.ObjectId]*objectInfo)
	mp := common.CheckpointAllocator
	for _, cp := range p.checkpoints {
		reader := NewCKPReaderWithTableID_V2(cp.version, cp.loc, tid, mp, fs)
		if err := reader.ReadMeta(ctx); err != nil {
			return err
		}
		err := reader.ConsumeCheckpointWithTableID(ctx, func(_ context.Context, _ fileservice.FileService, obj objectio.ObjectEntry, tombstone bool) error {
			if tombstone || obj.Extent().End() == 0 || (obj.GetAppendable() && obj.DeleteTime.IsEmpty()) || obj.CreateTime.GT(&p.cut) {
				return nil
			}
			id := *obj.ObjectName().ObjectId()
			if objects[id] == nil || !obj.DeleteTime.IsEmpty() {
				objects[id] = &objectInfo{stats: *obj.ObjectStats.Clone(), deleteAt: obj.DeleteTime}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	for id, obj := range objects {
		if !obj.deleteAt.IsEmpty() && !obj.deleteAt.GT(&p.floor) {
			delete(objects, id)
		}
	}
	return processHistoryObjects(ctx, objects, fs, cols, NewSnapshotDataSource(ctx, fs, p.cut, nil), mp, visit)
}

func (p *BackupPITR) resolve(ctx context.Context, fs fileservice.FileService) error {
	if len(p.bindings) == 0 {
		return nil
	}
	err := p.history(ctx, fs, p.policyTable, []uint16{ColPitrId, ColPitrObjId}, func(b *batch.Batch, r int) error {
		id := vector.GetFixedAtWithTypeCheck[types.Uuid](b.Vecs[0], r)
		if policy, ok := p.bindings[id]; ok {
			policy.include(vector.GetFixedAtWithTypeCheck[uint64](b.Vecs[1], r))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(p.policies.tables) > 0 {
		cols := []uint16{mocatalog.MO_TABLES_REL_ID_IDX, mocatalog.MO_TABLES_EXTRA_INFO_IDX, mocatalog.MO_TABLES_LOGICAL_ID_IDX}
		err = p.history(ctx, fs, mocatalog.MO_TABLES_ID, cols, func(b *batch.Batch, r int) error {
			parent, err := pitrParent(b.Vecs[1], r)
			if err != nil {
				return err
			}
			tid := vector.GetFixedAtWithTypeCheck[uint64](b.Vecs[0], r)
			logical := pitrLogicalID(b.Vecs[2], r)
			if parent != 0 || logical != tid {
				p.parents[tid] = pitrOwnership{parent, logical}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// AddFiles streams the missing checkpoint prefix and any roots containing
// retired objects. Unrelated tables never enter the per-backup object map.
func (p *BackupPITR) AddFiles(ctx context.Context, sid string, fs fileservice.FileService, files map[string]*objectio.BackupObject) error {
	if err := p.resolve(ctx, fs); err != nil {
		return err
	}
	extra := make(map[historyObject]objectio.Location)
	for _, cp := range p.checkpoints {
		if !cp.scan {
			continue
		}
		r, err := GetCheckpointReader(ctx, sid, fs, cp.loc, cp.version)
		if err != nil {
			return err
		}
		if cp.prefix {
			extra[historyObject{id: *cp.loc.Name().ObjectId()}] = cp.loc
			for _, part := range r.GetLocations() {
				extra[historyObject{id: *part.Name().ObjectId()}] = part
			}
		}
		err = r.ForEachRow(ctx, func(acc uint32, db, tid uint64, kind int8, stats objectio.ObjectStats, create, drop types.TS, _ types.Rowid) error {
			if stats.Extent().End() == 0 || create.GT(&p.cut) || (drop.IsEmpty() && (!cp.prefix || stats.GetAppendable())) {
				return nil
			}
			p.selectHistory(extra, acc, db, tid, kind, stats, create, drop)
			return nil
		})
		if err != nil {
			return err
		}
	}
	for _, loc := range extra {
		if loc != nil {
			name := loc.Name().String()
			if file := files[name]; file != nil {
				file.NeedCopy = true
			} else {
				files[name] = &objectio.BackupObject{Location: loc, NeedCopy: true}
			}
		}
	}
	return nil
}

func (p *BackupPITR) selectHistory(
	extra map[historyObject]objectio.Location, acc uint32,
	db, tid uint64, kind int8, stats objectio.ObjectStats, create, drop types.TS,
) {
	lower := p.lowerBound(acc, db, tid)
	points := p.accounts[acc]
	if db == mocatalog.MO_CATALOG_ID {
		points = p.catalogSnapshots
	}
	i, _ := slices.BinarySearchFunc(points, create, types.CompareTSTSAligned)
	if lower.IsEmpty() && i == len(points) {
		return
	}
	// A drop only supersedes the create of the same logical generation.
	// A different table (e.g. a clone) may still need this physical object.
	key := historyObject{*stats.ObjectName().ObjectId(), tid, kind, create}
	if !drop.IsEmpty() && (lower.IsEmpty() || !drop.GT(&lower)) && (i == len(points) || !points[i].LT(&drop)) {
		extra[key] = nil
		return
	}
	if _, seen := extra[key]; !seen {
		extra[key] = stats.ObjectLocation()
	}
}

func (p *BackupPITR) lowerBound(account uint32, db, table uint64) types.TS {
	if db == mocatalog.MO_CATALOG_ID {
		return p.floor
	}
	ts := p.policies.GetTS(account, db, table)
	// As in GetPitrByTable, an index can inherit through a partition.
	for depth, tid := 0, table; depth <= 2 && tid != 0; depth++ {
		owner := p.parents[tid]
		for _, id := range []uint64{tid, owner.logicalID} {
			if b := p.policies.tables[id]; id != 0 && len(b) > 0 && (ts.IsEmpty() || b[0].LT(&ts)) {
				ts = b[0]
			}
		}
		tid = owner.parentID
	}
	return ts
}

type pitrOwnership struct {
	parentID, logicalID uint64
}

type pitrBinding struct {
	objects map[uint64][]types.TS
	start   types.TS
}

// In older catalog blocks the commit timestamp occupies the logical ID slot.
func pitrLogicalID(v *vector.Vector, row int) uint64 {
	if v.GetType().Oid != types.T_uint64 || v.IsNull(uint64(row)) {
		return 0
	}
	return vector.GetFixedAtWithTypeCheck[uint64](v, row)
}

func pitrParent(extra *vector.Vector, row int) (uint64, error) {
	if extra.IsNull(uint64(row)) {
		return 0, nil
	}
	var schema api.SchemaExtra
	if err := schema.Unmarshal(extra.GetBytesAt(row)); err != nil {
		return 0, err
	}
	if features.IsPartition(schema.FeatureFlag) || features.IsIndexTable(schema.FeatureFlag) {
		return schema.ParentTableID, nil
	}
	return 0, nil
}
