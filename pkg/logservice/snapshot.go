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

package logservice

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"

	"github.com/lni/vfs"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	defaultExportedDirMode = 0755
	snapshotPathPattern    = "snapshot-%016X"
)

// ISnapshotManager is an interface that managers snapshots.
type ISnapshotManager interface {
	// Init initialize snapshots by loading exported snapshots.
	Init(shardID uint64, replicaID uint64) error
	// Count returns the number of snapshots in the manager.
	Count(shardID uint64, replicaID uint64) int
	// Add adds a new snapshot for specified shard.
	Add(shardID uint64, replicaID uint64, index uint64) error
	// Remove removes snapshots whose index is LE than index.
	Remove(shardID uint64, replicaID uint64, index uint64) error
	// EvalImportSnapshot returns the source directory and index of
	// the biggest snapshot of the shard.
	EvalImportSnapshot(shardID uint64, replicaID uint64, index uint64) (string, uint64)
}

// ISnapshotItem is an interface that represents a snapshot item.
type ISnapshotItem interface {
	// Exists returns if the snapshot item exists.
	Exists() bool
	// Remove removes the snapshot item.
	Remove() error
	// Valid check the legality of the snapshot item. Only the names of
	// the files in it are checked.
	Valid() (bool, error)
}

// snapshotIndex is type indicates the index of snapshot.
type snapshotIndex uint64

// nodeID contains shardID and replicaID.
type nodeID struct {
	shardID   uint64
	replicaID uint64
}

// snapshotItem represents a snapshot item, with index and directory in it.
type snapshotItem struct {
	fs    vfs.FS
	index snapshotIndex
	dir   string
}

var snapshotItemPool = sync.Pool{
	New: func() interface{} {
		return new(snapshotItem)
	},
}

func getSnapshotItem(si snapshotItem) *snapshotItem {
	item := snapshotItemPool.Get().(*snapshotItem)
	*item = si
	return item
}

func putSnapshotItem(item *snapshotItem) {
	*item = snapshotItem{}
	snapshotItemPool.Put(item)
}

// Exists implements the ISnapshotItem interface.
func (si *snapshotItem) Exists() bool {
	_, err := si.fs.Stat(si.dir)
	return err == nil
}

// Remove implements the ISnapshotItem interface.
func (si *snapshotItem) Remove() error {
	// A partial RemoveAll must never leave a canonical, selectable export.
	return si.fs.RemoveAll(si.dir)
}

func (ss *snapshotRecord) removeAt(i int) error {
	si := ss.items[i]
	removing := fmt.Sprintf("%s-%d.removing", si.dir, ss.nodeID.replicaID)
	if err := si.fs.Rename(si.dir, removing); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if _, statErr := si.fs.Stat(si.dir); !errors.Is(statErr, os.ErrNotExist) {
			return errors.Join(err, statErr)
		}
	}
	ss.items = slices.Delete(ss.items, i, i+1)
	putSnapshotItem(si)
	if err := syncDir(filepath.Dir(removing), ss.fs); err != nil {
		// The candidate left the selection set as soon as Rename succeeded.
		// RetryRemovals syncs the parent before deleting queued directories.
		ss.pendingRemoval[removing] = struct{}{}
		return nil
	}
	if err := ss.fs.RemoveAll(removing); err != nil {
		ss.pendingRemoval[removing] = struct{}{}
	}
	return nil
}

// Valid implements the ISnapshotItem interface.
func (si *snapshotItem) Valid() (bool, error) {
	names, err := si.fs.List(si.dir)
	if err != nil {
		return false, err
	}
	if len(names) != 2 {
		return false, moerr.NewInternalErrorNoCtxf("file number is not correct: %d", len(names))
	}
	sort.Strings(names)
	var index uint64
	_, err = fmt.Sscanf(names[0], snapshotPathPattern+".gbsnap", &index)
	if err != nil {
		return false, err
	}
	if snapshotIndex(index) != si.index {
		return false, moerr.NewInternalErrorNoCtxf("index of dir %d and file %d are different",
			si.index, index)
	}
	if names[1] != "snapshot.metadata" {
		return false, moerr.NewInternalErrorNoCtx("no snapshot.metadata file")
	}
	return true, nil
}

// snapshotRecord contains snapshot items for the specified shard.
type snapshotRecord struct {
	fs     vfs.FS
	nodeID nodeID
	// items are sorted by .index
	items          []*snapshotItem
	pendingRemoval map[string]struct{}
	// Canonical directories awaiting retirement, including legacy partial deletes.
	pendingRename map[snapshotIndex]struct{}
	pendingScan   map[snapshotIndex]struct{}
}

func newNodeSnapshot(fs vfs.FS, nodeID nodeID) *snapshotRecord {
	return &snapshotRecord{
		fs:             fs,
		nodeID:         nodeID,
		items:          make([]*snapshotItem, 0),
		pendingRemoval: make(map[string]struct{}),
		pendingRename:  make(map[snapshotIndex]struct{}),
		pendingScan:    make(map[snapshotIndex]struct{}),
	}
}

func (ss *snapshotRecord) first() *snapshotItem {
	if len(ss.items) == 0 {
		return nil
	}
	return ss.items[0]
}

func (ss *snapshotRecord) last() *snapshotItem {
	l := len(ss.items)
	if l == 0 {
		return nil
	}
	return ss.items[l-1]
}

func (ss *snapshotRecord) release() {
	for _, item := range ss.items {
		putSnapshotItem(item)
	}
	ss.items = nil
}

func (ss *snapshotRecord) add(index snapshotIndex, dir string) error {
	last := ss.last()
	if _, retired := ss.pendingRename[index]; retired {
		return nil
	}
	if last != nil {
		if index < last.index {
			return moerr.NewInternalErrorNoCtxf("snapshot with smaller index %d than current biggest one %d",
				index, last.index)
		}
		if index == last.index {
			return nil
		}
	}
	si := getSnapshotItem(snapshotItem{fs: ss.fs, index: index, dir: dir})
	if !si.Exists() {
		return moerr.NewInternalErrorNoCtxf("snapshot file does not exist for shard-replica %d-%d, index %d, dir %s",
			ss.nodeID.shardID, ss.nodeID.replicaID, index, dir)
	}
	v, err := si.Valid()
	if err != nil {
		return err
	}
	if v {
		delete(ss.pendingScan, index)
		ss.items = append(ss.items, si)
	}
	return nil
}

func (ss *snapshotRecord) retireAt(i int) {
	item := ss.items[i]
	ss.pendingRename[item.index] = struct{}{}
	ss.items = slices.Delete(ss.items, i, i+1)
	putSnapshotItem(item)
}

// snapshotManager manages the exported snapshots created by dragonboat.
// In dragonboat, snapshot are taken with method SyncRequestSnapshot,
// which accepts a snapshot option. By default, a new snapshot will be
// taken at the applied index and log entries are removed at the LSN
// parameter which is in snapshot option. LSN must be less than the applied
// index. This works in normal state machine.
// Unfortunately, there are two separate state machines in MO. One is
// in logservice and the other is in DN. The snapshot cannot be taken
// like that in this case, because when a replica starts, it applies the
// latest snapshot, whose index is greater than truncate LSN. As a result,
// the TN cannot read the log entries between truncate LSN and snapshot
// index to replay.
// The solution is, set Exported to true in snapshot option. This prevents
// taking an active snapshot, and just export the snapshot files to an external
// directory. When truncate LSN is greater than any snapshot index in the
// external directory, the snapshot would be imported to system. And then,
// the log entries can be removed safely.
type snapshotManager struct {
	mu        sync.RWMutex
	cfg       *Config
	snapshots map[nodeID]*snapshotRecord // shardID => *snapshotRecord
}

// newSnapshotManager makes a new snapshot.
func newSnapshotManager(cfg *Config) *snapshotManager {
	return &snapshotManager{
		cfg:       cfg,
		snapshots: make(map[nodeID]*snapshotRecord),
	}
}

func (sm *snapshotManager) exportPath(shardID uint64, replicaID uint64) string {
	parts := make([]string, 0, 3)
	dir := sm.cfg.SnapshotExportDir
	shardPart := fmt.Sprintf("shard-%d", shardID)
	replicaPart := fmt.Sprintf("replica-%d", replicaID)
	parts = append(parts, dir, shardPart, replicaPart)
	return filepath.Join(parts...)
}

func (sm *snapshotManager) snapshotPath(nodeID nodeID, index snapshotIndex) string {
	parts := make([]string, 0, 2)
	snapshotPart := fmt.Sprintf(snapshotPathPattern, index)
	parts = append(parts, sm.exportPath(nodeID.shardID, nodeID.replicaID), snapshotPart)
	return filepath.Join(parts...)
}

func (sm *snapshotManager) prepareDir(path string) error {
	s, err := sm.cfg.FS.Stat(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if e := sm.cfg.FS.MkdirAll(path, defaultExportedDirMode); e != nil {
			return e
		}
		return nil
	}
	if !s.IsDir() {
		return moerr.NewInternalErrorNoCtxf("%s is not a dir", path)
	}
	return nil
}

func (sm *snapshotManager) parse(dir string) (snapshotIndex, error) {
	var index snapshotIndex
	_, err := fmt.Sscanf(dir, snapshotPathPattern, &index)
	if err != nil {
		return 0, err
	}
	return index, nil
}

// Init implements the ISnapshotManager interface.
func (sm *snapshotManager) Init(shardID uint64, replicaID uint64) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	path := sm.exportPath(shardID, replicaID)
	if err := sm.prepareDir(path); err != nil {
		return err
	}
	names, err := sm.cfg.FS.List(path)
	if err != nil {
		return err
	}
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	snapshots := newNodeSnapshot(sm.cfg.FS, nid)
	current := sm.snapshots[nid]
	for _, name := range names {
		index, err := sm.parse(name)
		if err != nil || index == 0 {
			continue
		}
		canonical := fmt.Sprintf(snapshotPathPattern, index)
		dir := sm.cfg.FS.PathJoin(path, name)
		if name == fmt.Sprintf("%s-%d.removing", canonical, replicaID) {
			snapshots.pendingRemoval[dir] = struct{}{}
			continue
		}
		if name != canonical {
			continue
		}
		if current != nil {
			if _, retiring := current.pendingRename[index]; retiring {
				snapshots.pendingRename[index] = struct{}{}
				continue
			}
		}
		// Repeated StartReplica can overlap an export. Only a cold scan or
		// a previously registered path can establish abandoned partial state.
		known := current == nil
		if current != nil {
			_, known = slices.BinarySearchFunc(current.items, index, func(item *snapshotItem, i snapshotIndex) int { return cmp.Compare(item.index, i) })
			if _, pending := current.pendingScan[index]; pending {
				known = true
			}
		}
		if err := snapshots.loadCandidate(index, dir, known); err != nil {
			if current != nil {
				if _, pending := current.pendingScan[index]; !pending {
					snapshots.release()
					return err
				}
			}
			// Unreadable exports take a quota slot but need not prevent Raft
			// from serving. An ordinary tick retries just these paths.
			snapshots.pendingScan[index] = struct{}{}
		}
	}
	slices.SortFunc(snapshots.items, func(a, b *snapshotItem) int { return cmp.Compare(a.index, b.index) })
	if current, ok := sm.snapshots[nid]; ok {
		current.release()
	}
	sm.snapshots[nid] = snapshots
	return nil
}

func (ss *snapshotRecord) loadCandidate(index snapshotIndex, dir string, known bool) error {
	info, err := ss.fs.Stat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		ss.pendingRename[index] = struct{}{}
		return nil
	}
	files, err := ss.fs.List(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	image := fmt.Sprintf(snapshotPathPattern+".gbsnap", index)
	// On cold scan or for an already known export, an interrupted commit
	// may leave Dragonboat's marker alongside a complete or partial pair.
	if known {
		files = slices.DeleteFunc(files, func(name string) bool { return name == "dragonboat.snapshot.message" })
	}
	hasPair := slices.Contains(files, image) && slices.Contains(files, "snapshot.metadata")
	if hasPair && len(files) == 2 {
		ss.items = append(ss.items, getSnapshotItem(snapshotItem{fs: ss.fs, index: index, dir: dir}))
	} else if known && (len(files) == 0 || len(files) == 1 && (files[0] == image || files[0] == "snapshot.metadata")) {
		ss.pendingRename[index] = struct{}{}
	}
	return nil
}

// RetryRemovals runs independently of candidate selection. Re-sync the parent
// before deleting tombstones found after restart.
func (sm *snapshotManager) RetryRemovals(shardID, replicaID uint64) error {
	return sm.Remove(shardID, replicaID, 0)
}

func (sm *snapshotManager) retryRemovalsLocked(ss *snapshotRecord) error {
	shardID, replicaID := ss.nodeID.shardID, ss.nodeID.replicaID
	if len(ss.pendingRemoval)+len(ss.pendingRename) == 0 {
		return nil
	}
	var cleanupErr error
	for index := range ss.pendingRename {
		dir := sm.snapshotPath(ss.nodeID, index)
		removing := fmt.Sprintf("%s-%d.removing", dir, replicaID)
		if err := ss.fs.Rename(dir, removing); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				cleanupErr = errors.Join(cleanupErr, err)
				continue
			}
			if _, statErr := ss.fs.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
				cleanupErr = errors.Join(cleanupErr, err, statErr)
				continue
			}
		}
		delete(ss.pendingRename, index)
		ss.pendingRemoval[removing] = struct{}{}
	}
	if err := syncDir(sm.exportPath(shardID, replicaID), sm.cfg.FS); err != nil {
		return err
	}
	for path := range ss.pendingRemoval {
		if e := sm.cfg.FS.RemoveAll(path); e != nil {
			cleanupErr = errors.Join(cleanupErr, e)
			continue
		}
		delete(ss.pendingRemoval, path)
	}
	return cleanupErr
}

func (sm *snapshotManager) ExportSlotsUsed(shardID, replicaID uint64) int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	if ss := sm.snapshots[nodeID{shardID, replicaID}]; ss != nil {
		return len(ss.items) + len(ss.pendingRemoval) + len(ss.pendingRename) + len(ss.pendingScan)
	}
	return 0
}

// Count implements the ISnapshotManager interface.
func (sm *snapshotManager) Count(shardID uint64, replicaID uint64) int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	if s, ok := sm.snapshots[nid]; ok {
		return len(s.items)
	}
	return 0
}

// Add implements the ISnapshotManager interface.
func (sm *snapshotManager) Add(shardID uint64, replicaID uint64, index uint64) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.addLocked(shardID, replicaID, index)
}

func (sm *snapshotManager) addLocked(shardID uint64, replicaID uint64, index uint64) error {
	si := snapshotIndex(index)
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	dir := sm.snapshotPath(nid, si)
	_, ok := sm.snapshots[nid]
	if !ok {
		sm.snapshots[nid] = newNodeSnapshot(sm.cfg.FS, nid)
	}
	return sm.snapshots[nid].add(si, dir)
}

// Remove implements the ISnapshotManager interface.
func (sm *snapshotManager) Remove(shardID uint64, replicaID uint64, index uint64) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	ss := sm.snapshots[nodeID{shardID, replicaID}]
	if ss == nil {
		return nil
	}
	var scanErr error
	before := len(ss.items)
	for i := range ss.pendingScan {
		if uint64(i) <= index {
			ss.pendingRename[i] = struct{}{}
		} else if err := ss.loadCandidate(i, sm.snapshotPath(ss.nodeID, i), true); err != nil {
			scanErr = errors.Join(scanErr, err)
			continue
		}
		delete(ss.pendingScan, i)
	}
	if len(ss.items) > before {
		slices.SortFunc(ss.items, func(a, b *snapshotItem) int { return cmp.Compare(a.index, b.index) })
	}
	for len(ss.items) > 0 && uint64(ss.items[0].index) <= index {
		ss.retireAt(0)
	}
	return errors.Join(scanErr, sm.retryRemovalsLocked(ss))
}

// RemoveReplica removes all exported snapshots tracked for the specified
// replica. It is used when local metadata still references a replica that has
// already been superseded on this store.
func (sm *snapshotManager) RemoveReplica(shardID uint64, replicaID uint64) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	if err := sm.cfg.FS.RemoveAll(sm.exportPath(shardID, replicaID)); err != nil {
		return err
	}
	delete(sm.snapshots, nid)
	return nil
}

// NewestIndex returns the index of the newest exported snapshot tracked
// by the manager for (shardID, replicaID), or 0 if no items exist.
// Callers use this to realign shardSnapshotInfo.snapshotIndex after an
// escape-valve deletion so shouldDoExport does not suppress a needed
// re-export on a quiescent shard. See issue #24315.
func (sm *snapshotManager) NewestIndex(shardID uint64, replicaID uint64) uint64 {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	ss, ok := sm.snapshots[nid]
	if !ok {
		return 0
	}
	last := ss.last()
	if last == nil {
		return 0
	}
	return uint64(last.index)
}

// DropNewest drops the latest exported snapshot for (shardID, replicaID)
// from both memory and disk. Returns the index of the dropped item, or 0
// if no items exist.
//
// This is the escape valve used by the truncation loop when getTruncatedLsn
// times out while the export quota is full. Dropping an exported snapshot
// is always safe: the underlying raft log range is still present (tan WAL
// compaction only happens as a side effect of a successful
// importSnapshot), so a subsequent exportSnapshot can reproduce the same
// content. We drop the *newest* rather than the oldest because the
// oldest item is the most likely to be importable (its index <= current
// lsnInSM) once SyncRead recovers; preserving it keeps the shard on a
// direct path back to a successful import. The cost is at most one
// redundant export round. See issue #24315.
func (sm *snapshotManager) DropNewest(shardID uint64, replicaID uint64) (uint64, error) {
	return sm.dropNewest(shardID, replicaID, 0)
}

func (sm *snapshotManager) dropNewest(shardID, replicaID uint64, retain int) (uint64, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	ss, ok := sm.snapshots[nid]
	if !ok {
		return 0, nil
	}
	if len(ss.items) <= retain {
		return 0, nil
	}
	idx := uint64(ss.last().index)
	if err := ss.removeAt(len(ss.items) - 1); err != nil {
		return 0, err
	}
	return idx, nil
}

// DropInvalid removes exactly the checked candidate, keeping earlier exports
// available for import under the TN replay watermark.
func (sm *snapshotManager) DropInvalid(shardID, replicaID, index uint64) (bool, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	ss := sm.snapshots[nodeID{shardID: shardID, replicaID: replicaID}]
	if ss != nil {
		for i, item := range ss.items {
			if item.index == snapshotIndex(index) {
				ss.retireAt(i)
				// Leave failed cleanup queued. An independently valid older
				// candidate can be imported while this path remains unwritable.
				_ = sm.retryRemovalsLocked(ss)
				return true, nil
			}
		}
	}
	return false, nil
}

// EvalImportSnapshot implements the ISnapshotManager interface.
func (sm *snapshotManager) EvalImportSnapshot(shardID uint64, replicaID uint64, index uint64) (string, uint64) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	ss, ok := sm.snapshots[nid]
	if !ok {
		return "", 0
	}

	var dir string
	var si snapshotIndex
	for _, item := range ss.items {
		if item == nil {
			return "", 0
		}
		// Find the bigger one, break and return the smaller one.
		if uint64(item.index) > index {
			break
		}
		dir = item.dir
		si = item.index
	}
	return dir, uint64(si)
}
