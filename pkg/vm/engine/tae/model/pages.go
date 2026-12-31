// Copyright 2021 Matrix Origin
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

package model

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

const (
	TransferDir = "transfer"
)

type HashPageTable = TransferTable[*TransferHashPage]

var (
	ttl      = 5 * time.Second
	diskTTL  = 5 * time.Minute
	ttlLatch sync.RWMutex

	backgroundGCTTL = 10 * time.Minute

	// transferMarshalBufPool recycles bytes.Buffer instances used in
	// TransferHashPage.Marshal so the internal backing arrays are reused
	// across calls instead of being allocated and GC'd each time.
	transferMarshalBufPool = sync.Pool{New: func() any { return &bytes.Buffer{} }}
)

func init() {
	fileservice.RegisterAppConfig(&fileservice.AppConfig{
		Name: TransferDir,
		GCFn: TransferFileGCFn,
	})
}

func SetTTL(t time.Duration) {
	ttlLatch.Lock()
	defer ttlLatch.Unlock()
	ttl = t
}

func SetDiskTTL(t time.Duration) {
	ttlLatch.Lock()
	defer ttlLatch.Unlock()
	diskTTL = t
}

func GetTTL() time.Duration {
	ttlLatch.RLock()
	defer ttlLatch.RUnlock()
	return ttl
}

func GetDiskTTL() time.Duration {
	ttlLatch.RLock()
	defer ttlLatch.RUnlock()
	return diskTTL
}

type Path struct {
	Name   string
	Offset int64
	Size   int64
}

// persistedTransferFile owns the physical file shared by a batch of transfer
// pages. The file is deleted after publication is complete and the last page
// releases it.
type persistedTransferFile struct {
	mu      sync.Mutex
	fs      fileservice.FileService
	name    string
	refs    refs.LockedCount
	sealed  bool
	deleted bool
}

type TransferHashPage struct {
	refs.RefHelper
	bornTS     atomic.Pointer[time.Time]
	id         *ID // not include blk offset
	objects    []*objectio.ObjectId
	hashmap    atomic.Pointer[api.TransferMap]
	pathMu     sync.Mutex
	path       Path
	pathFile   *persistedTransferFile
	pathClosed bool
	fs         fileservice.FileService
	ttl        time.Duration
	diskTTL    time.Duration
}

func GetTransferFileName() string {
	name := objectio.BuildObjectName(objectio.NewSegmentid(), 0)
	now := time.Now()
	return fmt.Sprintf("%v_%v", now.Format("2006-01-02.15.04.05.MST"), name.String())
}

func DecodeTransferFileName(name string) (time.Time, error) {
	strs := strings.Split(name, "_")
	createTime, err := time.Parse("2006-01-02.15.04.05.MST", strs[0])
	return createTime, err
}

func TransferFileGCFn(filePath string, fs fileservice.FileService) (neesGC bool, err error) {
	createTime, err := DecodeTransferFileName(filePath)
	if err != nil {
		return
	}
	if time.Since(createTime) > backgroundGCTTL {
		neesGC = true
		ctx := context.Background()
		ctx, cancel := context.WithTimeoutCause(ctx, 5*time.Second, moerr.CauseClearPersistTable)
		defer cancel()
		if err = fs.Delete(ctx, filePath); err != nil {
			return
		}
		return
	}
	return
}

func GetTransferFS(fs *fileservice.TmpFileService) (fileservice.FileService, error) {
	return fs.GetOrCreateApp(
		&fileservice.AppConfig{
			Name: "transfer",
			GCFn: TransferFileGCFn,
		},
	)
}

func NewTransferHashPage(id *ID, ts time.Time, _ bool, fs *fileservice.TmpFileService, ttl, diskTTL time.Duration, createdObjIDs []*objectio.ObjectId) *TransferHashPage {
	// The IDs are often a part of an object entry. A pointer to one would keep the
	// entry, its table and its transaction in memory as long as the page.
	objects := make([]*objectio.ObjectId, len(createdObjIDs))
	for i, objectID := range createdObjIDs {
		copied := *objectID
		objects[i] = &copied
	}

	transferFS, err := GetTransferFS(fs)
	if err != nil {
		panic(err)
	}
	page := &TransferHashPage{
		id:      id,
		fs:      transferFS,
		ttl:     ttl,
		diskTTL: diskTTL,
		objects: objects,
	}

	page.bornTS.Store(&ts)
	page.OnZeroCB = page.Close

	return page
}

func (page *TransferHashPage) ID() *ID                { return page.id }
func (page *TransferHashPage) BornTS() time.Time      { return *page.bornTS.Load() }
func (page *TransferHashPage) SetBornTS(ts time.Time) { page.bornTS.Store(&ts) }

const (
	notClear    = uint8(0)
	clearMemory = uint8(1)
	clearDisk   = uint8(2)
)

func (page *TransferHashPage) TTL() uint8 {
	now := time.Now()
	if now.After(page.bornTS.Load().Add(page.diskTTL)) {
		return clearDisk
	}
	if now.After(page.bornTS.Load().Add(page.ttl)) {
		return clearMemory
	}
	return notClear
}

func (page *TransferHashPage) Close() {
	logutil.Debugf("Closing %s", page.String())
	page.ClearPersistTable()
	page.hashmap.Store(nil)
}

func (page *TransferHashPage) Length() int {
	m := page.hashmap.Load()
	if m == nil {
		return 0
	}
	return len(*m)
}

func (page *TransferHashPage) String() string {
	var w bytes.Buffer
	_, _ = w.WriteString(fmt.Sprintf("hashpage[%s][%s][Len=%d]",
		page.id.BlockString(),
		page.bornTS.Load().String(),
		page.Length()))
	return w.String()
}

func (page *TransferHashPage) Pin() *refs.PinnedItem[*TransferHashPage] {
	page.Ref()
	return &refs.PinnedItem[*TransferHashPage]{
		Val: page,
	}
}

func (page *TransferHashPage) Clear() {
	m := page.hashmap.Load()
	if m == nil {
		return
	}
	if page.bornTS.Load().Add(page.ttl).After(time.Now()) {
		return
	}
	page.hashmap.Store(nil)
	v2.TaskMergeTransferPageLengthGauge.Sub(float64(len(*m)))
}

func (page *TransferHashPage) Train(m api.TransferMap) {
	page.hashmap.Store(&m)
	v2.TransferPageRowHistogram.Observe(float64(len(m)))
}

// TrainDetached clones the transfer map so the page owns stable memory even if
// the source map was backed by a pooled slab that may be recycled later.
func (page *TransferHashPage) TrainDetached(m api.TransferMap) {
	owned := append(api.TransferMap(nil), m...)
	page.Train(owned)
}

func (page *TransferHashPage) Transfer(from uint32) (dest types.Rowid, ok bool) {
	m := page.hashmap.Load()
	if m == nil {
		diskStart := time.Now()
		m = page.loadTable()
		diskDuration := time.Since(diskStart)
		v2.TransferDiskLatencyHistogram.Observe(diskDuration.Seconds())
	}
	v2.TransferPageTotalHitHistogram.Observe(1)

	memStart := time.Now()
	if m == nil || uint32(len(*m)) <= from {
		memDuration := time.Since(memStart)
		v2.TransferMemLatencyHistogram.Observe(memDuration.Seconds())
		return
	}
	data := (*m)[from]
	if data.ObjIdx != api.NoTransfer {
		ok = true
		objID := page.objects[data.ObjIdx]
		dest = objectio.NewRowIDWithObjectIDBlkNumAndRowID(*objID, data.BlkIdx, data.RowIdx)
	}
	memDuration := time.Since(memStart)
	v2.TransferMemLatencyHistogram.Observe(memDuration.Seconds())
	return
}

// Marshal serializes non-deleted entries into a pooled bytes.Buffer.
// The caller MUST pass the returned buffer to ReleaseMarshalBufs
// (or transferMarshalBufPool.Put) after buf.Bytes() is no longer
// referenced.  Returns nil when there are no entries to serialize.
func (page *TransferHashPage) Marshal() *bytes.Buffer {
	m := page.hashmap.Load()
	if m == nil {
		panic("empty hashmap")
	}

	// Count non-deleted entries to size the buffer precisely.
	var size uint64
	for _, v := range *m {
		if v.ObjIdx != api.NoTransfer {
			size++
		}
	}
	if size == 0 {
		return nil
	}
	marshalSize := 8 + size*(4+1+2+4)
	b := transferMarshalBufPool.Get().(*bytes.Buffer)
	b.Reset()
	if b.Cap() < int(marshalSize) {
		b.Grow(int(marshalSize))
	}
	b.Write(types.EncodeUint64(&size))
	for k, v := range *m {
		if v.ObjIdx == api.NoTransfer {
			continue
		}
		k32 := uint32(k)
		b.Write(types.EncodeUint32(&k32))
		b.Write(types.EncodeUint8(&v.ObjIdx))
		b.Write(types.EncodeUint16(&v.BlkIdx))
		b.Write(types.EncodeUint32(&v.RowIdx))
	}
	return b
}

// ReleaseMarshalBufs returns pooled bytes.Buffers obtained from Marshal
// back to the pool.  Call after the data slices are no longer referenced
// (e.g. after fs.Write completes).
func ReleaseMarshalBufs(bufs []*bytes.Buffer) {
	for _, b := range bufs {
		transferMarshalBufPool.Put(b)
	}
}

func (page *TransferHashPage) Unmarshal(data []byte) (*api.TransferMap, error) {
	if len(data) == 0 {
		empty := make(api.TransferMap, 0)
		return &empty, nil
	}
	b := bytes.NewBuffer(data)
	size := types.DecodeUint64(b.Next(8))
	// Read all entries to find the maximum row key; the slice must cover 0..maxKey.
	type entry struct {
		k uint32
		v api.TransferDestPos
	}
	entries := make([]entry, 0, size)
	maxKey := uint32(0)
	for b.Len() != 0 {
		k := types.DecodeUint32(b.Next(4))
		vO := types.DecodeUint8(b.Next(1))
		vB := types.DecodeUint16(b.Next(2))
		vR := types.DecodeUint32(b.Next(4))
		entries = append(entries, entry{k, api.TransferDestPos{ObjIdx: vO, BlkIdx: vB, RowIdx: vR}})
		if k > maxKey {
			maxKey = k
		}
	}
	transferMap := make(api.TransferMap, maxKey+1)
	for i := range transferMap {
		transferMap[i].ObjIdx = api.NoTransfer
	}
	for _, e := range entries {
		transferMap[e.k] = e.v
	}
	return &transferMap, nil
}

func (page *TransferHashPage) SetPath(path Path) {
	file := &persistedTransferFile{fs: page.fs, name: path.Name}
	page.setPath(path, file)
	file.seal()
}

func (page *TransferHashPage) setPath(path Path, file *persistedTransferFile) {
	page.pathMu.Lock()
	defer page.pathMu.Unlock()
	if page.pathClosed {
		return
	}
	file.retain()
	page.path = path
	page.pathFile = file
}

func (page *TransferHashPage) getPath() Path {
	page.pathMu.Lock()
	defer page.pathMu.Unlock()
	return page.path
}

func (page *TransferHashPage) loadTable() *api.TransferMap {
	path := page.getPath()
	if path.Name == "" {
		return nil
	}

	name, offset, size := path.Name, path.Offset, path.Size

	ioVector := fileservice.IOVector{
		FilePath: name,
		Entries:  make([]fileservice.IOEntry, 0),
	}

	entry := fileservice.IOEntry{
		Offset: offset,
		Size:   size,
	}
	ioVector.Entries = append(ioVector.Entries, entry)
	m := page.hashmap.Load()
	if m != nil {
		return m
	}
	ctx := context.Background()
	ctx, cancel := context.WithTimeoutCause(ctx, 5*time.Second, moerr.CauseLoadTable)
	defer cancel()
	err := page.fs.Read(ctx, &ioVector)
	if err != nil {
		err = moerr.AttachCause(ctx, err)
		logutil.Errorf("[TransferPage] read persist table %v: %v", path.Name, err)
		return nil
	}
	defer ioVector.Release()

	m = page.hashmap.Load()
	if m != nil {
		return m
	}
	m, err = page.Unmarshal(ioVector.Entries[0].Data)
	if err != nil {
		return nil
	}
	now := time.Now()
	page.bornTS.Store(&now)
	page.hashmap.Store(m)
	logutil.Infof("[TransferPage] load transfer page %v", page.String())
	v2.TaskMergeTransferPageLengthGauge.Add(float64(page.Length()))
	return m
}

func (page *TransferHashPage) ClearPersistTable() {
	page.pathMu.Lock()
	if page.pathClosed {
		page.pathMu.Unlock()
		return
	}
	page.pathClosed = true
	file := page.pathFile
	page.path = Path{}
	page.pathFile = nil
	page.pathMu.Unlock()
	if file != nil {
		file.release()
	}
}

func (file *persistedTransferFile) retain() {
	file.mu.Lock()
	defer file.mu.Unlock()
	if file.sealed || file.deleted {
		panic("cannot retain sealed transfer file")
	}
	file.refs.Retain()
}

func (file *persistedTransferFile) release() {
	if file.dropRef() {
		file.delete()
	}
}

// dropRef reports whether the caller must delete the file.
func (file *persistedTransferFile) dropRef() bool {
	file.mu.Lock()
	defer file.mu.Unlock()
	if !file.refs.Release() || !file.sealed || file.deleted {
		return false
	}
	file.deleted = true
	return true
}

func (file *persistedTransferFile) seal() {
	file.mu.Lock()
	if file.sealed {
		file.mu.Unlock()
		panic("transfer file publication already sealed")
	}
	file.sealed = true
	deleteFile := file.refs == 0 && !file.deleted
	if deleteFile {
		file.deleted = true
	}
	file.mu.Unlock()
	if deleteFile {
		file.delete()
	}
}

func (file *persistedTransferFile) delete() {
	if file.name == "" {
		return
	}
	ctx := context.Background()
	ctx, cancel := context.WithTimeoutCause(ctx, 5*time.Second, moerr.CauseClearPersistTable)
	defer cancel()
	err := file.fs.Delete(ctx, file.name)
	if err != nil {
		err = moerr.AttachCause(ctx, err)
		logutil.Errorf("[TransferPage] clear transfer table %v: %v", file.name, err)
	}
}

func (page *TransferHashPage) IsPersist() bool {
	return page.hashmap.Load() == nil
}

func InitTransferPageIO() *fileservice.IOVector {
	return &fileservice.IOVector{
		FilePath: GetTransferFileName(),
	}
}

func AddTransferPage(page *TransferHashPage, ioVector *fileservice.IOVector, bufs *[]*bytes.Buffer) error {
	buf := page.Marshal()
	var data []byte
	if buf != nil {
		data = buf.Bytes()
		*bufs = append(*bufs, buf)
	}
	le := len(ioVector.Entries)
	offset := int64(0)
	if le > 0 {
		offset = ioVector.Entries[le-1].Offset +
			ioVector.Entries[le-1].Size
	}
	ioEntry := fileservice.IOEntry{
		Offset: offset,
		Size:   int64(len(data)),
		Data:   data,
	}
	ioVector.Entries = append(ioVector.Entries, ioEntry)

	return nil
}

const (
	transferPageWriteMaxRetry = 3
	// Safe for shift-based backoff: 100ms << 0, 100ms << 1 (200ms).
	// Do not increase transferPageWriteMaxRetry without capping the shift.
	transferPageWriteBaseWait = 100 * time.Millisecond
)

func WriteTransferPage(ctx context.Context, fs fileservice.FileService, pages []*TransferHashPage, ioVector fileservice.IOVector, bufs []*bytes.Buffer) error {
	var err error
	for attempt := range transferPageWriteMaxRetry {
		writeCtx, cancel := context.WithTimeoutCause(ctx, 5*time.Second, moerr.CauseWriteTransferPage)
		err = fs.Write(writeCtx, ioVector)
		cancel()
		if err == nil {
			if attempt > 0 {
				v2.TransferPageWriteRetrySucceededCounter.Add(float64(attempt))
			}
			ReleaseMarshalBufs(bufs)
			publishTransferPagePaths(fs, pages, ioVector)
			return nil
		}
		// FileAlreadyExists means a prior attempt actually persisted the file
		// (e.g. Rename succeeded but syncDir failed). Treat as success.
		if moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
			if attempt > 0 {
				v2.TransferPageWriteRetrySucceededCounter.Add(float64(attempt))
			}
			ReleaseMarshalBufs(bufs)
			publishTransferPagePaths(fs, pages, ioVector)
			return nil
		}
		logutil.Warnf("[TransferPage] write transfer page error (attempt %d/%d), page count %d: %v",
			attempt+1, transferPageWriteMaxRetry, len(pages), err)
		if attempt < transferPageWriteMaxRetry-1 {
			select {
			case <-ctx.Done():
				ReleaseMarshalBufs(bufs)
				return ctx.Err()
			case <-time.After(transferPageWriteBaseWait << attempt):
			}
		}
	}
	ReleaseMarshalBufs(bufs)
	v2.TransferPageWriteRetryExhaustedCounter.Inc()
	logutil.Errorf("[TransferPage] write transfer page failed after %d retries, page count %d",
		transferPageWriteMaxRetry, len(pages))
	return err
}

func publishTransferPagePaths(fs fileservice.FileService, pages []*TransferHashPage, ioVector fileservice.IOVector) {
	file := &persistedTransferFile{fs: fs, name: ioVector.FilePath}
	for i, page := range pages {
		page.setPath(Path{
			Name:   ioVector.FilePath,
			Offset: ioVector.Entries[i].Offset,
			Size:   ioVector.Entries[i].Size,
		}, file)
	}
	file.seal()
}
