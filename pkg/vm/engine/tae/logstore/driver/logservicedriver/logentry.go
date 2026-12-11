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

package logservicedriver

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/intervals"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver/entry"
	"go.uber.org/zap"
)

type CmdType uint8

const (
	Cmd_Invalid CmdType = iota
	Cmd_Normal
	Cmd_SkipDSN
)

type SkipCmdVersion uint16

const (
	// SkipCmdVersionLegacy identifies V2 skip commands written before the
	// DSN/PSN pair sorter was fixed. Their DSNs are valid, but their PSNs may
	// have been permuted independently. The individual pairs are unreliable,
	// while the DSN and PSN sets remain valid.
	SkipCmdVersionLegacy SkipCmdVersion = iota
	// SkipCmdVersionDSNPSN identifies skip commands whose sorted DSN and PSN
	// arrays preserve the original pairs.
	SkipCmdVersionDSNPSN
)

var emptyLogEntry = make([]byte, EmptyLogEntrySize)
var logEntryBuffer = make([]byte, EmptyLogEntrySize)
var skipCmdBuffer = make([]byte, EmptyLogEntrySize)

const (
	TypeSize          = 2
	VersionSize       = 2
	CmdTypeSize       = 2
	ReservedSize      = 32
	EntryCountSize    = 4
	EntryStartDSNSize = 8
	EntrySafeDSNSize  = 8
	FooterOffsetSize  = 4

	OneEntryFooterSize = 8

	TypeOffset          = 0
	VersionOffset       = TypeOffset + TypeSize
	CmdTypeOffset       = VersionOffset + VersionSize
	ReservedOffset      = CmdTypeOffset + CmdTypeSize
	EntryCountOffset    = ReservedOffset + ReservedSize
	EntryStartDSNOffset = EntryCountOffset + EntryCountSize
	EntrySafeDSNOffset  = EntryStartDSNOffset + EntryStartDSNSize
	FooterOffsetOffset  = EntrySafeDSNOffset + EntrySafeDSNSize

	EmptyLogEntrySize = FooterOffsetOffset + FooterOffsetSize
)

func init() {
	e := LogEntry(logEntryBuffer)
	e.SetHeader(IOET_WALRecord, IOET_WALRecord_CurrVer, uint16(Cmd_Normal))
	e = LogEntry(skipCmdBuffer)
	e.SetHeader(IOET_WALRecord, IOET_WALRecord_CurrVer, uint16(Cmd_SkipDSN))
	e.SetSkipCmdVersion(SkipCmdVersionDSNPSN)
}

type LogEntryWriter struct {
	mu          sync.Mutex
	Entry       LogEntry
	Footer      LogEntryFooter
	buf         bytes.Buffer
	entries     []*entry.Entry
	encodedSize int64
}

func NewLogEntryWriter() *LogEntryWriter {
	w := &LogEntryWriter{
		Entry:  NewLogEntry(),
		Footer: make([]byte, 0),
	}
	copy(w.Entry, logEntryBuffer)
	return w
}

func (w *LogEntryWriter) Reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.resetLocked()
}

func (w *LogEntryWriter) resetLocked() {
	if w.Entry.Capacity() >= int(mpool.MB)*2 {
		w.Entry = NewLogEntry()
	} else {
		w.Entry.Reset()
	}
	copy(w.Entry, logEntryBuffer)
	if len(w.Footer) >= int(mpool.MB)*2 {
		w.Footer = make([]byte, 0)
	} else {
		w.Footer.Reset()
	}
	if w.buf.Cap() >= int(mpool.MB)*2 {
		w.buf = bytes.Buffer{}
	} else {
		w.buf.Reset()
	}
	w.encodedSize = 0
	w.notifyDoneLocked(nil)
}

func (w *LogEntryWriter) NotifyDone(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.notifyDoneLocked(err)
}

func (w *LogEntryWriter) notifyDoneLocked(err error) {
	for i := 0; i < len(w.entries); i++ {
		w.entries[i].DoneWithErr(err)
		w.entries[i] = nil
	}
	w.entries = w.entries[:0]
}

func (w *LogEntryWriter) Close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.Entry = nil
	w.Footer = nil
	w.buf.Reset()
	w.notifyDoneLocked(nil)
	w.entries = nil
}

func (w *LogEntryWriter) Size() int {
	return w.Entry.Size() + w.Footer.Size()
}

func (w *LogEntryWriter) PendingEncodedSize() int64 {
	return w.encodedSize
}

func (w *LogEntryWriter) Capacity() int {
	return w.Entry.Capacity() + cap(w.Footer)
}

func (w *LogEntryWriter) Append(buf []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.appendLocked(buf)
}

func (w *LogEntryWriter) appendLocked(buf []byte) {
	offset, length := w.Entry.AppendEntry(buf)
	w.Footer.AppendEntry(offset, length)
}

func (w *LogEntryWriter) SetSafeDSN(dsn uint64) {
	w.Entry.SetSafeDSN(dsn)
}

func (w *LogEntryWriter) AppendEntry(entry *entry.Entry) (err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.appendEntryLocked(entry)
}

func (w *LogEntryWriter) appendEntryLocked(entry *entry.Entry) (err error) {
	if err = entry.Prepare(); err != nil {
		return err
	}
	if len(w.entries) == 0 {
		w.Entry.SetStartDSN(entry.DSN)
	}
	w.entries = append(w.entries, entry)
	// Include the driver DSN and per-entry footer in the wire size.
	w.encodedSize += int64(entry.GetSize() + OneEntryFooterSize)

	return
}

func (w *LogEntryWriter) SetStartDSN(dsn uint64) {
	w.Entry.SetStartDSN(dsn)
}

func (w *LogEntryWriter) Finish() (LogEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.entries {
		w.buf.Reset()
		if _, err := e.WriteTo(&w.buf); err != nil {
			return nil, err
		}

		eBuf := w.buf.Bytes()
		w.appendLocked(eBuf)
	}

	w.Entry.SetFooter(w.Footer)
	return w.Entry, nil
}

func (w *LogEntryWriter) IsFinished() bool {
	return w.Entry.GetFooterOffset() != 0 && w.Entry.GetCmdType() != uint16(Cmd_Invalid)
}

type LogEntryFooter []byte
type LogEntry []byte

func NewLogEntry() LogEntry {
	return make([]byte, EmptyLogEntrySize)
}

func (footer LogEntryFooter) Size() int {
	return len(footer[:])
}

func (footer LogEntryFooter) String() string {
	var buf bytes.Buffer
	cnt := footer.GetEntryCount()
	buf.WriteString(fmt.Sprintf("Footer[%d](", cnt))
	for i := uint32(0); i < cnt; i++ {
		offset, length := footer.GetEntry(int(i))
		buf.WriteString(fmt.Sprintf("%d,%d;", offset, length))
	}
	buf.WriteString(")")
	return buf.String()
}

func (footer LogEntryFooter) ShortString() string {
	return fmt.Sprintf("Footer[%d]", footer.GetEntryCount())
}

func (footer *LogEntryFooter) Reset() {
	*footer = (*footer)[:0]
}

func (footer *LogEntryFooter) AppendEntry(offset, length uint32) {
	*footer = append(*footer, types.EncodeUint32(&offset)...)
	*footer = append(*footer, types.EncodeUint32(&length)...)
}

func (footer LogEntryFooter) GetEntryCount() uint32 {
	return uint32(len(footer) / OneEntryFooterSize)
}

func (footer LogEntryFooter) GetEntry(i int) (offset, length uint32) {
	offset = types.DecodeUint32(footer[i*OneEntryFooterSize:])
	length = types.DecodeUint32(footer[i*OneEntryFooterSize+4:])
	return
}

func (e LogEntry) Desc() string {
	return fmt.Sprintf(
		"LogEntry[%d:%d][Cnt=%d][Cmd=%d][Size=%d]",
		e.GetStartDSN(),
		e.GetSafeDSN(),
		e.GetEntryCount(),
		e.GetCmdType(),
		e.Size(),
	)
}

func (e LogEntry) String() string {
	safe := e.GetSafeDSN()
	dsn := e.GetStartDSN()
	return fmt.Sprintf(
		"LogEntry[%d:%d][%d:%d][%s]",
		e.GetType(),
		e.GetVersion(),
		safe,
		dsn,
		e.GetFooter().String(),
	)
}

func (e LogEntry) GetType() uint16 {
	return types.DecodeUint16(e[TypeOffset:])
}

func (e LogEntry) GetVersion() uint16 {
	return types.DecodeUint16(e[VersionOffset:])
}

func (e LogEntry) GetCmdType() uint16 {
	return types.DecodeUint16(e[CmdTypeOffset:])
}

func (e LogEntry) GetSkipCmdVersion() SkipCmdVersion {
	return SkipCmdVersion(types.DecodeUint16(e[ReservedOffset:]))
}

func (e LogEntry) GetFooter() LogEntryFooter {
	footerOffset := e.GetFooterOffset()
	if footerOffset == 0 {
		return nil
	}
	return LogEntryFooter(e[footerOffset:])
}

func (e LogEntry) GetEntry(i int) []byte {
	footer := e.GetFooter()
	offset, length := footer.GetEntry(i)
	return e[offset : offset+length]
}

func (e LogEntry) GetFooterOffset() uint32 {
	return types.DecodeUint32(e[FooterOffsetOffset:])
}

func (e LogEntry) GetEntryCount() uint32 {
	return types.DecodeUint32(e[EntryCountOffset:])
}

func (e LogEntry) GetStartDSN() uint64 {
	return types.DecodeUint64(e[EntryStartDSNOffset:])
}

func (e LogEntry) GetSafeDSN() uint64 {
	return types.DecodeUint64(e[EntrySafeDSNOffset:])
}

func (e LogEntry) DSNRange() intervals.ClosedInterval {
	return intervals.ClosedInterval{
		Start: e.GetStartDSN(),
		End:   e.GetStartDSN() + uint64(e.GetEntryCount()) - 1,
	}
}

func (e LogEntry) SetHeader(
	typ uint16,
	version uint16,
	cmdType uint16,
) {
	copy(e[TypeOffset:], types.EncodeUint16(&typ))
	copy(e[VersionOffset:], types.EncodeUint16(&version))
	copy(e[CmdTypeOffset:], types.EncodeUint16(&cmdType))
}

func (e LogEntry) SetSkipCmdVersion(version SkipCmdVersion) {
	value := uint16(version)
	copy(e[ReservedOffset:], types.EncodeUint16(&value))
}

func (e LogEntry) SetEntryCount(count uint32) {
	copy(e[EntryCountOffset:], types.EncodeUint32(&count))
}

func (e LogEntry) SetStartDSN(startDSN uint64) {
	copy(e[EntryStartDSNOffset:], types.EncodeUint64(&startDSN))
}

func (e LogEntry) SetSafeDSN(safeDSN uint64) {
	copy(e[EntrySafeDSNOffset:], types.EncodeUint64(&safeDSN))
}

func (e LogEntry) SetFooterOffset(offset uint32) {
	copy(e[FooterOffsetOffset:], types.EncodeUint32(&offset))
}

func (e *LogEntry) Reset() {
	*e = (*e)[:EmptyLogEntrySize]
	copy(*e, emptyLogEntry)
}

func (e LogEntry) Capacity() int {
	return cap(e)
}

func (e LogEntry) Size() int {
	return len(e)
}

func (e *LogEntry) SetFooter(
	footer LogEntryFooter,
) {
	filledOffset := e.GetFooterOffset()
	filledCount := e.GetEntryCount()
	if filledOffset != 0 || filledCount != 0 {
		logutil.Fatal(
			"Wal-LogEntry",
			zap.Uint32("filled-offset", filledOffset),
			zap.Uint32("filled-count", filledCount),
		)
	}
	offset := len(*e)
	*e = append(*e, footer...)
	e.SetFooterOffset(uint32(offset))
	e.SetEntryCount(uint32(footer.GetEntryCount()))
}

func (e *LogEntry) AppendEntry(buf []byte) (offset, length uint32) {
	offset = uint32(len(*e))
	length = uint32(len(buf))
	*e = append(*e, buf...)
	return
}

// PXU TODO: codec?
func (e LogEntry) ForEachEntry(
	fn func(entry *entry.Entry),
) error {
	return e.forEachEntry(context.Background(), entry.NewEmptyEntry, func(en *entry.Entry) error {
		fn(en)
		return nil
	})
}

// forEachEntry transfers each decoded entry to visit, which owns it even if
// the visit fails. A failed visit stops the walk.
func (e LogEntry) forEachEntry(
	ctx context.Context,
	newEntry func() *entry.Entry,
	visit func(*entry.Entry) error,
) error {
	for i, end := 0, int(e.GetEntryCount()); i < end; i++ {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		buf := e.GetEntry(i)
		en := newEntry()
		if err := decodeLogEntry(en, buf); err != nil {
			return err
		}
		if err := visit(en); err != nil {
			return err
		}
	}
	return nil
}

func decodeLogEntry(en *entry.Entry, buf []byte) (err error) {
	decoded := false
	defer finishUntransferredEntry(en, &decoded, &err)
	_, err = en.UnmarshalBinary(buf)
	decoded = err == nil
	return err
}

var errReplayEntryUnwound = moerr.NewInternalErrorNoCtx("WAL replay unwound before transferring entry ownership")

func finishUntransferredEntry(en *entry.Entry, transferred *bool, err *error) {
	if *transferred {
		return
	}
	cause := *err
	if cause == nil {
		cause = errReplayEntryUnwound
	}
	finishReplayEntry(en, cause)
}

func finishReplayEntry(en *entry.Entry, err error) {
	en.DoneWithErr(err)
	en.Entry.Free()
}

type SkipCmd []byte

type skipCmdSorter struct {
	dsns []uint64
	psns []uint64
}

func (s skipCmdSorter) Len() int {
	return len(s.dsns)
}

func (s skipCmdSorter) Less(i, j int) bool {
	return s.dsns[i] < s.dsns[j]
}

func (s skipCmdSorter) Swap(i, j int) {
	s.dsns[i], s.dsns[j] = s.dsns[j], s.dsns[i]
	s.psns[i], s.psns[j] = s.psns[j], s.psns[i]
}

func NewSkipCmd(cnt int) SkipCmd {
	return make([]byte, 16*cnt)
}

func (s SkipCmd) GetDSNBuf() []byte {
	return s[:len(s)/2]
}

func (s SkipCmd) GetPSNBuf() []byte {
	return s[len(s)/2:]
}

func (s SkipCmd) GetDSNSlice() []uint64 {
	return types.DecodeSlice[uint64](s.GetDSNBuf())
}

func (s SkipCmd) GetPSNSlice() []uint64 {
	return types.DecodeSlice[uint64](s.GetPSNBuf())
}

func (s SkipCmd) ElementCount() int {
	return len(s) / 16
}

func (s SkipCmd) Set(i int, dsn, psn uint64) {
	dsns := s.GetDSNSlice()
	psns := s.GetPSNSlice()
	dsns[i] = dsn
	psns[i] = psn
}

func (s *SkipCmd) Reset(n int) {
	if s.ElementCount() > 1000 || n > s.ElementCount() {
		*s = make([]byte, 16*n)
		return
	}
	for i := 0; i < s.ElementCount(); i++ {
		s.Set(i, 0, 0)
	}
	*s = (*s)[:16*n]
}

func (s SkipCmd) Sort() {
	sort.Sort(skipCmdSorter{
		dsns: s.GetDSNSlice(),
		psns: s.GetPSNSlice(),
	})
}

func SkipMapToLogEntry(skipMap map[uint64]uint64) LogEntry {
	skipCmd := NewSkipCmd(len(skipMap))
	i := 0
	for dsn, psn := range skipMap {
		skipCmd.Set(i, dsn, psn)
		i++
	}
	skipCmd.Sort()
	e := NewLogEntry()
	e.SetHeader(IOET_WALRecord, IOET_WALRecord_CurrVer, uint16(Cmd_SkipDSN))
	e.SetSkipCmdVersion(SkipCmdVersionDSNPSN)
	var footer LogEntryFooter
	offset, length := e.AppendEntry(skipCmd)
	footer.AppendEntry(offset, length)
	e.SetFooter(footer)
	return e
}
