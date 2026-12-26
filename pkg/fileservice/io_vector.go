// Copyright 2022 Matrix Origin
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

package fileservice

import "math"

const (
	minExpensiveRangeReadSpan        = int64(8 << 20)
	maxMinimalRangeReadAmplification = int64(8)
)

func (i *IOVector) allDone() bool {
	for _, entry := range i.Entries {
		if !entry.done {
			return false
		}
	}
	return true
}

func (i *IOVector) Release() {
	entries := i.Entries
	for idx := range entries {
		// Snapshot the owned resources, not the entire IOEntry. In particular,
		// none of the read/converter inputs are needed on this hot release path.
		entry := &entries[idx]
		data, releaseData, lease := entry.CachedData, entry.releaseData, entry.decodeLease
		// A subsequent read may install a different caller-owned destination.
		entry.resolvedReadToEnd = false
		entry.dataReset = keepData
		entry.readResultOwned = false
		if data != nil {
			data.Release()
		}
		if releaseData != nil {
			releaseData()
		}
		lease.release()
	}
}

// ReleaseReadResultOnError discards a failed batch before retry. It closes
// owned streams still in their output slots. Close can finish a conversion,
// so it must run before the converted value is released.
func (i *IOVector) ReleaseReadResultOnError() {
	for idx := range i.Entries {
		entry := &i.Entries[idx]
		if entry.readResultOwned {
			if entry.ReadCloserForRead != nil && *entry.ReadCloserForRead != nil {
				_ = (*entry.ReadCloserForRead).Close()
				*entry.ReadCloserForRead = nil
			}
			entry.readResultOwned = false
		}
		if entry.CachedData != nil {
			entry.CachedData.Release()
			entry.CachedData = nil
		}
		if entry.resolvedReadToEnd {
			entry.Size = -1
			entry.resolvedReadToEnd = false
		}
		if release := entry.releaseData; entry.done && release != nil {
			// A retry must not reuse aliases to the released buffer.
			entry.releaseData = nil
			entry.Data = nil
			if entry.ReadCloserForRead != nil {
				*entry.ReadCloserForRead = nil
			}
			release()
		}
		// Drop borrowed extents and never retry into a released buffer.
		// A non-nil empty slice still requests raw bytes alongside CachedData.
		switch entry.dataReset {
		case discardBorrowed:
			entry.Data = nil
		case restoreRawRequest:
			entry.Data = []byte{}
		}
		entry.dataReset = keepData
		entry.decodeLease.release()
		entry.decodeLease = nil
		entry.done = false
		entry.fromCache = nil
	}
}

type readBatch struct {
	entries    []IOEntry
	start, end *int64
	hasWriters bool
	probeEOF   bool
}

// planReadBatch returns the physical bounds of the next group in caller order.
// A writer can join a bounded batch, without forcing a later large read
// before its first Write. Purely buffered reads keep their original bounds.
func planReadBatch(entries []IOEntry, bufferedOnly bool) readBatch {
	start, end := int64(math.MaxInt64), int64(0)
	count := len(entries)
	remaining := int64(rangeReadSmall)
	var toEOF, hasWriter, hasBuffer, hasDirect bool
	for idx := range entries {
		e := &entries[idx]
		if e.done {
			continue
		}
		if bufferedOnly {
			if e.streamsDirectly(len(entries)) {
				hasDirect = true
				continue
			}
			writer := e.WriterForRead != nil
			if e.Size < 0 || e.Size > remaining {
				if writer || hasWriter {
					count = idx
					break
				}
				remaining = 0
			} else {
				remaining -= e.Size
			}
			hasWriter = hasWriter || writer
			hasBuffer = hasBuffer || !writer
		}
		start = min(start, e.Offset)
		if e.Size < 0 {
			toEOF = true
		} else {
			end = max(end, e.Offset+e.Size)
		}
	}
	batch := readBatch{entries: entries[:count], start: &start, hasWriters: hasWriter}
	// A complete small object can warm the disk cache with one EOF probe.
	batch.probeEOF = batch.hasWriters && hasBuffer && !hasDirect && !toEOF && start == 0 && end > 0 && end <= rangeReadSmall
	if !toEOF {
		batch.end = &end
	}
	return batch
}

// A single writer streams directly. Small writers sharing a request can
// amortize a storage GET. Two outputs of one entry can share materialized bytes.
func (i *IOEntry) streamsDirectly(entries int) bool {
	if i.WriterForRead == nil {
		return i.ReadCloserForRead != nil
	}
	return i.Size <= 0 || i.Size > rangeReadSmall || entries == 1 && i.ReadCloserForRead == nil
}

// Only a large, bounded window needs a second pass over requested sizes.
func (b readBatch) expensiveSpan() (requested int64, expensive bool) {
	entries, start, end := b.entries, b.start, b.end
	if len(entries) < 2 || end == nil || *start < 0 || *end-*start <= minExpensiveRangeReadSpan {
		return 0, false
	}
	for idx := range entries {
		e := &entries[idx]
		if e.done || e.streamsDirectly(len(entries)) {
			continue
		}
		if e.Size <= 0 || e.Offset > math.MaxInt64-e.Size || e.Size > math.MaxInt64/maxMinimalRangeReadAmplification-requested {
			return 0, false
		}
		requested += e.Size
	}
	return requested, *end-*start > requested*maxMinimalRangeReadAmplification
}

func (i *IOVector) size() *int64 {
	if len(i.Entries) == 0 {
		return nil
	}
	var ret int64
	for _, entry := range i.Entries {
		if entry.Size < 0 {
			return nil
		}
		ret = max(ret, entry.Offset+entry.Size)
	}
	return &ret
}
