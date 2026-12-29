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

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"
)

const (
	minExpensiveRangeReadSpan        = int64(8 << 20)
	maxMinimalRangeReadAmplification = int64(8)
)

// streams reports whether the entry writes its bytes to its caller.
func (i *IOEntry) streams() bool {
	return i.WriterForRead != nil || i.ReadCloserForRead != nil
}

// streamsOnly reports whether the entry takes its bytes only as a ReadCloserForRead.
func (i *IOEntry) streamsOnly() bool {
	return i.ReadCloserForRead != nil && i.WriterForRead == nil && i.ToCacheData.Decode == nil
}

// ranged reports whether the entry is not done and reads a known positive size.
func (i *IOEntry) ranged() bool {
	return !i.done && i.Size > 0
}

// streams reports whether an entry not done streams.
func (i *IOVector) streams() bool {
	for j := range i.Entries {
		if e := &i.Entries[j]; !e.done && e.streams() {
			return true
		}
	}
	return false
}

// Local backends transfer streams to the caller only after the whole read,
// including deferred cache updates, succeeds. S3 performs the same cleanup
// inside its stream admission and shutdown accounting.
func readWithStreamCleanup(ctx context.Context, vector *IOVector, read func(context.Context, *IOVector) error) (err error) {
	if !clearStreams(vector) {
		return read(ctx, vector)
	}
	returned := false
	defer func() {
		if !returned || err != nil {
			closeStreams(vector)
		}
	}()
	err = read(ctx, vector)
	returned = true
	return err
}

// clearStreams empties the stream slots of the entries of vector, so a stream an entry
// holds afterwards is one the read gave it. A stream a slot held before is not closed.
func clearStreams(vector *IOVector) (hasStreams bool) {
	for i := range vector.Entries {
		if r := vector.Entries[i].ReadCloserForRead; r != nil {
			*r = nil
			hasStreams = true
		}
	}
	return hasStreams
}

// closeStreams closes the streams the read gave the entries of vector, clears them, and
// releases the entry buffers they read or leaves them to the streams that hold them.
func closeStreams(vector *IOVector) {
	for i := range vector.Entries {
		e := &vector.Entries[i]
		r := e.ReadCloserForRead
		if r == nil || *r == nil {
			continue
		}
		_ = (*r).Close()
		*r = nil
		if e.releaseData != nil {
			e.releaseData()
			e.releaseData = nil
		}
		e.Data = nil
	}
}

// maxPooledEntries bounds the entry slices that the pool keeps, about 300 bytes
// per entry. A read of more columns allocates its own slice.
const maxPooledEntries = 64

// ioEntryBox is an entry slice of a block read, kept between two reads.
// gen changes whenever the slice changes hands, so that a copy of a vector
// that has given it back cannot give it back again. It is atomic because such a
// copy may look at it while another reader already has the slice. A vector and its
// copies must still be released by one goroutine, or one after the other.
type ioEntryBox struct {
	entries []IOEntry
	gen     atomic.Uint64
}

var ioEntryPool sync.Pool

// UsePooledEntries sets Entries to an empty slice with room for exactly n
// entries, from the pool if it has one that is large enough. The owner calls
// RecycleEntries when the vector has been released and nothing reads its
// entries any more; without that call the slice is ordinary garbage.
func (i *IOVector) UsePooledEntries(n int) {
	if n > maxPooledEntries {
		i.entryBox, i.Entries = nil, make([]IOEntry, 0, n)
		return
	}
	box, _ := ioEntryPool.Get().(*ioEntryBox)
	if box == nil || cap(box.entries) < n {
		box = &ioEntryBox{entries: make([]IOEntry, 0, n)}
	}
	i.takeEntries(box, n)
}

// takeEntries makes the vector the owner of box, with room for n entries.
func (i *IOVector) takeEntries(box *ioEntryBox, n int) {
	gen := box.gen.Add(1)
	// The capacity ends at n, so this read cannot write behind it, and
	// RecycleEntries has only n entries to clear.
	i.entryBox, i.entryGen, i.entryCap, i.Entries = box, gen, n, box.entries[:0:n]
}

// ownsEntries reports whether Entries is still this vector's: false for a copy
// of a vector whose pooled entry slice has been given back since, by the
// original or by another copy.
func (i *IOVector) ownsEntries() bool {
	return i.entryBox == nil || i.entryBox.gen.Load() == i.entryGen
}

// RecycleEntries gives a pooled entry slice back, cleared. The vector has no
// entries afterwards. It releases nothing that the entries hold: call Release
// first, or keep copies of the entries. It does nothing for other vectors, and
// nothing the second time, also through a copy of the vector.
func (i *IOVector) RecycleEntries() {
	box := i.entryBox
	if box == nil {
		return
	}
	i.entryBox, i.Entries = nil, nil
	if !box.gen.CompareAndSwap(i.entryGen, i.entryGen+1) {
		return
	}
	used := box.entries[:i.entryCap]
	if poisonRecycledEntries {
		// Test build: no other read ever gets this slice.
		for idx := range used {
			used[idx] = poisonedEntry()
		}
		return
	}
	clear(used)
	ioEntryPool.Put(box)
}

func (i *IOVector) allDone() bool {
	for idx := range i.Entries {
		if !i.Entries[idx].done {
			return false
		}
	}
	return true
}

func (i *IOVector) Release() {
	if !i.ownsEntries() {
		// A copy of a vector that already gave its pooled entries back: they
		// are another read's now, and what they held has been released.
		i.Entries = nil
		return
	}
	entries := i.Entries
	for idx := range entries {
		// Snapshot the owned resources, not the entire IOEntry. In particular,
		// none of the read/converter inputs are needed on this hot release path.
		entry := &entries[idx]
		data, releaseCachedData, releaseData, lease := entry.CachedData, entry.releaseCachedData, entry.releaseData, entry.decodeLease
		entry.dataReset = keepData
		entry.resolvedReadToEnd = false
		if data != nil {
			data.Release()
		}
		if releaseCachedData != nil {
			releaseCachedData()
		}
		if releaseData != nil {
			releaseData()
		}
		lease.release()
	}
}

func (i *IOVector) ReleaseReadResultOnError() {
	for idx := range i.Entries {
		entry := &i.Entries[idx]
		if entry.CachedData != nil {
			entry.CachedData.Release()
			entry.CachedData = nil
		}
		if entry.releaseCachedData != nil {
			entry.releaseCachedData()
			entry.releaseCachedData = nil
		}
		if entry.resolvedReadToEnd {
			entry.Size = -1
			entry.resolvedReadToEnd = false
		}
		if entry.done && entry.releaseData != nil {
			entry.releaseData()
			entry.releaseData = nil
			entry.Data = nil
			if entry.ReadCloserForRead != nil {
				*entry.ReadCloserForRead = nil
			}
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
		entry.inPrefetchRange = false
		entry.reusedRange = false
	}
}

// ReleaseReadBuffers drops raw inputs after all cache updates complete. Only
// independently converted entries qualify: streams and unconverted data retain
// their normal IOVector ownership. Cached results and sharing leases stay alive.
func (i *IOVector) ReleaseReadBuffers() {
	for idx := range i.Entries {
		e := &i.Entries[idx]
		if e.CachedData == nil || e.ToCacheData.Decode == nil || e.streams() {
			continue
		}
		if e.releaseData != nil {
			e.releaseData()
			e.releaseData = nil
		}
		e.Data = nil
		e.dataReset = keepData
	}
}

func (i *IOVector) readRange() (min *int64, max *int64, readFull bool) {
	readFull = i.Policy.wholeRead() &&
		!i.Policy.Any(SkipDiskCache)

	if readFull {
		// full range
		min = ptrTo[int64](0)
		max = (*int64)(nil)

	} else {
		// minimal range
		min, max = i.readMinimalRange()
	}

	return
}

func (i *IOVector) readMinimalRange() (*int64, *int64) {
	minOffset := int64(math.MaxInt)
	maxOffset := int64(0)
	readToEnd := false
	for pos := range i.Entries {
		entry := &i.Entries[pos]
		if entry.done {
			continue
		}
		minOffset = min(minOffset, entry.Offset)
		if entry.Size < 0 || entry.readAtMost && entry.Offset > math.MaxInt64-entry.Size {
			readToEnd = true
		}
		if !readToEnd {
			maxOffset = max(maxOffset, entry.Offset+entry.Size)
		}
	}
	if readToEnd {
		return &minOffset, nil
	}
	return &minOffset, &maxOffset
}

// sparse reports whether the range from the least offset to the greatest end of the
// entries not done holds bytes no such entry covers. An entry read to the end of the
// object covers every byte from its offset.
func (i *IOVector) sparse() bool {
	var spans []PrefetchRange
	for _, e := range i.Entries {
		switch {
		case e.done || e.Offset < 0:
		case e.Size > 0:
			spans = append(spans, PrefetchRange{Offset: e.Offset, Size: e.Size})
		case e.Size < 0:
			spans = append(spans, PrefetchRange{Offset: e.Offset, Size: math.MaxInt64 - e.Offset})
		}
	}
	if len(spans) < 2 {
		return false
	}
	slices.SortFunc(spans, func(a, b PrefetchRange) int { return cmp.Compare(a.Offset, b.Offset) })
	end := spans[0].Offset + spans[0].Size
	for _, r := range spans[1:] {
		if r.Offset > end {
			return true
		}
		end = max(end, r.Offset+r.Size)
	}
	return false
}

// hasDistinctPrefetchBounds reports whether the unfinished entries span more than one
// PrefetchBounds value (for example, touching boundary blocks of two different columns),
// so a BoundedColumnPrefetch read can split them per entry instead of losing per-column
// bounded tiling.
func (i *IOVector) hasDistinctPrefetchBounds() bool {
	var first PrefetchRange
	seen := false
	for _, e := range i.Entries {
		if e.done {
			continue
		}
		if !seen {
			first = e.PrefetchBounds
			seen = true
			continue
		}
		if e.PrefetchBounds != first {
			return true
		}
	}
	return false
}

// expensiveMinimalRangeRead reports whether collapsing the unfinished entries
// into one range would fetch substantially more data than the caller requested.
// Unknown or invalid ranges keep the existing fallback behavior.
func (i *IOVector) expensiveMinimalRangeRead() (logicalBytes, spanBytes int64, expensive bool) {
	minOffset := int64(math.MaxInt64)
	maxEnd := int64(0)
	n := 0
	for _, entry := range i.Entries {
		if entry.done {
			continue
		}
		if entry.Offset < 0 || entry.Size <= 0 || entry.Offset > math.MaxInt64-entry.Size {
			return 0, 0, false
		}
		if logicalBytes > math.MaxInt64-entry.Size {
			return 0, 0, false
		}
		n++
		logicalBytes += entry.Size
		minOffset = min(minOffset, entry.Offset)
		maxEnd = max(maxEnd, entry.Offset+entry.Size)
	}
	if n < 2 || minOffset == math.MaxInt64 || maxEnd < minOffset {
		return logicalBytes, 0, false
	}
	spanBytes = maxEnd - minOffset
	if spanBytes <= minExpensiveRangeReadSpan ||
		logicalBytes > math.MaxInt64/maxMinimalRangeReadAmplification {
		return logicalBytes, spanBytes, false
	}
	return logicalBytes, spanBytes,
		spanBytes > logicalBytes*maxMinimalRangeReadAmplification
}

// shouldSplitSparseRead uses the computed envelope to reject ordinary dense
// reads before inspecting the unfinished entries.
func (i *IOVector) shouldSplitSparseRead(min, max *int64) bool {
	if len(i.Entries) < 2 || max == nil || *min < 0 || *max <= *min ||
		*max-*min <= minExpensiveRangeReadSpan {
		return false
	}

	// By default, cap sparse reads at four requests. A block-at-a-time
	// merge revisits the same gaps for every block of a column-major object.
	// Allow more requests there only at the same minimum span per request
	// as a four-entry split. The amplification check below still applies.
	const defaultMaxRequests = 4
	maxRequests := int64(defaultMaxRequests)
	if i.Policy.Any(SplitExpensiveRanges) {
		maxRequests = (*max - *min) / (minExpensiveRangeReadSpan / defaultMaxRequests)
	}
	var previousOffset int64
	misses := 0
	for pos := range i.Entries {
		entry := &i.Entries[pos]
		if entry.done {
			continue
		}
		if int64(misses) == maxRequests || (misses > 0 && entry.Offset < previousOffset) {
			return false
		}
		previousOffset = entry.Offset
		misses++
	}
	if misses < 2 {
		return false
	}
	_, _, expensive := i.expensiveMinimalRangeRead()
	return expensive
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

func (i *IOVector) restrictAtMostRead() func() {
	for _, e := range i.Entries {
		if e.readAtMost {
			policy := i.Policy
			i.Policy |= SkipDiskCache | SkipFullFilePreloads
			return func() { i.Policy = policy }
		}
	}
	return nil
}
