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
		data, releaseData, lease := entries[idx].CachedData, entries[idx].releaseData, entries[idx].decodeLease
		if data != nil {
			data.Release()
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
		if release := entry.releaseData; entry.done && release != nil {
			// A retry must not reuse aliases to the released buffer.
			entry.releaseData = nil
			entry.Data = nil
			if entry.ReadCloserForRead != nil {
				*entry.ReadCloserForRead = nil
			}
			release()
		}
		entry.decodeLease.release()
		entry.decodeLease = nil
		entry.done = false
		entry.fromCache = nil
	}
}

func (i *IOVector) readRange(allowFullFile bool) (start, end *int64, fullFile bool) {
	if allowFullFile && i.Policy.CacheFullFile() && !i.Policy.Any(SkipDiskCache) {
		return ptrTo[int64](0), nil, true
	}
	start, end = i.readMinimalRange()
	return start, end, false
}

func (i *IOVector) readMinimalRange() (*int64, *int64) {
	start, end := int64(math.MaxInt64), int64(0)
	var toEOF bool
	for idx := range i.Entries {
		e := &i.Entries[idx]
		if e.done {
			continue
		}
		start = min(start, e.Offset)
		if e.Size < 0 {
			toEOF = true
		} else {
			end = max(end, e.Offset+e.Size)
		}
	}
	if toEOF {
		return &start, nil
	}
	return &start, &end
}

// Only a large, bounded window needs a second pass over requested sizes.
func (i *IOVector) expensiveReadSpan(start, end *int64) (requested int64, expensive bool) {
	if len(i.Entries) < 2 || end == nil || *start < 0 || *end-*start <= minExpensiveRangeReadSpan {
		return 0, false
	}
	for idx := range i.Entries {
		e := &i.Entries[idx]
		if e.done {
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
