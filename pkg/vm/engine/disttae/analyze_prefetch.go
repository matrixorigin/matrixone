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

package disttae

import (
	"context"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

// Queue only the physical extents of selected blocks/columns. The shared
// FileService scheduler merges touching ranges, prefetches concurrently, and
// owns the disk/memory admission. Reads keep the exact policy, so a dropped
// prefetch never falls back to downloading a whole object.
func prefetchAnalyzeBlocks(ctx context.Context, fs fileservice.FileService, prefetcher fileservice.ObjectPrefetcher, scan *fileservice.PrefetchScan, selected []analyzeSelectedRange, states []analyzeColumnState) {
	for first := 0; first < len(selected) && ctx.Err() == nil; {
		block := &selected[first].block
		if block.IsMemBlk() {
			first++
			continue
		}
		last := first + 1
		for last < len(selected) && !selected[last].block.IsMemBlk() && selected[last].block.BlockID.Object().EQ(block.BlockID.Object()) {
			last++
		}
		loc := block.MetaLocation()
		meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
		if err == nil {
			if data, ok := meta.DataMeta(); ok {
				ranges, size := analyzePrefetchRanges(data, selected[first:last], states)
				if size > 0 {
					// Advisory only: the ordinary reader handles a missing or
					// failed prefetch and preserves visibility and error semantics.
					_ = prefetcher.PrefetchObject(ctx, fileservice.ObjectPrefetch{
						FilePath: loc.Name().String(), Size: size, Ranges: ranges,
						Reads: last - first, Blocks: int(data.BlockCount()),
						Due: time.Now().UnixNano(), Scan: scan,
					})
				}
			}
		}
		first = last
	}
}

func analyzePrefetchRanges(meta objectio.ObjectDataMeta, selected []analyzeSelectedRange, states []analyzeColumnState) ([]fileservice.PrefetchRange, int64) {
	var ranges []fileservice.PrefetchRange
	var size int64
	start := uint32(meta.BlockHeader().StartID())
	for _, selectedRange := range selected {
		id := uint32(selectedRange.block.MetaLocation().ID())
		if id < start || id-start >= meta.BlockCount() {
			continue
		}
		block := meta.GetBlockMeta(id)
		for _, state := range states {
			seq := state.seqnum
			if seq > block.GetMaxSeqnum() || seq >= block.GetMetaColumnCount() {
				continue
			}
			column := block.ColumnMeta(seq)
			if column.DataType() == 0 {
				continue
			}
			ext := column.Location()
			if ext.Length() > 0 {
				ranges = append(ranges, fileservice.PrefetchRange{Offset: int64(ext.Offset()), Size: int64(ext.Length())})
				size += int64(ext.Length())
			}
		}
	}
	return ranges, size
}
