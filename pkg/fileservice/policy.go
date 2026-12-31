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

import "context"

type Policy uint64

const (
	SkipMemoryCacheReads = 1 << iota
	SkipMemoryCacheWrites
	SkipDiskCacheReads
	SkipDiskCacheWrites
	SkipFullFilePreloads
	SkipRemoteCacheReads
	SkipRemoteCacheWrites
	// NarrowRead marks a read of a small share of each object. Its reader skips
	// whole-object preloads while the disk cache evicts the whole-object files of
	// the reader's table before most of their bytes are read.
	NarrowRead
	// ColumnPrefetch marks a read whose prefetches download only the columns it reads,
	// and which reads exactly its entries unless BoundedColumnPrefetch is also set. It
	// skips full-file preloads.
	ColumnPrefetch
	// ExactRead marks a read that reads exactly its entries, not prefetch ranges around
	// them.
	ExactRead
	// IndexFileObject marks a read of an object the index-file cache may hold whole.
	IndexFileObject
	// ReplayDataForDiskCache marks a Write whose caller keeps Entries and their Data
	// valid and unchanged until Write returns. S3FS rereads Data entries held in memory
	// for its disk cache whether or not it is set; ReaderForWrite remains a one-shot
	// stream.
	ReplayDataForDiskCache
	// BoundedColumnPrefetch marks a ColumnPrefetch read (such as a confirmed single-block
	// point scan that skipped object-level column prefetch) whose disk-cache misses may
	// fetch a bounded column-relative tile within IOEntry.PrefetchBounds. It has no
	// effect without ColumnPrefetch or when ExactRead is set.
	BoundedColumnPrefetch
	// SplitExpensiveRanges allows a wide, uncached block read to trade extra
	// range requests for fewer bytes. Unlike ExactRead it keeps dense reads
	// and small gaps in a single request.
	SplitExpensiveRanges
)

const (
	SkipCacheReads  = SkipMemoryCacheReads | SkipDiskCacheReads | SkipRemoteCacheReads
	SkipCacheWrites = SkipMemoryCacheWrites | SkipDiskCacheWrites | SkipRemoteCacheWrites
	SkipDiskCache   = SkipDiskCacheReads | SkipDiskCacheWrites
	SkipMemoryCache = SkipMemoryCacheReads | SkipMemoryCacheWrites
	SkipRemoteCache = SkipRemoteCacheReads | SkipRemoteCacheWrites
	SkipAllCache    = SkipDiskCache | SkipMemoryCache | SkipRemoteCache
	// ExactColumnsRead is the policy of a read of a few columns of an object: it reads
	// exactly their entries and never downloads the whole object.
	ExactColumnsRead = SkipFullFilePreloads | ExactRead
)

func (c Policy) Any(policies ...Policy) bool {
	for _, policy := range policies {
		if policy&c > 0 {
			return true
		}
	}
	return false
}

// SkipsFullFilePreloads reports whether a read under c skips full-file preloads: under
// SkipFullFilePreloads or ColumnPrefetch.
func (c Policy) SkipsFullFilePreloads() bool {
	return c.Any(SkipFullFilePreloads, ColumnPrefetch)
}

func (c Policy) CacheIOEntry() bool {
	// cache IOEntry if not caching full file
	return c.SkipsFullFilePreloads()
}

func (c Policy) CacheFullFile() bool {
	return !c.SkipsFullFilePreloads()
}

// wholeRead reports whether a read under c may read its whole object to cache it: an
// exact read reads only its entries.
func (c Policy) wholeRead() bool {
	return c.CacheFullFile() && !c.Any(ExactRead)
}

type contextKeyPolicy struct{}

type smallExtentReadsKey struct{}

// WithSmallExtentReads lets a TP locking scan fetch a small, late extent
// directly on a cold miss. It does not change cache reads or admission policy.
func WithSmallExtentReads(ctx context.Context) context.Context {
	return context.WithValue(ctx, smallExtentReadsKey{}, struct{}{})
}

// WithFileServicePolicy attaches a read/write cache policy to ctx.
// Callers deeper in the stack (e.g. LoadPersistedColumnData) will pick it
// up automatically, so no interface changes are required.
func WithFileServicePolicy(ctx context.Context, policy Policy) context.Context {
	return context.WithValue(ctx, contextKeyPolicy{}, policy)
}

// GetFileServicePolicy returns the Policy stored in ctx, or Policy(0) if none.
func GetFileServicePolicy(ctx context.Context) Policy {
	if p, ok := ctx.Value(contextKeyPolicy{}).(Policy); ok {
		return p
	}
	return Policy(0)
}
