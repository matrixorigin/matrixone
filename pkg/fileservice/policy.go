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
	"context"
	"sync/atomic"
)

type Policy uint64

const (
	SkipMemoryCacheReads = 1 << iota
	SkipMemoryCacheWrites
	SkipDiskCacheReads
	SkipDiskCacheWrites
	SkipFullFilePreloads
	// ReplayDataForDiskCache permits a synchronous Write to reread Data entries
	// for its disk cache. The caller and forwarding wrappers must keep Entries,
	// their Data slices, and backing owners valid and unchanged until Write
	// returns. ReaderForWrite remains a one-shot stream.
	ReplayDataForDiskCache
	// MemoryCacheNoEvict allows late reads to allocate only unused cache capacity.
	MemoryCacheNoEvict
	// PinnedObjectLifetime allows a late file read to use shared caches. The caller
	// holds the object's lifetime through the read, and its name is write-once.
	PinnedObjectLifetime
	// ReportAmbiguousWrites lets publication owners distinguish remote upload
	// errors from failures before the upload was attempted.
	ReportAmbiguousWrites
)

const (
	SkipCacheReads  = SkipMemoryCacheReads | SkipDiskCacheReads
	SkipCacheWrites = SkipMemoryCacheWrites | SkipDiskCacheWrites
	SkipDiskCache   = SkipDiskCacheReads | SkipDiskCacheWrites
	SkipMemoryCache = SkipMemoryCacheReads | SkipMemoryCacheWrites
	SkipAllCache    = SkipDiskCache | SkipMemoryCache
)

func (c Policy) Any(policies ...Policy) bool {
	for _, policy := range policies {
		if policy&c > 0 {
			return true
		}
	}
	return false
}

func (c Policy) CacheIOEntry() bool {
	// cache IOEntry if not caching full file
	return c.Any(SkipFullFilePreloads)
}

func (c Policy) CacheFullFile() bool {
	return !c.Any(SkipFullFilePreloads)
}

type contextKeyPolicy struct{}

type smallExtentReadsKey struct{}

// WithSmallExtentReads lets a TP locking scan fetch a small, late extent
// directly on a cold miss. It does not change cache reads or admission policy.
func WithSmallExtentReads(ctx context.Context) context.Context {
	return context.WithValue(ctx, smallExtentReadsKey{}, struct{}{})
}

type objectWriteKey struct{}

type objectWriteMode uint8

const (
	ordinaryWrite objectWriteMode = iota
	confirmSnapshot
	freshOutput
)

type objectWriteGrant struct {
	file string
	mode objectWriteMode
	used atomic.Bool
}

// WithFreshObjectWrite lets the first Aliyun Write confirm a lost reply or
// return a task error on EOF. The owner must allocate this name exclusively,
// publish references only after a successful Write, and abandon the name on
// failure, even across task retries and restarts.
func WithFreshObjectWrite(ctx context.Context, file string) context.Context {
	return context.WithValue(ctx, objectWriteKey{}, &objectWriteGrant{file: file, mode: freshOutput})
}

// WithSnapshotWrite permits confirmation of the first PUT to an appendable
// snapshot. Its name can be reused: an ambiguous PUT must never be abandoned
// or retried as if this were a fresh output.
func WithSnapshotWrite(ctx context.Context, file string) context.Context {
	return context.WithValue(ctx, objectWriteKey{}, &objectWriteGrant{file: file, mode: confirmSnapshot})
}

func claimObjectWrite(ctx context.Context, file string) objectWriteMode {
	w, _ := ctx.Value(objectWriteKey{}).(*objectWriteGrant)
	if w != nil && w.file == file && w.used.CompareAndSwap(false, true) {
		return w.mode
	}
	return ordinaryWrite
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
