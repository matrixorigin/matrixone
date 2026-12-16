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

package perfcounter

import (
	"context"
	"sync/atomic"
	"time"
)

// ScanReadMetric identifies a diagnostic in physical TableScan ExtraStats.
// These are subdivisions of existing reader time, never new billable waits.
type ScanReadMetric uint8

const (
	MemoryCacheReadNS ScanReadMetric = iota
	DiskCacheReadNS
	S3ReadNS
	DownloadRegistryWaitNS
	EvictionLockWaitNS
	EvictionLockWaitMaxNS
	EvictionLockCount
	EvictionRetryCount
	EvictionWorkNS
	EvictionReleaseNS
	DecompressNS
	DecompressedBytes
	MaterializeNS
	SlowLogNS
	scanReadMetricCount
)

var scanReadNames = [scanReadMetricCount]string{
	MemoryCacheReadNS:      "MemoryCacheReadNS",
	DiskCacheReadNS:        "DiskCacheReadNS",
	S3ReadNS:               "S3ReadNS",
	DownloadRegistryWaitNS: "DownloadRegistryWaitNS",
	EvictionLockWaitNS:     "EvictionLockWaitNS",
	EvictionLockWaitMaxNS:  "EvictionLockWaitMaxNS",
	EvictionLockCount:      "EvictionLockCount",
	EvictionRetryCount:     "EvictionRetryCount",
	EvictionWorkNS:         "EvictionWorkNS",
	EvictionReleaseNS:      "EvictionReleaseNS",
	DecompressNS:           "DecompressNS",
	DecompressedBytes:      "DecompressedBytes",
	MaterializeNS:          "MaterializeNS",
	SlowLogNS:              "SlowLogNS",
}

type scanReadKey struct{}

// ScanReadStats is owned by a single reader call. A child may retain its context
// after the call returns, so never reset or pool the recorder.
type ScanReadStats struct {
	values [scanReadMetricCount]atomic.Int64
}

func WithScanReadStats(ctx context.Context) (context.Context, *ScanReadStats) {
	s := new(ScanReadStats)
	return context.WithValue(ctx, scanReadKey{}, s), s
}

func ScanReads(ctx context.Context) *ScanReadStats {
	s, _ := ctx.Value(scanReadKey{}).(*ScanReadStats)
	return s
}

func (s *ScanReadStats) Start() time.Time {
	if s == nil {
		return time.Time{}
	}
	return time.Now()
}

func (s *ScanReadStats) End(m ScanReadMetric, start time.Time) {
	if s != nil {
		s.Add(m, time.Since(start).Nanoseconds())
	}
}

func (s *ScanReadStats) Add(m ScanReadMetric, n int64) {
	if s != nil {
		s.values[m].Add(n)
	}
}

func (s *ScanReadStats) Load(m ScanReadMetric) int64 {
	return s.values[m].Load()
}

// RecordEviction runs after unlocking. Keep atomics outside the critical section.
func (s *ScanReadStats) RecordEviction(wait, work time.Duration) {
	if s == nil {
		return
	}
	s.Add(EvictionLockCount, 1)
	s.Add(EvictionLockWaitNS, wait.Nanoseconds())
	s.Add(EvictionWorkNS, work.Nanoseconds())
	peak := &s.values[EvictionLockWaitMaxNS]
	for old := peak.Load(); old < wait.Nanoseconds(); old = peak.Load() {
		if peak.CompareAndSwap(old, wait.Nanoseconds()) {
			break
		}
	}
}

// Export is called once by the owning scan. Operator maps stay off the read path.
func (s *ScanReadStats) Export(dst interface {
	AddExtraStat(string, int64)
	SetMaxExtraStat(string, int64)
}) {
	for m, key := range scanReadNames {
		n := s.values[m].Load()
		if n == 0 {
			continue
		}
		if ScanReadMetric(m) == EvictionLockWaitMaxNS {
			dst.SetMaxExtraStat(key, n)
		} else {
			dst.AddExtraStat(key, n)
		}
	}
}
