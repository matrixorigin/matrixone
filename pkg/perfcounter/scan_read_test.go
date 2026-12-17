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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestScanReadConcurrentProducers(t *testing.T) {
	ctx, stats := WithScanReadStats(t.Context())
	var wg sync.WaitGroup
	for i := 1; i <= 16; i++ {
		wg.Go(func() {
			reads := ScanReads(ctx)
			reads.RecordEviction(time.Duration(i), 3)
			reads.Add(DecompressedBytes, 1024)
		})
	}
	wg.Wait()
	require.Equal(t, int64(16), stats.Load(EvictionLockCount))
	require.Equal(t, int64(136), stats.Load(EvictionLockWaitNS))
	require.Equal(t, int64(16), stats.Load(EvictionLockWaitMaxNS))
	require.Equal(t, int64(48), stats.Load(EvictionWorkNS))
	require.Equal(t, int64(16*1024), stats.Load(DecompressedBytes))
}
