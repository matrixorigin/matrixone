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

package fileservice

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type mergeLogProbe struct {
	generation <-chan struct{}
	formatted  bool
	released   bool
}

func (p *mergeLogProbe) String() string {
	p.formatted = true
	select {
	case <-p.generation:
		p.released = true
	default:
	}
	return "merge probe"
}

func TestS3FSReadReleasesMergeBeforeSlowLog(t *testing.T) {
	fs := newReadContractFS(t, "S3", t.TempDir(), false).(*S3FS)
	fs.storage = &generatedRangeObjectStorage{}
	ctx := WithEventLogger(t.Context())
	// Force one sampled trace without sleeping or depending on earlier reads.
	ctx.Value(EventLoggerKey).(*eventLogger).begin = time.Now().Add(-time.Minute)
	prev := slowS3Reads.severe.next.Swap(0)
	defer slowS3Reads.severe.next.Store(prev)

	probe := &mergeLogProbe{}
	LogEvent(ctx, str_s3fs_read, probe)
	v := &IOVector{
		FilePath: "object",
		Policy:   SkipFullFilePreloads,
		Entries:  []IOEntry{{Size: 1}},
	}
	defer v.Release()
	key := fs.readMergeKey(v)
	v.Entries[0].WriterForRead = writerFunc(func(p []byte) (int, error) {
		// Join the leader while it is still delivering the range. The trace
		// formatter must see this exact generation closed, even if logging stalls.
		done, generation := fs.ioMerger.merge(key)
		if done != nil {
			done()
			return 0, errors.New("range read did not own the merge")
		}
		probe.generation = generation
		return len(p), nil
	})
	require.NoError(t, fs.Read(ctx, v))
	require.NotNil(t, probe.generation)
	require.True(t, probe.formatted)
	require.True(t, probe.released, "slow logging delayed a waiting range read")
}
