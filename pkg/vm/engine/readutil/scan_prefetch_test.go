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

package readutil

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

// slowMetaFS takes a known time to fail a metadata read, and reports that time
// as the file service does.
type slowMetaFS struct {
	fileservice.FileService
	delay time.Duration
	reads int
}

func (fs *slowMetaFS) Read(ctx context.Context, _ *fileservice.IOVector) error {
	wait := fileservice.ReadWaitTrackerFromContext(ctx)
	defer wait.Stop(wait.Start())
	fs.reads++
	time.Sleep(fs.delay)
	return errors.New("no metadata")
}

func (*slowMetaFS) PrefetchObject(context.Context, fileservice.ObjectPrefetch) error { return nil }

// A metadata load on the goroutine of the prefetches ahead runs while the scan
// works, so it is not a wait of the scan. One that the scan makes itself is.
func TestPrefetchAheadIsNotScanWait(t *testing.T) {
	const load, decode = time.Second, 3 * time.Second
	for _, tc := range []struct {
		name     string
		prefetch func(*ScanPrefetch, context.Context, fileservice.FileService, *objectio.BlockInfo)
		wait     time.Duration
		elapsed  time.Duration
	}{
		{"ahead", func(p *ScanPrefetch, ctx context.Context, fs fileservice.FileService, blk *objectio.BlockInfo) {
			p.PrefetchColumnsAhead(ctx, fs, blk, []uint16{0}, 0)
		}, 0, decode},
		{"by the scan", func(p *ScanPrefetch, ctx context.Context, fs fileservice.FileService, blk *objectio.BlockInfo) {
			p.PrefetchColumns(ctx, fs, blk, []uint16{0}, 0)
		}, load, load + decode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := objectio.NewObjectid()
			name := objectio.BuildObjectNameWithObjectID(&id)
			blk := objectio.BlockInfo{BlockID: objectio.NewBlockidWithObjectID(&id, 0)}
			blk.SetMetaLocation(objectio.BuildLocation(name, objectio.NewExtent(0, 0, 64, 64), 1, 0))

			synctest.Test(t, func(t *testing.T) {
				fs := &slowMetaFS{delay: load}
				var p ScanPrefetch
				ctx, tracker := fileservice.WithReadWaitTracking(t.Context())
				start := time.Now()
				tc.prefetch(&p, ctx, fs, &blk)
				time.Sleep(decode)
				p.End()
				require.Equal(t, 1, fs.reads)
				require.Equal(t, tc.wait, tracker.Elapsed())
				require.Equal(t, tc.elapsed, time.Since(start))
			})
		})
	}
}
