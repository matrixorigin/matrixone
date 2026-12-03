// Copyright 2023 Matrix Origin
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
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkUpdate(b *testing.B) {
	counter := new(CounterSet)
	ctx := WithCounterSet(context.Background(), counter)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		Update(ctx, func(c *CounterSet) {
		})
	}
}

func TestMergeStatementFileServiceCounters(t *testing.T) {
	var worker, statement, plan, request, service CounterSet
	original := globalCounterSet.FileService.S3.Get.Load()
	ctx := WithCounterSet(t.Context(), &statement, globalCounterSet)
	ctx = AttachBuildPlanMarkKey(ctx, &plan)
	ctx = AttachS3RequestKey(ctx, &request)
	Update(WithCounterSet(t.Context(), &worker), func(c *CounterSet) {
		c.FileService.S3.Get.Add(1)
		c.FileService.Cache.Disk.Hit.Add(3)
	}, &service)

	MergeStatementFileServiceCounters(ctx, &worker)
	for _, c := range []*CounterSet{&statement, &plan, &request, &service} {
		require.EqualValues(t, 1, c.FileService.S3.Get.Load())
		require.EqualValues(t, 3, c.FileService.Cache.Disk.Hit.Load())
	}
	require.Equal(t, original+1, globalCounterSet.FileService.S3.Get.Load())
}
