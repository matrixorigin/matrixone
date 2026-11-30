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

package datalink

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

func TestDocumentInputBudgetIsolatesSources(t *testing.T) {
	for _, parallelism := range []int{1, 4} {
		t.Run(strconv.Itoa(parallelism), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				budget := newDocumentInputBudget(parallelism)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				admit := func(mode fileservice.SQLReadMode, provider string) func() {
					release, err := budget.acquire(ctx, mode, provider)
					require.NoError(t, err)
					return release
				}
				verifyBlocked := func(mode fileservice.SQLReadMode, provider string) {
					wait, cancelWait := context.WithCancel(ctx)
					defer cancelWait()
					result := make(chan error, 1)
					go func() {
						release, err := budget.acquire(wait, mode, provider)
						if release != nil {
							release()
						}
						result <- err
					}()
					synctest.Wait()
					select {
					case err := <-result:
						t.Fatalf("source %q did not wait: %v", provider, err)
					default:
					}
					cancelWait()
					require.ErrorIs(t, <-result, context.Canceled)
				}

				for range parallelism {
					defer admit(fileservice.SQLReadBlocking, "hdfs-a")()
				}
				verifyBlocked(fileservice.SQLReadBlocking, "hdfs-a")
				defer admit(fileservice.SQLReadBlocking, "hdfs-b")()

				awsProvider := func(region string) string {
					mode, provider := fileservice.SQLReadModeForPath(nil, "", fileservice.Path{
						Service: "s3-opts", ServiceArguments: []string{"endpoint=", "region=" + region, "bucket=docs"},
					}, false, true)
					require.Equal(t, fileservice.SQLReadInline, mode)
					return provider
				}
				east, west, europe := awsProvider("us-east-1"), awsProvider("us-west-2"), awsProvider("eu-west-1")
				defer admit(fileservice.SQLReadInline, east)()
				// A cached range on the same provider uses the same reservation.
				verifyBlocked(fileservice.SQLReadDiskCache, east)
				release := admit(fileservice.SQLReadInline, west)
				defer admit(fileservice.SQLReadLocal, "/local/a.docx")()
				verifyBlocked(fileservice.SQLReadLocal, "/local/a.docx")
				defer admit(fileservice.SQLReadLocal, "/local/b.docx")()
				verifyBlocked(fileservice.SQLReadLocal, "/local/c.docx")
				verifyBlocked(fileservice.SQLReadInline, europe)

				release()
				defer admit(fileservice.SQLReadInline, europe)()
			})
		})
	}
}
