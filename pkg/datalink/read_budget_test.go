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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

func TestReadBudgetIsolatesSourcesAndRecovers(t *testing.T) {
	blocked := Datalink{MoPath: "shared:first"}
	otherFile := Datalink{MoPath: "shared:second"}
	healthy := Datalink{MoPath: "another:file"}
	releases := make([]func(), 0, readBudget.perSource)
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	for range readBudget.perSource {
		release, err := blocked.AcquireRead(t.Context(), nil)
		require.NoError(t, err)
		releases = append(releases, release)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := otherFile.AcquireRead(ctx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	release, err := healthy.AcquireRead(t.Context(), nil)
	require.NoError(t, err)
	release()
	releases[0]()
	releases = releases[1:]
	release, err = otherFile.AcquireRead(t.Context(), nil)
	require.NoError(t, err)
	release()
}

func TestReadBudgetSeparatesBlockingAndResponsiveProviders(t *testing.T) {
	blocked := []Datalink{{MoPath: "first:file"}, {MoPath: "second:file"}}
	releases := make([]func(), 0, int64(len(blocked))*readBudget.perSource)
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	for _, source := range blocked {
		for range readBudget.perSource {
			release, err := source.AcquireRead(t.Context(), nil)
			require.NoError(t, err)
			releases = append(releases, release)
		}
	}
	path, err := fileservice.EncodeServicePath([]string{"s3-opts", "endpoint=https://example.invalid", "bucket=test"}, "object")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	release, err := (Datalink{MoPath: path}).AcquireRead(ctx, nil)
	require.NoError(t, err)
	release()
}
