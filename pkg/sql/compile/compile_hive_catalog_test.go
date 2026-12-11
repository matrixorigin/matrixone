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

package compile

import (
	"context"
	"errors"
	"iter"
	"net/url"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/hive/hms"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestHiveCatalogDiscovery(t *testing.T) {
	ctx := t.Context()
	root, _ := url.Parse("s3://data/prefix")
	parts := []hms.Partition{
		{Location: "s3a://data/prefix/custom", Values: []string{"east"}},
		{Location: "s3://data/prefix/dt=wrong", Values: []string{external.HiveDefaultPartition}},
	}
	var visited []string
	list := func(_ context.Context, key string) iter.Seq2[*fileservice.DirEntry, error] {
		visited = append(visited, key)
		return func(yield func(*fileservice.DirEntry, error) bool) {
			for _, e := range []fileservice.DirEntry{{Name: "000000_0", Size: 10}, {Name: "_temporary", IsDir: true}, {Name: ".metadata"}} {
				if !yield(&e, nil) {
					return
				}
			}
		}
	}
	files, sizes, m, err := enumerateHiveFiles(ctx, root, parts, 1, list, nil, 1)
	require.NoError(t, err)
	require.Equal(t, []string{"/prefix/custom", "/prefix/dt=wrong"}, visited)
	require.Equal(t, []int64{10, 10}, sizes)
	require.Equal(t, []string{"/prefix/custom/000000_0", "/prefix/dt=wrong/000000_0"}, files)
	sub, err := shardHiveFiles(ctx, m, files[1:])
	require.NoError(t, err)
	require.Equal(t, 0, sub.FilePartition[files[1]])
	require.Equal(t, [][]*string{{nil}}, sub.Values)
	require.NotContains(t, sub.FilePartition, files[0])
	_, err = shardHiveFiles(ctx, m, []string{"/orphan"})
	require.Error(t, err)
	_, err = shardHiveFiles(ctx, &tree.HiveScanFiles{FilePartition: map[string]int{"/x": -1}}, []string{"/x"})
	require.Error(t, err)
	stop := errors.New("mid-list failure")
	partial := func(_ context.Context, _ string) iter.Seq2[*fileservice.DirEntry, error] {
		return func(yield func(*fileservice.DirEntry, error) bool) {
			if yield(&fileservice.DirEntry{Name: "a"}, nil) {
				yield(nil, stop)
			}
		}
	}
	files, _, m, err = enumerateHiveFiles(ctx, root, parts, 1, partial, nil, 1)
	require.ErrorIs(t, err, stop)
	require.Nil(t, files)
	require.Nil(t, m)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, _, err = enumerateHiveFiles(cancelled, root, parts, 1, list, nil, 1)
	require.ErrorIs(t, err, context.Canceled)
}

func TestHiveCatalogLocationsValidatedBeforeList(t *testing.T) {
	root, _ := url.Parse("s3://a/root")
	valid := hms.Partition{Location: "s3://a/root/day", Values: []string{"1"}}
	for _, loc := range []string{"s3://a/root/day/", "s3://a/root/day/hour", "s3://a/root2/day", "s3://b/root/day", "file:///root/day", "s3://a/root/../secret", "s3://a/root/%2e%2e/secret", "s3://a/root%2Fday", "s3://a/root/day?x=y"} {
		t.Run(loc, func(t *testing.T) {
			_, _, _, err := enumerateHiveFiles(t.Context(), root, []hms.Partition{valid, {Location: loc, Values: []string{"2"}}}, 1, nil, func([]string) bool { return false }, 4)
			require.Error(t, err)
		})
	}
}
