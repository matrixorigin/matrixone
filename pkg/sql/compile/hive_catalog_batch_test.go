// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"fmt"
	"iter"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/hive/hms"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

func TestHiveCatalogParallelDiscovery(t *testing.T) {
	root, _ := url.Parse("s3://bucket/root")
	parts := []hms.Partition{{Location: "s3://bucket/root/c"}, {Location: "s3://bucket/root/a"}, {Location: "s3://bucket/root/b"}}
	stop := errors.New("list error")
	for _, mode := range []string{"ok", "cancel", "list-error"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			entered := make(chan string, len(parts))
			release := make(chan struct{})
			var active atomic.Int32
			list := func(ctx context.Context, key string) iter.Seq2[*fileservice.DirEntry, error] {
				return func(yield func(*fileservice.DirEntry, error) bool) {
					active.Add(1)
					defer active.Add(-1)
					entered <- key
					select {
					case <-ctx.Done():
						yield(nil, ctx.Err())
						return
					case <-release:
					}
					if mode == "list-error" && key == "/root/a" {
						yield(nil, stop)
						return
					}
					yield(&fileservice.DirEntry{Name: "data", Size: 1}, nil)
				}
			}
			done := make(chan struct{})
			var files []string
			var manifest *tree.HiveScanFiles
			var err error
			go func() {
				defer close(done)
				files, _, manifest, err = enumerateHiveFiles(ctx, root, parts, 0, list, nil, 2)
			}()
			for range 2 {
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			require.EqualValues(t, 2, active.Load())
			if mode == "cancel" {
				cancel()
			} else {
				close(release)
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("workers did not drain")
			}
			require.Zero(t, active.Load())
			switch mode {
			case "ok":
				require.NoError(t, err)
				require.Equal(t, []string{"/root/a/data", "/root/b/data", "/root/c/data"}, files)
			case "list-error":
				require.ErrorIs(t, err, stop)
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
			}
			if err != nil {
				require.Nil(t, files)
				require.Nil(t, manifest)
			}
		})
	}
	_, _, _, err := enumerateHiveFiles(t.Context(), root, []hms.Partition{{Location: "s3://bucket/root/x"}, {Location: "s3://bucket/root/x-y"}, {Location: "s3://bucket/root/x/y"}}, 0, nil, func([]string) bool { return false }, 32)
	require.ErrorContains(t, err, "overlap")
}

func catalogBatchFixture(n int) (*tree.ExternParam, []hiveFileShard) {
	value := "escaped\n\"<&"
	param := &tree.ExternParam{HiveFiles: &tree.HiveScanFiles{Values: [][]*string{{nil}, {&value}}, FilePartition: map[string]int{}}}
	shards := make([]hiveFileShard, 2)
	for i := range n {
		file := fmt.Sprintf("/root/%06d<.parquet", i)
		param.HiveFiles.FilePartition[file] = i % 2
		lane := &shards[i%2]
		lane.fileList = append(lane.fileList, file)
		lane.fileSize = append(lane.fileSize, int64(i+1))
	}
	return param, shards
}

func TestHiveCatalogTaskBatches(t *testing.T) {
	param, shards := catalogBatchFixture(530)
	waves, total, err := planHiveCatalogBatches(t.Context(), param, shards)
	require.NoError(t, err)
	require.Len(t, waves, 2)
	seen := map[string]bool{}
	bytes := 0
	for i, wave := range waves {
		require.Len(t, wave, 2)
		for _, task := range wave {
			files := task.shard.fileList
			if i == 0 {
				require.Len(t, files, 256)
			} else {
				require.Len(t, files, 9)
			}
			desc := pipeline.ExternalScan{CreateSql: task.wire, FileList: files, FileSize: task.shard.fileSize, FileOffsetTotal: makeWholeFileOffsets(len(files))}
			wire, err := desc.Marshal()
			require.NoError(t, err)
			require.LessOrEqual(t, len(wire), hiveCatalogTaskBytes)
			bytes += len(wire)
			for _, file := range files {
				require.False(t, seen[file])
				seen[file] = true
				id, ok := task.param.HiveFiles.FilePartition[file]
				require.True(t, ok)
				require.Equal(t, param.HiveFiles.Values[param.HiveFiles.FilePartition[file]], task.param.HiveFiles.Values[id])
			}
		}
	}
	require.Len(t, seen, 530)
	require.Equal(t, total, bytes)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = planHiveCatalogBatches(ctx, param, shards)
	require.ErrorIs(t, err, context.Canceled)
	huge := strings.Repeat("z", hiveCatalogTaskBytes+1)
	param.HiveFiles.Values = append(param.HiveFiles.Values, []*string{&huge})
	_, _, err = planHiveCatalogBatches(t.Context(), param, shards)
	require.NoError(t, err)
	file := shards[0].fileList[0]
	param.HiveFiles.FilePartition[file] = 2
	_, _, err = planHiveCatalogBatches(t.Context(), param, shards)
	require.ErrorContains(t, err, "size limit")
	delete(param.HiveFiles.FilePartition, file)
	_, _, err = planHiveCatalogBatches(t.Context(), param, shards)
	require.ErrorContains(t, err, "partition reference")
}

func BenchmarkHiveCatalogTaskBatches(b *testing.B) {
	param, shards := catalogBatchFixture(20000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := planHiveCatalogBatches(b.Context(), param, shards); err != nil {
			b.Fatal(err)
		}
	}
}

func TestHiveCatalogEncodedLimits(t *testing.T) {
	param, shards := catalogBatchFixture(1)
	file := shards[0].fileList[0]
	// A conservative JSON estimate can exceed the limit even when the actual
	// singleton fits. Control characters exercise the expanded encoding.
	value := strings.Repeat("x", hiveCatalogTaskBytes/2)
	param.HiveFiles.Values[0] = []*string{&value}
	waves, size, err := planHiveCatalogBatches(t.Context(), param, shards)
	require.NoError(t, err)
	require.Len(t, waves, 1)
	require.Greater(t, size, len(value))
	value = strings.Repeat("\x01", hiveCatalogTaskBytes/5)
	_, _, err = planHiveCatalogBatches(t.Context(), param, shards)
	require.ErrorContains(t, err, "encoded Hive file descriptor")
	param.HiveFiles.Values[0] = nil
	many := make([]hiveFileShard, hiveCatalogMaxTasks+1)
	for i := range many {
		many[i] = hiveFileShard{fileList: []string{file}, fileSize: []int64{1}}
	}
	_, _, err = planHiveCatalogBatches(t.Context(), param, many)
	require.ErrorContains(t, err, "query task budget")
}

// Exercise the ordinary broadcast compiler: a JOIN cannot consume its probe
// until the independently scheduled build sends a JoinMap.
func TestHiveCatalogWavesKeepBroadcastBuildRunnable(t *testing.T) {
	for _, fileCount := range []int{2, 530} {
		t.Run(fmt.Sprintf("%d_files", fileCount), func(t *testing.T) {
			c := NewMockCompile(t)
			c.addr, c.execType = "local:6001", plan2.ExecTypeAP_MULTICN
			c.cnList = engine.Nodes{{Id: "local", Addr: c.addr, Mcpu: 1}, {Id: "peer", Addr: "peer:6001", Mcpu: 1}}
			c.anal = &AnalyzeModule{qry: &plan.Query{}}
			const tag int32 = 7
			c.proc.SetMessageBoard(message.NewMessageBoard())
			c.completeBroadcastBuilds = make(map[vm.Operator]bool)
			param, shards := catalogBatchFixture(fileCount)
			param.HivePartitioning = true
			param.ScanType, param.Format, param.HiveTable = tree.S3, tree.PARQUET, &tree.HiveTableRef{}
			scan := &plan.Node{TableDef: &plan.TableDef{}, ExternScan: &plan.ExternScan{}}
			scan.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: tag}}
			files := append(shards[0].fileList, shards[1].fileList...)
			sizes := append(shards[0].fileSize, shards[1].fileSize...)
			scopes, err := c.compileExternScanHiveFileFanout(scan, param, files, sizes, true)
			require.NoError(t, err)
			require.Len(t, scopes, 1)
			probe := scopes[0]
			t.Cleanup(func() { probe.FreeOperator(c); probe.release(); c.proc.Free() })
			join := hashjoin.NewArgument()
			join.EqConds = [][]*plan.Expr{nil, nil}
			join.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{Tag: tag, Expr: &plan.Expr{}}}
			probe.setRootOperator(join)
			input := newScope(Remote)
			input.Proc = c.proc.NewNoContextChildProc(0)
			input.NodeInfo = c.cnList[0]
			input.setRootOperator(table_scan.NewArgument())
			c.compileBuildSideForBroadcastJoin(&plan.Node{Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}, scopes, []*Scope{input})
			require.False(t, probe.LazyPreScopes, "JOIN must start independent build PreScopes immediately")
			producer := probe.PreScopes[len(probe.PreScopes)-1]
			require.Equal(t, vm.HashBuild, producer.RootOp.OpType())
			c.enableLocalHiveRuntimeFilters([]int32{tag}, scopes)
			build := producer.RootOp.(*hashbuild.HashBuild)
			require.NotNil(t, build.RuntimeFilterSpec)
			require.Equal(t, runtimefilter.HiveMaxKeyBytes, build.OptionalRuntimeFilterMaxKeyBytes)

			waves := scopes
			if fileCount == 530 {
				require.Len(t, probe.PreScopes, 2)
				scheduler := probe.PreScopes[0]
				require.True(t, scheduler.LazyPreScopes)
				waves = scheduler.PreScopes
				require.Len(t, waves, 2, "only actual file waves belong to the scheduler")
			}
			for i, wave := range waves {
				local, peer := 0, 0
				for _, lane := range wave.PreScopes {
					if lane == producer {
						continue
					}
					reader := vm.GetLeafOp(lane.RootOp).(*external.External)
					if lane.NodeInfo.Addr == c.addr {
						local++
						require.True(t, reader.HiveRuntimeEnabled, "wave %d", i)
					} else {
						peer++
						require.False(t, reader.HiveRuntimeEnabled, "wave %d", i)
					}
				}
				require.Equal(t, 1, local)
				require.Equal(t, 1, peer)
			}
		})
	}
}
