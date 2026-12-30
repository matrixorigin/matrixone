// Copyright 2021 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Limits apply to file descriptors, excluding the generic SQL execution plan.
const (
	hiveCatalogTaskFiles      = 256
	hiveCatalogTaskBytes      = 2 << 20
	hiveCatalogTotalTaskBytes = 128 << 20
	hiveCatalogMaxTasks       = 1024
)

type hiveCatalogTask struct {
	shard hiveFileShard
	param tree.ExternParam
	wire  string
}

func planHiveCatalogBatches(ctx context.Context, param *tree.ExternParam, shards []hiveFileShard) ([][]hiveCatalogTask, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	// Size just the common schema and storage reference, never serialize the
	// entire query's manifest in order to split it.
	base := *param
	base.HiveFiles = nil
	base.Parallel = false
	common, err := resolvedExternParamJSON(&base)
	if err != nil {
		return nil, 0, err
	}
	if len(common) > hiveCatalogTaskBytes {
		return nil, 0, moerr.NewInvalidInput(ctx, "Hive scan schema exceeds task size limit")
	}
	if param.HiveFiles == nil {
		return nil, 0, moerr.NewInvalidInput(ctx, "missing Hive scan manifest")
	}
	// A conservative upper bound avoids first marshaling a giant trial
	// batch. JSON escapes each input byte to at most six bytes. An
	// individually overestimated descriptor is tried once at its exact size.
	valueCosts := make([]int, len(param.HiveFiles.Values))
	for i, values := range param.HiveFiles.Values {
		cost, raw := 2, 0
		for _, v := range values {
			cost += 5
			if v != nil {
				raw += len(*v)
				cost += 6 * len(*v)
			}
		}
		if raw > hiveCatalogTaskBytes {
			cost = -1
		}
		valueCosts[i] = cost
	}
	var waves [][]hiveCatalogTask
	total, tasks := 0, 0
	for _, shard := range shards {
		if len(shard.fileList) != len(shard.fileSize) {
			return nil, 0, moerr.NewInvalidInput(ctx, "inconsistent Hive file sizes")
		}
		for start, wave := 0, 0; start < len(shard.fileList); wave++ {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			accounted := make(map[int]bool)
			estimate := len(common) + 128
			end := start
			for end < len(shard.fileList) && end-start < hiveCatalogTaskFiles {
				path := shard.fileList[end]
				id, ok := param.HiveFiles.FilePartition[path]
				if !ok || id < 0 || id >= len(valueCosts) {
					return nil, 0, moerr.NewInvalidInput(ctx, "invalid partition reference in Hive task")
				}
				if valueCosts[id] < 0 || len(path) > hiveCatalogTaskBytes {
					return nil, 0, moerr.NewInvalidInput(ctx, "Hive file descriptor exceeds task size limit")
				}
				add := 7*len(path) + 64 // JSON key plus protobuf path, size and offset
				if !accounted[id] {
					add += valueCosts[id]
				}
				if end > start && estimate+add > hiveCatalogTaskBytes {
					break
				}
				accounted[id] = true
				estimate += add
				end++
			}
			sub := hiveFileShard{node: shard.node, fileList: shard.fileList[start:end], fileSize: shard.fileSize[start:end]}
			bound := base
			bound.HiveFiles, err = shardHiveFiles(ctx, param.HiveFiles, sub.fileList)
			if err != nil {
				return nil, 0, err
			}
			wire, err := resolvedExternParamJSON(&bound)
			if err != nil {
				return nil, 0, err
			}
			desc := pipeline.ExternalScan{CreateSql: wire, FileList: sub.fileList, FileSize: sub.fileSize, FileOffsetTotal: makeWholeFileOffsets(len(sub.fileList))}
			size := desc.ProtoSize()
			if size > hiveCatalogTaskBytes {
				return nil, 0, moerr.NewInvalidInput(ctx, "encoded Hive file descriptor exceeds task size limit")
			}
			total += size
			tasks++
			if total > hiveCatalogTotalTaskBytes || tasks > hiveCatalogMaxTasks {
				return nil, 0, moerr.NewInvalidInput(ctx, "Hive scan exceeds query task budget")
			}
			if wave == len(waves) {
				waves = append(waves, nil)
			}
			waves[wave] = append(waves[wave], hiveCatalogTask{sub, bound, wire})
			start = end
		}
	}
	return waves, total, nil
}

func (c *Compile) compileHiveCatalogBatches(node *plan.Node, param *tree.ExternParam, files []string, sizes []int64, strict bool) ([]*Scope, error) {
	nodes := c.getHiveFileFanoutNodes(node, param, min(len(files), hiveCatalogMaxTasks))
	shards := splitHiveFileShards(files, sizes, nodes)
	waves, wireBytes, err := planHiveCatalogBatches(c.proc.Ctx, param, shards)
	if err != nil {
		return nil, err
	}
	if len(waves) == 0 {
		return nil, moerr.NewInternalError(c.proc.Ctx, "missing Hive scan tasks")
	}
	logutil.Debugf("Hive file dispatch: files=%d lanes=%d waves=%d encoded_descriptor_bytes=%d", len(files), len(shards), len(waves), wireBytes)
	remote := len(shards) > 1 && param.ScanType == tree.S3 && len(c.externalScanStageNodes(node, param)) > 0
	var branches []*Scope
	for _, wave := range waves {
		readers := make([]*Scope, 0, len(wave))
		for i := range wave {
			task := &wave[i]
			if len(shards) == 1 {
				task.shard.node.Addr = c.addr
			}
			scope := c.wholeFileReaderScope(node, &task.param, task.shard, remote, task.wire, strict, false, c.anal.isFirst)
			readers = append(readers, scope)
		}
		if len(readers) == 1 && len(waves) == 1 {
			c.anal.isFirst = false
			return readers, nil
		}
		// A coordinator merge owns remote receivers. Expose exactly one
		// relational input per wave to the sequential branch scheduler.
		branches = append(branches, c.newMergeScope(readers))
	}
	c.anal.isFirst = false
	if len(branches) == 1 {
		return branches, nil
	}
	result := c.newMergeScope(branches)
	result.LazyPreScopes = true
	result.hiveCatalogWaves = true
	result.RootOp.(*merge.Merge).WithPartial(0, 1)
	sequence := constructUnionAll(node).WithSequentialBranches(len(branches))
	sequence.SetAnalyzeControl(c.anal.curNodeIdx, false)
	result.setRootOperator(sequence)
	// The sequential scheduler owns exactly the wave PreScopes. Relational
	// parents, e.g. a broadcast join, may attach independent build producers
	// to their input scope. They must run even before the first wave is read.
	return []*Scope{c.newMergeScope([]*Scope{result})}, nil
}
