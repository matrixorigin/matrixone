// Copyright 2021-2025 Matrix Origin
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

package disttae

import (
	"context"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/partitionprune"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func getPartitionPrunePKFunc(
	proc *process.Process,
	metadata partition.PartitionMetadata,
	db *txnDatabase,
) prunePKFunc {
	return func(
		bat *batch.Batch,
		partitionIndex int32,
	) ([]engine.Relation, error) {
		res, err := partitionprune.Prune(proc, bat, metadata, partitionIndex)
		if err != nil {
			return nil, err
		}
		defer res.Close()

		var rel engine.Relation
		relations := make([]engine.Relation, 0, len(metadata.Partitions))
		res.Iter(
			func(p partition.Partition, bat *batch.Batch) bool {
				rel, err = db.relation(
					proc.Ctx,
					p.PartitionTableName,
					proc,
				)
				if err != nil {
					return false
				}
				relations = append(relations, rel)
				return true
			},
		)
		return relations, err
	}
}

func getPartitionTableWithCtxFunc(
	proc *process.Process,
	metadata partition.PartitionMetadata,
	db *txnDatabase,
) tablesWithCtxFunc {
	var mu sync.Mutex
	cached := make(map[uint32][]engine.Relation)
	return func(ctx context.Context) ([]engine.Relation, error) {
		if ctx == nil {
			ctx = proc.Ctx
		}
		accountID, err := defines.GetAccountId(ctx)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		if rels, ok := cached[accountID]; ok {
			mu.Unlock()
			return rels, nil
		}
		mu.Unlock()

		// Resolve every declared child into a local slice without holding mu
		// across catalog reads, preserving cancellation isolation and retryability.
		relations := make([]engine.Relation, 0, len(metadata.Partitions))
		for _, p := range metadata.Partitions {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			rel, err := db.relation(
				ctx,
				p.PartitionTableName,
				proc,
			)
			if err != nil {
				return nil, err
			}
			if rel == nil {
				return nil, moerr.NewNoSuchTable(ctx, db.databaseName, p.PartitionTableName)
			}
			relations = append(relations, rel)
		}

		// Publish only the complete, immutable slice.
		mu.Lock()
		if existing, ok := cached[accountID]; ok {
			mu.Unlock()
			return existing, nil
		}
		cached[accountID] = relations
		mu.Unlock()
		return relations, nil
	}
}

func getPruneTablesFunc(
	proc *process.Process,
	metadata partition.PartitionMetadata,
	db *txnDatabase,
	parent *txnTable,
) pruneFunc {
	return func(
		ctx context.Context,
		param engine.RangesParam,
	) ([]engine.Relation, error) {
		// Re-resolve names on every execution, including after a prepared
		// statement's partitions were dropped, truncated or replaced.
		var selected []bool
		if len(param.PartitionNames) > 0 {
			layout, err := partitionservice.WithDeclaredNames(ctx, metadata, parent.GetTableDef(ctx))
			if err != nil {
				return nil, err
			}
			selected, err = partitionservice.ResolvePartitionNames(ctx, layout, param.PartitionNames)
			if err != nil {
				return nil, err
			}
		}
		targets, err := partitionprune.Filter(
			proc,
			param.BlockFilters,
			metadata,
		)
		if err != nil {
			return nil, err
		}

		relations := make([]engine.Relation, 0, len(targets))
		for _, idx := range targets {
			if selected != nil && !selected[idx] {
				continue
			}
			rel, err := db.relation(
				ctx,
				metadata.Partitions[idx].PartitionTableName,
				proc,
			)
			if err != nil {
				return nil, err
			}
			relations = append(relations, rel)
		}
		return relations, nil
	}
}
