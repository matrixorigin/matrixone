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

package catalog

import (
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

type EntryState int8

const (
	ES_Appendable EntryState = iota
	ES_NotAppendable
	ES_Frozen
)

var (
	AppendNodeApproxSize int
)

func (es EntryState) Repr() string {
	switch es {
	case ES_Appendable:
		return "A"
	case ES_NotAppendable:
		return "NA"
	case ES_Frozen:
		return "F"
	}
	panic("not supported")
}

type tombstoneSchemaKey struct {
	pkType          types.Type
	blockMaxRows    uint32
	objectMaxBlocks uint32
}

// tombstoneSchemas shares one schema between all tables with equal keys. The
// number of entries is bounded by the primary key types in use, not by tables.
var tombstoneSchemas sync.Map // tombstoneSchemaKey -> *Schema

// GetTombstoneSchema returns the schema of the tombstones of a table. The
// result is shared between tables and must not be modified.
func GetTombstoneSchema(objectSchema *Schema) *Schema {
	if !objectSchema.HasPKOrFakePK() {
		return nil
	}
	key := tombstoneSchemaKey{
		pkType:          objectSchema.GetPrimaryKey().GetType(),
		blockMaxRows:    objectSchema.Extra.BlockMaxRows,
		objectMaxBlocks: objectSchema.Extra.ObjectMaxBlocks,
	}
	if schema, ok := tombstoneSchemas.Load(key); ok {
		return schema.(*Schema)
	}
	schema, _ := tombstoneSchemas.LoadOrStore(key, newTombstoneSchema(key))
	return schema.(*Schema)
}

func newTombstoneSchema(key tombstoneSchemaKey) *Schema {
	schema := NewEmptySchema("tombstone")
	schema.Extra.BlockMaxRows = key.blockMaxRows
	schema.Extra.ObjectMaxBlocks = key.objectMaxBlocks
	colTypes := []types.Type{
		types.T_Rowid.ToType(),
		key.pkType,
	}
	for i, colname := range objectio.TombstoneAttrs_CN_Created {
		if i == 0 {
			if err := schema.AppendPKCol(colname, colTypes[i], 0); err != nil {
				panic(err)
			}
		} else {
			if err := schema.AppendCol(colname, colTypes[i]); err != nil {
				panic(err)
			}
		}
	}
	err := schema.Finalize(false)
	if err != nil {
		panic(err)
	}
	return schema
}

// rowid, pk
// used in range delete
func NewTombstoneBatchWithPKVector(pkVec, rowIDVec *vector.Vector, mp *mpool.MPool) *batch.BatchWithDeletes {
	bat := batch.NewBatchWithDeletes(2)
	bat.AddVector(rowIDVec)
	bat.AddVector(pkVec)
	return bat
}

// rowid, pk, commitTS
// used in Collect Delete in Range
func NewTombstoneBatchByPKType(pkType types.Type, mp *mpool.MPool) *batch.BatchWithDeletes {
	bat := batch.NewBatchWithDeletes(3)
	rowIDVec := vector.NewVec(objectio.RowidType, mp)
	pkVec := vector.NewVec(pkType, mp)
	commitTSVec := vector.NewVec(objectio.TSType, mp)
	bat.AddVector(rowIDVec)
	bat.AddVector(pkVec)
	bat.AddVector(commitTSVec)
	return bat
}

// rowid, pk, commitTS
// used in Collect Delete in Range
func NewCNTombstoneBatchByPKType(pkType types.Type, mp *mpool.MPool) *batch.BatchWithDeletes {
	bat := batch.NewBatchWithDeletes(2)
	rowIDVec := vector.NewVec(objectio.RowidType, mp)
	pkVec := vector.NewVec(pkType, mp)
	bat.AddVector(rowIDVec)
	bat.AddVector(pkVec)
	return bat
}
