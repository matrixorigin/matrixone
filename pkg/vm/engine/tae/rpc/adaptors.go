// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rpc

import (
	"context"
	"regexp"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"

	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
)

var MaxRows = regexp.MustCompile(`rows:(\d+)`)
var MaxBlks = regexp.MustCompile(`blks:(\d+)`)

func CreateRelation(
	_ context.Context,
	dbH handle.Database,
	name string,
	id uint64,
	defs []engine.TableDef) (err error) {
	schema, err := catalog.DefsToSchema(name, defs)
	if err != nil {
		return
	}

	if schema.Extra.BlockMaxRows == 0 {
		schema.Extra.BlockMaxRows = objectio.BlockMaxRows
		schema.Extra.ObjectMaxBlocks = uint32(options.DefaultBlocksPerObject)
	}

	_, err = dbH.CreateRelationWithID(schema, id)
	return err
}

// AppendDataToTable appends bat, whose columns attrs names, to rel. They must
// be the first columns of the table, in order.
func AppendDataToTable(ctx context.Context, rel handle.Relation, bat *batch.Batch, attrs []string) (err error) {
	schema := rel.Schema(false).(*catalog.Schema)
	if len(attrs) != len(bat.Vecs) {
		return moerr.NewInternalErrorf(ctx, "append to table %s: %d column names for %d columns", schema.Name, len(attrs), len(bat.Vecs))
	}
	for i, attr := range attrs {
		if schema.GetColIdx(attr) != i {
			return moerr.NewInternalErrorf(ctx, "append to table %s: column %d is %s, which the schema has at %d",
				schema.Name, i, attr, schema.GetColIdx(attr))
		}
	}
	tnBat := containers.ToTNBatch(bat)
	defer tnBat.Close()
	err = rel.Append(ctx, tnBat)
	return
}
