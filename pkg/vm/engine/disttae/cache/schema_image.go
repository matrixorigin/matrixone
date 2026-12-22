// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cache

import (
	"reflect"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// A local, version-specific image of a completed schema. Keep the original
// constraint bytes and sparse type exceptions, not the planner graph.
// Both are immutable and already owned by this version.
type schemaImage struct {
	constraint schemaConstraint
	residual   []candidateResidual
	data       []byte
}

func encodeSchemaImage(src *candidateSchema) (schemaImage, error) {
	// Only the input to projectColumns is variable. Reconstruct normalized
	// names, the name index, table properties and compound keys on demand.
	cols := make([]plan.ColDef, len(src.planner.Cols))
	msg := plan.TableDef{Cols: make([]*plan.ColDef, len(cols))}
	for i, col := range src.planner.Cols {
		cols[i] = *col
		cols[i].Name = ""
		cols[i].Typ.Table = ""
		msg.Cols[i] = &cols[i]
	}
	data, err := msg.Marshal()
	if err != nil {
		return schemaImage{}, err
	}
	return schemaImage{
		constraint: src.constraint, residual: src.residual,
		data: data,
	}, nil
}

func (img schemaImage) decode(item *TableItem) (*candidateSchema, error) {
	var msg plan.TableDef
	if err := msg.Unmarshal(img.data); err != nil {
		return nil, err
	}
	// projectColumns always publishes a non-nil slice, even with no columns.
	if msg.Cols == nil {
		msg.Cols = []*plan.ColDef{}
	}
	var constraints []engine.TableDef
	if len(img.constraint.raw) > 0 {
		c, err := img.constraint.decode()
		if err != nil {
			return nil, err
		}
		constraints = []engine.TableDef{c}
	}
	names := make(map[string]int32, len(msg.Cols))
	var cluster *plan.ClusterByDef
	var zero [2]*plan.Default
	for i, c := range msg.Cols {
		c.Name = sqlcompat.ToLower(c.OriginName)
		c.Typ.Table = item.Name
		names[c.Name] = int32(i)
		if c.ClusterBy {
			cluster = &plan.ClusterByDef{Name: c.Name}
		}
		if plan.CatalogZeroDefault(c.Default) {
			slot := 0
			if c.Default.NullAbility {
				slot = 1
			}
			if zero[slot] == nil {
				zero[slot] = c.Default
			}
			c.Default = zero[slot]
		}
	}
	p := assembleTableDef(item, constraints, msg.Cols, names, cluster)
	if p == nil {
		return nil, moerr.NewInternalErrorNoCtx("invalid catalog schema")
	}
	return &candidateSchema{planner: p, constraint: img.constraint, residual: img.residual}, nil
}

// Reject any lossy round trip while the original object is still available.
// In particular, protobuf alone need not preserve nil vs empty fields.
func checkedSchemaImage(item *TableItem, src *candidateSchema) (schemaImage, error) {
	img, err := encodeSchemaImage(src)
	if err != nil {
		return schemaImage{}, err
	}
	roundTrip, err := img.decode(item)
	if err != nil {
		return schemaImage{}, err
	}
	if !reflect.DeepEqual(src, roundTrip) {
		return schemaImage{}, moerr.NewInternalErrorNoCtx("lossy catalog schema image")
	}
	return img, nil
}
