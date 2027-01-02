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

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// VectorTableLayout describes the shared tables and the space a plugin
// needs for additional tables.
type VectorTableLayout struct {
	MetadataType string
	StorageType  string
	ExtraTables  int
	TagInKey     bool
}

// BuildVectorIndexTables pairs the metadata and chunk tables with their index
// definitions, in that order. Plugins append their remaining tables.
func BuildVectorIndexTables(
	ctx CompilerContext, index *tree.Index, parts []string,
	layout VectorTableLayout,
) ([]*plan.IndexDef, []*plan.TableDef, error) {
	provenance := ClusterHasIndexProvenance(ctx)
	kinds := [...]string{layout.MetadataType, layout.StorageType}
	capacity := len(kinds) + layout.ExtraTables
	indexes := make([]*plan.IndexDef, len(kinds), capacity)
	tables := make([]*plan.TableDef, len(kinds), capacity)
	for i, kind := range kinds {
		name, err := util.BuildIndexTableName(ctx.GetContext(), false)
		if err != nil {
			return nil, nil, err
		}
		indexes[i], err = CreateIndexDef(ctx, index, name, kind, parts, false)
		if err != nil {
			return nil, nil, err
		}
		tables[i] = &plan.TableDef{
			Name:      name,
			TableType: kind,
			Defs: []*plan.TableDef_DefType{{
				Def: &plan.TableDef_DefType_Properties{Properties: &plan.PropertiesDef{
					Properties: []*plan.Property{{Key: catalog.SystemRelAttr_Kind, Value: kind}},
				}},
			}},
		}
	}
	defineVectorMetadata(tables[0], provenance)
	defineVectorStorage(tables[1], layout.TagInKey)
	return indexes, tables, nil
}

func vectorIndexColumn(name string, oid types.T, width int32) *plan.ColDef {
	col := &plan.ColDef{Name: name, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(oid), Width: width}, Default: &plan.Default{}}
	if oid == types.T_varchar {
		col.Typ.Charset = uint32(types.CharsetBinary)
	}
	return col
}

func defineVectorMetadata(table *plan.TableDef, provenance bool) {
	id := vectorIndexColumn(catalog.IndexMetadata_TblCol_Index_Id, types.T_varchar, 128)
	id.Primary = true
	table.Pkey = &plan.PrimaryKeyDef{Names: []string{id.Name}, PkeyColName: id.Name}
	width := 4
	if provenance {
		width = 6
	}
	table.Cols = make([]*plan.ColDef, 4, width)
	table.Cols[0] = id
	table.Cols[1] = vectorIndexColumn(catalog.IndexMetadata_TblCol_Checksum, types.T_varchar, types.MaxVarcharLen)
	table.Cols[2] = vectorIndexColumn(catalog.IndexMetadata_TblCol_Timestamp, types.T_int64, 0)
	table.Cols[3] = vectorIndexColumn(catalog.IndexMetadata_TblCol_Filesize, types.T_int64, 0)
	// Older CNs insert four positional values. Append provenance only when
	// the whole deployment can write the wider schema.
	if provenance {
		for _, name := range []string{catalog.IndexMetadata_TblCol_Nrow, catalog.IndexMetadata_TblCol_Build_Ts} {
			table.Cols = append(table.Cols, &plan.ColDef{
				Name:    name,
				Alg:     plan.CompressType_Lz4,
				Typ:     plan.Type{Id: int32(types.T_int64)},
				Default: ZeroInt64Default(),
			})
		}
	}
}

func defineVectorStorage(table *plan.TableDef, tagInKey bool) {
	id := vectorIndexColumn(catalog.IndexStorage_TblCol_Index_Id, types.T_varchar, 128)
	chunk := vectorIndexColumn(catalog.IndexStorage_TblCol_Chunk_Id, types.T_int64, 0)
	data := vectorIndexColumn(catalog.IndexStorage_TblCol_Data, types.T_blob, 65536)
	tag := vectorIndexColumn(catalog.IndexStorage_TblCol_Tag, types.T_int64, 0)
	hidden := MakeHiddenColDefByName(catalog.CPrimaryKeyColName)
	hidden.Alg = plan.CompressType_Lz4
	hidden.Primary = true
	table.Cols = []*plan.ColDef{id, chunk, data, tag, hidden}
	table.Pkey = &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName}
	if tagInKey {
		table.Pkey.Names = []string{id.Name, chunk.Name, tag.Name}
		table.Pkey.CompPkeyCol = hidden
	} else {
		// The two-part key references the tag column in the plan.
		table.Pkey.Names = []string{id.Name, chunk.Name}
		table.Pkey.CompPkeyCol = tag
	}
}
