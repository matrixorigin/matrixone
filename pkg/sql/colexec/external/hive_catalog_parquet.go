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

package external

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/parquet-go/parquet-go"
)

// Hive aliases use the declared schema even for count(*) and partition-only
// projections. LOAD's permissive cross-type mappers have different semantics.
func validateHiveParquetSchema(ctx context.Context, root *parquet.Column, ref *tree.HiveTableRef) error {
	lookup := newParquetColumnLookup(root)
	for _, key := range ref.PartitionKeys {
		col, err := lookup.find(ctx, key.Name)
		if err != nil {
			return err
		}
		if col != nil {
			return moerr.NewInvalidInputf(ctx, "Hive partition column %q also occurs in the Parquet file", key.Name)
		}
	}
	for _, field := range ref.Columns {
		col, err := lookup.find(ctx, field.Name)
		if err != nil {
			return err
		}
		// Ordinary Hive data columns are nullable. Older files may lack a
		// column added to the table; the reader materializes a NULL vector.
		if col == nil {
			continue
		}
		if !col.Leaf() || col.Repeated() || !compatibleHiveParquetType(field.Type, col.Type()) {
			return moerr.NewInvalidInputf(ctx, "Hive column %q (%s) is incompatible with the Parquet schema", field.Name, field.Type)
		}
	}
	return nil
}

func compatibleHiveParquetType(name string, st parquet.Type) bool {
	l, k := st.LogicalType(), st.Kind()
	switch name {
	case "boolean":
		return k == parquet.Boolean && l == nil
	case "float":
		return k == parquet.Float && l == nil
	case "double":
		return k == parquet.Double && l == nil
	case "date":
		return k == parquet.Int32 && l != nil && l.Date != nil
	case "string":
		return k == parquet.ByteArray && l != nil && l.UTF8 != nil
	case "tinyint", "smallint", "int", "bigint":
		var width int8
		switch name {
		case "tinyint":
			width = 8
		case "smallint":
			width = 16
		case "int":
			width = 32
		case "bigint":
			width = 64
		}
		if width == 64 && k != parquet.Int64 || width != 64 && k != parquet.Int32 {
			return false
		}
		if l == nil {
			return width == 32 || width == 64
		}
		return l.Integer != nil && l.Integer.IsSigned && l.Integer.BitWidth == width
	}
	return false
}
