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

package hms

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"

	api "github.com/beltran/gohive/v2/hive_metastore"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

type Column struct{ Name, Type string }
type Table struct {
	Database, Name, Location string
	Columns, PartitionKeys   []Column
}
type Partition struct {
	Location string
	// Values are ordered by Table.PartitionKeys and already unescaped by HMS.
	Values []string
}

const (
	parquetInput     = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
	parquetSerde     = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
	DefaultPartition = "__HIVE_DEFAULT_PARTITION__"
)

func validateStorage(sd *api.StorageDescriptor) error {
	if sd == nil || sd.Location == "" {
		return moerr.NewInvalidInputNoCtx("missing Hive storage descriptor or location")
	}
	if sd.InputFormat != parquetInput || sd.SerdeInfo == nil || sd.SerdeInfo.SerializationLib != parquetSerde {
		return moerr.NewNotSupportedNoCtx("only ordinary Hive Parquet input format and ParquetHiveSerDe are supported")
	}
	if sd.GetStoredAsSubDirectories() {
		return moerr.NewNotSupportedNoCtx("Hive subdirectory layouts are unsupported")
	}
	if strings.EqualFold(sd.SerdeInfo.Parameters["parquet.column.index.access"], "true") {
		return moerr.NewNotSupportedNoCtx("positional Hive Parquet schema mapping is unsupported")
	}
	return nil
}

func columns(fields []*api.FieldSchema, partition bool, seen map[string]bool) ([]Column, error) {
	cols := make([]Column, 0, len(fields))
	for _, f := range fields {
		if f == nil || f.Name == "" {
			return nil, moerr.NewInvalidInputNoCtx("empty Hive column")
		}
		key := strings.ToLower(f.Name)
		if seen[key] {
			return nil, moerr.NewInvalidInputNoCtxf("ambiguous Hive column %q", f.Name)
		}
		seen[key] = true
		t := strings.ToLower(f.Type)
		switch t {
		case "tinyint", "smallint", "int", "bigint", "string", "date":
		case "boolean", "float", "double":
			if partition {
				return nil, moerr.NewNotSupportedNoCtxf("unsupported Hive partition type %q", f.Type)
			}
		default:
			return nil, moerr.NewNotSupportedNoCtxf("unsupported Hive column type %q", f.Type)
		}
		cols = append(cols, Column{key, t})
	}
	return cols, nil
}

func bindTable(raw *api.Table, db, name string) (*Table, error) {
	if raw == nil || !strings.EqualFold(raw.DbName, db) || !strings.EqualFold(raw.TableName, name) {
		return nil, moerr.NewInternalErrorNoCtx("Hive Metastore returned a different table")
	}
	if raw.TableType != "MANAGED_TABLE" && raw.TableType != "EXTERNAL_TABLE" {
		return nil, moerr.NewNotSupportedNoCtxf("unsupported Hive table type %q", raw.TableType)
	}
	for k, v := range raw.Parameters {
		switch strings.ToLower(k) {
		case "transactional":
			if !strings.EqualFold(v, "false") {
				return nil, moerr.NewNotSupportedNoCtx("transactional Hive table is unsupported")
			}
		case "storage_handler", "metadata_location", "table_type":
			if v != "" {
				return nil, moerr.NewNotSupportedNoCtx("Hive storage handlers and special table formats are unsupported")
			}
		case "parquet.column.index.access":
			if strings.EqualFold(v, "true") {
				return nil, moerr.NewNotSupportedNoCtx("positional Hive Parquet schema mapping is unsupported")
			}
		}
	}
	if err := validateStorage(raw.Sd); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	physical, err := columns(raw.Sd.Cols, false, seen)
	if err != nil {
		return nil, err
	}
	keys, err := columns(raw.PartitionKeys, true, seen)
	if err != nil {
		return nil, err
	}
	if len(physical) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("Hive table has no physical columns")
	}
	return &Table{raw.DbName, raw.TableName, raw.Sd.Location, physical, keys}, nil
}

func GetTable(ctx context.Context, uri, db, name string) (*Table, error) {
	return run(ctx, uri, func(ctx context.Context, c *client) (*Table, error) {
		raw, err := c.GetTable(ctx, db, name)
		if err != nil {
			return nil, err
		}
		return bindTable(raw, db, name)
	})
}

// Partition names use Hive's escaped key=value components. Decode names only
// to reconcile a batch response by identity (HMS need not preserve order).
func partitionIdentity(name string, keys []Column) (string, error) {
	parts := strings.Split(name, "/")
	if len(parts) != len(keys) {
		return "", moerr.NewInternalErrorNoCtx("invalid HMS partition name arity")
	}
	values := make([]string, len(parts))
	for i, part := range parts {
		key, v, ok := strings.Cut(part, "=")
		k, err := url.PathUnescape(key)
		if !ok || err != nil || !strings.EqualFold(k, keys[i].Name) {
			return "", moerr.NewInternalErrorNoCtx("invalid HMS partition key")
		}
		values[i], err = url.PathUnescape(v)
		if err != nil {
			return "", moerr.NewInternalErrorNoCtx("invalid HMS partition value escape")
		}
	}
	return valueIdentity(values), nil
}

func valueIdentity(values []string) string {
	var b strings.Builder
	for _, v := range values {
		fmt.Fprintf(&b, "%d:", len(v))
		b.WriteString(v)
	}
	return b.String()
}

func GetPartitions(ctx context.Context, uri string, t *Table) ([]Partition, error) {
	return getPartitions(ctx, uri, t, maxPartitions)
}

func getPartitions(ctx context.Context, uri string, t *Table, limit int16) ([]Partition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if t == nil {
		return nil, moerr.NewInvalidInput(ctx, "missing Hive table")
	}
	if len(t.PartitionKeys) == 0 {
		return []Partition{{Location: t.Location}}, nil
	}
	return run(ctx, uri, func(ctx context.Context, c *client) ([]Partition, error) {
		names, err := c.GetPartitionNames(ctx, t.Database, t.Name, limit+1)
		if err != nil {
			return nil, err
		}
		if len(names) > int(limit) {
			return nil, moerr.NewInvalidInputf(ctx, "Hive partition count exceeds %d", limit)
		}
		seen := make(map[string]bool, len(names))
		result := make([]Partition, 0, len(names))
		for group := range slices.Chunk(names, batchSize) {
			want := make(map[string]bool, len(group))
			for _, name := range group {
				id, err := partitionIdentity(name, t.PartitionKeys)
				if err != nil {
					return nil, err
				}
				if seen[id] {
					return nil, moerr.NewInternalError(ctx, "duplicate registered Hive partition")
				}
				seen[id] = true
				want[id] = true
			}
			if err := c.capRPC(ctx); err != nil {
				return nil, err
			}
			partitions, err := c.GetPartitionsByNames(ctx, t.Database, t.Name, group)
			if err != nil {
				return nil, err
			}
			if len(partitions) != len(group) {
				return nil, moerr.NewInternalError(ctx, "registered Hive partitions changed during planning")
			}
			for _, p := range partitions {
				if p == nil || !strings.EqualFold(p.DbName, t.Database) || !strings.EqualFold(p.TableName, t.Name) || len(p.Values) != len(t.PartitionKeys) {
					return nil, moerr.NewInternalError(ctx, "unexpected Hive partition identity")
				}
				id := valueIdentity(p.Values)
				if !want[id] {
					return nil, moerr.NewInternalError(ctx, "unrequested Hive partition in batch reply")
				}
				delete(want, id)
				if err := validateStorage(p.Sd); err != nil {
					return nil, err
				}
				physical, err := columns(p.Sd.Cols, false, map[string]bool{})
				if err != nil {
					return nil, err
				}
				// ADD COLUMNS without CASCADE leaves older partition descriptors
				// with the original prefix. Hive Parquet readers still use the
				// table schema for these appended columns.
				if len(physical) == 0 || len(physical) > len(t.Columns) || !slices.Equal(physical, t.Columns[:len(physical)]) {
					return nil, moerr.NewInvalidInput(ctx, "Hive partition physical schema differs from table")
				}
				result = append(result, Partition{p.Sd.Location, p.Values})
			}
		}
		return result, nil
	})
}
