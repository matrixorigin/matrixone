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
	"encoding/json"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/hive/hms"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/hivecatalog"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/stage/stageutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func (c *Compile) bindHiveCatalogScan(node *plan.Node) (*tree.ExternParam, error) {
	var p tree.ExternParam
	if err := json.Unmarshal([]byte(node.TableDef.Createsql), &p); err != nil {
		return nil, err
	}
	ref := p.HiveTable
	ctx := c.proc.Ctx
	if ref == nil || ref.CatalogID == 0 || !p.HivePartitioning || p.Format != tree.PARQUET ||
		!slices.Equal(p.Option, []string{"hive_catalog_version", "1"}) ||
		len(p.HivePartitionCols) != len(ref.PartitionKeys) || len(p.HivePartitionColTypes) != len(ref.PartitionKeys) {
		return nil, moerr.NewInvalidInput(ctx, "invalid Hive catalog table binding")
	}
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	if account != ref.AccountID {
		return nil, moerr.NewInvalidInput(ctx, "Hive catalog bindings cannot cross accounts")
	}
	p.Option = nil
	p.Ctx = process.SQLFileAccessContext(ctx, c.proc)
	p.FileService = c.proc.Base.FileService
	p.ExternType = int32(plan.ExternType_EXTERNAL_TB)
	return &p, nil
}

func sameHiveColumns(local []tree.HiveColumn, remote []hms.Column) bool {
	if len(local) != len(remote) {
		return false
	}
	for i, c := range local {
		if !strings.EqualFold(c.Name, remote[i].Name) || !strings.EqualFold(c.Type, remote[i].Type) {
			return false
		}
	}
	return true
}

// Resolve both metastore membership and storage authority at each execution.
func (c *Compile) listHiveCatalogFiles(node *plan.Node, param *tree.ExternParam) ([]string, []int64, error) {
	ctx, cancel := context.WithTimeout(param.Ctx, 60*time.Second)
	defer cancel()
	ref := param.HiveTable
	catalog, err := hivecatalog.Resolve(ctx, c.proc, ref.Catalog)
	if err != nil {
		return nil, nil, err
	}
	if catalog.ID != ref.CatalogID {
		return nil, nil, moerr.NewInvalidInput(ctx, "Hive catalog was replaced; recreate the table binding")
	}
	s, err := stageutil.StageLoadCatalog(c.proc, catalog.Stage)
	if err != nil {
		return nil, nil, err
	}
	s, err = stageutil.ExpandSubStage(s, c.proc)
	if err != nil {
		return nil, nil, err
	}
	if err = sqlplan.InitStageS3Param(param, s); err != nil {
		return nil, nil, err
	}
	if err = sqlplan.AuthorizeExternalFileAccess(param, c.proc); err != nil {
		return nil, nil, err
	}
	tbl, err := hms.GetTable(ctx, catalog.Endpoint, ref.Database, ref.Table)
	if err != nil {
		return nil, nil, err
	}
	if !sameHiveColumns(ref.Columns, tbl.Columns) || !sameHiveColumns(ref.PartitionKeys, tbl.PartitionKeys) {
		return nil, nil, moerr.NewInvalidInput(ctx, "Hive table schema changed; recreate the table binding")
	}
	if _, err = hiveLocationKey(ctx, s.Url, tbl.Location); err != nil {
		return nil, nil, err
	}
	parts, err := hms.GetPartitions(ctx, catalog.Endpoint, tbl)
	if err != nil {
		return nil, nil, err
	}
	listDir, closeFS := external.NewListDirFunc(param)
	defer closeFS()
	stats := &external.PartitionDiscoveryResult{}
	columns := toLowerSet(param.HivePartitionCols)
	filter := external.ExtractPartitionPruneExprFromExprs(node.TableDef, node.FilterList, columns)
	columnTypes := make(map[string]tree.HivePartColType, len(param.HivePartitionCols))
	for i, name := range param.HivePartitionCols {
		columnTypes[name] = param.HivePartitionColTypes[i]
	}
	values := make(map[string]string, len(columns))
	keep := func(part []string) bool {
		if filter != nil {
			for i, name := range param.HivePartitionCols {
				values[name] = part[i]
			}
			if filter.EvalPartial(values, columnTypes) == external.MatchFalse {
				stats.PrunedCount++
				return false
			}
		}
		stats.PartitionCount++
		stats.ListCalls++
		return true
	}
	files, sizes, manifest, err := enumerateHiveFiles(ctx, s.Url, parts, len(ref.PartitionKeys), listDir, keep)
	if err != nil {
		return nil, nil, err
	}
	updateHivePartitionScanStats(node, ref.Database+"."+ref.Table, stats, sizes)
	param.HiveFiles = manifest
	return files, sizes, nil
}

// HMS locations are URIs; compared keys are decoded exactly once. Segment
// boundaries keep a sibling prefix from inheriting the stage's authority.
func hiveLocationKey(ctx context.Context, root *url.URL, location string) (string, error) {
	u, err := url.Parse(location)
	if err != nil || (u.Scheme != "s3" && u.Scheme != "s3a") || u.Host == "" || u.Host != root.Host ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(strings.ToLower(u.EscapedPath()), "%2f") {
		return "", moerr.NewInvalidInput(ctx, "Hive LOCATION must be an S3 URI in the configured stage")
	}
	key := strings.TrimSuffix(u.Path, "/")
	if key == "" {
		key = "/"
	}
	prefix := path.Clean("/" + root.Path)
	if path.Clean(key) != key || strings.ContainsAny(key, "\\\x00") || (prefix != "/" && key != prefix && !strings.HasPrefix(key, prefix+"/")) {
		return "", moerr.NewInvalidInput(ctx, "Hive LOCATION is outside the configured stage or has ambiguous path segments")
	}
	return key, nil
}

const (
	hiveMaxFiles     = 100000
	hiveMaxScanBytes = 64 << 20
)

func enumerateHiveFiles(ctx context.Context, root *url.URL, parts []hms.Partition, arity int, list external.ListDirFunc, keep func([]string) bool) ([]string, []int64, *tree.HiveScanFiles, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	locations := make([]string, len(parts))
	ordered := make([]string, len(parts))
	for i, p := range parts {
		key, err := hiveLocationKey(ctx, root, p.Location)
		if err != nil {
			return nil, nil, nil, err
		}
		if len(p.Values) != arity {
			return nil, nil, nil, moerr.NewInvalidInput(ctx, "Hive partition value count differs from declared keys")
		}
		locations[i] = key
		ordered[i] = strings.TrimSuffix(key, "/") + "/"
	}
	slices.Sort(ordered)
	for i := 1; i < len(ordered); i++ {
		if strings.HasPrefix(ordered[i], ordered[i-1]) {
			return nil, nil, nil, moerr.NewInvalidInput(ctx, "registered Hive locations overlap")
		}
	}
	manifest := &tree.HiveScanFiles{FilePartition: make(map[string]int)}
	var files []string
	var sizes []int64
	var budget int
	for i, key := range locations {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		for _, v := range parts[i].Values {
			budget += len(v) + 24
		}
		budget += len(key) + 32
		if budget > hiveMaxScanBytes {
			return nil, nil, nil, moerr.NewInvalidInput(ctx, "Hive scan exceeds metadata budget")
		}
		if keep != nil && !keep(parts[i].Values) {
			continue
		}
		idx := len(manifest.Values)
		vals := make([]*string, arity)
		for j, v := range parts[i].Values {
			if v != external.HiveDefaultPartition {
				vals[j] = &parts[i].Values[j]
			}
		}
		manifest.Values = append(manifest.Values, vals)
		for entry, err := range list(ctx, key) {
			if err != nil {
				return nil, nil, nil, err
			}
			if err := ctx.Err(); err != nil {
				return nil, nil, nil, err
			}
			if entry == nil || entry.Size < 0 {
				return nil, nil, nil, moerr.NewInvalidInput(ctx, "invalid entry in Hive file listing")
			}
			if external.IsHiddenFile(entry.Name) {
				continue
			}
			if entry.IsDir {
				return nil, nil, nil, moerr.NewNotSupported(ctx, "nested directories in a registered Hive partition")
			}
			if entry.Name == "" || strings.ContainsAny(entry.Name, "/\\\x00") {
				return nil, nil, nil, moerr.NewInvalidInput(ctx, "invalid Hive data file name")
			}
			file := path.Join(key, entry.Name)
			if _, exists := manifest.FilePartition[file]; exists {
				return nil, nil, nil, moerr.NewInvalidInput(ctx, "duplicate Hive data file")
			}
			budget += len(file) + 112
			if len(files) >= hiveMaxFiles || budget > hiveMaxScanBytes {
				return nil, nil, nil, moerr.NewInvalidInput(ctx, "Hive scan exceeds file or metadata budget")
			}
			manifest.FilePartition[file] = idx
			files = append(files, file)
			sizes = append(sizes, entry.Size)
		}
	}
	return files, sizes, manifest, nil
}

func shardHiveFiles(ctx context.Context, all *tree.HiveScanFiles, files []string) (*tree.HiveScanFiles, error) {
	out := &tree.HiveScanFiles{FilePartition: make(map[string]int, len(files))}
	mapped := make(map[int]int)
	for _, file := range files {
		i, ok := all.FilePartition[file]
		if !ok || i < 0 || i >= len(all.Values) {
			return nil, moerr.NewInvalidInput(ctx, "Hive shard is missing partition metadata")
		}
		j, ok := mapped[i]
		if !ok {
			j = len(out.Values)
			mapped[i] = j
			out.Values = append(out.Values, all.Values[i])
		}
		out.FilePartition[file] = j
	}
	return out, nil
}
