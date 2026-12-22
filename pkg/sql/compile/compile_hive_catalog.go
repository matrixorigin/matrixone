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
	"cmp"
	"context"
	"encoding/json"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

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

var causeHiveCatalogPlanningTimeout = moerr.NewInternalError(moerr.NoReportContext(), "Hive catalog planning timed out")

// Resolve both metastore membership and storage authority at each execution.
func (c *Compile) listHiveCatalogFiles(node *plan.Node, param *tree.ExternParam) ([]string, []int64, error) {
	ctx, cancel := context.WithTimeoutCause(param.Ctx, time.Minute, causeHiveCatalogPlanningTimeout)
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
	s, err = stageutil.ExpandHiveStage(s, c.proc)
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
	parallel := 1
	if resolve := c.proc.GetResolveVariableFunc(); resolve != nil {
		value, e := resolveHivePartitionIntVar(resolve, hivePartitionListConcurrencyVar)
		if e != nil {
			return nil, nil, e
		}
		parallel = int(min(max(value, 1), hiveCatalogMaxListConcurrency))
	}
	started := time.Now()
	files, sizes, manifest, err := enumerateHiveFiles(ctx, s.Url, parts, len(ref.PartitionKeys), listDir, keep, parallel)
	stats.DiscoveryDuration = time.Since(started)
	stats.ListConcurrency = min(parallel, stats.ListCalls)
	if err != nil {
		return nil, nil, moerr.AttachCause(ctx, err)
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
	hiveCatalogMaxListConcurrency = 32
	hiveMaxFiles                  = 100000
	hiveMaxScanBytes              = 64 << 20
)

// Each worker owns one result slice at a time. Only the coordinator publishes
// the completed manifest after all workers have exited successfully.
type hiveCatalogLocation struct {
	key      string
	dirOrder string
	values   []string
	files    []external.PartitionFileEntry
}

func enumerateHiveFiles(ctx context.Context, root *url.URL, parts []hms.Partition, arity int, list external.ListDirFunc, keep func([]string) bool, parallel int) ([]string, []int64, *tree.HiveScanFiles, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	locations := make([]hiveCatalogLocation, 0, len(parts))
	var metadataBytes int64
	for _, part := range parts {
		key, err := hiveLocationKey(ctx, root, part.Location)
		if err != nil {
			return nil, nil, nil, err
		}
		if len(part.Values) != arity {
			return nil, nil, nil, moerr.NewInvalidInput(ctx, "Hive partition value count differs from declared keys")
		}
		metadataBytes += 2*int64(len(key)) + 48
		for _, v := range part.Values {
			metadataBytes += int64(len(v)) + 24
		}
		if metadataBytes > hiveMaxScanBytes {
			return nil, nil, nil, moerr.NewInvalidInput(ctx, "Hive scan exceeds metadata budget")
		}
		locations = append(locations, hiveCatalogLocation{key: key, dirOrder: strings.TrimSuffix(key, "/") + "/", values: part.Values})
	}
	// Include the trailing slash in the ordering: a sibling such as /x-y
	// must not conceal an overlap between /x and /x/y.
	slices.SortFunc(locations, func(a, b hiveCatalogLocation) int { return cmp.Compare(a.dirOrder, b.dirOrder) })
	for i := 1; i < len(locations); i++ {
		if strings.HasPrefix(locations[i].dirOrder, locations[i-1].dirOrder) {
			return nil, nil, nil, moerr.NewInvalidInput(ctx, "registered Hive locations overlap")
		}
	}
	if keep != nil {
		locations = slices.DeleteFunc(locations, func(loc hiveCatalogLocation) bool { return !keep(loc.values) })
	}
	var next, count, charged atomic.Int64
	charged.Store(metadataBytes)
	worker := func(ctx context.Context) error {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			i := int(next.Add(1) - 1)
			if i >= len(locations) {
				return nil
			}
			loc := &locations[i]
			for entry, err := range list(ctx, loc.key) {
				if err != nil {
					return err
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				if entry == nil || entry.Size < 0 {
					return moerr.NewInvalidInput(ctx, "invalid entry in Hive file listing")
				}
				if external.IsHiddenFile(entry.Name) {
					continue
				}
				if entry.IsDir {
					return moerr.NewNotSupported(ctx, "nested directories in a registered Hive partition")
				}
				if entry.Name == "" || strings.ContainsAny(entry.Name, "/\\\x00") {
					return moerr.NewInvalidInput(ctx, "invalid Hive data file name")
				}
				file := path.Join(loc.key, entry.Name)
				if count.Add(1) > hiveMaxFiles || charged.Add(int64(len(file))+112) > hiveMaxScanBytes {
					return moerr.NewInvalidInput(ctx, "Hive scan exceeds file or metadata budget")
				}
				loc.files = append(loc.files, external.PartitionFileEntry{FilePath: file, FileSize: entry.Size})
			}
			slices.SortFunc(loc.files, func(a, b external.PartitionFileEntry) int {
				return cmp.Compare(a.FilePath, b.FilePath)
			})
		}
	}
	workers := min(max(parallel, 1), hiveCatalogMaxListConcurrency, len(locations))
	if workers == 1 {
		if err := worker(ctx); err != nil {
			return nil, nil, nil, err
		}
	} else if workers > 1 {
		group, gctx := errgroup.WithContext(ctx)
		for range workers {
			group.Go(func() error { return worker(gctx) })
		}
		if err := group.Wait(); err != nil {
			return nil, nil, nil, err
		}
	}
	n := int(count.Load())
	files := make([]string, 0, n)
	sizes := make([]int64, 0, n)
	manifest := &tree.HiveScanFiles{FilePartition: make(map[string]int, n)}
	for i, loc := range locations {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		vals := make([]*string, arity)
		for j, v := range loc.values {
			if v != external.HiveDefaultPartition {
				vals[j] = &loc.values[j]
			}
		}
		manifest.Values = append(manifest.Values, vals)
		for _, f := range loc.files {
			if _, exists := manifest.FilePartition[f.FilePath]; exists {
				return nil, nil, nil, moerr.NewInvalidInput(ctx, "duplicate Hive data file")
			}
			manifest.FilePartition[f.FilePath] = i
			files = append(files, f.FilePath)
			sizes = append(sizes, f.FileSize)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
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
