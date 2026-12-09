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
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/iceberg/catalog"
	icebergio "github.com/matrixorigin/matrixone/pkg/iceberg/io"
	"github.com/matrixorigin/matrixone/pkg/iceberg/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

func TestIcebergParquetRowGroupScan(t *testing.T) {
	testIcebergParquetRowGroupScan(t, false)
}

func TestIcebergParquetMixedRowGroupScan(t *testing.T) {
	testIcebergParquetRowGroupScan(t, true)
}

func testIcebergParquetRowGroupScan(t *testing.T, mixed bool) {
	t.Helper()
	ctx := t.Context()
	const (
		tablePath     = "s3://warehouse/orders/"
		dataPath      = tablePath + "data/rows.parquet"
		wholePath     = tablePath + "data/whole.parquet"
		manifestPath  = tablePath + "metadata/manifest.avro"
		listPath      = tablePath + "metadata/snap-1.avro"
		tableMetadata = `{
			"format-version":2, "table-uuid":"1b4f2a11-3ef8-4e66-93cc-3d43d44f7b11",
			"location":"` + tablePath + `", "last-sequence-number":1,
			"last-updated-ms":1710000000000, "current-schema-id":0,
			"schemas":[{"schema-id":0,"fields":[
				{"id":1,"name":"id","required":true,"type":"long"},
				{"id":2,"name":"amount","required":true,"type":"long"}
			]}],
			"default-spec-id":0, "partition-specs":[{"spec-id":0,"fields":[]}],
			"current-snapshot-id":1, "snapshots":[{"snapshot-id":1,"sequence-number":1,
				"timestamp-ms":1710000000000,"manifest-list":"` + listPath + `","schema-id":0}],
			"refs":{"main":{"snapshot-id":1,"type":"branch"}}
		}`
	)
	type row struct {
		ID     int64 `parquet:"id,id(1)"`
		Amount int64 `parquet:"amount,id(2)"`
	}
	rows := []row{{1, 2}, {101, 202}, {201, 2}}
	var data bytes.Buffer
	require.NoError(t, parquet.Write(&data, rows, parquet.MaxRowsPerRowGroup(1)))
	size := int64(data.Len())
	file, err := parquet.OpenFile(bytes.NewReader(data.Bytes()), size)
	require.NoError(t, err)
	require.Len(t, file.RowGroups(), 3)

	table, err := metadata.ParseTableMetadata([]byte(tableMetadata), tablePath+"metadata/v1.json")
	require.NoError(t, err)
	entries := []api.ManifestEntry{{
		Status: api.ManifestEntryAdded, SnapshotID: 1,
		DataFile: api.DataFile{
			FilePath: dataPath, FileFormat: "parquet", FileSizeInBytes: size, RecordCount: int64(len(rows)),
		},
	}}
	payloads := map[string][]byte{dataPath: data.Bytes()}
	wholeRow := row{301, 2}
	totalRows := int64(len(rows))
	if mixed {
		var whole bytes.Buffer
		require.NoError(t, parquet.Write(&whole, []row{wholeRow}))
		payloads[wholePath] = whole.Bytes()
		entries = append(entries, api.ManifestEntry{
			Status: api.ManifestEntryAdded, SnapshotID: 1,
			DataFile: api.DataFile{
				FilePath: wholePath, FileFormat: "parquet", FileSizeInBytes: int64(whole.Len()), RecordCount: 1,
			},
		})
		totalRows++
	}
	manifest, err := metadata.EncodeManifest(entries, metadata.ManifestWriteOptions{
		FormatVersion: 2, Schema: table.Schemas[0], Content: api.ManifestContentData,
	})
	require.NoError(t, err)
	list, err := metadata.EncodeManifestList([]api.ManifestFile{{
		Path: manifestPath, Length: int64(len(manifest)), AddedSnapshotID: 1, Content: api.ManifestContentData,
		SequenceNumber: 1, AddedFilesCount: len(entries), AddedRowsCount: totalRows,
	}}, metadata.ManifestListWriteOptions{FormatVersion: 2, SnapshotID: 1, SequenceNumber: 1})
	require.NoError(t, err)
	fs, err := fileservice.NewMemoryFS("iceberg-row-group-scan", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	payloads[manifestPath], payloads[listPath] = manifest, list
	for location, payload := range payloads {
		require.NoError(t, fs.Write(ctx, fileservice.IOVector{
			FilePath: strings.TrimPrefix(location, tablePath),
			Entries:  []fileservice.IOEntry{{Size: int64(len(payload)), Data: payload}},
		}))
	}
	reader := icebergio.ProviderObjectReader{
		Provider: icebergio.ScopedProvider{FileService: fs},
		ScopeForLocation: func(location string) icebergio.ObjectScope {
			return icebergio.ObjectScope{CatalogID: 7, StorageLocation: strings.TrimPrefix(location, tablePath),
				Bucket: "warehouse", Endpoint: "s3.amazonaws.com", Region: "us-east-1", Principal: "scan-test"}
		},
	}
	planner := metadata.LocalScanPlanner{
		Catalog: &catalog.MockClient{
			LoadTableFunc: func(context.Context, api.LoadTableRequest) (*api.LoadTableResponse, error) {
				return &api.LoadTableResponse{
					MetadataLocation: tablePath + "metadata/v1.json",
					MetadataJSON:     []byte(tableMetadata),
				}, nil
			},
		},
		Metadata:     metadata.NativeFacade{},
		ObjectReader: reader,
	}

	type scanCase struct {
		name          string
		op            api.PruneOp
		predicateCol  int
		value         int64
		pruned        int
		projectAmount bool
		want          []row
	}
	cases := []scanCase{
		{name: "full_scan", projectAmount: true, want: rows},
		{name: "predicate_keeps_all_groups", op: api.PruneOpGT, projectAmount: true, want: rows},
		{name: "predicate_selects_first_group", op: api.PruneOpEQ, value: 1, pruned: 2, projectAmount: true, want: rows[:1]},
		{name: "predicate_selects_later_group", op: api.PruneOpEQ, value: 101, pruned: 2, projectAmount: true, want: rows[1:2]},
		{name: "predicate_projects_id", op: api.PruneOpEQ, value: 1, pruned: 2, want: []row{{ID: 1}}},
		{name: "predicate_selects_nonadjacent_groups", op: api.PruneOpEQ, predicateCol: 2, value: 2, pruned: 1, projectAmount: true, want: []row{rows[0], rows[2]}},
		{name: "predicate_prunes_all_groups", op: api.PruneOpEQ, value: 2, pruned: 3},
	}
	if mixed {
		cases = []scanCase{
			{name: "full_scan", projectAmount: true, want: []row{rows[0], rows[1], rows[2], wholeRow}},
			{name: "predicate_selects_nonadjacent_groups", op: api.PruneOpEQ, predicateCol: 2, value: 2, pruned: 1, projectAmount: true, want: []row{rows[0], rows[2], wholeRow}},
		}
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			req := api.ScanPlanRequest{
				Namespace: api.Namespace{"sales"}, Table: "orders", Ref: "main", ProjectionIDs: []int{1},
			}
			node := &plan.Node{TableDef: &plan.TableDef{Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
			}}}
			if tt.projectAmount {
				req.ProjectionIDs = append(req.ProjectionIDs, 2)
				node.TableDef.Cols = append(node.TableDef.Cols, &plan.ColDef{
					Name: "amount", Typ: plan.Type{Id: int32(types.T_int64)},
				})
			}
			if tt.op != "" {
				fieldID := tt.predicateCol
				if fieldID == 0 {
					fieldID = 1
				}
				req.EnableRowGroupPlanning = true
				req.PrunePredicates = []api.PrunePredicate{{
					FieldID: fieldID, Op: tt.op, Literal: api.PruneLiteral{Kind: api.TypeLong, Int64: tt.value},
				}}
			}
			scan, err := planner.PlanScan(ctx, req)
			require.NoError(t, err)
			require.Equal(t, tt.pruned, scan.Profile.RowGroupsPruned)
			wantDataTasks := 1
			if tt.pruned > 0 {
				wantDataTasks = len(rows) - tt.pruned
			}
			var dataTasks, wholeTasks int
			for _, task := range scan.DataTasks {
				if task.DataFile.FilePath == wholePath {
					require.Empty(t, task.RowGroups)
					wholeTasks++
					continue
				}
				require.Equal(t, dataPath, task.DataFile.FilePath)
				dataTasks++
				if tt.pruned > 0 {
					require.Len(t, task.RowGroups, 1)
					t.Logf("physical file size %d, row-group %d estimated bytes %d", size, task.RowGroups[0].Ordinal, task.RowGroups[0].Bytes)
				} else {
					require.Empty(t, task.RowGroups)
				}
			}
			require.Equal(t, wantDataTasks, dataTasks)
			if mixed {
				require.Equal(t, 1, wholeTasks)
			} else {
				require.Zero(t, wholeTasks)
			}

			ref, err := icebergio.RegisterObjectIOProvider(ctx, reader.Provider, reader.ScopeForLocation, time.Minute)
			require.NoError(t, err)
			defer icebergio.ReleaseObjectIORef(ref)
			runtime, err := icebergScanPlanToRuntimeForTable(ctx, scan, ref, node.TableDef)
			require.NoError(t, err)
			c := NewMockCompile(t)
			c.anal = &AnalyzeModule{qry: &plan.Query{}}
			param := &tree.ExternParam{
				ExParamConst: tree.ExParamConst{ScanType: tree.S3, Format: tree.PARQUET},
				ExParam:      tree.ExParam{ExternType: int32(plan.ExternType_ICEBERG_TB)},
			}
			scopes, err := c.compileExternScanIcebergCoordinator(node, param, runtime, true)
			require.NoError(t, err)
			defer ReleaseScopes(scopes)
			require.Len(t, scopes, 1)
			op := scopes[0].RootOp.(*external.External)
			defer func() { op.Free(c.proc, t.Failed(), nil) }()
			require.NoError(t, op.Prepare(c.proc))

			var got []row
			for {
				result, err := op.Call(c.proc)
				require.NoError(t, err, "scan file sizes %v", op.Es.FileSize)
				if result.Status == vm.ExecStop {
					break
				}
				require.NotNil(t, result.Batch)
				ids := vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0])
				require.Len(t, ids, result.Batch.RowCount())
				for i, id := range ids {
					value := row{ID: id}
					if tt.projectAmount {
						value.Amount = vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[1])[i]
					}
					got = append(got, value)
				}
			}
			if mixed {
				require.ElementsMatch(t, tt.want, got)
			} else {
				require.Equal(t, tt.want, got)
			}
		})
	}
}
