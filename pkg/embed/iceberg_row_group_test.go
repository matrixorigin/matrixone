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

package embed

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/iceberg/catalog"
	icebergmetadata "github.com/matrixorigin/matrixone/pkg/iceberg/metadata"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

type rowGroupSQLPlanner struct {
	evolutionSQLPlanner
	lastPlan atomic.Pointer[api.IcebergScanPlan]
}

func (p *rowGroupSQLPlanner) PlanScan(ctx context.Context, req api.ScanPlanRequest) (*api.IcebergScanPlan, error) {
	plan, err := p.evolutionSQLPlanner.PlanScan(ctx, req)
	if err == nil {
		p.lastPlan.Store(plan)
	}
	return plan, err
}

// #30459: SQL must use the physical file length to read retained row groups.
// Each group has two different IDs so a dropped residual filter also fails.
func runIcebergSQLEngineEmbeddedParquetRowGroups(t *testing.T, c Cluster, db *embeddedSQLSession, fixture *embeddedIcebergFixture) {
	objects := evolutionObjectReader{}
	tables := map[string]*api.LoadTableResponse{}
	type narrowRow struct {
		ID     int64 `parquet:"id,id(1)"`
		Amount int64 `parquet:"amount,id(2)"`
	}
	type wideRow struct {
		ID    int64  `parquet:"id,id(1)"`
		Date  int32  `parquet:"dt,date,id(2)"`
		I4    int32  `parquet:"i4,id(3)"`
		S7    string `parquet:"s7,id(4)"`
		Spare int64  `parquet:"spare,id(5)"`
	}
	narrowRows := make([]narrowRow, 8)
	wideRows := make([]wideRow, 8)
	for id := range narrowRows {
		narrowRows[id] = narrowRow{ID: int64(id), Amount: int64(2 * id)}
		wideRows[id] = wideRow{ID: int64(id), Date: types.DateFromCalendar(2026, 1, uint8(1+id/2)).DaysSinceUnixEpoch(),
			I4: int32(100 + id), S7: fmt.Sprintf("value-%d", id), Spare: int64(1000 + id)}
	}
	narrow := createRowGroupSQLTable(t, db, fixture, objects, tables, "prune_narrow", "id bigint, amount bigint", narrowRows, []api.SchemaField{
		{ID: 1, Name: "id", Type: api.IcebergType{Kind: api.TypeLong}},
		{ID: 2, Name: "amount", Type: api.IcebergType{Kind: api.TypeLong}},
	})
	wide := createRowGroupSQLTable(t, db, fixture, objects, tables, "prune_wide",
		"id bigint, dt date, i4 int, s7 varchar(20) collate utf8mb4_unicode_ci, spare bigint", wideRows, []api.SchemaField{
			{ID: 1, Name: "id", Type: api.IcebergType{Kind: api.TypeLong}},
			{ID: 2, Name: "dt", Type: api.IcebergType{Kind: api.TypeDate}},
			{ID: 3, Name: "i4", Type: api.IcebergType{Kind: api.TypeInt}},
			{ID: 4, Name: "s7", Type: api.IcebergType{Kind: api.TypeString}},
			{ID: 5, Name: "spare", Type: api.IcebergType{Kind: api.TypeLong}},
		})
	native := icebergmetadata.LocalScanPlanner{
		Metadata:     icebergmetadata.NativeFacade{},
		ObjectReader: objects,
		Catalog: &catalog.MockClient{LoadTableFunc: func(_ context.Context, req api.LoadTableRequest) (*api.LoadTableResponse, error) {
			table, ok := tables[req.Table]
			if !ok {
				return nil, fmt.Errorf("unknown row group fixture table %q", req.Table)
			}
			return table, nil
		}},
	}
	planner := &rowGroupSQLPlanner{evolutionSQLPlanner: evolutionSQLPlanner{planner: native, objectRef: fixture.objectRef}}
	installEmbeddedIcebergPlanner(t, c, planner)
	frontend := openIcebergTenantFrontendDB(t, c, db.accountName)
	defer frontend.Close()

	tests := []struct {
		name, query string
		want        [][]string
		groups      []int32
	}{
		{name: "narrow equality", query: "select id, amount from " + narrow + " where id = 1", want: [][]string{{"1", "2"}}, groups: []int32{0}},
		{name: "narrow equality count", query: "select count(*) from " + narrow + " where id = 1", want: [][]string{{"1"}}, groups: []int32{0}},
		{name: "narrow equality limit", query: "select id from " + narrow + " where id = 2 limit 3", want: [][]string{{"2"}}, groups: []int32{1}},
		{name: "narrow full count", query: "select count(*) from " + narrow, want: [][]string{{"8"}}},
		{name: "narrow all groups count", query: "select count(*) from " + narrow + " where id >= 0 and id < 8", want: [][]string{{"8"}}, groups: []int32{0, 1, 2, 3}},
		{name: "narrow between", query: "select id, amount from " + narrow + " where id between 0 and 5 order by id",
			want: [][]string{{"0", "0"}, {"1", "2"}, {"2", "4"}, {"3", "6"}, {"4", "8"}, {"5", "10"}}},
		{name: "wide equality limit id", query: "select id from " + wide + " where id = 1 limit 1", want: [][]string{{"1"}}, groups: []int32{0}},
		{name: "wide equality limit projected", query: "select id, dt, i4, s7 from " + wide + " where id = 1 limit 1",
			want: [][]string{{"1", "2026-01-01", "101", "value-1"}}, groups: []int32{0}},
		{name: "wide case-insensitive equality with row group pruning", query: "select id from " + wide + " where id = 1 and s7 = 'VALUE-1'",
			want: [][]string{{"1"}}, groups: []int32{0}},
		{name: "wide full count", query: "select count(*) from " + wide, want: [][]string{{"8"}}},
		{name: "narrow projection", query: "select id, amount from " + narrow + " order by id",
			want: [][]string{{"0", "0"}, {"1", "2"}, {"2", "4"}, {"3", "6"}, {"4", "8"}, {"5", "10"}, {"6", "12"}, {"7", "14"}}},
		{name: "wide projection", query: "select id, dt, i4, s7 from " + wide + " order by id",
			want: [][]string{{"0", "2026-01-01", "100", "value-0"}, {"1", "2026-01-01", "101", "value-1"},
				{"2", "2026-01-02", "102", "value-2"}, {"3", "2026-01-02", "103", "value-3"},
				{"4", "2026-01-03", "104", "value-4"}, {"5", "2026-01-03", "105", "value-5"},
				{"6", "2026-01-04", "106", "value-6"}, {"7", "2026-01-04", "107", "value-7"}}},
		{name: "wide date", query: "select id, dt from " + wide + " where dt = date '2026-01-02' order by id",
			want: [][]string{{"2", "2026-01-02"}, {"3", "2026-01-02"}}, groups: []int32{1}},
		{name: "wide between", query: "select id, i4, s7 from " + wide + " where id between 1 and 5 order by id",
			want: [][]string{{"1", "101", "value-1"}, {"2", "102", "value-2"}, {"3", "103", "value-3"}, {"4", "104", "value-4"}, {"5", "105", "value-5"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			planner.lastPlan.Store(nil)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			result, err := frontend.QueryContext(ctx, test.query)
			require.NoError(t, err, test.query)
			defer result.Close()

			var rows [][]string
			for result.Next() {
				row := make([]string, len(test.want[0]))
				dest := make([]any, len(row))
				for i := range row {
					dest[i] = &row[i]
				}
				require.NoError(t, result.Scan(dest...))
				rows = append(rows, row)
			}
			require.NoError(t, result.Err(), test.query)
			require.Equal(t, test.want, rows, test.query)

			plan := planner.lastPlan.Load()
			require.NotNil(t, plan, "expected native Iceberg planning for %s", test.query)
			if len(test.groups) > 0 {
				require.Equal(t, len(test.groups), plan.Profile.RowGroupsSelected)
				require.Equal(t, 4-len(test.groups), plan.Profile.RowGroupsPruned)
			}
			if len(test.groups) == 4 {
				require.Len(t, plan.DataTasks, 1)
				require.Empty(t, plan.DataTasks[0].RowGroups)
			} else if len(test.groups) > 0 {
				require.Len(t, plan.DataTasks, len(test.groups))
				for i, task := range plan.DataTasks {
					require.Len(t, task.RowGroups, 1)
					require.Equal(t, test.groups[i], task.RowGroups[0].Ordinal)
				}
			}
			t.Logf("%s -> %v (row groups selected=%d, pruned=%d)", test.query, rows, plan.Profile.RowGroupsSelected, plan.Profile.RowGroupsPruned)
		})
	}
}

func createRowGroupSQLTable[T any](t *testing.T, db *embeddedSQLSession, fixture *embeddedIcebergFixture,
	objects evolutionObjectReader, tables map[string]*api.LoadTableResponse, name, columns string, rows []T, fields []api.SchemaField,
) string {
	t.Helper()
	const snapshotID = int64(1)
	base := "s3://warehouse/embed/" + name + "/"
	dataPath, manifestPath, listPath := base+"data.parquet", base+"manifest.avro", base+"list.avro"
	schema := api.Schema{Fields: fields}
	spec := api.PartitionSpec{}
	var data bytes.Buffer
	require.NoError(t, parquet.Write(&data, rows, parquet.MaxRowsPerRowGroup(2)))
	manifest, err := icebergmetadata.EncodeManifest([]api.ManifestEntry{{
		Status: api.ManifestEntryAdded, SnapshotID: snapshotID,
		DataFile: api.DataFile{
			FilePath: dataPath, FileFormat: "parquet", RecordCount: int64(len(rows)), FileSizeInBytes: int64(data.Len()),
		},
	}}, icebergmetadata.ManifestWriteOptions{FormatVersion: 2, Schema: schema, PartitionSpec: spec, Content: api.ManifestContentData})
	require.NoError(t, err)
	list, err := icebergmetadata.EncodeManifestList([]api.ManifestFile{{
		Path: manifestPath, Length: int64(len(manifest)), AddedSnapshotID: snapshotID,
		Content: api.ManifestContentData, SequenceNumber: 1, MinSequenceNumber: 1, AddedFilesCount: 1, AddedRowsCount: int64(len(rows)),
	}}, icebergmetadata.ManifestListWriteOptions{FormatVersion: 2, SnapshotID: snapshotID, SequenceNumber: 1})
	require.NoError(t, err)
	id := snapshotID
	meta, err := json.Marshal(api.TableMetadata{
		FormatVersion: 2, Location: base, LastSequenceNumber: 1, CurrentSnapshotID: &id,
		Schemas: []api.Schema{schema}, PartitionSpecs: []api.PartitionSpec{spec},
		Snapshots: []api.Snapshot{{SnapshotID: snapshotID, SequenceNumber: 1, ManifestList: listPath}},
	})
	require.NoError(t, err)
	tables[name] = &api.LoadTableResponse{MetadataLocation: base + "metadata.json", MetadataJSON: meta}
	objects[dataPath], objects[manifestPath], objects[listPath] = data.Bytes(), manifest, list
	writeEmbeddedIcebergObject(t, fixture.objectFS, strings.TrimPrefix(dataPath, "s3://"), data.Bytes())
	t.Logf("%s has %d rows and %d bytes", dataPath, len(rows), data.Len())
	table := fixture.databaseName + "." + name
	mustExecSQL(t, db, fmt.Sprintf("create external table %s (%s) engine = iceberg with "+
		"('catalog'='%s','namespace'='sales','table'='%s','ref'='main','read_mode'='append_only','write_mode'='read_only')",
		table, columns, fixture.catalogName, name))
	return table
}
