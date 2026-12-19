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
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/iceberg/catalog"
	icebergio "github.com/matrixorigin/matrixone/pkg/iceberg/io"
	icebergmetadata "github.com/matrixorigin/matrixone/pkg/iceberg/metadata"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// #30430: expiring snapshot 1 must leave files still referenced by snapshot 4
// out of both the SQL count and the cleanup candidates persisted for the job.
func runIcebergSQLEngineEmbeddedExpireSnapshots(t *testing.T, c Cluster, tenantSQL *embeddedSQLSession, fixture *embeddedIcebergFixture) {
	const (
		table           = "expire_shared"
		location        = "s3://warehouse/embed/" + table
		expiredList     = location + "/metadata/snap-1.avro"
		expiredManifest = location + "/metadata/manifest-1.avro"
		expiredData     = location + "/data/part-1.parquet"
		sharedData      = location + "/data/shared-part.parquet"
		commitID        = "expire-shared-commit"
	)
	currentID := int64(4)
	meta := api.TableMetadata{
		FormatVersion:     2,
		Location:          location,
		CurrentSnapshotID: &currentID,
		Schemas: []api.Schema{{SchemaID: 0, Fields: []api.SchemaField{
			{ID: 1, Name: "id", Type: api.IcebergType{Kind: api.TypeLong}},
		}}},
		PartitionSpecs: []api.PartitionSpec{{SpecID: 0}},
	}
	for id := int64(1); id <= currentID; id++ {
		listPath := fmt.Sprintf("%s/metadata/snap-%d.avro", location, id)
		snapshot := api.Snapshot{
			SnapshotID:     id,
			TimestampMS:    time.Date(2026, time.January, int(id), 0, 0, 0, 0, time.UTC).UnixMilli(),
			SequenceNumber: id,
			ManifestList:   listPath,
		}
		if id > 1 {
			parent := id - 1
			snapshot.ParentSnapshotID = &parent
		}
		meta.Snapshots = append(meta.Snapshots, snapshot)

		var manifests []api.ManifestFile
		switch id {
		case 1:
			manifests = append(manifests, writeEmbeddedExpireManifest(t, fixture, meta, id, expiredManifest, expiredData, sharedData))
		case currentID:
			manifests = append(manifests, writeEmbeddedExpireManifest(t, fixture, meta, id, location+"/metadata/manifest-4.avro", sharedData))
		}
		list, err := icebergmetadata.EncodeManifestList(manifests, icebergmetadata.ManifestListWriteOptions{
			FormatVersion: 2, SnapshotID: id, SequenceNumber: id, ParentSnapshotID: snapshot.ParentSnapshotID,
		})
		require.NoError(t, err)
		writeEmbeddedIcebergObject(t, fixture.objectFS, strings.TrimPrefix(listPath, "s3://"), list)
	}
	metadataJSON, err := json.Marshal(meta)
	require.NoError(t, err)
	jobID := fixture.catalogName + "_expire_shared"
	client := &catalog.MockClient{
		LoadTableFunc: func(_ context.Context, req api.LoadTableRequest) (*api.LoadTableResponse, error) {
			if strings.Join(req.Namespace, ".") != "sales" || req.Table != table || req.Snapshots != "all" {
				return nil, fmt.Errorf("unexpected expire load request: namespace=%v table=%q snapshots=%q", req.Namespace, req.Table, req.Snapshots)
			}
			return &api.LoadTableResponse{MetadataLocation: location + "/metadata/v4.json", MetadataJSON: metadataJSON}, nil
		},
		CommitTableFunc: func(_ context.Context, req api.CommitRequest) (*api.CommitResult, error) {
			if len(req.Updates) != 1 || req.Updates[0].Type != "remove-snapshots" || !slices.Equal(req.Updates[0].SnapshotIDs, []int64{1}) {
				return nil, fmt.Errorf("unexpected expire commit updates: %+v", req.Updates)
			}
			return &api.CommitResult{SnapshotID: currentID, CommitID: commitID, Verified: true}, nil
		},
	}
	cfg := api.DefaultConfig()
	cfg.Enable = true
	cfg.Write.EnableWrite = true
	cfg.Write.EnableMaintenance = true
	installEmbeddedIcebergMaintenanceExecutor(t, c, &frontend.IcebergMaintenanceProcedureExecutor{
		Executor: sqliceberg.NewMaintenanceProcedureExecutorFromInternalSQLExecutor(tenantSQL.sqlExec, sqliceberg.MaintenanceProcedureExecutorOptions{
			Config:                   cfg,
			Account:                  api.AccountConfig{AccountID: tenantSQL.accountID, Enable: true},
			CatalogFactory:           catalog.NewFactory(catalog.WithNativeRESTClient(client)),
			ObjectIOProvider:         icebergio.ScopedProvider{FileService: fixture.objectFS},
			UseNativeExpireSnapshots: true,
			ScopeForLocation:         fixture.scopedObjectLocation,
		}),
	})

	jobFilter := fmt.Sprintf("account_id = %d and catalog_id = %d and job_id = '%s'", fixture.accountID, fixture.catalogID, jobID)
	t.Cleanup(func() {
		for _, table := range []string{sqliceberg.TableOrphanFiles, sqliceberg.TableMaintenanceJobs} {
			stmt := fmt.Sprintf("delete from mo_catalog.%s where %s", table, jobFilter)
			assert.NoError(t, tenantSQL.Exec(stmt), stmt)
		}
	})
	db := openIcebergTenantFrontendDB(t, c, tenantSQL.accountName)
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	// Initialize the session account through SQL before the builtin CALL.
	var accountID uint32
	require.NoError(t, conn.QueryRowContext(ctx, "select current_account_id()").Scan(&accountID))
	require.Equal(t, tenantSQL.accountID, accountID)

	call := fmt.Sprintf("CALL iceberg_expire_snapshots('%s.sales.%s', 'older_than=2026-01-04 00:00:00,retain_last=3,job_id=%s')",
		fixture.catalogName, table, jobID)
	t.Log(call)
	rows, err := conn.QueryContext(ctx, call)
	require.NoError(t, err)
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	require.Equal(t, []string{"operation", "status", "snapshot_after", "rewritten_file_count", "removed_file_count", "commit_id", "verified"}, columns)
	require.True(t, rows.Next(), "expire CALL returned no rows: %v", rows.Err())
	var operation, status, snapshotAfter, returnedCommitID string
	var rewritten, removed uint64
	var verified bool
	require.NoError(t, rows.Scan(&operation, &status, &snapshotAfter, &rewritten, &removed, &returnedCommitID, &verified))
	require.False(t, rows.Next(), "expire CALL returned multiple rows")
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())

	hashes := strings.Fields(queryText(t, tenantSQL, fmt.Sprintf(
		"select file_path_hash from mo_catalog.%s where %s and cleanup_status = 'pending'", sqliceberg.TableOrphanFiles, jobFilter)))
	t.Logf("CALL row: %s %s %s %d %d %s %t", operation, status, snapshotAfter, rewritten, removed, returnedCommitID, verified)
	t.Logf("pending candidate hashes (%s): %v", jobFilter, hashes)
	require.Equal(t, "expire_snapshots", operation)
	require.Equal(t, "committed", status)
	require.Equal(t, "4", snapshotAfter)
	require.Equal(t, uint64(0), rewritten)
	require.Equal(t, commitID, returnedCommitID)
	require.True(t, verified)
	assert.Equal(t, uint64(3), removed)
	assert.ElementsMatch(t, []string{api.PathHash(expiredList), api.PathHash(expiredManifest), api.PathHash(expiredData)}, hashes)
}

func writeEmbeddedExpireManifest(t *testing.T, fixture *embeddedIcebergFixture, meta api.TableMetadata, id int64, path string, dataPaths ...string) api.ManifestFile {
	t.Helper()
	entries := make([]api.ManifestEntry, 0, len(dataPaths))
	for _, dataPath := range dataPaths {
		entries = append(entries, api.ManifestEntry{
			Status: api.ManifestEntryAdded, SnapshotID: id,
			DataFile: api.DataFile{Content: api.DataFileContentData, FilePath: dataPath, FileFormat: "parquet", RecordCount: 1, FileSizeInBytes: 10},
		})
	}
	payload, err := icebergmetadata.EncodeManifest(entries, icebergmetadata.ManifestWriteOptions{
		FormatVersion: 2, Schema: meta.Schemas[0], PartitionSpec: meta.PartitionSpecs[0], Content: api.ManifestContentData,
	})
	require.NoError(t, err)
	writeEmbeddedIcebergObject(t, fixture.objectFS, strings.TrimPrefix(path, "s3://"), payload)
	return api.ManifestFile{
		Path: path, Length: int64(len(payload)), Content: api.ManifestContentData, SequenceNumber: id, MinSequenceNumber: id, AddedSnapshotID: id,
	}
}
