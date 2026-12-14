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
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/iceberg/catalog"
	icebergio "github.com/matrixorigin/matrixone/pkg/iceberg/io"
	icebergmetadata "github.com/matrixorigin/matrixone/pkg/iceberg/metadata"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

type embeddedIcebergPublishSQL struct {
	sqliceberg.InternalSQLExecutorAdapter
	loseNextAdmission  atomic.Bool
	failNextFinish     atomic.Bool
	loseFinishResponse bool
	afterDelete        func()
}

func (e *embeddedIcebergPublishSQL) ExecTxn(ctx context.Context, fn func(sqliceberg.SQLExecutor) error) error {
	loseResponse := e.loseNextAdmission.Swap(false)
	err := e.InternalSQLExecutorAdapter.ExecTxn(ctx, fn)
	if err != nil || !loseResponse {
		return err
	}
	return moerr.NewTxnUnknown(ctx, "committed-publish-admission")
}

func (e *embeddedIcebergPublishSQL) Exec(ctx context.Context, stmt string) (uint64, error) {
	if e.afterDelete != nil && strings.HasPrefix(stmt, "delete from mo_catalog.mo_iceberg_publish_jobs where") {
		afterDelete := e.afterDelete
		e.afterDelete = nil
		if _, err := e.InternalSQLExecutorAdapter.Exec(ctx, stmt); err != nil {
			return 0, err
		}
		afterDelete()
		return 0, errors.New("injected loss of committed publish cleanup response")
	}
	if !strings.HasPrefix(stmt, "update mo_catalog.mo_iceberg_publish_jobs set snapshot_id") || !e.failNextFinish.CompareAndSwap(true, false) {
		return e.InternalSQLExecutorAdapter.Exec(ctx, stmt)
	}
	if e.loseFinishResponse {
		if _, err := e.InternalSQLExecutorAdapter.Exec(ctx, stmt); err != nil {
			return 0, err
		}
		return 0, errors.New("injected loss of committed publish audit response")
	}
	return 0, errors.New("injected publish audit transaction failure")
}

func TestIcebergSQLEngineEmbeddedTypedRefsAndAppendDrop(t *testing.T) {
	testIcebergSQLEngineEmbeddedTypedRefsAndDrop(t, false)
}

func TestIcebergSQLEngineEmbeddedTypedRefsAndDeleteDrop(t *testing.T) {
	testIcebergSQLEngineEmbeddedTypedRefsAndDrop(t, true)
}

func testIcebergSQLEngineEmbeddedTypedRefsAndDrop(t *testing.T, deleteRows bool) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		rootDB := openIcebergRootTestDB(t, c)
		defer rootDB.Close()
		fixture := newEmbeddedIcebergFixture(t, c)
		defer fixture.Close()
		var userID, roleID uint32
		require.NoError(t, rootDB.QueryRow("select current_user_id(), current_role_id()").Scan(&userID, &roleID))
		fixture.userID, fixture.roleID = uint64(userID), uint64(roleID)
		mustExec(t, rootDB, "create database "+fixture.databaseName)
		mustExec(t, rootDB, fmt.Sprintf(
			"create iceberg catalog %s with ('uri'='%s','warehouse'='s3://warehouse/embed')",
			fixture.catalogName, fixture.catalogURI))
		require.NoError(t, rootDB.QueryRow("select catalog_id from mo_catalog.mo_iceberg_catalogs where name = ?", fixture.catalogName).Scan(&fixture.catalogID))
		installEmbeddedIcebergAccessRows(t, c, fixture, true, true)
		db := newEmbeddedSQLSession(t, c, "sys", 0, userID, roleID)
		runIcebergSQLEngineEmbeddedTypedRefs(t, c, db, fixture, deleteRows)
	})
}

// #30522 and #30523: keep SQL compilation, runtime ref routing, native metadata
// planning, Parquet reads and append coordination real. Only catalog storage and
// object IO are injected, reusing the harness's cluster and four existing rows.
func runIcebergSQLEngineEmbeddedTypedRefs(t *testing.T, c Cluster, db *embeddedSQLSession, fixture *embeddedIcebergFixture, deleteRows bool) {
	const base = "s3://warehouse/embed/typed-refs/"
	schema := api.Schema{SchemaID: 0, Fields: []api.SchemaField{
		{ID: 1, Name: "id", Type: api.IcebergType{Kind: api.TypeLong}},
		{ID: 2, Name: "hidden_key", Type: api.IcebergType{Kind: api.TypeLong}},
		{ID: 3, Name: "bucket", Type: api.IcebergType{Kind: api.TypeLong}},
		{ID: 4, Name: "amount", Type: api.IcebergType{Kind: api.TypeLong}},
	}}
	spec := api.PartitionSpec{SpecID: 0}
	manifests := make([]api.ManifestFile, 0, 2)
	for i, suffix := range []string{"old", "new"} {
		dataPath := "s3://warehouse/embed/orders/part-" + suffix + ".parquet"
		id := []int64{embeddedIcebergSnapshotOld, embeddedIcebergSnapshotCurrent}[i]
		manifestPath := base + suffix + ".avro"
		encoded, err := icebergmetadata.EncodeManifest([]api.ManifestEntry{{
			Status: api.ManifestEntryAdded, SnapshotID: id, SequenceNumber: int64(i + 1),
			DataFile: api.DataFile{Content: api.DataFileContentData, FilePath: dataPath, FileFormat: "parquet", RecordCount: 2, FileSizeInBytes: fixture.fileSizes[dataPath]},
		}}, icebergmetadata.ManifestWriteOptions{FormatVersion: 2, Schema: schema, PartitionSpec: spec, Content: api.ManifestContentData})
		require.NoError(t, err)
		writeEmbeddedIcebergObject(t, fixture.objectFS, strings.TrimPrefix(manifestPath, "s3://"), encoded)
		manifests = append(manifests, api.ManifestFile{Path: manifestPath, Length: int64(len(encoded)), Content: api.ManifestContentData, AddedSnapshotID: id, SequenceNumber: int64(i + 1), MinSequenceNumber: int64(i + 1)})
		list, err := icebergmetadata.EncodeManifestList(manifests, icebergmetadata.ManifestListWriteOptions{FormatVersion: 2, SnapshotID: id, SequenceNumber: int64(i + 1)})
		require.NoError(t, err)
		writeEmbeddedIcebergObject(t, fixture.objectFS, strings.TrimPrefix(base+suffix+"-list.avro", "s3://"), list)
	}
	currentID := embeddedIcebergSnapshotCurrent
	meta := api.TableMetadata{
		FormatVersion: 2, TableUUID: "typed-ref-fixture", Location: strings.TrimSuffix(base, "/"), LastSequenceNumber: 2,
		CurrentSchemaID: 0, Schemas: []api.Schema{schema}, DefaultSpecID: 0, PartitionSpecs: []api.PartitionSpec{spec}, CurrentSnapshotID: &currentID,
		Snapshots: []api.Snapshot{
			{SnapshotID: embeddedIcebergSnapshotOld, SequenceNumber: 1, TimestampMS: embeddedIcebergTimestampCutoff - 1000, ManifestList: base + "old-list.avro"},
			{SnapshotID: embeddedIcebergSnapshotCurrent, SequenceNumber: 2, TimestampMS: embeddedIcebergTimestampCutoff, ManifestList: base + "new-list.avro"},
		},
		Refs: map[string]api.SnapshotRef{"main": {SnapshotID: currentID, Type: "branch"}},
	}
	commitIDs := []string{strings.Repeat("a", 128), strings.Repeat("b", 129)}
	commitHeaders := []string{"X-Iceberg-Commit-ID", "X-Request-ID"}
	if deleteRows {
		commitHeaders[0], commitHeaders[1] = commitHeaders[1], commitHeaders[0]
	}
	var restCommits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := restCommits.Add(1)
		if r.Method != http.MethodPost || n > int32(len(commitIDs)) {
			http.Error(w, "unexpected commit request", http.StatusBadRequest)
			return
		}
		w.Header().Set(commitHeaders[n-1], commitIDs[n-1])
		if commitHeaders[n-1] == "X-Iceberg-Commit-ID" {
			w.Header().Set("X-Request-ID", "fallback-must-not-win")
		}
		fmt.Fprintf(w, `{"snapshot-id":%d,"metadata-location":%q}`, embeddedIcebergSnapshotCurrent+int64(n), base+"metadata.json")
	}))
	defer server.Close()
	restClient := catalog.NewRESTClient(catalog.WithHTTPClient(server.Client()), catalog.WithAllowPlainHTTP(true))

	var mu sync.Mutex
	commits := 0
	commitReady := make(chan struct{})
	releaseCommit := make(chan struct{})
	unblockCommit := sync.OnceFunc(func() { close(releaseCommit) })
	defer unblockCommit()
	client := &catalog.MockClient{
		GetConfigFunc: func(context.Context, api.GetConfigRequest) (*api.ConfigResponse, error) {
			return &api.ConfigResponse{Prefix: "main|s3://warehouse", Overrides: map[string]string{"nessie.is-nessie-catalog": "true"}}, nil
		},
		LoadTableFunc: func(context.Context, api.LoadTableRequest) (*api.LoadTableResponse, error) {
			mu.Lock()
			defer mu.Unlock()
			payload, err := json.Marshal(meta)
			if err != nil {
				return nil, err
			}
			payload = bytes.Replace(payload, []byte(`"Refs":`), []byte(`"refs":`), 1)
			return &api.LoadTableResponse{MetadataLocation: base + "metadata.json", MetadataJSON: payload, Capabilities: api.CatalogCapabilities{Commit: true}}, nil
		},
		CommitTableFunc: func(ctx context.Context, req api.CommitRequest) (*api.CommitResult, error) {
			mu.Lock()
			defer mu.Unlock()
			if commits == 1 {
				close(commitReady)
				select {
				case <-releaseCommit:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			for _, update := range req.Updates {
				if update.Type == "add-snapshot" {
					meta.Snapshots = append(meta.Snapshots, *update.Snapshot)
					currentID = update.Snapshot.SnapshotID
					meta.LastSequenceNumber = update.Snapshot.SequenceNumber
				}
				if update.Type == "set-snapshot-ref" {
					meta.Refs[update.Ref] = api.SnapshotRef{SnapshotID: update.SnapshotID, Type: "branch"}
				}
			}
			commits++
			req.Catalog.URI = server.URL
			return restClient.CommitTable(ctx, req)
		},
	}
	factory := catalog.NewFactory(catalog.WithNativeRESTClient(client))
	scope := func(location string) icebergio.ObjectScope {
		return icebergio.ObjectScope{
			AccountID: uint32(fixture.accountID), CatalogID: fixture.catalogID,
			Endpoint: fixture.endpoint, Region: "me-central-1", Bucket: "warehouse", Principal: "embedded-principal",
			StorageLocation: strings.TrimPrefix(location, "s3://"),
		}
	}
	provider := icebergio.ScopedProvider{FileService: fixture.objectFS}
	reader := icebergio.ProviderObjectReader{Provider: provider, ScopeForLocation: scope}
	cfg := api.DefaultConfig()
	cfg.Enable = true
	cfg.Write.EnableWrite = true
	cfg.Write.EnableDML = true
	cfg.Write.EnableDelete = true
	cfg.Scan.ServerPlanningMode = api.ServerPlanningOff
	planner := icebergmetadata.RuntimeScanPlanner{
		CatalogFactory: factory, Metadata: icebergmetadata.NativeFacade{}, Config: cfg,
		ObjectReader: func(ctx context.Context, client api.CatalogClient, req api.ScanPlanRequest) (api.ObjectReader, icebergmetadata.ObjectReaderContext, error) {
			_, err := client.LoadCredentials(ctx, api.LoadCredentialsRequest{CatalogRequest: req.CatalogRequest, Namespace: req.Namespace, Table: req.Table})
			return reader, icebergmetadata.ObjectReaderContext{}, err
		},
	}
	installEmbeddedIcebergPlanner(t, c, &evolutionSQLPlanner{planner: planner, objectRef: fixture.objectRef})
	cn0, err := c.GetCNService(0)
	require.NoError(t, err)
	sqlExec := cn0.(*operator).reset.svc.(cnservice.Service).GetSQLExecutor()
	auditSQL := &embeddedIcebergPublishSQL{
		InternalSQLExecutorAdapter: sqliceberg.InternalSQLExecutorAdapter{Executor: sqlExec},
		loseFinishResponse:         deleteRows,
	}
	store := sqliceberg.NewDAO(auditSQL)
	appendFactory := sqliceberg.NewAppendRuntimeCoordinatorFactory(sqliceberg.AppendRuntimeCoordinatorFactoryOptions{
		Store: store, CatalogFactory: factory, Config: cfg, ObjectIOProvider: provider, ScopeForLocation: scope,
		SnapshotID: func(_ time.Time, meta *api.TableMetadata) int64 { return *meta.CurrentSnapshotID + 1 },
	})
	dmlFactory := sqliceberg.NewDMLDeleteRuntimeCoordinatorFactory(sqliceberg.DMLDeleteRuntimeCoordinatorFactoryOptions{
		Store: store, CatalogFactory: factory, Config: cfg, ObjectIOProvider: provider, ScopeForLocation: scope,
		SnapshotID: func(_ time.Time, meta *api.TableMetadata) int64 { return *meta.CurrentSnapshotID + 1 },
	})
	installEmbeddedIcebergWriteCoordinator(t, c, sqliceberg.WriteRuntimeCoordinatorFactory{Append: &appendFactory, DML: &dmlFactory})
	readMode, writeMode := model.ReadModeAppendOnly, model.WriteModeAppendOnly
	if deleteRows {
		readMode, writeMode = model.ReadModeMergeOnRead, model.WriteModeMergeOnRead
	}
	main := createEmbeddedIcebergTableWithRefModes(t, db, fixture, "ref_main", "typed_refs", "main", readMode, writeMode)
	branch := createEmbeddedIcebergTableWithRefModes(t, db, fixture, "ref_branch", "typed_refs", "branch:main", model.ReadModeAppendOnly, model.WriteModeAppendOnly)
	pin := createEmbeddedIcebergTableWithRefModes(t, db, fixture, "ref_pin", "typed_refs", "snapshot:101", model.ReadModeAppendOnly, model.WriteModeAppendOnly)
	frontendDB := openIcebergRootTestDB(t, c)
	t.Cleanup(func() { require.NoError(t, frontendDB.Close()) })
	frontendDB.SetMaxOpenConns(1)
	// The real frontend supplies the statement identity required by the append
	// coordinator. Keep reads and writes on that same public SQL surface.
	exec := func(stmt string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := frontendDB.ExecContext(ctx, stmt)
		return err
	}
	rows := func(table string) [][]int64 {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		result, err := frontendDB.QueryContext(ctx, "select id,amount from "+table+" order by id")
		require.NoError(t, err)
		defer result.Close()
		var rows [][]int64
		for result.Next() {
			var id, amount int64
			require.NoError(t, result.Scan(&id, &amount))
			rows = append(rows, []int64{id, amount})
		}
		require.NoError(t, result.Err())
		return rows
	}
	sum := func(table string) int64 {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var amount int64
		require.NoError(t, frontendDB.QueryRowContext(ctx, "select sum(amount) from "+table).Scan(&amount))
		return amount
	}
	oldRows := [][]int64{{1, 10}, {2, 20}}
	currentRows := [][]int64{{1, 10}, {2, 20}, {3, 30}, {4, 40}}
	require.Equal(t, currentRows, rows(main))
	require.Equal(t, currentRows, rows(branch))
	require.Equal(t, oldRows, rows(pin))
	require.Equal(t, oldRows, rows(main+" for iceberg snapshot 101"))
	require.Equal(t, currentRows, rows(pin+" for iceberg snapshot 202"))
	require.Equal(t, currentRows, rows(pin+" for iceberg ref main"))
	require.NoError(t, exec("set time_zone = '+00:00'"))
	require.Equal(t, currentRows, rows(pin+" for iceberg timestamp as of timestamp '2026-01-02 00:00:00'"))

	require.NoError(t, exec("insert into "+branch+" values (5,50,3,50)"))
	require.Equal(t, [][]int64{{1, 10}, {2, 20}, {3, 30}, {4, 40}, {5, 50}}, rows(main))
	require.Equal(t, rows(main), rows(branch))
	require.Equal(t, oldRows, rows(pin), "a mapping pin must survive advancing main")
	err = exec("insert into " + pin + " values (6,60,3,60)")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Iceberg pinned refs are read-only")
	mu.Lock()
	commitCount := commits
	mu.Unlock()
	require.Equal(t, 1, commitCount, "the rejected write must not commit")
	require.Equal(t, int64(150), sum(branch))
	require.Equal(t, int64(30), sum(pin))

	observer := openIcebergRootTestDB(t, c)
	defer observer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	stmt := "insert into " + branch + " values (6,60,3,60)"
	if deleteRows {
		stmt = "delete from " + main + " where id = 1"
	}
	jobs := fmt.Sprintf(" from mo_catalog.mo_iceberg_publish_jobs where account_id = %d and target_catalog_id = %d", fixture.accountID, fixture.catalogID)
	otherJob := model.PublishJob{
		JobID: fmt.Sprintf("unrelated-publish-%d", fixture.catalogID), AccountID: uint32(fixture.accountID), TargetCatalogID: fixture.catalogID,
		TargetNamespace: "sales", TargetTable: "typed_refs", Status: "running", Version: 1,
	}
	token, err := store.AdmitPublishJob(ctx, otherJob)
	require.NoError(t, err)
	// A second registration of the same job must leave its current owner in place.
	duplicateToken, err := store.AdmitPublishJob(ctx, otherJob)
	require.Error(t, err)
	require.Empty(t, duplicateToken)

	failedWrites := []string{stmt}
	if deleteRows {
		stage := fixture.databaseName + ".ref_stage"
		require.NoError(t, exec("create table "+stage+" (id bigint, hidden_key bigint, bucket bigint, amount bigint)"))
		require.NoError(t, exec("insert into "+stage+" values (2,20,2,200)"))
		failedWrites = append(failedWrites,
			"update "+main+" set amount = amount + 100 where id = 2",
			"merge into "+main+" as t using "+stage+" as s on t.id = s.id when matched then update set hidden_key = s.hidden_key, bucket = s.bucket, amount = s.amount",
			"insert overwrite "+main+" select id, hidden_key, bucket, amount from "+stage)
	}

	var count int
	for _, failedWrite := range failedWrites {
		auditSQL.loseNextAdmission.Store(true)
		// An unknown outcome can leave this connection's transaction unusable.
		// Each failure exercises the statement from a fresh SQL connection.
		failedDB := openIcebergRootTestDB(t, c)
		_, err := failedDB.ExecContext(ctx, failedWrite)
		require.NoError(t, failedDB.Close())
		require.ErrorContains(t, err, "committed-publish-admission", failedWrite)
		require.False(t, auditSQL.loseNextAdmission.Load())
		require.NoError(t, observer.QueryRowContext(ctx, "select count(*)"+jobs+" and status = 'running' and job_id <> ?", otherJob.JobID).Scan(&count))
		require.Zero(t, count, failedWrite)
	}
	mu.Lock()
	commitCount = commits
	mu.Unlock()
	require.Equal(t, 1, commitCount, "admission failures must never reach the external catalog")
	require.NoError(t, observer.QueryRowContext(ctx, "select count(*)"+jobs+" and status = 'running' and job_id = ?", otherJob.JobID).Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, store.RemoveRunningPublishJob(ctx, otherJob, token))

	writeDone := make(chan error, 1)
	go func() {
		_, err := frontendDB.ExecContext(ctx, stmt)
		writeDone <- err
	}()
	defer func() {
		unblockCommit()
		select {
		case <-writeDone:
		case <-ctx.Done():
		}
	}()
	select {
	case <-commitReady:
	case <-ctx.Done():
		t.Fatal("write did not reach the catalog commit")
	}

	// Isolate publish jobs from the other DROP dependencies while the write is
	// paused. Remove only fixture metadata, bypassing table-DDL locks.
	execEmbeddedIcebergSystemSQL(t, c, fixture, fmt.Sprintf(
		"delete from mo_catalog.mo_iceberg_tables where account_id = %d and catalog_id = %d", fixture.accountID, fixture.catalogID))
	installEmbeddedIcebergAccessRows(t, c, fixture, false, false)
	drop := "drop iceberg catalog " + fixture.catalogName
	_, err = observer.ExecContext(ctx, drop)
	require.ErrorContains(t, err, "still has dependent metadata: publish jobs")

	require.NoError(t, observer.QueryRowContext(ctx, "select count(*)"+jobs+" and status = 'running'").Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, observer.QueryRowContext(ctx, "select count(*)"+jobs+" and status = 'committed'").Scan(&count))
	require.Equal(t, 1, count)

	auditSQL.failNextFinish.Store(true)
	unblockCommit()
	select {
	case err := <-writeDone:
		close(writeDone)
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("write did not finish after release")
	}
	require.False(t, auditSQL.failNextFinish.Load(), "the real terminal metadata update must encounter the injected failure")
	mu.Lock()
	commitCount = commits
	mu.Unlock()
	require.Equal(t, 2, commitCount, "terminal metadata retry must not repeat the external commit")
	require.EqualValues(t, 2, restCommits.Load())
	for _, expectedCommitID := range []string{commitIDs[0], fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(commitIDs[1])))} {
		require.NoError(t, observer.QueryRowContext(ctx, "select count(*)"+jobs+" and status = 'committed' and version = 2 and commit_id = ?", expectedCommitID).Scan(&count))
		require.Equal(t, 1, count, "each external commit must retain its own terminal audit row")
	}
	token, err = store.AdmitPublishJob(ctx, otherJob)
	require.NoError(t, err)
	var replacementToken string
	auditSQL.afterDelete = func() {
		replacementToken, err = store.AdmitPublishJob(ctx, otherJob)
		require.NoError(t, err)
	}

	require.ErrorContains(t, store.RemoveRunningPublishJob(ctx, otherJob, token), "committed publish cleanup response")
	require.NoError(t, store.RemoveRunningPublishJob(ctx, otherJob, token))
	require.NoError(t, observer.QueryRowContext(ctx, "select count(*)"+jobs+" and status = 'running' and job_id = ?", otherJob.JobID).Scan(&count))
	require.Equal(t, 1, count, "a delayed cleanup must preserve a new registration of the same job")
	_, err = observer.ExecContext(ctx, drop)
	require.ErrorContains(t, err, "still has dependent metadata: publish jobs")
	require.NotEmpty(t, replacementToken)
	require.NotEqual(t, token, replacementToken)
	require.ErrorContains(t, store.UpdatePublishJobStatus(ctx, otherJob.AccountID, otherJob.JobID, "committed", "", 1), "ICEBERG_COMMIT_CONFLICT")
	terminalJob := otherJob
	terminalJob.Status = "committed"
	terminalJob.CommitID = strings.Repeat("r", 129)
	require.ErrorContains(t, store.FinishPublishJob(ctx, terminalJob, token), "ICEBERG_COMMIT_CONFLICT")
	require.NoError(t, store.FinishPublishJob(ctx, terminalJob, replacementToken))
	require.ErrorContains(t, store.FinishPublishJob(ctx, terminalJob, token), "ICEBERG_COMMIT_CONFLICT")
	require.NoError(t, store.FinishPublishJob(ctx, terminalJob, replacementToken))
	otherTerminal := terminalJob
	otherTerminal.CommitID = terminalJob.CommitID[:128] + "s"
	require.ErrorContains(t, store.FinishPublishJob(ctx, otherTerminal, replacementToken), "ICEBERG_COMMIT_CONFLICT")

	_, err = observer.ExecContext(ctx, drop)
	require.NoError(t, err)
	err = observer.QueryRowContext(ctx, fmt.Sprintf("select catalog_id from mo_catalog.mo_iceberg_catalogs where account_id = %d and catalog_id = %d", fixture.accountID, fixture.catalogID)).Scan(&count)
	require.ErrorIs(t, err, sql.ErrNoRows)
	require.NoError(t, observer.QueryRowContext(ctx, "select count(*)"+jobs+" and status = 'committed' and snapshot_id is not null and commit_id is not null").Scan(&count))
	require.Equal(t, 2, count)
	if deleteRows {
		require.NoError(t, observer.QueryRowContext(ctx, "select count(*)"+jobs+" and status = 'committed' and source_batch = 'delete'").Scan(&count))
		require.Equal(t, 1, count)
	} else {
		require.NoError(t, observer.QueryRowContext(ctx, "select count(*)"+jobs+" and status = 'committed' and row_count = 1").Scan(&count))
		require.Equal(t, 2, count)
	}
}
