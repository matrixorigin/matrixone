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

package maintenance

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/hamba/avro/v2/ocf"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	icebergcatalog "github.com/matrixorigin/matrixone/pkg/iceberg/catalog"
	icebergmetadata "github.com/matrixorigin/matrixone/pkg/iceberg/metadata"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
)

func TestExpireSnapshotsPlannerBuildsCommitPlan(t *testing.T) {
	current := int64(4)
	meta := expireMetadata(current)
	req := expireRequest("older_than=2026-01-04 00:00:00,retain_last=3")
	plan, err := (ExpireSnapshotsPlanner{
		Catalog: api.CatalogRequest{Catalog: model.Catalog{AccountID: 7, CatalogID: 42}},
		Loader:  MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) { return meta, nil }),
		Now:     func() time.Time { return time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC) },
	}).BuildMaintenanceCommit(context.Background(), req)
	require.NoError(t, err)
	require.NotNil(t, plan.Attempt)
	require.Equal(t, uint64(1), plan.RemovedFileCount)
	require.Empty(t, plan.OrphanPaths)
	require.Equal(t, []string{"s3://warehouse/orders/metadata/snap-1.avro"}, plan.PostCommitOrphans)
	require.Equal(t, "main", plan.Attempt.TargetRef)
	require.Equal(t, "idem-1", plan.Attempt.IdempotencyKey)
	require.Equal(t, int64(4), plan.Attempt.BaseSnapshotID)
	require.Equal(t, []api.CommitRequirement{{Type: "assert-ref-snapshot-id", Ref: "main", SnapshotID: 4}}, plan.Attempt.Requirements)
	require.Len(t, plan.Attempt.Updates, 1)
	require.Equal(t, "remove-snapshots", plan.Attempt.Updates[0].Type)
	require.Equal(t, []int64{1}, plan.Attempt.Updates[0].SnapshotIDs)
	require.Equal(t, "1", plan.Attempt.Summary["expired-snapshots"])
	require.Equal(t, "3", plan.Attempt.Summary["retain-last"])
}

func TestExpireSnapshotsPlannerHonorsCaseInsensitiveOptions(t *testing.T) {
	planner := ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(context.Context, Request) (*api.TableMetadata, error) {
			return expireMetadata(4), nil
		}),
		Now:               func() time.Time { return time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC) },
		DefaultRetainLast: 3,
	}
	for _, tc := range []struct {
		name, options string
		wantNoOp      bool
		wantError     bool
	}{
		{name: "default", options: "older_than=2026-01-04"},
		{name: "mixed_case_cutoff", options: "Older_Than=2026-01-04,Retain_Last="},
		{name: "lowercase_retain_four", options: "older_than=2026-01-04,retain_last=4", wantNoOp: true},
		{name: "mixed_case_retain_four", options: "older_than=2026-01-04,Retain_Last=4", wantNoOp: true},
		{name: "lowercase_below_minimum", options: "older_than=2026-01-04,retain_last=2", wantError: true},
		{name: "mixed_case_below_minimum", options: "older_than=2026-01-04,Retain_Last=2", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := planner.BuildMaintenanceCommit(t.Context(), expireRequest(tc.options))
			if tc.wantError {
				require.ErrorContains(t, err, "lower than table retention policy")
				require.Equal(t, string(api.ErrConfigInvalid), api.ErrorCategory(err))
				require.Nil(t, plan)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantNoOp, plan.NoOp)
			if tc.wantNoOp {
				require.Equal(t, int64(4), plan.NoOpSnapshotID)
				require.Zero(t, plan.RemovedFileCount)
				require.Nil(t, plan.Attempt)
				return
			}
			require.NotNil(t, plan.Attempt)
			require.Len(t, plan.Attempt.Updates, 1)
			require.Equal(t, "remove-snapshots", plan.Attempt.Updates[0].Type)
			require.Equal(t, []int64{1}, plan.Attempt.Updates[0].SnapshotIDs)
		})
	}
}

func TestExpireSnapshotsPlannerProtectsRefsAndRetainLast(t *testing.T) {
	current := int64(4)
	meta := expireMetadata(current)
	meta.Refs["audit"] = api.SnapshotRef{SnapshotID: 3, Type: "branch", MinSnapshotsToKeep: 2}
	plan, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) { return meta, nil }),
	}).BuildMaintenanceCommit(context.Background(), expireRequest("older_than=2026-01-05 00:00:00,retain_last=1"))
	require.NoError(t, err)
	require.Len(t, plan.Attempt.Updates, 1)
	require.Equal(t, "remove-snapshots", plan.Attempt.Updates[0].Type)
	require.Equal(t, []int64{1}, plan.Attempt.Updates[0].SnapshotIDs, "snapshot 3 and its parent are protected by ref lineage, current/newest are protected by retain/current")
}

func TestExpireSnapshotsPlannerHonorsBranchSnapshotAge(t *testing.T) {
	current := int64(4)
	meta := expireMetadata(current)
	meta.Refs["audit"] = api.SnapshotRef{
		SnapshotID:         3,
		Type:               "branch",
		MinSnapshotsToKeep: 1,
		MaxSnapshotAgeMS:   3 * 24 * 60 * 60 * 1000,
	}
	plan, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) { return meta, nil }),
		Now:    func() time.Time { return time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC) },
	}).BuildMaintenanceCommit(context.Background(), expireRequest("older_than=2026-01-05 00:00:00,retain_last=1"))
	require.NoError(t, err)
	require.Len(t, plan.Attempt.Updates, 1)
	require.Equal(t, "remove-snapshots", plan.Attempt.Updates[0].Type)
	require.Equal(t, []int64{1}, plan.Attempt.Updates[0].SnapshotIDs)
}

func TestExpireSnapshotsPlannerRemovesExpiredRefBeforeSnapshots(t *testing.T) {
	current := int64(4)
	meta := expireMetadata(current)
	meta.Refs["old-tag"] = api.SnapshotRef{
		SnapshotID:  1,
		Type:        "tag",
		MaxRefAgeMS: 24 * 60 * 60 * 1000,
	}
	plan, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) { return meta, nil }),
		Now:    func() time.Time { return time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC) },
	}).BuildMaintenanceCommit(context.Background(), expireRequest("older_than=2026-01-05 00:00:00,retain_last=1"))
	require.NoError(t, err)
	require.Len(t, plan.Attempt.Updates, 2)
	require.Equal(t, api.CommitUpdate{Type: "remove-snapshot-ref", Ref: "old-tag"}, plan.Attempt.Updates[0])
	require.Equal(t, "remove-snapshots", plan.Attempt.Updates[1].Type)
	require.Equal(t, []int64{1, 2, 3}, plan.Attempt.Updates[1].SnapshotIDs)
	require.Equal(t, "1", plan.Attempt.Summary["expired-refs"])
}

func TestExpireSnapshotsPlannerNeverExpiresMainRef(t *testing.T) {
	current := int64(4)
	meta := expireMetadata(current)
	main := meta.Refs["main"]
	main.MaxRefAgeMS = 1
	meta.Refs["main"] = main
	plan, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) { return meta, nil }),
		Now:    func() time.Time { return time.Date(2027, 1, 5, 0, 0, 0, 0, time.UTC) },
	}).BuildMaintenanceCommit(context.Background(), expireRequest("older_than=2027-01-05 00:00:00,retain_last=1"))
	require.NoError(t, err)
	for _, update := range plan.Attempt.Updates {
		require.False(t, update.Type == "remove-snapshot-ref" && update.Ref == "main")
	}
}

func TestExpireSnapshotsPlannerAppliesRetainLastToImplicitMain(t *testing.T) {
	current := int64(4)
	meta := expireMetadata(current)
	meta.Refs = nil
	plan, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(context.Context, Request) (*api.TableMetadata, error) { return meta, nil }),
		Now:    func() time.Time { return time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC) },
	}).BuildMaintenanceCommit(context.Background(), expireRequest("older_than=2026-01-05 00:00:00,retain_last=3"))
	require.NoError(t, err)
	require.Equal(t, []int64{1}, plan.Attempt.Updates[0].SnapshotIDs)
}

func TestExpireSnapshotsPlannerAgeArithmeticDoesNotOverflow(t *testing.T) {
	current := int64(4)
	meta := expireMetadata(current)
	meta.Refs["long-lived"] = api.SnapshotRef{SnapshotID: 1, Type: "tag", MaxRefAgeMS: math.MaxInt64}
	plan, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(context.Context, Request) (*api.TableMetadata, error) { return meta, nil }),
		Now:    func() time.Time { return time.Date(2027, 1, 5, 0, 0, 0, 0, time.UTC) },
	}).BuildMaintenanceCommit(context.Background(), expireRequest("older_than=2027-01-05 00:00:00,retain_last=1"))
	require.NoError(t, err)
	for _, update := range plan.Attempt.Updates {
		require.False(t, update.Type == "remove-snapshot-ref" && update.Ref == "long-lived")
	}
}

func TestExpireSnapshotsPlannerEnumeratesExpiredSnapshotFiles(t *testing.T) {
	const (
		expiredManifest  = "s3://warehouse/orders/metadata/manifest-1.avro"
		retainedManifest = "s3://warehouse/orders/metadata/manifest-retained.avro"
		expiredData      = "s3://warehouse/orders/data/part-1.parquet"
		sharedData       = "s3://warehouse/orders/data/shared-part.parquet"
	)
	for _, tc := range []struct {
		name         string
		options      string
		retainedID   int64
		retainedData string
		auditBranch  bool
		orphanData   []string
	}{
		{"expired_only", "older_than=2026-01-04 00:00:00,retain_last=3", 4, "s3://warehouse/orders/data/part-4.parquet", false, []string{expiredData, sharedData}},
		{"shared_with_current", "older_than=2026-01-04 00:00:00,retain_last=3", 4, sharedData, false, []string{expiredData}},
		{"shared_with_retained_branch_ancestor", "older_than=2026-01-05 00:00:00,retain_last=1", 2, sharedData, true, []string{expiredData}},
		{"shared_with_snapshot_at_cutoff", "older_than=2026-01-02 00:00:00,retain_last=1", 2, sharedData, false, []string{expiredData}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := expireMetadata(4)
			if tc.auditBranch {
				meta.Refs["audit"] = api.SnapshotRef{SnapshotID: 3, Type: "branch", MinSnapshotsToKeep: 2}
			}
			reader := expireObjectReader{objects: make(map[string][]byte)}
			for _, snapshot := range meta.Snapshots {
				var manifests []api.ManifestFile
				switch snapshot.SnapshotID {
				case 1:
					manifests = []api.ManifestFile{writeExpireTestManifest(t, reader, meta, snapshot, expiredManifest, expiredData, sharedData)}
				case tc.retainedID:
					manifests = []api.ManifestFile{writeExpireTestManifest(t, reader, meta, snapshot, retainedManifest, tc.retainedData)}
				}
				writeExpireTestManifestList(t, reader, snapshot, manifests...)
			}

			plan, err := expireTestPlanner(meta, reader).BuildMaintenanceCommit(t.Context(), expireRequest(tc.options))
			require.NoError(t, err)
			require.Equal(t, []api.CommitUpdate{{Type: "remove-snapshots", SnapshotIDs: []int64{1}}}, plan.Attempt.Updates)
			wantOrphans := append([]string{meta.Snapshots[0].ManifestList, expiredManifest}, tc.orphanData...)
			require.Equal(t, wantOrphans, plan.PostCommitOrphans)
			require.Equal(t, uint64(len(wantOrphans)), plan.RemovedFileCount)
		})
	}
}

func TestExpireSnapshotsPlannerSharesMetadataAcrossRetentionBoundary(t *testing.T) {
	const (
		exclusiveManifest = "s3://warehouse/orders/metadata/exclusive.avro"
		sharedManifest    = "s3://warehouse/orders/metadata/shared.avro"
		exclusiveData     = "s3://warehouse/orders/data/exclusive.parquet"
		sharedData        = "s3://warehouse/orders/data/shared.parquet"
	)
	for _, tc := range []struct {
		name       string
		sharedList bool
		listOnly   bool
	}{
		{name: "shared_manifest_list", sharedList: true},
		{name: "shared_manifest"},
		{name: "catalog_only_shared_list", sharedList: true, listOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := expireMetadata(4)
			reads := make(map[string]int)
			reader := expireObjectReader{
				objects:    make(map[string][]byte),
				beforeRead: func(path string) { reads[path]++ },
			}
			expiredFirst, expiredSecond, retainedThird, retainedFourth := meta.Snapshots[0], meta.Snapshots[1], meta.Snapshots[2], meta.Snapshots[3]
			shared := writeExpireTestManifest(t, reader, meta, retainedThird, sharedManifest, sharedData)
			exclusive := writeExpireTestManifest(t, reader, meta, expiredSecond, exclusiveManifest, sharedData, exclusiveData)
			writeExpireTestManifestList(t, reader, retainedThird, shared)
			writeExpireTestManifestList(t, reader, retainedFourth)
			writeExpireTestManifestList(t, reader, expiredSecond, exclusive)

			var wantPaths []string
			if tc.sharedList {
				meta.Snapshots[0].ManifestList = " " + retainedThird.ManifestList + " "
			} else {
				writeExpireTestManifestList(t, reader, expiredFirst, shared)
				wantPaths = append(wantPaths, expiredFirst.ManifestList)
			}
			wantPaths = append(wantPaths, expiredSecond.ManifestList)
			planner := expireTestPlanner(meta, reader)
			if tc.listOnly {
				planner.ObjectReader = nil
			} else {
				wantPaths = append(wantPaths, exclusiveManifest, exclusiveData)
			}

			plan, err := planner.BuildMaintenanceCommit(t.Context(), expireRequest("older_than=2026-01-03,retain_last=2"))
			require.NoError(t, err)
			require.Equal(t, []api.CommitUpdate{{Type: "remove-snapshots", SnapshotIDs: []int64{1, 2}}}, plan.Attempt.Updates)
			require.Equal(t, wantPaths, plan.PostCommitOrphans)
			require.Equal(t, uint64(len(wantPaths)), plan.RemovedFileCount)
			if tc.listOnly {
				require.Empty(t, reads)
			} else {
				require.Len(t, reads, len(reader.objects))
				for path := range reader.objects {
					require.Equal(t, 1, reads[path], "reads of %s", path)
				}
			}
		})
	}
}

func TestExpireSnapshotsPlannerSkipsUnneededMetadataReads(t *testing.T) {
	const reqOptions = "older_than=2026-01-04,retain_last="
	for _, tc := range []struct {
		name        string
		retain      string
		wantUpdates []api.CommitUpdate
	}{
		{name: "no_op", retain: "4"},
		{name: "ref_removal_only", retain: "4", wantUpdates: []api.CommitUpdate{{Type: "remove-snapshot-ref", Ref: "old-tag"}}},
		{name: "all_expired_lists_shared", retain: "3", wantUpdates: []api.CommitUpdate{{Type: "remove-snapshots", SnapshotIDs: []int64{1}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := expireMetadata(4)
			if tc.name == "ref_removal_only" {
				meta.Refs["old-tag"] = api.SnapshotRef{SnapshotID: 1, Type: "tag", MaxRefAgeMS: 1}
			}
			meta.Snapshots[0].ManifestList = meta.Snapshots[1].ManifestList
			reader := expireObjectReader{beforeRead: func(path string) { t.Fatalf("unexpected metadata read of %s", path) }}
			plan, err := expireTestPlanner(meta, reader).BuildMaintenanceCommit(t.Context(), expireRequest(reqOptions+tc.retain))
			require.NoError(t, err)
			require.Empty(t, plan.PostCommitOrphans)
			require.Zero(t, plan.RemovedFileCount)
			if len(tc.wantUpdates) == 0 {
				require.True(t, plan.NoOp)
			} else {
				require.Equal(t, tc.wantUpdates, plan.Attempt.Updates)
			}
		})
	}
}

func TestExpireSnapshotsRunnerRetainsInlineManifestAfterTableUpgrade(t *testing.T) {
	const tableJSON = `{
		"format-version":2,"table-uuid":"22dd1325-3f3e-4441-8969-2aff5f3e2bc2",
		"location":"s3://warehouse/orders","last-sequence-number":2,
		"last-updated-ms":1767484800000,"last-column-id":1,"current-schema-id":0,
		"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"region","type":"string","required":false}]}],
		"default-spec-id":0,"last-partition-id":1000,
		"partition-specs":[{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"region","transform":"identity"}]}],
		"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,
		"current-snapshot-id":3,"refs":{"main":{"snapshot-id":3,"type":"branch"},"legacy":{"snapshot-id":1,"type":"tag"}},
		"snapshots":[
			{"snapshot-id":1,"timestamp-ms":1767225600000,%s},
			{"snapshot-id":2,"parent-snapshot-id":1,"timestamp-ms":1767312000000,"sequence-number":1,"manifest-list":"s3://warehouse/orders/metadata/snap-2.avro"},
			{"snapshot-id":3,"parent-snapshot-id":2,"timestamp-ms":1767398400000,"sequence-number":2,"manifest-list":"s3://warehouse/orders/metadata/snap-3.avro"}
		]
	}`
	const legacyManifestSchema = `{"type":"record","name":"manifest_entry","fields":[
		{"name":"status","type":"int","field-id":0},
		{"name":"snapshot_id","type":"long","field-id":1},
		{"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
			{"name":"file_path","type":"string","field-id":100},
			{"name":"file_format","type":"string","field-id":101},
			{"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[{"name":"region","type":["null","string"],"field-id":1000}]}},
			{"name":"record_count","type":"long","field-id":103},
			{"name":"file_size_in_bytes","type":"long","field-id":104},
			{"name":"block_size_in_bytes","type":"long","field-id":105}
		]}}
	]}`
	const legacyManifestPath = "s3://warehouse/orders/metadata/legacy.avro"
	const legacyData = "s3://warehouse/orders/data/legacy.parquet"
	var legacyManifest bytes.Buffer
	encoder, err := ocf.NewEncoder(legacyManifestSchema, &legacyManifest, ocf.WithMetadata(map[string][]byte{
		"format-version": []byte("1"),
		"schema":         []byte(`{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"region","type":"string","required":false}]}`),
		"partition-spec": []byte(`[{"source-id":1,"field-id":1000,"name":"region","transform":"identity"}]`),
	}))
	require.NoError(t, err)
	require.NoError(t, encoder.Encode(map[string]any{
		"status": int32(api.ManifestEntryAdded), "snapshot_id": int64(1),
		"data_file": map[string]any{
			"file_path": legacyData, "file_format": "PARQUET",
			"partition": map[string]any{"region": nil}, "record_count": int64(1),
			"file_size_in_bytes": int64(10), "block_size_in_bytes": int64(64 << 20),
		},
	}))
	require.NoError(t, encoder.Close())
	legacyEntries, err := icebergmetadata.ReadManifest(legacyManifest.Bytes())
	require.NoError(t, err)
	require.Len(t, legacyEntries, 1)
	const inline = `"manifests":["` + legacyManifestPath + `"]`
	const legacyListPath = "s3://warehouse/orders/metadata/snap-1.avro"
	const expiredManifest = "s3://warehouse/orders/metadata/expired.avro"
	const expiredData = "s3://warehouse/orders/data/expired.parquet"
	for _, tc := range []struct {
		name           string
		legacyFields   string
		expiredFiles   []string
		extraCandidate string
		invalid        bool
	}{
		{name: "independent", legacyFields: inline, expiredFiles: []string{expiredData}},
		{name: "shared_data", legacyFields: inline, expiredFiles: []string{expiredData, legacyData}},
		{name: "empty_inline", legacyFields: `"manifests":[]`, expiredFiles: []string{expiredData, legacyData}, extraCandidate: legacyData},
		{name: "external_list_preferred", legacyFields: `"manifest-list":"` + legacyListPath + `","manifests":["unreadable.avro"]`, expiredFiles: []string{expiredData, legacyData}},
		{name: "invalid_inline", legacyFields: `"manifests":[null]`, expiredFiles: []string{expiredData}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := expireObjectReader{objects: map[string][]byte{legacyManifestPath: legacyManifest.Bytes()}}
			catalog := &icebergcatalog.MockClient{LoadTableFunc: func(_ context.Context, req api.LoadTableRequest) (*api.LoadTableResponse, error) {
				require.Equal(t, "all", req.Snapshots)
				return &api.LoadTableResponse{
					MetadataJSON:     []byte(fmt.Sprintf(tableJSON, tc.legacyFields)),
					MetadataLocation: "s3://warehouse/orders/metadata/v3.json",
				}, nil
			}}
			loader := CatalogMetadataLoader{Client: catalog}
			req := expireRequest("older_than=2026-01-03,retain_last=1")
			meta, err := loader.LoadMaintenanceTableMetadata(t.Context(), req)
			require.NoError(t, err)
			legacy, expired, current := meta.Snapshots[0], meta.Snapshots[1], meta.Snapshots[2]
			if legacy.ManifestList != "" {
				writeExpireTestManifestList(t, reader, legacy, api.ManifestFile{Path: legacyManifestPath, Content: api.ManifestContentData})
			}
			writeExpireTestManifestList(t, reader, expired, writeExpireTestManifest(t, reader, meta, expired, expiredManifest, tc.expiredFiles...))
			writeExpireTestManifestList(t, reader, current, writeExpireTestManifest(t, reader, meta, current,
				"s3://warehouse/orders/metadata/current.avro", "s3://warehouse/orders/data/current.parquet"))
			planner := expireTestPlanner(meta, reader)
			planner.Loader = loader
			committer := &fakeMaintenanceCommitter{result: &api.CommitResult{SnapshotID: 3}}
			recorder := &fakeMaintenanceOrphanRecorder{}
			result, err := (CommitRunner{Planner: planner, Committer: committer, OrphanRecorder: recorder}).RunMaintenance(t.Context(), req)
			if tc.invalid {
				var icebergErr *api.IcebergError
				require.ErrorAs(t, err, &icebergErr)
				require.Equal(t, api.ErrMetadataInvalid, icebergErr.Code)
				require.Equal(t, "1", icebergErr.Fields["snapshot_id"])
				require.Zero(t, result)
				require.Empty(t, committer.requests)
				require.Empty(t, recorder.candidates)
				return
			}
			require.NoError(t, err, "upgraded table expiration: result=%+v commits=%d candidates=%d", result, len(committer.requests), len(recorder.candidates))
			want := []string{expired.ManifestList, expiredManifest, expiredData}
			if tc.extraCandidate != "" {
				want = append(want, tc.extraCandidate)
			}
			require.Equal(t, uint64(len(want)), result.RemovedFileCount)
			require.Len(t, committer.requests, 1)
			require.Equal(t, []api.CommitUpdate{{Type: "remove-snapshots", SnapshotIDs: []int64{2}}}, committer.requests[0].Updates)
			require.Len(t, recorder.candidates, len(want))
			for i, path := range want {
				require.Equal(t, path, recorder.candidates[i].FilePath)
			}
		})
	}
}

func TestExpireSnapshotsPlannerRequiresRetainedMetadata(t *testing.T) {
	const sharedManifest = "s3://warehouse/orders/metadata/shared.avro"
	for _, tc := range []struct {
		name        string
		code        api.ErrorCode
		failedField string
	}{
		{name: "missing_list_path", code: api.ErrMetadataInvalid},
		{name: "list_read_error", code: api.ErrMetadataIOTimeout, failedField: "manifest_list"},
		{name: "manifest_read_error", code: api.ErrMetadataIOTimeout, failedField: "manifest"},
		{name: "corrupt_list", code: api.ErrMetadataInvalid},
		{name: "canceled_during_read"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			meta := expireMetadata(4)
			reader := expireObjectReader{objects: make(map[string][]byte)}
			expired, retained := meta.Snapshots[0], meta.Snapshots[1]
			writeExpireTestManifestList(t, reader, expired)
			for _, snapshot := range meta.Snapshots[2:] {
				writeExpireTestManifestList(t, reader, snapshot)
			}
			failedPath := retained.ManifestList
			switch tc.name {
			case "missing_list_path":
				meta.Snapshots[1].ManifestList = ""
			case "manifest_read_error":
				failedPath = sharedManifest
				writeExpireTestManifestList(t, reader, retained, api.ManifestFile{Path: sharedManifest, Content: api.ManifestContentData})
			case "corrupt_list":
				reader.objects[retained.ManifestList] = []byte("not an Avro object container")
			case "canceled_during_read":
				reader.beforeRead = func(path string) {
					require.Equal(t, retained.ManifestList, path)
					cancel()
				}
			}

			plan, err := expireTestPlanner(meta, reader).BuildMaintenanceCommit(ctx, expireRequest("older_than=2026-01-04,retain_last=3"))
			require.Nil(t, plan)
			if tc.name == "canceled_during_read" {
				require.ErrorIs(t, err, context.Canceled)
				return
			}
			var icebergErr *api.IcebergError
			require.ErrorAs(t, err, &icebergErr)
			require.Equal(t, tc.code, icebergErr.Code)
			if tc.failedField != "" {
				require.Equal(t, api.RedactPath(failedPath), icebergErr.Fields[tc.failedField])
				require.NotContains(t, err.Error(), failedPath)
				var cause *api.IcebergError
				require.ErrorAs(t, icebergErr.Unwrap(), &cause)
				require.Equal(t, api.ErrObjectIO, cause.Code)
			}
		})
	}
}

func TestExpireSnapshotsPlannerSharesBudgetAcrossRetentionBoundary(t *testing.T) {
	meta := expireMetadata(4)
	meta.Snapshots = []api.Snapshot{meta.Snapshots[0], meta.Snapshots[3]}
	// Model a reader which retains spare buffer capacity after a small read.
	// Each valid Avro list fits alongside its decoder in one allowance, but
	// after charging its encoded buffer the other list cannot be read.
	const bufferCapacity = 8 << 10
	const singleListBudget = bufferCapacity + 1
	reader := &expireBudgetReader{expireObjectReader: expireObjectReader{objects: make(map[string][]byte)}}
	for _, snapshot := range meta.Snapshots {
		writeExpireTestManifestList(t, reader.expireObjectReader, snapshot)
		data := reader.objects[snapshot.ManifestList]
		buffer := make([]byte, len(data), bufferCapacity)
		copy(buffer, data)
		reader.objects[snapshot.ManifestList] = buffer
	}

	planner := expireTestPlanner(meta, reader)
	planner.PlanningMaxMemory = singleListBudget
	for _, snapshot := range meta.Snapshots {
		paths, err := planner.expiredSnapshotFiles(t.Context(), []api.Snapshot{snapshot}, nil)
		require.NoError(t, err)
		require.Equal(t, []string{snapshot.ManifestList}, paths)
	}

	req := expireRequest("older_than=2026-01-04,retain_last=1")
	reader.allowances = nil
	plan, err := planner.BuildMaintenanceCommit(t.Context(), req)
	require.Nil(t, plan)
	require.True(t, isMaintenancePlanningLimit(err), "%v", err)
	require.Equal(t, []int64{singleListBudget, 1}, reader.allowances)

	planner.PlanningMaxMemory = 2 * singleListBudget
	plan, err = planner.BuildMaintenanceCommit(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []api.CommitUpdate{{Type: "remove-snapshots", SnapshotIDs: []int64{1}}}, plan.Attempt.Updates)
	require.Equal(t, []string{meta.Snapshots[0].ManifestList}, plan.PostCommitOrphans)
	require.Equal(t, uint64(1), plan.RemovedFileCount)
}

type expireBudgetReader struct {
	expireObjectReader
	allowances []int64
}

func (r *expireBudgetReader) ReadBounded(_ context.Context, path string, allowance int64) ([]byte, error) {
	r.allowances = append(r.allowances, allowance)
	data := r.objects[path]
	if int64(cap(data)) > allowance {
		return nil, maintenanceMemoryExceeded(int64(cap(data)), allowance)
	}
	return data, nil
}

func expireTestPlanner(meta *api.TableMetadata, reader api.ObjectReader) ExpireSnapshotsPlanner {
	return ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(context.Context, Request) (*api.TableMetadata, error) {
			return meta, nil
		}),
		ObjectReader: reader,
		Now:          func() time.Time { return time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC) },
	}
}

func writeExpireTestManifestList(t *testing.T, reader expireObjectReader, snapshot api.Snapshot, manifests ...api.ManifestFile) {
	t.Helper()
	data, err := icebergmetadata.EncodeManifestList(manifests, icebergmetadata.ManifestListWriteOptions{FormatVersion: 2, SnapshotID: snapshot.SnapshotID})
	require.NoError(t, err)
	reader.objects[snapshot.ManifestList] = data
}

func writeExpireTestManifest(t *testing.T, reader expireObjectReader, meta *api.TableMetadata, snapshot api.Snapshot, manifestPath string, dataPaths ...string) api.ManifestFile {
	t.Helper()
	entries := make([]api.ManifestEntry, 0, len(dataPaths))
	for _, dataPath := range dataPaths {
		entries = append(entries, api.ManifestEntry{
			Status:     api.ManifestEntryAdded,
			SnapshotID: snapshot.SnapshotID,
			DataFile: api.DataFile{
				Content:         api.DataFileContentData,
				FilePath:        dataPath,
				FileFormat:      "parquet",
				RecordCount:     1,
				FileSizeInBytes: 10,
				Partition:       map[string]any{"region": "ksa"},
			},
		})
	}
	manifestBytes, err := icebergmetadata.EncodeManifest(entries, icebergmetadata.ManifestWriteOptions{
		FormatVersion: 2,
		Schema:        meta.Schemas[0],
		PartitionSpec: meta.PartitionSpecs[0],
		Content:       api.ManifestContentData,
	})
	require.NoError(t, err)
	reader.objects[manifestPath] = manifestBytes
	return api.ManifestFile{Path: manifestPath, Length: int64(len(manifestBytes)), Content: api.ManifestContentData}
}

func TestExpireSnapshotsPlannerHonorsTableRetentionProperties(t *testing.T) {
	current := int64(4)
	meta := expireMetadata(current)
	meta.Properties[tablePropertyMinSnapshotsToKeep] = "2"
	meta.Properties[tablePropertyMaxSnapshotAgeMS] = "172800000"
	plan, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) { return meta, nil }),
		Now:    func() time.Time { return time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC) },
	}).BuildMaintenanceCommit(context.Background(), expireRequest(""))
	require.NoError(t, err)
	require.Equal(t, "2", plan.Attempt.Summary["retain-last"])
	require.Equal(t, []int64{1, 2}, plan.Attempt.Updates[0].SnapshotIDs)

	_, err = (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) { return meta, nil }),
	}).BuildMaintenanceCommit(context.Background(), expireRequest("older_than=2026-01-05 00:00:00,retain_last=1"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "lower than table retention policy")
}

func TestExpireSnapshotsPlannerReturnsNoOpWhenNoEligibleSnapshots(t *testing.T) {
	current := int64(4)
	meta := expireMetadata(current)
	plan, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) { return meta, nil }),
	}).BuildMaintenanceCommit(context.Background(), expireRequest("older_than=2026-01-05 00:00:00,retain_last=4"))
	require.NoError(t, err)
	require.True(t, plan.NoOp)
	require.Equal(t, current, plan.NoOpSnapshotID)
	require.Zero(t, plan.RemovedFileCount)
}

func TestExpireSnapshotsPlannerRequiresOlderThanOrPolicy(t *testing.T) {
	current := int64(4)
	_, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) {
			meta := expireMetadata(current)
			meta.Properties = nil
			return meta, nil
		}),
	}).BuildMaintenanceCommit(context.Background(), expireRequest(""))
	require.Error(t, err)
	require.Contains(t, err.Error(), "requires older_than")
}

func TestExpireSnapshotsPlannerRejectsInvalidSnapshotBefore(t *testing.T) {
	current := int64(4)
	req := expireRequest("older_than=2026-01-05 00:00:00")
	req.SnapshotBefore = "not-a-snapshot"
	_, err := (ExpireSnapshotsPlanner{
		Loader: MaintenanceTableMetadataLoaderFunc(func(ctx context.Context, req Request) (*api.TableMetadata, error) {
			return expireMetadata(current), nil
		}),
	}).BuildMaintenanceCommit(context.Background(), req)
	require.Error(t, err)
	require.Contains(t, err.Error(), "snapshot_before")
}

func TestExpireSnapshotsPlannerBoundsManifestListReads(t *testing.T) {
	const manifestList = "s3://warehouse/orders/metadata/snap-1.avro"
	_, err := (ExpireSnapshotsPlanner{
		ObjectReader:      expireObjectReader{objects: map[string][]byte{manifestList: []byte("oversized")}},
		PlanningMaxMemory: 1,
	}).expiredSnapshotFiles(context.Background(), []api.Snapshot{{SnapshotID: 1, ManifestList: manifestList}}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), string(api.ErrPlanningLimitExceeded))
}

func TestExpireSnapshotsPlannerBoundsIndividualManifestReads(t *testing.T) {
	const (
		manifestList = "s3://warehouse/orders/metadata/snap-1.avro"
		manifestPath = "s3://warehouse/orders/metadata/m0.avro"
	)
	manifestListBytes, err := icebergmetadata.EncodeManifestList([]api.ManifestFile{{
		Path:            manifestPath,
		PartitionSpecID: 0,
		Content:         api.ManifestContentData,
	}}, icebergmetadata.ManifestListWriteOptions{FormatVersion: 2, SnapshotID: 1})
	require.NoError(t, err)
	listWeight := icebergmetadata.ManifestListMemoryWeight(len(manifestListBytes), []api.ManifestFile{{
		Path:            manifestPath,
		PartitionSpecID: 0,
		Content:         api.ManifestContentData,
	}})

	_, err = (ExpireSnapshotsPlanner{
		ObjectReader: expireObjectReader{objects: map[string][]byte{
			manifestList: manifestListBytes,
			manifestPath: []byte("oversized-manifest"),
		}},
		PlanningMaxMemory: listWeight + int64(len("oversized-manifest")) - 1,
	}).expiredSnapshotFiles(context.Background(), []api.Snapshot{{SnapshotID: 1, ManifestList: manifestList}}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), string(api.ErrPlanningLimitExceeded))
}

func expireRequest(options string) Request {
	parsed, err := ParseProcedureCall(ProcedureExpireSnapshots, "ksa_gold.sales.orders", options)
	if err != nil {
		panic(err)
	}
	return Request{
		AccountID:      7,
		CatalogID:      42,
		Namespace:      parsed.TargetID.Namespace,
		Table:          parsed.TargetID.Table,
		TargetRef:      TargetRef(parsed.Options),
		JobID:          "job-1",
		IdempotencyKey: "idem-1",
		Operation:      parsed.Operation,
		Options:        parsed.Options,
	}
}

func expireMetadata(currentID int64) *api.TableMetadata {
	parent1 := int64(1)
	parent2 := int64(2)
	parent3 := int64(3)
	return &api.TableMetadata{
		FormatVersion:   2,
		Location:        "s3://warehouse/orders",
		CurrentSchemaID: 0,
		Schemas: []api.Schema{{SchemaID: 0, Fields: []api.SchemaField{
			{ID: 1, Name: "id", Type: api.IcebergType{Kind: api.TypeLong}},
			{ID: 2, Name: "region", Type: api.IcebergType{Kind: api.TypeString}},
		}}},
		DefaultSpecID: 0,
		PartitionSpecs: []api.PartitionSpec{{SpecID: 0, Fields: []api.PartitionField{{
			SourceID: 2, FieldID: 1000, Name: "region", Transform: "identity",
		}}}},
		CurrentSnapshotID: &currentID,
		Refs: map[string]api.SnapshotRef{
			"main": {SnapshotID: currentID, Type: "branch"},
		},
		Properties: map[string]string{},
		Snapshots: []api.Snapshot{
			{SnapshotID: 1, TimestampMS: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli(), ManifestList: "s3://warehouse/orders/metadata/snap-1.avro"},
			{SnapshotID: 2, ParentSnapshotID: &parent1, TimestampMS: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC).UnixMilli(), ManifestList: "s3://warehouse/orders/metadata/snap-2.avro"},
			{SnapshotID: 3, ParentSnapshotID: &parent2, TimestampMS: time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC).UnixMilli(), ManifestList: "s3://warehouse/orders/metadata/snap-3.avro"},
			{SnapshotID: 4, ParentSnapshotID: &parent3, TimestampMS: time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC).UnixMilli(), ManifestList: "s3://warehouse/orders/metadata/snap-4.avro"},
		},
	}
}

type expireObjectReader struct {
	objects    map[string][]byte
	beforeRead func(string)
}

func (r expireObjectReader) Read(ctx context.Context, location string, offset, length int64) ([]byte, error) {
	if r.beforeRead != nil {
		r.beforeRead(location)
	}
	data := r.objects[location]
	if data == nil {
		return nil, api.NewError(api.ErrObjectIO, "missing expire test object", nil)
	}
	return append([]byte(nil), data...), nil
}
