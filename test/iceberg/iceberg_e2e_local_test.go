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

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/iceberg/catalog"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

func TestCreateNamespaceURLUsesNegotiatedPrefix(t *testing.T) {
	tests := []struct {
		name    string
		base    string
		prefix  string
		want    string
		wantErr bool
	}{
		{
			name:   "adds v1 and prefix",
			base:   "http://127.0.0.1:19120/iceberg",
			prefix: "main",
			want:   "http://127.0.0.1:19120/iceberg/v1/main/namespaces",
		},
		{
			name:   "does not duplicate existing v1",
			base:   "http://127.0.0.1:19120/iceberg/v1",
			prefix: "main",
			want:   "http://127.0.0.1:19120/iceberg/v1/main/namespaces",
		},
		{
			name:   "escapes composite prefix as one segment",
			base:   "http://127.0.0.1:19120/iceberg",
			prefix: "main|s3://warehouse",
			want:   "http://127.0.0.1:19120/iceberg/v1/main%7Cs3:%2F%2Fwarehouse/namespaces",
		},
		{
			name: "supports catalogs without prefix",
			base: "http://127.0.0.1:19120/iceberg",
			want: "http://127.0.0.1:19120/iceberg/v1/namespaces",
		},
		{
			name:    "rejects invalid uri",
			base:    "://bad",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := createNamespaceURL(tt.base, tt.prefix)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("unexpected URL: got %q want %q", got, tt.want)
			}
		})
	}
}

func TestSnapshotRetainedInMetadata(t *testing.T) {
	tests := []struct {
		name       string
		metadata   string
		snapshotID int64
		want       bool
		wantErr    bool
	}{
		{
			name: "retained",
			metadata: `{
				"snapshots": [
					{"snapshot-id": 101},
					{"snapshot-id": 102}
				]
			}`,
			snapshotID: 101,
			want:       true,
		},
		{
			name: "not retained",
			metadata: `{
				"snapshots": [
					{"snapshot-id": 102}
				]
			}`,
			snapshotID: 101,
			want:       false,
		},
		{
			name:       "empty metadata",
			snapshotID: 101,
			wantErr:    true,
		},
		{
			name:       "invalid metadata",
			metadata:   `{`,
			snapshotID: 101,
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := snapshotRetainedInMetadata([]byte(tt.metadata), tt.snapshotID)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("unexpected retained result: got %v want %v", got, tt.want)
			}
		})
	}
}

func TestLocalE2EStringHelpers(t *testing.T) {
	t.Setenv("MO_ICEBERG_TEST_ENV", "  from-env  ")
	if got := envOr("MO_ICEBERG_TEST_ENV", "fallback"); got != "from-env" {
		t.Fatalf("envOr returned %q", got)
	}
	if got := envOr("MO_ICEBERG_TEST_MISSING", "fallback"); got != "fallback" {
		t.Fatalf("envOr fallback returned %q", got)
	}
	if got := ident("a`b"); got != "`a``b`" {
		t.Fatalf("ident returned %q", got)
	}
	if got := sqlString(`a\b'c`); got != `'a\\b''c'` {
		t.Fatalf("sqlString returned %q", got)
	}
	if got := redactText(""); got != "" {
		t.Fatalf("redactText returned %q for an empty string", got)
	}
	if err := validateIdentifier("ok_123", "catalog"); err != nil {
		t.Fatalf("validateIdentifier rejected a valid identifier: %v", err)
	}
	if err := validateIdentifier("bad-name", "catalog"); err == nil {
		t.Fatalf("validateIdentifier accepted an invalid identifier")
	}
	if got := safeFileName(" ICE/CI:E2E 020 "); got != "ICE_CI_E2E_020" {
		t.Fatalf("safeFileName returned %q", got)
	}
	if !linesContain([]string{"abc", "namespace=x"}, "namespace") {
		t.Fatalf("linesContain did not find substring")
	}
	if !sameLines([]string{"a", "b"}, []string{"a", "b"}) || sameLines([]string{"a"}, []string{"a", "b"}) {
		t.Fatalf("sameLines returned an unexpected result")
	}
}

func TestLocalE2EQueryLinesAndSQLValueString(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("new sqlmock: %v", err)
	}
	defer db.Close()

	ts := time.Date(2026, 7, 6, 1, 2, 3, 4, time.FixedZone("KSA", 3*3600))
	rows := sqlmock.NewRows([]string{"name", "amount", "ts", "nil"}).
		AddRow([]byte("ksa"), int64(42), ts, nil)
	mock.ExpectQuery("SELECT").WillReturnRows(rows)

	got, err := queryLines(context.Background(), db, "SELECT name, amount, ts, nil FROM t")
	if err != nil {
		t.Fatalf("queryLines failed: %v", err)
	}
	want := []string{"ksa\t42\t2026-07-05T22:02:03.000000004Z\tNULL"}
	if !sameLines(want, got) {
		t.Fatalf("queryLines mismatch: got %#v want %#v", got, want)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2EQueryLinesFailurePaths(t *testing.T) {
	t.Run("query fails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("new sqlmock: %v", err)
		}
		defer db.Close()
		mock.ExpectQuery("SELECT").WillReturnError(errors.New("catalog offline"))
		if _, err := queryLines(context.Background(), db, "SELECT * FROM t"); err == nil || !strings.Contains(err.Error(), "catalog offline") {
			t.Fatalf("expected query failure, got %v", err)
		}
	})

	t.Run("iteration fails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("new sqlmock: %v", err)
		}
		defer db.Close()
		rows := sqlmock.NewRows([]string{"name"}).AddRow("first").AddRow("second").RowError(1, errors.New("stream interrupted"))
		mock.ExpectQuery("SELECT").WillReturnRows(rows)
		got, err := queryLines(context.Background(), db, "SELECT name FROM t")
		if err == nil || !strings.Contains(err.Error(), "stream interrupted") {
			t.Fatalf("expected iteration failure, got rows=%v err=%v", got, err)
		}
		if len(got) != 1 || got[0] != "first" {
			t.Fatalf("unexpected rows before iteration failure: %v", got)
		}
	})
}

func TestLocalE2EWaitForDBUsesPing(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatalf("new sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectPing()
	if err := waitForDB(context.Background(), db); err != nil {
		t.Fatalf("waitForDB failed: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2ECaseReportsRedactAndSummarize(t *testing.T) {
	dir := t.TempDir()
	result := failedCase(
		"ICE-CI/E2E 999",
		"secret report",
		[]string{"SELECT 'raw-token', 's3://bucket/path/file.parquet'"},
		[]string{"safe"},
		[]string{"raw-token s3://bucket/path/file.parquet"},
		"raw-secret-key at s3://bucket/path/file.parquet",
	)
	result.Details = map[string]string{"scope": "s3://bucket/path/file.parquet"}

	if err := writeCaseReport(dir, result); err != nil {
		t.Fatalf("writeCaseReport failed: %v", err)
	}
	caseDir := filepath.Join(dir, safeFileName(result.ID+"_"+result.Name))
	for _, name := range []string{"mo.out", "metadata.json", "diff.json", "summary.md"} {
		data, err := os.ReadFile(filepath.Join(caseDir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		text := string(data)
		if strings.Contains(text, "raw-token") || strings.Contains(text, "raw-secret-key") || strings.Contains(text, "s3://bucket") {
			t.Fatalf("%s leaked sensitive text:\n%s", name, text)
		}
		if !strings.Contains(text, "<redacted") && !strings.Contains(text, `\u003credacted`) {
			t.Fatalf("%s did not contain a redaction marker:\n%s", name, text)
		}
	}

	summary := runSummary{
		RunID:     "run",
		Namespace: "ns",
		Database:  "db",
		Catalog:   "cat",
		Cases: []caseResult{
			passedCase("ICE-CI-E2E-001", "passed", nil, []string{"ok"}, []string{"ok"}, nil),
			result,
		},
	}
	if err := writeRunSummary(dir, summary); err != nil {
		t.Fatalf("writeRunSummary failed: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "summary.md"))
	if err != nil {
		t.Fatalf("read summary: %v", err)
	}
	if !strings.Contains(string(data), "ICE-CI-E2E-001") || !strings.Contains(string(data), "failed") {
		t.Fatalf("summary missing case rows:\n%s", string(data))
	}

	if err := writeCaseReport(dir, failedCase("ICE-CI-E2E-998", "error-only", nil, nil, nil, "raw-secret-key")); err != nil {
		t.Fatalf("write error-only report: %v", err)
	}
	errorOnly, err := os.ReadFile(filepath.Join(dir, safeFileName("ICE-CI-E2E-998_error-only"), "mo.out"))
	if err != nil {
		t.Fatalf("read error-only report: %v", err)
	}
	if strings.Contains(string(errorOnly), "raw-secret-key") || !strings.Contains(string(errorOnly), "<redacted>") {
		t.Fatalf("error-only report did not redact the error: %s", errorOnly)
	}
}

func TestRecordSuccessfulRESTSeed(t *testing.T) {
	t.Run("records case and artifact", func(t *testing.T) {
		dir := t.TempDir()
		summary := runSummary{}
		if err := recordSuccessfulRESTSeed(dir, &summary); err != nil {
			t.Fatalf("record successful REST seed: %v", err)
		}
		if len(summary.Cases) != 1 {
			t.Fatalf("unexpected seed case count: %d", len(summary.Cases))
		}
		result := summary.Cases[0]
		if result.ID != "ICE-CI-E2E-000" || result.Name != "rest-seed" || result.Status != "passed" {
			t.Fatalf("unexpected seed result: %+v", result)
		}
		if !sameLines(result.SQL, []string{"seed Iceberg REST catalog tables"}) ||
			!sameLines(result.Expected, []string{"seed completed"}) ||
			!sameLines(result.Actual, []string{"seed completed"}) {
			t.Fatalf("unexpected seed result contract: %+v", result)
		}
		caseDir := filepath.Join(dir, safeFileName(result.ID+"_"+result.Name))
		for _, name := range []string{"mo.out", "metadata.json", "diff.json", "summary.md"} {
			if _, err := os.Stat(filepath.Join(caseDir, name)); err != nil {
				t.Fatalf("missing seed artifact %s: %v", name, err)
			}
		}
	})

	t.Run("rejects invalid arguments", func(t *testing.T) {
		if err := recordSuccessfulRESTSeed(t.TempDir(), nil); err == nil || !strings.Contains(err.Error(), "summary is nil") {
			t.Fatalf("expected nil-summary error, got %v", err)
		}
		summary := runSummary{}
		if err := recordSuccessfulRESTSeed(" ", &summary); err == nil || !strings.Contains(err.Error(), "directory is empty") {
			t.Fatalf("expected empty-directory error, got %v", err)
		}
		if len(summary.Cases) != 0 {
			t.Fatalf("invalid arguments changed summary: %+v", summary.Cases)
		}
	})

	t.Run("does not append when artifact write fails", func(t *testing.T) {
		dir := t.TempDir()
		blockingFile := filepath.Join(dir, "not-a-directory")
		if err := os.WriteFile(blockingFile, []byte("x"), 0o644); err != nil {
			t.Fatalf("write blocking file: %v", err)
		}
		summary := runSummary{}
		err := recordSuccessfulRESTSeed(blockingFile, &summary)
		if err == nil || !strings.Contains(err.Error(), "write REST seed report") {
			t.Fatalf("expected wrapped artifact error, got %v", err)
		}
		if len(summary.Cases) != 0 {
			t.Fatalf("failed artifact write changed summary: %+v", summary.Cases)
		}
	})
}

func TestLocalE2EReportErrorBranches(t *testing.T) {
	dir := t.TempDir()
	blockingFile := filepath.Join(dir, "not-a-directory")
	if err := os.WriteFile(blockingFile, []byte("x"), 0o644); err != nil {
		t.Fatalf("write blocking file: %v", err)
	}
	if err := writeCaseReport(blockingFile, passedCase("ICE-CI-E2E-999", "blocked", nil, nil, nil, nil)); err == nil {
		t.Fatalf("expected writeCaseReport to fail when report root is a file")
	}
	if err := writeRunSummary(blockingFile, runSummary{Namespace: "ns", Database: "db", Catalog: "cat"}); err == nil {
		t.Fatalf("expected writeRunSummary to fail when report root is a file")
	}

	if mismatch := sampleMismatch(passedCase("ok", "ok", nil, nil, nil, nil)); mismatch != nil {
		t.Fatalf("passed case should not have mismatch: %v", mismatch)
	}
	failed := failedCase("bad", "bad", nil, nil, nil, "")
	if mismatch := sampleMismatch(failed); len(mismatch) != 1 || !strings.Contains(mismatch[0], "did not match") {
		t.Fatalf("unexpected generic mismatch: %v", mismatch)
	}
	if redacted := redactMap(map[string]string{"scope": "s3://bucket/path/file.parquet"}); !strings.Contains(redacted["scope"], "<redacted:path:") {
		t.Fatalf("map value was not redacted: %v", redacted)
	}
	if redactMap(nil) != nil {
		t.Fatalf("nil map should stay nil")
	}
	left := checksumLines([]string{"raw-token", "s3://bucket/path/file.parquet"})
	right := checksumLines([]string{"raw-token", "s3://bucket/path/file.parquet"})
	if left != right {
		t.Fatalf("checksumLines should be deterministic: %s != %s", left, right)
	}
}

func TestLocalE2ECaseReportFileWriteFailures(t *testing.T) {
	for _, blockedFile := range []string{"mo.out", "metadata.json", "diff.json", "summary.md"} {
		t.Run(blockedFile, func(t *testing.T) {
			root := t.TempDir()
			result := passedCase("ICE-CI-E2E-997", "write-failure", nil, nil, nil, nil)
			caseDir := filepath.Join(root, safeFileName(result.ID+"_"+result.Name))
			if err := os.MkdirAll(filepath.Join(caseDir, blockedFile), 0o755); err != nil {
				t.Fatalf("create blocking directory: %v", err)
			}
			if err := writeCaseReport(root, result); err == nil {
				t.Fatalf("expected writeCaseReport to fail when %s is a directory", blockedFile)
			}
		})
	}
}

func TestLocalE2ESetupExecutesExpectedStatements(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()

	for _, pattern := range []string{
		"DROP DATABASE IF EXISTS",
		"DROP ICEBERG CATALOG IF EXISTS",
		"CREATE DATABASE",
		"CREATE ICEBERG CATALOG",
		"CALL iceberg_register_access",
		"CREATE EXTERNAL TABLE",
		"CREATE EXTERNAL TABLE",
		"CREATE EXTERNAL TABLE",
		"CREATE EXTERNAL TABLE",
		"CREATE EXTERNAL TABLE",
		"CREATE EXTERNAL TABLE",
		"CREATE EXTERNAL TABLE",
	} {
		mock.ExpectExec(pattern).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	runner := &caseRunner{cfg: localE2ETestConfig(), db: db}
	if err := runner.setup(context.Background()); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2ESetupReportsStatementFailure(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("DROP DATABASE IF EXISTS").WillReturnError(errors.New("database locked"))
	if err := (&caseRunner{cfg: localE2ETestConfig(), db: db}).setup(context.Background()); err == nil || !strings.Contains(err.Error(), "database locked") {
		t.Fatalf("expected setup statement failure, got %v", err)
	}
}

func TestLocalE2ECatalogAndMappingCase(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	cfg := localE2ETestConfig()

	mock.ExpectExec("CREATE ICEBERG CATALOG bad_").
		WillReturnError(errors.New("token_secret must be a secret:// reference"))
	mock.ExpectQuery("SHOW ICEBERG NAMESPACES").
		WillReturnRows(sqlmock.NewRows([]string{"namespace"}).AddRow(cfg.Namespace))
	mock.ExpectQuery("SHOW ICEBERG TABLES").
		WillReturnRows(sqlmock.NewRows([]string{"table"}).
			AddRow("append_orders").
			AddRow("partition_orders").
			AddRow("year_partition_tiny").
			AddRow("mor_accounts"))
	mock.ExpectQuery("SHOW CREATE TABLE").
		WillReturnRows(sqlmock.NewRows([]string{"table", "create"}).AddRow("append_orders", "CREATE EXTERNAL TABLE ..."))

	result := (&caseRunner{cfg: cfg, db: db}).catalogAndMappingCase(context.Background())
	if result.Status != "passed" {
		t.Fatalf("catalog case failed: %+v", result)
	}
	if result.Details["inline_secret"] != "rejected" {
		t.Fatalf("inline secret detail missing: %+v", result.Details)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2EAccessLifecycleCase(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	cfg := localE2ETestConfig()

	expectAccessLifecycleBeforePublish(mock)
	mock.ExpectExec("INSERT INTO .*access_lifecycle_mapping").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT count").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectExec("DROP TABLE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("CALL iceberg_unregister_access").WillReturnResult(sqlmock.NewResult(0, 1))
	jobRows := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"status", "row_count"}).AddRow("committed", 1)
	}
	mock.ExpectQuery("select status, row_count").WillReturnRows(jobRows())
	mock.ExpectQuery("select count.*mo_iceberg_orphan_files").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
	mock.ExpectExec("DROP ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select \\(select count\\(\\*\\) from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalogs", "tables", "principals", "policies", "refs", "publish", "orphans", "maintenance"}).
			AddRow(0, 0, 0, 0, 0, 1, 0, 0))
	mock.ExpectQuery("select status, row_count").WillReturnRows(jobRows())

	result := (&caseRunner{cfg: cfg, db: db}).accessLifecycleCase(context.Background())
	if result.Status != "passed" {
		t.Fatalf("access lifecycle case failed: %+v", result)
	}
	if result.Details["catalog_id"] != "42" || result.Details["blocked_drop"] != "atomic" {
		t.Fatalf("unexpected lifecycle details: %+v", result.Details)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func expectAccessLifecycleBeforePublish(mock sqlmock.Sqlmock) {
	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("CALL iceberg_register_access").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)))
	mock.ExpectExec("CREATE EXTERNAL TABLE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("DROP ICEBERG CATALOG").WillReturnError(errors.New("still has dependent metadata: table mappings"))
	mock.ExpectQuery("select \\(select count\\(\\*\\) from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalogs", "tables", "principals", "policies"}).
			AddRow(1, 1, 1, 1))
}

func TestLocalE2EAccessLifecycleCaseCleansUpAfterPublishProbeFailure(t *testing.T) {
	const insertSQL = "INSERT INTO .*access_lifecycle_mapping"
	const countSQL = "SELECT count.*access_lifecycle_mapping"
	tests := []struct {
		name      string
		insertErr error
		countErr  error
		wantError string
	}{
		{name: "insert failed", insertErr: errors.New("publish insert failed"), wantError: "publish insert failed"},
		{name: "read failed", countErr: errors.New("publish count query failed"), wantError: "publish count query failed"},
		{name: "row not visible", wantError: "got [0], want [1]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			defer db.Close()
			expectAccessLifecycleBeforePublish(mock)
			if tt.insertErr != nil {
				mock.ExpectExec(insertSQL).WillReturnError(tt.insertErr)
			} else {
				mock.ExpectExec(insertSQL).WillReturnResult(sqlmock.NewResult(0, 1))
				count := mock.ExpectQuery(countSQL)
				if tt.countErr != nil {
					count.WillReturnError(tt.countErr)
				} else {
					count.WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
				}
			}
			expectAccessLifecycleCleanup(mock)

			result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).accessLifecycleCase(context.Background())
			if result.Status != "failed" || !strings.Contains(result.Error, tt.wantError) {
				t.Fatalf("expected failed publish probe with %q, got %+v", tt.wantError, result)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

func TestLocalE2EAccessLifecycleCaseCleansUpAfterCreateFailure(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnError(errors.New("create failed"))
	mock.ExpectExec("DROP TABLE IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("CALL iceberg_unregister_access").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DROP ICEBERG CATALOG IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).accessLifecycleCase(context.Background())
	if result.Status != "failed" || result.ID != "ICE-CI-E2E-015" || !strings.Contains(result.Error, "create failed") {
		t.Fatalf("unexpected create-failure result: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("cleanup after create failure: %v", err)
	}
}

func TestLocalE2EAccessLifecycleCleanupUsesFreshContextAndReportsFailures(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("DROP TABLE IF EXISTS").WillReturnError(errors.New("table cleanup failed"))
	mock.ExpectExec("CALL iceberg_unregister_access").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DROP ICEBERG CATALOG IF EXISTS").WillReturnError(errors.New("catalog cleanup failed"))

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	err := (&caseRunner{cfg: localE2ETestConfig(), db: db}).cleanupAccessLifecycle(canceled, "`db`.`mapping`", "catalog")
	if err == nil || !strings.Contains(err.Error(), "table cleanup failed") || !strings.Contains(err.Error(), "catalog cleanup failed") {
		t.Fatalf("cleanup errors were not preserved: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("canceled case context prevented fresh cleanup: %v", err)
	}
}

func expectAccessLifecycleCleanup(mock sqlmock.Sqlmock) {
	mock.ExpectExec("DROP TABLE IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("CALL iceberg_unregister_access").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DROP ICEBERG CATALOG IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))
}

func TestLocalE2EAccessLifecycleCaseReportsCleanupFailure(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnError(errors.New("create failed"))
	mock.ExpectExec("DROP TABLE IF EXISTS").WillReturnError(errors.New("table cleanup failed"))
	mock.ExpectExec("CALL iceberg_unregister_access").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DROP ICEBERG CATALOG IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).accessLifecycleCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "create failed") || !strings.Contains(result.Error, "table cleanup failed") || result.Details["cleanup_error"] == "" {
		t.Fatalf("cleanup failure was not preserved by the lifecycle case: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("cleanup after create failure: %v", err)
	}
}

func TestLocalE2EAccessLifecycleCaseReportsAdmissionFailures(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(sqlmock.Sqlmock)
		errSub string
	}{
		{
			name: "catalog lookup failure",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("CALL iceberg_register_access").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").WillReturnError(errors.New("catalog lookup failed"))
				expectAccessLifecycleCleanup(mock)
			},
			errSub: "catalog lookup failed",
		},
		{
			name: "mapping admission failure",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("CALL iceberg_register_access").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)))
				mock.ExpectExec("CREATE EXTERNAL TABLE").WillReturnError(errors.New("mapping admission failed"))
				expectAccessLifecycleCleanup(mock)
			},
			errSub: "mapping admission failed",
		},
		{
			name: "unexpected dependency error",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("CALL iceberg_register_access").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)))
				mock.ExpectExec("CREATE EXTERNAL TABLE").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("DROP ICEBERG CATALOG").WillReturnError(errors.New("permission denied"))
				expectAccessLifecycleCleanup(mock)
			},
			errSub: "unexpected reason",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			defer db.Close()
			tt.setup(mock)
			result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).accessLifecycleCase(context.Background())
			if result.Status != "failed" || !strings.Contains(result.Error, tt.errSub) {
				t.Fatalf("expected failure containing %q, got %+v", tt.errSub, result)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

func TestLocalE2EAccessLifecycleCaseRejectsAmbiguousCatalog(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("CALL iceberg_register_access").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)).AddRow(uint64(43)))
	expectAccessLifecycleCleanup(mock)

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).accessLifecycleCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "not uniquely resolved") {
		t.Fatalf("ambiguous catalog was accepted: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("cleanup after ambiguous catalog: %v", err)
	}
}

func TestLocalE2EWaitForLifecycleFaultWaiters(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectQuery("select trigger_fault_point").WillReturnRows(sqlmock.NewRows([]string{"waiters"}).AddRow(int64(1)))
	if err := waitForLifecycleFaultWaiters(context.Background(), db, icebergCreateAfterCatalogLockWaitersFault, 1); err != nil {
		t.Fatalf("wait for lifecycle waiter: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet lifecycle waiter expectations: %v", err)
	}
}

func TestLocalE2ECatalogLifecycleLockIdentity(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectQuery("select rel_id from mo_catalog\\.mo_tables").
		WillReturnRows(sqlmock.NewRows([]string{"rel_id"}).AddRow(uint64(17)))
	mock.ExpectBegin()
	mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs.*for update").
		WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)))
	mock.ExpectQuery("select lock_content from mo_catalog\\.mo_locks where table_id = 17").
		WillReturnRows(sqlmock.NewRows([]string{"lock_content"}).AddRow("aabb"))
	mock.ExpectCommit()

	identity, err := captureCatalogLifecycleLockIdentity(context.Background(), db, "catalog_lifecycle")
	if err != nil {
		t.Fatalf("resolve catalog lifecycle lock identity: %v", err)
	}
	if want := (catalogLifecycleLockIdentity{tableID: "17", content: "aabb"}); identity != want {
		t.Fatalf("unexpected catalog lifecycle lock identity: got %+v want %+v", identity, want)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet catalog lifecycle lock identity expectations: %v", err)
	}
}

func expectCatalogLifecycleLockIdentity(mock sqlmock.Sqlmock) {
	mock.ExpectQuery("select rel_id from mo_catalog\\.mo_tables").
		WillReturnRows(sqlmock.NewRows([]string{"rel_id"}).AddRow(uint64(17)))
	mock.ExpectBegin()
	mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs.*for update").
		WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)))
	mock.ExpectQuery("select lock_content from mo_catalog\\.mo_locks where table_id = 17").
		WillReturnRows(sqlmock.NewRows([]string{"lock_content"}).AddRow("aabb"))
	mock.ExpectCommit()
}

func TestLocalE2ECleanupLifecycleFaultsReportsEveryFailure(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.MatchExpectationsInOrder(false)
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
	} {
		mock.ExpectExec("select trigger_fault_point").WillReturnError(errors.New("release unavailable"))
	}
	mock.ExpectExec("REMOVE_FAULT_POINT").WillReturnError(errors.New("remove unavailable"))
	for range []string{
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
		icebergCreateAfterCatalogLockWaitersFault,
		icebergDropBeforeCatalogLockWaitersFault,
		icebergDropAfterCatalogLockWaitersFault,
		icebergCreateAfterCatalogLockNotifyFault,
		icebergDropBeforeCatalogLockNotifyFault,
		icebergDropAfterCatalogLockNotifyFault,
	} {
		mock.ExpectExec("REMOVE_FAULT_POINT").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectExec("select disable_fault_injection").WillReturnError(errors.New("disable unavailable"))

	err := cleanupLifecycleFaults(db)
	for _, want := range []string{"release iceberg-create-mapping-after-catalog-lock", "remove iceberg-create-mapping-after-catalog-lock", "disable fault injection"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("cleanup error did not preserve %q: %v", want, err)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("cleanup lifecycle fault failure expectations: %v", err)
	}
}

func TestLocalE2EReleaseLifecycleFaultHonorsCancellation(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := releaseLifecycleFault(ctx, db, icebergCreateAfterCatalogLockFault); !errors.Is(err, context.Canceled) {
		t.Fatalf("release ignored cancellation: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unexpected SQL after cancelled release: %v", err)
	}
}

func TestLocalE2EWaitForLifecycleWorkersHonorsDeadline(t *testing.T) {
	var workers sync.WaitGroup
	workers.Add(1)
	release := make(chan struct{})
	go func() {
		defer workers.Done()
		<-release
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := waitForLifecycleWorkers(ctx, &workers); !errors.Is(err, context.DeadlineExceeded) {
		close(release)
		t.Fatalf("worker wait ignored deadline: %v", err)
	}
	close(release)
	if err := waitForLifecycleWorkers(context.Background(), &workers); err != nil {
		t.Fatalf("workers did not terminate after release: %v", err)
	}
}

func TestLocalE2ELifecycleFaultHelpersInstallAndCleanup(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()

	mock.ExpectExec("select enable_fault_injection").WillReturnResult(sqlmock.NewResult(0, 1))
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
		icebergCreateAfterCatalogLockWaitersFault,
		icebergDropBeforeCatalogLockWaitersFault,
		icebergDropAfterCatalogLockWaitersFault,
		icebergCreateAfterCatalogLockNotifyFault,
		icebergDropBeforeCatalogLockNotifyFault,
		icebergDropAfterCatalogLockNotifyFault,
	} {
		mock.ExpectExec("select add_fault_point").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	if err := installLifecycleFaults(context.Background(), db); err != nil {
		t.Fatalf("install lifecycle faults: %v", err)
	}

	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
	} {
		mock.ExpectExec("select trigger_fault_point").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
		icebergCreateAfterCatalogLockWaitersFault,
		icebergDropBeforeCatalogLockWaitersFault,
		icebergDropAfterCatalogLockWaitersFault,
		icebergCreateAfterCatalogLockNotifyFault,
		icebergDropBeforeCatalogLockNotifyFault,
		icebergDropAfterCatalogLockNotifyFault,
	} {
		mock.ExpectExec("REMOVE_FAULT_POINT").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectExec("select disable_fault_injection").WillReturnResult(sqlmock.NewResult(0, 1))
	if err := cleanupLifecycleFaults(db); err != nil {
		t.Fatalf("cleanup lifecycle faults: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("lifecycle fault helper statements: %v", err)
	}
}

func TestLocalE2ELifecycleFaultInstallFailureCleansUp(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()

	mock.ExpectExec("select enable_fault_injection").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("select add_fault_point").WillReturnError(errors.New("fault point rejected"))
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
	} {
		mock.ExpectExec("select trigger_fault_point").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
		icebergCreateAfterCatalogLockWaitersFault,
		icebergDropBeforeCatalogLockWaitersFault,
		icebergDropAfterCatalogLockWaitersFault,
		icebergCreateAfterCatalogLockNotifyFault,
		icebergDropBeforeCatalogLockNotifyFault,
		icebergDropAfterCatalogLockNotifyFault,
	} {
		mock.ExpectExec("REMOVE_FAULT_POINT").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectExec("select disable_fault_injection").WillReturnResult(sqlmock.NewResult(0, 1))

	if err := installLifecycleFaults(context.Background(), db); err == nil || !strings.Contains(err.Error(), "fault point rejected") {
		t.Fatalf("expected fault installation failure, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("cleanup after lifecycle fault installation failure: %v", err)
	}
}

func TestLocalE2EWaitForLifecycleFaultWaitersRejectsInvalidResponses(t *testing.T) {
	tests := []struct {
		name string
		rows *sqlmock.Rows
		err  error
		want string
	}{
		{name: "query failure", err: errors.New("fault service unavailable"), want: "fault service unavailable"},
		{name: "empty response", rows: sqlmock.NewRows([]string{"waiters"}), want: "returned 0 rows"},
		{name: "invalid count", rows: sqlmock.NewRows([]string{"waiters"}).AddRow("not-a-count"), want: "parse waiter count"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			defer db.Close()
			expectation := mock.ExpectQuery("select trigger_fault_point")
			if tt.err != nil {
				expectation.WillReturnError(tt.err)
			} else {
				expectation.WillReturnRows(tt.rows)
			}
			err := waitForLifecycleFaultWaiters(context.Background(), db, icebergCreateAfterCatalogLockWaitersFault, 1)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("expected %q, got %v", tt.want, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("lifecycle waiter failure expectation: %v", err)
			}
		})
	}
}

func TestLocalE2EWaitForLifecycleFaultWaitersStopsAfterPollingCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	driver := &lifecycleWaiterTestDriver{
		cancel:           cancel,
		firstQueryClosed: make(chan struct{}),
	}
	db := sql.OpenDB(driver)
	defer db.Close()

	if err := waitForLifecycleFaultWaiters(ctx, db, icebergCreateAfterCatalogLockWaitersFault, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("lifecycle fault waiter ignored cancellation after polling: %v", err)
	}
	select {
	case <-driver.firstQueryClosed:
	default:
		t.Fatal("lifecycle fault waiter returned before completing the first query")
	}
	if got := driver.queryCount(); got != 1 {
		t.Fatalf("lifecycle fault waiter issued %d queries after cancellation", got)
	}
}

func TestLocalE2EWaitForLifecycleFaultWaitersStopsBeforePollingCanceledContext(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := waitForLifecycleFaultWaiters(ctx, db, icebergCreateAfterCatalogLockWaitersFault, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("lifecycle fault waiter ignored canceled context: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("canceled lifecycle-fault waiter issued a query: %v", err)
	}
}

func TestLocalE2EConcurrentCreateMappingAndDropCaseReportsCleanupFailure(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnError(errors.New("create failed"))
	mock.ExpectExec("DROP TABLE IF EXISTS").WillReturnError(errors.New("table cleanup failed"))
	mock.ExpectExec("CALL iceberg_unregister_access").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DROP ICEBERG CATALOG IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).concurrentCreateMappingAndDropCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "create failed") || !strings.Contains(result.Error, "table cleanup failed") || result.Details["cleanup_error"] == "" {
		t.Fatalf("cleanup failure was not preserved by the concurrent lifecycle case: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("cleanup after concurrent create failure: %v", err)
	}
}

func TestLocalE2EConcurrentCreateMappingAndDropCaseEarlyFailurePaths(t *testing.T) {
	tests := []struct {
		name  string
		setup func(sqlmock.Sqlmock)
		want  string
	}{
		{
			name: "catalog lookup failure",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").WillReturnError(errors.New("catalog lookup unavailable"))
			},
			want: "catalog lookup unavailable",
		},
		{
			name: "invalid catalog id",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").
					WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(0)))
			},
			want: "concurrent catalog id was invalid",
		},
		{
			name: "fault injection setup failure",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").
					WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)))
				expectCatalogLifecycleLockIdentity(mock)
				mock.ExpectExec("select enable_fault_injection").WillReturnError(errors.New("fault injection unavailable"))
			},
			want: "install lifecycle synchronization points: fault injection unavailable",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			defer db.Close()
			tt.setup(mock)
			for range []string{"table", "access", "catalog"} {
				mock.ExpectExec("DROP TABLE IF EXISTS|CALL iceberg_unregister_access|DROP ICEBERG CATALOG IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))
			}

			result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).concurrentCreateMappingAndDropCase(context.Background())
			if result.Status != "failed" || !strings.Contains(result.Error, tt.want) {
				t.Fatalf("expected %q failure, got %+v", tt.want, result)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

func TestLocalE2EConcurrentCreateMappingAndDropCaseReleasesWorkersAfterCreateWaitFailure(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.MatchExpectationsInOrder(false)

	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)))
	expectCatalogLifecycleLockIdentity(mock)
	mock.ExpectExec("select enable_fault_injection").WillReturnResult(sqlmock.NewResult(0, 1))
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
		icebergCreateAfterCatalogLockWaitersFault,
		icebergDropBeforeCatalogLockWaitersFault,
		icebergDropAfterCatalogLockWaitersFault,
		icebergCreateAfterCatalogLockNotifyFault,
		icebergDropBeforeCatalogLockNotifyFault,
		icebergDropAfterCatalogLockNotifyFault,
	} {
		mock.ExpectExec("select add_fault_point").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectQuery("select trigger_fault_point").WillReturnError(errors.New("create waiter unavailable"))
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
	} {
		mock.ExpectExec("select trigger_fault_point").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
		icebergCreateAfterCatalogLockWaitersFault,
		icebergDropBeforeCatalogLockWaitersFault,
		icebergDropAfterCatalogLockWaitersFault,
		icebergCreateAfterCatalogLockNotifyFault,
		icebergDropBeforeCatalogLockNotifyFault,
		icebergDropAfterCatalogLockNotifyFault,
	} {
		mock.ExpectExec("REMOVE_FAULT_POINT").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectExec("select disable_fault_injection").WillReturnResult(sqlmock.NewResult(0, 1))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).concurrentCreateMappingAndDropCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "create waiter unavailable") {
		t.Fatalf("expected create-wait failure after worker cleanup, got %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("workers or lifecycle cleanup were not released: %v", err)
	}
}

func TestLocalE2EConcurrentCreateMappingAndDropCaseRejectsCreateWhileDropOwnsLock(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.MatchExpectationsInOrder(false)

	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)))
	expectCatalogLifecycleLockIdentity(mock)
	mock.ExpectExec("select enable_fault_injection").WillReturnResult(sqlmock.NewResult(0, 1))
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
		icebergCreateAfterCatalogLockWaitersFault,
		icebergDropBeforeCatalogLockWaitersFault,
		icebergDropAfterCatalogLockWaitersFault,
		icebergCreateAfterCatalogLockNotifyFault,
		icebergDropBeforeCatalogLockNotifyFault,
		icebergDropAfterCatalogLockNotifyFault,
	} {
		mock.ExpectExec("select add_fault_point").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectExec("DROP ICEBERG CATALOG ").WillReturnResult(sqlmock.NewResult(0, 1))
	for range []string{
		icebergDropBeforeCatalogLockWaitersFault,
		icebergDropAfterCatalogLockWaitersFault,
	} {
		mock.ExpectQuery("select trigger_fault_point").
			WillReturnRows(sqlmock.NewRows([]string{"waiters"}).AddRow(int64(1)))
	}
	mock.ExpectExec("select trigger_fault_point").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select @@session\\.lock_wait_timeout").
		WillReturnRows(sqlmock.NewRows([]string{"lock_wait_timeout"}).AddRow("50"))
	mock.ExpectExec("set session lock_wait_timeout = 1").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("CREATE EXTERNAL TABLE").WillReturnError(errors.New("lock wait timeout"))
	mock.ExpectExec("select trigger_fault_point").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select \\(select count\\(\\*\\) from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalogs", "tables"}).AddRow(0, 0))
	mock.ExpectExec("set session lock_wait_timeout = 50").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("select @@session\\.lock_wait_timeout").
		WillReturnRows(sqlmock.NewRows([]string{"lock_wait_timeout"}).AddRow("50"))

	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
	} {
		mock.ExpectExec("select trigger_fault_point").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	for range []string{
		icebergCreateAfterCatalogLockFault,
		icebergDropBeforeCatalogLockFault,
		icebergDropAfterCatalogLockFault,
		icebergCreateAfterCatalogLockWaitersFault,
		icebergDropBeforeCatalogLockWaitersFault,
		icebergDropAfterCatalogLockWaitersFault,
		icebergCreateAfterCatalogLockNotifyFault,
		icebergDropBeforeCatalogLockNotifyFault,
		icebergDropAfterCatalogLockNotifyFault,
	} {
		mock.ExpectExec("REMOVE_FAULT_POINT").WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectExec("select disable_fault_injection").WillReturnResult(sqlmock.NewResult(0, 1))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).concurrentCreateMappingAndDropCase(context.Background())
	if result.Status != "passed" || result.Details["catalog_id"] != "42" || !strings.Contains(result.Details["create_error"], "lock wait timeout") || result.Details["drop_error"] != "<nil>" || result.Details["lock_wait_timeout_restored"] != "50" {
		t.Fatalf("unexpected concurrent lifecycle result: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet concurrent lifecycle expectations: %v", err)
	}
}

func TestLocalE2ERestoreSessionLockWaitTimeoutFailureDiscardsConnection(t *testing.T) {
	driver := &sessionTimeoutTestDriver{}
	db := sql.OpenDB(driver)
	defer db.Close()
	db.SetMaxOpenConns(1)

	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("reserve test connection: %v", err)
	}
	first := driver.connection(0)
	first.timeout = 1 // Represents the lifecycle case's temporary override.
	restoreErr, discardErr := restoreOrDiscardSessionLockWaitTimeout(context.Background(), conn, 50)
	if restoreErr == nil || !strings.Contains(restoreErr.Error(), "restore rejected") {
		t.Fatalf("expected restore failure, got restore=%v discard=%v", restoreErr, discardErr)
	}
	if discardErr != nil {
		t.Fatalf("discard failed after restore failure: %v", discardErr)
	}
	if !first.isClosed() {
		t.Fatal("restore failure returned the dirty physical connection to the pool")
	}

	next, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("reserve replacement connection: %v", err)
	}
	defer next.Close()
	if driver.connectionCount() != 2 {
		t.Fatalf("expected a replacement physical connection, got %d", driver.connectionCount())
	}
	if replacement := driver.connection(1); replacement.timeout == 1 {
		t.Fatalf("replacement connection retained dirty lock_wait_timeout=%d", replacement.timeout)
	}
}

type sessionTimeoutTestDriver struct {
	mu    sync.Mutex
	conns []*sessionTimeoutTestConn
}

type lifecycleWaiterTestDriver struct {
	mu               sync.Mutex
	queries          int
	cancel           context.CancelFunc
	firstQueryClosed chan struct{}
}

func (d *lifecycleWaiterTestDriver) Connect(context.Context) (driver.Conn, error) {
	return &lifecycleWaiterTestConn{driver: d}, nil
}

func (d *lifecycleWaiterTestDriver) Driver() driver.Driver { return d }

func (d *lifecycleWaiterTestDriver) Open(string) (driver.Conn, error) {
	return d.Connect(context.Background())
}

func (d *lifecycleWaiterTestDriver) recordQuery() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.queries++
	return d.queries == 1
}

func (d *lifecycleWaiterTestDriver) queryCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.queries
}

type lifecycleWaiterTestConn struct {
	driver *lifecycleWaiterTestDriver
}

func (c *lifecycleWaiterTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare is not supported by lifecycle waiter test driver")
}

func (c *lifecycleWaiterTestConn) Close() error { return nil }

func (c *lifecycleWaiterTestConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions are not supported by lifecycle waiter test driver")
}

func (c *lifecycleWaiterTestConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	if !c.driver.recordQuery() {
		return nil, errors.New("unexpected lifecycle waiter query after cancellation")
	}
	return &lifecycleWaiterTestRows{driver: c.driver}, nil
}

type lifecycleWaiterTestRows struct {
	driver   *lifecycleWaiterTestDriver
	closed   sync.Once
	returned bool
}

func (r *lifecycleWaiterTestRows) Columns() []string { return []string{"waiters"} }

func (r *lifecycleWaiterTestRows) Close() error {
	r.closed.Do(func() {
		close(r.driver.firstQueryClosed)
		r.driver.cancel()
	})
	return nil
}

func (r *lifecycleWaiterTestRows) Next(dest []driver.Value) error {
	if r.returned {
		return io.EOF
	}
	dest[0] = int64(0)
	r.returned = true
	return nil
}

func (d *sessionTimeoutTestDriver) Connect(context.Context) (driver.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	conn := &sessionTimeoutTestConn{timeout: 50}
	d.conns = append(d.conns, conn)
	return conn, nil
}

func (d *sessionTimeoutTestDriver) Driver() driver.Driver { return d }

func (d *sessionTimeoutTestDriver) Open(string) (driver.Conn, error) {
	return d.Connect(context.Background())
}

func (d *sessionTimeoutTestDriver) connection(index int) *sessionTimeoutTestConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.conns[index]
}

func (d *sessionTimeoutTestDriver) connectionCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.conns)
}

type sessionTimeoutTestConn struct {
	mu      sync.Mutex
	timeout uint64
	closed  bool
}

func (c *sessionTimeoutTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare is not supported by session timeout test driver")
}

func (c *sessionTimeoutTestConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func (c *sessionTimeoutTestConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions are not supported by session timeout test driver")
}

func (c *sessionTimeoutTestConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, errors.New("restore rejected")
}

func (c *sessionTimeoutTestConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func TestLocalE2EAccessLifecycleCaseCleansUpAfterRegisterFailure(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("CALL iceberg_register_access").WillReturnError(errors.New("registration rejected"))
	mock.ExpectExec("DROP TABLE IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("CALL iceberg_unregister_access").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DROP ICEBERG CATALOG IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).accessLifecycleCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "registration rejected") {
		t.Fatalf("unexpected register-failure result: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("cleanup after registration failure: %v", err)
	}
}

func TestLocalE2EAccessLifecycleCaseRejectsInvalidCatalogID(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("CALL iceberg_register_access").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(0)))
	mock.ExpectExec("DROP TABLE IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("CALL iceberg_unregister_access").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DROP ICEBERG CATALOG IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).accessLifecycleCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "catalog id was invalid") {
		t.Fatalf("unexpected invalid-catalog-id result: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("cleanup after invalid catalog id: %v", err)
	}
}

func TestLocalE2EAccessLifecycleCaseRejectsNonAtomicBlockedDrop(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("CREATE ICEBERG CATALOG").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("CALL iceberg_register_access").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("select catalog_id from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalog_id"}).AddRow(uint64(42)))
	mock.ExpectExec("CREATE EXTERNAL TABLE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("DROP ICEBERG CATALOG").WillReturnError(errors.New("still has dependent metadata: table mappings"))
	mock.ExpectQuery("select \\(select count\\(\\*\\) from mo_catalog\\.mo_iceberg_catalogs").
		WillReturnRows(sqlmock.NewRows([]string{"catalogs", "tables", "principals", "policies"}).AddRow(1, 1, 1, 0))
	mock.ExpectExec("DROP TABLE IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("CALL iceberg_unregister_access").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("DROP ICEBERG CATALOG IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 0))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).accessLifecycleCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "rejected DROP was not atomic") {
		t.Fatalf("unexpected non-atomic-drop result: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("cleanup after non-atomic blocked drop: %v", err)
	}
}

func TestLocalE2EPartitionFilterCaseReportsInsertFailure(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("INSERT INTO").WillReturnError(errors.New("write unavailable"))
	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).partitionFilterCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "write unavailable") {
		t.Fatalf("expected insert failure, got %+v", result)
	}
}

func TestLocalE2EPartitionFilterCaseReportsQueryAndMismatchFailures(t *testing.T) {
	t.Run("query fails", func(t *testing.T) {
		db, mock := newLocalE2ESQLMock(t)
		defer db.Close()
		mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
		mock.ExpectQuery("WHERE region = 'ksa'").WillReturnError(errors.New("catalog offline"))
		result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).partitionFilterCase(context.Background())
		if result.Status != "failed" || !strings.Contains(result.Error, "catalog offline") {
			t.Fatalf("expected query failure, got %+v", result)
		}
	})

	t.Run("result mismatches", func(t *testing.T) {
		db, mock := newLocalE2ESQLMock(t)
		defer db.Close()
		mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
		mock.ExpectQuery("WHERE region = 'ksa'").WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(1), int64(10)))
		mock.ExpectQuery("WHERE region IN").WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(2), int64(30)))
		result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).partitionFilterCase(context.Background())
		if result.Status != "failed" || !strings.Contains(result.Error, "result mismatch") {
			t.Fatalf("expected mismatch failure, got %+v", result)
		}
	})
}

func TestLocalE2ECatalogAndMappingCaseFailures(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	cfg := localE2ETestConfig()

	mock.ExpectExec("CREATE ICEBERG CATALOG bad_").
		WillReturnResult(sqlmock.NewResult(0, 1))
	result := (&caseRunner{cfg: cfg, db: db}).catalogAndMappingCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "inline token_secret") {
		t.Fatalf("expected inline secret failure, got %+v", result)
	}
}

func TestLocalE2ECatalogAndMappingCaseFailureBranches(t *testing.T) {
	cfg := localE2ETestConfig()
	tests := []struct {
		name   string
		mock   func(sqlmock.Sqlmock)
		errSub string
	}{
		{
			name: "inline secret unexpected error",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG bad_").WillReturnError(errors.New("syntax error"))
			},
			errSub: "unexpected error",
		},
		{
			name: "namespaces query fails",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG bad_").WillReturnError(errors.New("secret:// required"))
				mock.ExpectQuery("SHOW ICEBERG NAMESPACES").WillReturnError(errors.New("catalog offline"))
			},
			errSub: "catalog offline",
		},
		{
			name: "namespace missing",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG bad_").WillReturnError(errors.New("secret:// required"))
				mock.ExpectQuery("SHOW ICEBERG NAMESPACES").
					WillReturnRows(sqlmock.NewRows([]string{"namespace"}).AddRow("other_ns"))
			},
			errSub: "seed namespace not listed",
		},
		{
			name: "table missing",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG bad_").WillReturnError(errors.New("secret:// required"))
				mock.ExpectQuery("SHOW ICEBERG NAMESPACES").
					WillReturnRows(sqlmock.NewRows([]string{"namespace"}).AddRow(cfg.Namespace))
				mock.ExpectQuery("SHOW ICEBERG TABLES").
					WillReturnRows(sqlmock.NewRows([]string{"table"}).AddRow("append_orders"))
			},
			errSub: "seed table not listed",
		},
		{
			name: "show create fails",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("CREATE ICEBERG CATALOG bad_").WillReturnError(errors.New("secret:// required"))
				mock.ExpectQuery("SHOW ICEBERG NAMESPACES").
					WillReturnRows(sqlmock.NewRows([]string{"namespace"}).AddRow(cfg.Namespace))
				mock.ExpectQuery("SHOW ICEBERG TABLES").
					WillReturnRows(sqlmock.NewRows([]string{"table"}).
						AddRow("append_orders").
						AddRow("partition_orders").
						AddRow("year_partition_tiny").
						AddRow("mor_accounts"))
				mock.ExpectQuery("SHOW CREATE TABLE").WillReturnError(errors.New("show create failed"))
			},
			errSub: "show create failed",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			defer db.Close()
			tt.mock(mock)
			result := (&caseRunner{cfg: cfg, db: db}).catalogAndMappingCase(context.Background())
			if result.Status != "failed" || !strings.Contains(result.Error, tt.errSub) {
				t.Fatalf("expected failure containing %q, got %+v", tt.errSub, result)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

func TestLocalE2EAppendReadAndTimeTravelCase(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	cfg := localE2ETestConfig()
	server := newSnapshotRESTServer(t)
	cfg.CatalogURI = server.URL + "/iceberg"

	mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
	mock.ExpectExec("CREATE EXTERNAL TABLE").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("COUNT\\(\\*\\), SUM\\(amount\\)").
		WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(4), int64(100)))
	mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("COUNT\\(\\*\\), SUM\\(amount\\)").
		WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(5), int64(150)))
	mock.ExpectQuery("FOR ICEBERG SNAPSHOT").
		WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(4), int64(100)))

	result := (&caseRunner{cfg: cfg, db: db}).appendReadAndTimeTravelCase(context.Background())
	if result.Status != "passed" {
		t.Fatalf("append/time-travel case failed: %+v", result)
	}
	if result.Details["old_snapshot_id"] != "100" || result.Details["current_snapshot_id"] != "101" {
		t.Fatalf("unexpected snapshot details: %+v", result.Details)
	}
	if result.Details["old_snapshot_ref"] != "mo_e2e_t1_100" {
		t.Fatalf("unexpected snapshot ref detail: %+v", result.Details)
	}
	if result.Details["historical_snapshot_retained"] != "true" {
		t.Fatalf("expected retained historical snapshot detail: %+v", result.Details)
	}
	for _, key := range []string{"case_wall_s", "select_first_s", "select_current_s", "time_travel_select_s"} {
		if result.Details[key] == "" {
			t.Fatalf("missing timing detail %s: %+v", key, result.Details)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2EAppendReadAndTimeTravelCaseReportsInsertFailure(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("INSERT INTO").WillReturnError(errors.New("write unavailable"))
	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).appendReadAndTimeTravelCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "write unavailable") {
		t.Fatalf("expected insert failure, got %+v", result)
	}
}

func TestLocalE2EPartialColumnInsertCase(t *testing.T) {
	const selectSQL = "SELECT id, hidden_key, bucket, amount FROM `ci_db`.`ins4` ORDER BY id"
	inserts := []string{
		"INSERT INTO `ci_db`.`ins4` (amount, id, hidden_key, bucket) VALUES (42, 1, 2, 1)",
		"INSERT INTO `ci_db`.`ins4` (amount, id) VALUES (43, 2)",
		"INSERT INTO `ci_db`.`ins4` (hidden_key, id) VALUES (9, 3)",
		"INSERT INTO `ci_db`.`ins4` (id, hidden_key, bucket, amount) VALUES (4, 5, 0, 44)",
	}
	for _, tc := range []struct {
		name       string
		insertErr  error
		readErr    error
		hiddenKey  any
		wantError  string
		wantSQLLen int
	}{
		{name: "all four rows", wantSQLLen: 6},
		{name: "partial insert fails", insertErr: errors.New("insert failed"), wantError: "insert failed", wantSQLLen: 3},
		{name: "readback fails", readErr: errors.New("read failed"), wantError: "read failed", wantSQLLen: 6},
		{name: "omitted column reads as zero", hiddenKey: 0, wantError: "partial column insert readback mismatch", wantSQLLen: 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			t.Cleanup(func() { _ = db.Close() })
			// The case must use its reserved connection for both inserts and readback.
			db.SetMaxOpenConns(1)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			mock.ExpectExec("^" + regexp.QuoteMeta("CREATE EXTERNAL TABLE `ci_db`.`ins4`")).
				WillReturnResult(sqlmock.NewResult(0, 0))
			for i, stmt := range inserts {
				exec := mock.ExpectExec("^" + regexp.QuoteMeta(stmt) + "$")
				if i == 1 && tc.insertErr != nil {
					exec.WillReturnError(tc.insertErr)
					break
				}
				exec.WillReturnResult(sqlmock.NewResult(0, 1))
			}
			if tc.insertErr == nil {
				query := mock.ExpectQuery("^" + regexp.QuoteMeta(selectSQL) + "$")
				if tc.readErr != nil {
					query.WillReturnError(tc.readErr)
				} else {
					query.WillReturnRows(sqlmock.NewRows([]string{"id", "hidden_key", "bucket", "amount"}).
						AddRow(1, 2, 1, 42).AddRow(2, tc.hiddenKey, nil, 43).
						AddRow(3, 9, nil, nil).AddRow(4, 5, 0, 44)).RowsWillBeClosed()
				}
			}

			result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).partialColumnInsertCase(ctx)
			wantStatus := "passed"
			if tc.wantError != "" {
				wantStatus = "failed"
			}
			if result.Status != wantStatus || result.Error != tc.wantError || len(result.SQL) != tc.wantSQLLen {
				t.Fatalf("unexpected case result: %+v", result)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
			if inUse := db.Stats().InUse; inUse != 0 {
				t.Fatalf("case left %d connections in use", inUse)
			}
		})
	}
}

func TestLocalE2EEmptyStringReadCase(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()

	mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 3))
	mock.ExpectQuery("COUNT\\(NULLIF\\(region,''\\)\\)").
		WillReturnRows(sqlmock.NewRows([]string{"count", "count_region", "count_nonempty"}).AddRow(int64(3), int64(2), int64(1)))
	mock.ExpectQuery("region = ''").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))
	mock.ExpectQuery("region = '中文'").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).emptyStringReadCase(context.Background())
	if result.Status != "passed" {
		t.Fatalf("empty string case failed: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2EEmptyStringReadCaseFailures(t *testing.T) {
	t.Run("insert fails", func(t *testing.T) {
		db, mock := newLocalE2ESQLMock(t)
		defer db.Close()
		mock.ExpectExec("INSERT INTO").WillReturnError(errors.New("write unavailable"))
		result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).emptyStringReadCase(context.Background())
		if result.Status != "failed" || !strings.Contains(result.Error, "write unavailable") {
			t.Fatalf("expected insert failure, got %+v", result)
		}
	})

	t.Run("query fails", func(t *testing.T) {
		db, mock := newLocalE2ESQLMock(t)
		defer db.Close()
		mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 3))
		mock.ExpectQuery("COUNT\\(NULLIF\\(region,''\\)\\)").WillReturnError(errors.New("catalog offline"))
		result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).emptyStringReadCase(context.Background())
		if result.Status != "failed" || !strings.Contains(result.Error, "catalog offline") {
			t.Fatalf("expected query failure, got %+v", result)
		}
	})

	t.Run("result mismatches", func(t *testing.T) {
		db, mock := newLocalE2ESQLMock(t)
		defer db.Close()
		mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 3))
		mock.ExpectQuery("COUNT\\(NULLIF\\(region,''\\)\\)").
			WillReturnRows(sqlmock.NewRows([]string{"count", "count_region", "count_nonempty"}).AddRow(int64(3), int64(2), int64(0)))
		mock.ExpectQuery("region = ''").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))
		mock.ExpectQuery("region = '中文'").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))
		result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).emptyStringReadCase(context.Background())
		if result.Status != "failed" || !strings.Contains(result.Error, "result mismatch") {
			t.Fatalf("expected mismatch failure, got %+v", result)
		}
	})
}

func TestLocalE2ESnapshotHelpersAgainstREST(t *testing.T) {
	cfg := localE2ETestConfig()
	cfg.CatalogURI = newSnapshotRESTServer(t).URL + "/iceberg"
	ctx := context.Background()
	got, err := currentSnapshotID(ctx, cfg, "append_orders")
	if err != nil || got != 100 {
		t.Fatalf("currentSnapshotID got=%d err=%v", got, err)
	}
	ok, err := snapshotAvailable(ctx, cfg, "append_orders", 100)
	if err != nil || !ok {
		t.Fatalf("snapshotAvailable got=%v err=%v", ok, err)
	}
	branch, err := createNessieBranchAtMain(ctx, cfg, "mo_e2e_t1_100")
	if err != nil || branch != "mo_e2e_t1_100" {
		t.Fatalf("createNessieBranchAtMain got=%q err=%v", branch, err)
	}
	ok, err = snapshotAvailableOnRef(ctx, cfg, "append_orders", branch, 100)
	if err != nil || !ok {
		t.Fatalf("snapshotAvailableOnRef got=%v err=%v", ok, err)
	}
}

func TestNessieAPIURLEscapesReferenceAsOnePathSegment(t *testing.T) {
	got, err := nessieAPIURL("http://127.0.0.1:19120/iceberg", "trees", "tree", "feature/ksa orders")
	if err != nil {
		t.Fatal(err)
	}
	if got != "http://127.0.0.1:19120/api/v1/trees/tree/feature%2Fksa%20orders" {
		t.Fatalf("unexpected Nessie API URL: %s", got)
	}
}

func TestLocalE2EURLHelpersRejectMissingSchemeOrHost(t *testing.T) {
	for _, rawURI := range []string{"", "/iceberg", "http:///iceberg", "://bad"} {
		t.Run("nessie "+strconv.Quote(rawURI), func(t *testing.T) {
			if _, err := nessieAPIURL(rawURI, "trees", "tree"); err == nil {
				t.Fatalf("nessieAPIURL(%q) unexpectedly succeeded", rawURI)
			}
		})
		t.Run("namespace "+strconv.Quote(rawURI), func(t *testing.T) {
			if _, err := createNamespaceURL(rawURI, "main"); err == nil {
				t.Fatalf("createNamespaceURL(%q) unexpectedly succeeded", rawURI)
			}
		})
	}
}

func TestLocalE2EHTTPHelperFailurePaths(t *testing.T) {
	ctx := context.Background()

	t.Run("create namespace reports non-success status", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("namespace create failed"))
		}))
		t.Cleanup(server.Close)
		cfg := localE2ETestConfig()
		cfg.CatalogURI = server.URL
		if err := createNamespace(ctx, cfg, "main"); err == nil || !strings.Contains(err.Error(), "returned HTTP 500") {
			t.Fatalf("expected namespace HTTP error, got %v", err)
		}
	})

	t.Run("create namespace rejects invalid catalog URI", func(t *testing.T) {
		cfg := localE2ETestConfig()
		cfg.CatalogURI = "/not-a-url"
		if err := createNamespace(ctx, cfg, "main"); err == nil {
			t.Fatal("expected createNamespace to reject an invalid catalog URI")
		}
	})

	t.Run("create namespace reports request failures", func(t *testing.T) {
		server := httptest.NewServer(http.NotFoundHandler())
		catalogURI := server.URL
		server.Close()
		cfg := localE2ETestConfig()
		cfg.CatalogURI = catalogURI
		if err := createNamespace(ctx, cfg, "main"); err == nil || !strings.Contains(err.Error(), "request failed") {
			t.Fatalf("expected namespace request failure, got %v", err)
		}
	})

	t.Run("catalog helpers propagate config and load-table failures", func(t *testing.T) {
		configDown := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(configDown.Close)
		cfg := localE2ETestConfig()
		cfg.CatalogURI = configDown.URL + "/iceberg"
		if _, err := currentSnapshotID(ctx, cfg, "append_orders"); err == nil {
			t.Fatal("expected currentSnapshotID config failure")
		}
		if _, err := snapshotAvailableOnRef(ctx, cfg, "append_orders", "feature/ksa", 100); err == nil {
			t.Fatal("expected snapshotAvailableOnRef config failure")
		}

		loadTableDown := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/v1/config") {
				_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(loadTableDown.Close)
		cfg.CatalogURI = loadTableDown.URL + "/iceberg"
		if _, err := currentSnapshotID(ctx, cfg, "append_orders"); err == nil {
			t.Fatal("expected currentSnapshotID load-table failure")
		}
		if _, err := snapshotAvailableOnRef(ctx, cfg, "append_orders", "feature/ksa", 100); err == nil {
			t.Fatal("expected snapshotAvailableOnRef load-table failure")
		}
	})

	t.Run("nessie helpers reject invalid catalog URI", func(t *testing.T) {
		cfg := localE2ETestConfig()
		cfg.CatalogURI = "/not-a-url"
		if _, err := getNessieReference(ctx, cfg, model.DefaultRefMain); err == nil {
			t.Fatal("expected getNessieReference to reject an invalid catalog URI")
		}
		if _, err := createNessieBranchAtMain(ctx, cfg, "feature/ksa"); err == nil {
			t.Fatal("expected createNessieBranchAtMain to reject an invalid catalog URI")
		}
	})

	t.Run("nessie reference reports request failure", func(t *testing.T) {
		server := httptest.NewServer(http.NotFoundHandler())
		catalogURI := server.URL
		server.Close()
		cfg := localE2ETestConfig()
		cfg.CatalogURI = catalogURI
		if _, err := getNessieReference(ctx, cfg, model.DefaultRefMain); err == nil || !strings.Contains(err.Error(), "request failed") {
			t.Fatalf("expected Nessie request failure, got %v", err)
		}
	})

	t.Run("nessie branch reports request failure", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodGet:
				w.Header().Set("Connection", "close")
				_, _ = w.Write([]byte(`{"type":"BRANCH","name":"main","hash":"main-hash"}`))
			case http.MethodPost:
				conn, _, err := w.(http.Hijacker).Hijack()
				if err == nil {
					_ = conn.Close()
				}
			}
		}))
		t.Cleanup(server.Close)
		cfg := localE2ETestConfig()
		cfg.CatalogURI = server.URL
		if _, err := createNessieBranchAtMain(ctx, cfg, "feature/ksa"); err == nil || !strings.Contains(err.Error(), "request failed") {
			t.Fatalf("expected branch request failure, got %v", err)
		}
	})
}

func TestSeedRESTTablesFailurePaths(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
		wantErr string
	}{
		{
			name: "config request fails",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusServiceUnavailable)
			},
			wantErr: "get Iceberg REST catalog config",
		},
		{
			name: "namespace creation fails",
			handler: func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/v1/config") {
					_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
					return
				}
				w.WriteHeader(http.StatusInternalServerError)
			},
			wantErr: "create namespace",
		},
		{
			name: "table creation fails",
			handler: func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/v1/config"):
					_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
				case strings.HasSuffix(r.URL.Path, "/namespaces"):
					w.WriteHeader(http.StatusCreated)
				default:
					w.WriteHeader(http.StatusInternalServerError)
				}
			},
			wantErr: "create Iceberg table",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(tt.handler)
			t.Cleanup(server.Close)
			cfg := localE2ETestConfig()
			cfg.CatalogURI = server.URL + "/iceberg"
			err := seedRESTTables(context.Background(), cfg)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tt.wantErr, err)
			}
		})
	}
}

func TestCatalogRequestWithPrefixForRef(t *testing.T) {
	tests := []struct {
		name       string
		prefix     string
		status     int
		wantPrefix string
		wantErr    string
	}{
		{
			name:       "replaces main prefix",
			prefix:     "main",
			status:     http.StatusOK,
			wantPrefix: "feature/ksa",
		},
		{
			name:       "replaces ref inside warehouse prefix",
			prefix:     "main|s3://warehouse",
			status:     http.StatusOK,
			wantPrefix: "feature/ksa|s3://warehouse",
		},
		{
			name:       "uses target ref for empty prefix",
			prefix:     "",
			status:     http.StatusOK,
			wantPrefix: "feature/ksa",
		},
		{
			name:    "rejects an unstructured prefix",
			prefix:  "warehouse-only",
			status:  http.StatusOK,
			wantErr: "nessie prefix",
		},
		{
			name:    "propagates config failure",
			status:  http.StatusServiceUnavailable,
			wantErr: "get Iceberg REST catalog config",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/v1/config") {
					http.NotFound(w, r)
					return
				}
				if tt.status != http.StatusOK {
					w.WriteHeader(tt.status)
					_, _ = w.Write([]byte("catalog unavailable"))
					return
				}
				_, _ = w.Write([]byte(`{"defaults":{"prefix":` + strconv.Quote(tt.prefix) + `}}`))
			}))
			t.Cleanup(server.Close)

			req := api.CatalogRequest{Catalog: model.Catalog{
				Name:      "ci_catalog",
				Type:      "rest",
				URI:       server.URL + "/iceberg",
				Warehouse: "s3://warehouse",
				AuthMode:  "none",
			}}
			got, err := catalogRequestWithPrefixForRef(
				context.Background(),
				catalog.NewRESTClient(catalog.WithAllowPlainHTTP(true)),
				req,
				req.Catalog.Warehouse,
				"feature/ksa",
			)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("expected error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("catalogRequestWithPrefixForRef failed: %v", err)
			}
			if got.Prefix != tt.wantPrefix {
				t.Fatalf("unexpected prefix: got %q want %q", got.Prefix, tt.wantPrefix)
			}
		})
	}
}

func TestNessieReferenceFailurePaths(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		body    string
		wantErr string
	}{
		{
			name:    "non-success status",
			status:  http.StatusConflict,
			body:    "ref conflict",
			wantErr: "returned HTTP 409",
		},
		{
			name:    "invalid JSON",
			status:  http.StatusOK,
			body:    "{",
			wantErr: "decode Nessie ref",
		},
		{
			name:    "empty hash",
			status:  http.StatusOK,
			body:    `{"type":"BRANCH","name":"main"}`,
			wantErr: "nessie ref main returned empty hash",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			t.Cleanup(server.Close)
			cfg := localE2ETestConfig()
			cfg.CatalogURI = server.URL
			_, err := getNessieReference(context.Background(), cfg, model.DefaultRefMain)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tt.wantErr, err)
			}
		})
	}

	t.Run("branch creation propagates POST failure", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodGet:
				_, _ = w.Write([]byte(`{"type":"BRANCH","name":"main","hash":"main-hash"}`))
			case http.MethodPost:
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("branch create failed"))
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(server.Close)
		cfg := localE2ETestConfig()
		cfg.CatalogURI = server.URL
		_, err := createNessieBranchAtMain(context.Background(), cfg, "feature/ksa")
		if err == nil || !strings.Contains(err.Error(), "returned HTTP 500") {
			t.Fatalf("expected branch create HTTP error, got %v", err)
		}
	})
}

func TestLocalE2ESnapshotHelperFailures(t *testing.T) {
	tests := []struct {
		name   string
		body   string
		errSub string
	}{
		{
			name:   "empty metadata",
			body:   `{"metadata-location":"s3://warehouse/t/metadata/v1.json"}`,
			errSub: "empty metadata JSON",
		},
		{
			name:   "invalid metadata",
			body:   `{"metadata-location":"s3://warehouse/t/metadata/v1.json","metadata":"not-json"}`,
			errSub: "decode table metadata",
		},
		{
			name:   "no current snapshot",
			body:   `{"metadata-location":"s3://warehouse/t/metadata/v1.json","metadata":{"format-version":2,"table-uuid":"u"}}`,
			errSub: "does not have a current snapshot",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case strings.HasSuffix(r.URL.Path, "/v1/config"):
					_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
				case strings.Contains(r.URL.Path, "/namespaces/ci_ns/tables/append_orders"):
					_, _ = w.Write([]byte(tt.body))
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)
			cfg := localE2ETestConfig()
			cfg.CatalogURI = server.URL + "/iceberg"
			_, err := currentSnapshotID(context.Background(), cfg, "append_orders")
			if err == nil || !strings.Contains(err.Error(), tt.errSub) {
				t.Fatalf("expected %q error, got %v", tt.errSub, err)
			}
		})
	}
}

func TestLocalE2EAppendReadAndTimeTravelCaseReadsOldSnapshotWhenMetadataOmitsHistory(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	cfg := localE2ETestConfig()
	cfg.CatalogURI = newSnapshotRESTServerWithoutOldSnapshot(t).URL + "/iceberg"

	mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
	mock.ExpectExec("CREATE EXTERNAL TABLE").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("COUNT\\(\\*\\), SUM\\(amount\\)").
		WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(4), int64(100)))
	mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("COUNT\\(\\*\\), SUM\\(amount\\)").
		WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(5), int64(150)))
	mock.ExpectQuery("FOR ICEBERG SNAPSHOT").
		WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(4), int64(100)))

	result := (&caseRunner{cfg: cfg, db: db}).appendReadAndTimeTravelCase(context.Background())
	if result.Status != "passed" {
		t.Fatalf("expected append/time-travel to read old snapshot through planner fallback, got %+v", result)
	}
	if result.Details["historical_snapshot_retained"] != "false" {
		t.Fatalf("expected expired snapshot detail: %+v", result.Details)
	}
	if !sameLines([]string{"4\t100", "5\t150", "4\t100"}, result.Actual) {
		t.Fatalf("unexpected actual results: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2EPartitionFilterCase(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()

	mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
	mock.ExpectQuery("WHERE region = 'ksa'").
		WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(2), int64(40)))
	mock.ExpectQuery("WHERE region IN").
		WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(3), int64(60)))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).partitionFilterCase(context.Background())
	if result.Status != "passed" {
		t.Fatalf("partition case failed: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2EYearPartitionDateCase(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()

	mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 6))
	expectYearPartitionDateQueries(mock, yearPartitionDateRows())
	mock.ExpectQuery("EXPLAIN SELECT").
		WillReturnRows(sqlmock.NewRows([]string{"plan"}).AddRow("Iceberg: residual_filter=true"))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).yearPartitionDateCase(context.Background())
	if result.Status != "passed" {
		t.Fatalf("year partition date case failed: %+v", result)
	}
	if result.Details["range_repetitions"] != "3" {
		t.Fatalf("range repetition detail missing: %+v", result.Details)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2EYearPartitionDateCaseFailures(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(sqlmock.Sqlmock)
		wantErrSub string
	}{
		{
			name: "query failure",
			setup: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT COUNT").WillReturnError(errors.New("date query failed"))
			},
			wantErrSub: "date query failed",
		},
		{
			name: "result mismatch",
			setup: func(mock sqlmock.Sqlmock) {
				rows := yearPartitionDateRows()
				rows[0] = []driver.Value{int64(5), int64(155)}
				expectYearPartitionDateQueries(mock, rows)
			},
			wantErrSub: "year partition date filter result mismatch",
		},
		{
			name: "explain query failure",
			setup: func(mock sqlmock.Sqlmock) {
				expectYearPartitionDateQueries(mock, yearPartitionDateRows())
				mock.ExpectQuery("EXPLAIN SELECT").WillReturnError(errors.New("explain query failed"))
			},
			wantErrSub: "explain query failed",
		},
		{
			name: "explain semantic marker missing",
			setup: func(mock sqlmock.Sqlmock) {
				expectYearPartitionDateQueries(mock, yearPartitionDateRows())
				mock.ExpectQuery("EXPLAIN SELECT").
					WillReturnRows(sqlmock.NewRows([]string{"plan"}).AddRow("Iceberg: residual filter unavailable"))
			},
			wantErrSub: "EXPLAIN omitted Iceberg residual filter",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			defer db.Close()
			mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 6))
			tt.setup(mock)

			result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).yearPartitionDateCase(context.Background())
			if result.Status != "failed" || !strings.Contains(result.Error, tt.wantErrSub) {
				t.Fatalf("expected failure containing %q, got %+v", tt.wantErrSub, result)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

func yearPartitionDateRows() [][]driver.Value {
	return [][]driver.Value{
		{int64(6), int64(155)},
		{int64(1), int64(20)},
		{int64(2), int64(50)},
		{int64(2), int64(50)},
		{int64(2), int64(50)},
		{int64(2), int64(50)},
		{int64(1), int64(5)},
		{int64(1), int64(50)},
		{int64(0), nil},
	}
}

func expectYearPartitionDateQueries(mock sqlmock.Sqlmock, rows [][]driver.Value) {
	for _, row := range rows {
		mock.ExpectQuery("SELECT COUNT").
			WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(row...))
	}
}

func TestLocalE2EMergeOnReadDeleteCase(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()

	mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
	mock.ExpectExec("DELETE FROM").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SUM\\(balance\\)").
		WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(3), int64(700)))
	mock.ExpectQuery("account_id = 2").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(0)))

	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).mergeOnReadDeleteCase(context.Background())
	if result.Status != "passed" {
		t.Fatalf("delete case failed: %+v", result)
	}
	if result.Details["rows_affected"] != "1" {
		t.Fatalf("rows affected detail mismatch: %+v", result.Details)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestLocalE2EMergeOnReadDeleteCaseFailures(t *testing.T) {
	tests := []struct {
		name   string
		mock   func(sqlmock.Sqlmock)
		errSub string
	}{
		{
			name: "insert fails",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("INSERT INTO").WillReturnError(errors.New("insert failed"))
			},
			errSub: "insert failed",
		},
		{
			name: "delete fails",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
				mock.ExpectExec("DELETE FROM").WillReturnError(errors.New("delete failed"))
			},
			errSub: "delete failed",
		},
		{
			name: "aggregate query fails",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
				mock.ExpectExec("DELETE FROM").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("SUM\\(balance\\)").WillReturnError(errors.New("agg failed"))
			},
			errSub: "agg failed",
		},
		{
			name: "deleted row query fails",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
				mock.ExpectExec("DELETE FROM").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("SUM\\(balance\\)").
					WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(3), int64(700)))
				mock.ExpectQuery("account_id = 2").WillReturnError(errors.New("deleted query failed"))
			},
			errSub: "deleted query failed",
		},
		{
			name: "result mismatch",
			mock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 4))
				mock.ExpectExec("DELETE FROM").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("SUM\\(balance\\)").
					WillReturnRows(sqlmock.NewRows([]string{"count", "sum"}).AddRow(int64(4), int64(900)))
				mock.ExpectQuery("account_id = 2").
					WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))
			},
			errSub: "delete apply result mismatch",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			defer db.Close()
			tt.mock(mock)
			result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).mergeOnReadDeleteCase(context.Background())
			if result.Status != "failed" || !strings.Contains(result.Error, tt.errSub) {
				t.Fatalf("expected failure containing %q, got %+v", tt.errSub, result)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

func TestLocalE2ECaseFailurePaths(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()

	mock.ExpectExec("INSERT INTO").WillReturnError(errors.New("insert failed"))
	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).partitionFilterCase(context.Background())
	if result.Status != "failed" || !strings.Contains(result.Error, "insert failed") {
		t.Fatalf("expected insert failure, got %+v", result)
	}
}

func TestLocalE2EParquetCodecCase(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	for _, name := range []string{"codec_default", "codec_zstd", "codec_uncompressed"} {
		mock.ExpectExec("INSERT INTO .*" + name).WillReturnResult(sqlmock.NewResult(0, 4))
		mock.ExpectQuery("SELECT .*" + name).WillReturnRows(sqlmock.NewRows([]string{"order_id", "bucket", "amount", "region"}).
			AddRow(1, 1, 10, "repeat").AddRow(2, 1, 20, "repeat").AddRow(3, 2, 30, nil).AddRow(4, 2, 40, ""))
	}
	result := (&caseRunner{cfg: localE2ETestConfig(), db: db}).parquetCodecCase(context.Background())
	if result.Status != "passed" {
		t.Fatalf("codec case failed: %+v", result)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestLocalE2ETableSpecs(t *testing.T) {
	specs := e2eTableSpecs("ns")
	if len(specs) != 9 {
		t.Fatalf("expected 9 specs, got %d", len(specs))
	}
	if specs[1].partitionSpec.Fields[0].Name != "region" {
		t.Fatalf("partition spec did not preserve region identity: %+v", specs[1].partitionSpec.Fields)
	}
	if specs[2].partitionSpec.Fields[0].Transform != "year" || specs[2].partitionSpec.Fields[0].SourceID != 2 {
		t.Fatalf("year partition spec mismatch: %+v", specs[2].partitionSpec.Fields)
	}
	if specs[3].schema.Fields[0].Name != "account_id" {
		t.Fatalf("account schema mismatch: %+v", specs[3].schema.Fields)
	}
	for i, want := range []string{"", "zstd", "uncompressed"} {
		if specs[i+4].codec != want {
			t.Fatalf("codec table %s: got %q, want %q", specs[i+4].name, specs[i+4].codec, want)
		}
	}
}

func TestLocalE2ECreateNamespace(t *testing.T) {
	var body string
	server := httptestServer(t, httpStatusCreated, &body)
	cfg := localE2ETestConfig()
	cfg.CatalogURI = server.URL + "/iceberg"
	if err := createNamespace(context.Background(), cfg, "main"); err != nil {
		t.Fatalf("createNamespace failed: %v", err)
	}
	if !strings.Contains(body, cfg.Namespace) {
		t.Fatalf("namespace request body missing namespace: %s", body)
	}

	server = httptestServer(t, httpStatusInternalServerError, nil)
	cfg.CatalogURI = server.URL
	err := createNamespace(context.Background(), cfg, "")
	if err == nil || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("expected HTTP 500 error, got %v", err)
	}
}

func TestLocalE2ESeedRESTTables(t *testing.T) {
	var created []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/v1/config"):
			_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/v1/main/namespaces"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/v1/main/namespaces/ci_ns/tables"):
			data, _ := io.ReadAll(r.Body)
			body := string(data)
			for _, name := range []string{"append_orders", "partition_orders", "year_partition_tiny", "mor_accounts", "ins4", "catalog_drop_probe"} {
				if strings.Contains(body, `"name":"`+name+`"`) {
					created = append(created, name)
				}
			}
			if !strings.Contains(body, `"schema-id":0`) || !strings.Contains(body, `"spec-id":0`) {
				t.Fatalf("create table body omitted zero-valued Iceberg fields: %s", body)
			}
			_, _ = w.Write([]byte(`{"metadata-location":"s3://warehouse/ci_ns/table/metadata/v1.json","config":{"table-uuid":"uuid-1"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	cfg := localE2ETestConfig()
	cfg.CatalogURI = server.URL + "/iceberg"
	if err := seedRESTTables(context.Background(), cfg); err != nil {
		t.Fatalf("seedRESTTables failed: %v", err)
	}
	if !sameLines(created, []string{"append_orders", "partition_orders", "year_partition_tiny", "mor_accounts", "ins4", "catalog_drop_probe"}) {
		t.Fatalf("unexpected created tables: %v", created)
	}
}

func localE2ETestConfig() localE2EConfig {
	return localE2EConfig{
		CatalogURI: "http://127.0.0.1:19120/iceberg",
		Warehouse:  "s3://mo-iceberg/warehouse",
		DSN:        "root:111@tcp(127.0.0.1:6001)/",
		ReportDir:  "test/iceberg/reports/e2e-local",
		Namespace:  "ci_ns",
		Catalog:    "ci_catalog",
		Database:   "ci_db",
	}
}

func newLocalE2ESQLMock(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	if err != nil {
		t.Fatalf("new sqlmock: %v", err)
	}
	return db, mock
}

const (
	httpStatusCreated             = 201
	httpStatusInternalServerError = 500
)

func httptestServer(t *testing.T, status int, bodyOut *string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if bodyOut != nil {
			data, _ := io.ReadAll(r.Body)
			*bodyOut = string(data)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte("response body"))
	}))
	t.Cleanup(server.Close)
	return server
}

func newSnapshotRESTServer(t *testing.T) *httptest.Server {
	t.Helper()
	return newSnapshotRESTServerWithRetention(t, true)
}

func newSnapshotRESTServerWithoutOldSnapshot(t *testing.T) *httptest.Server {
	t.Helper()
	return newSnapshotRESTServerWithRetention(t, false)
}

func newSnapshotRESTServerWithRetention(t *testing.T, retainOld bool) *httptest.Server {
	t.Helper()
	loads := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/v1/trees/tree/main") && r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"type":"BRANCH","name":"main","hash":"main-hash-1"}`))
		case strings.HasSuffix(r.URL.Path, "/api/v1/trees/tree") && r.Method == http.MethodPost:
			var body struct {
				Type string `json:"type"`
				Name string `json:"name"`
				Hash string `json:"hash"`
			}
			data, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read Nessie branch body: %v", err)
			}
			if err := json.Unmarshal(data, &body); err != nil {
				t.Fatalf("decode Nessie branch body: %v body=%s", err, string(data))
			}
			if body.Type != "BRANCH" || !strings.HasPrefix(body.Name, "mo_e2e_t1_") || body.Hash != "main-hash-1" {
				t.Fatalf("unexpected Nessie branch body: %+v", body)
			}
			_, _ = w.Write(data)
		case strings.HasSuffix(r.URL.Path, "/v1/config"):
			_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
		case strings.Contains(r.URL.Path, "/namespaces/ci_ns/tables/append_orders"):
			if r.Method == http.MethodPost {
				http.NotFound(w, r)
				return
			}
			loads++
			current := int64(100)
			if loads >= 2 {
				current = 101
			}
			snapshots := `[{"snapshot-id":100},{"snapshot-id":101}]`
			if r.URL.Query().Get("snapshots") == "all" && !retainOld {
				snapshots = `[{"snapshot-id":101}]`
			}
			_, _ = w.Write([]byte(`{
				"metadata-location":"s3://warehouse/ci_ns/append_orders/metadata/v1.json",
				"metadata":{
					"format-version":2,
					"table-uuid":"uuid-1",
					"current-snapshot-id":` + sqlValueString(current) + `,
					"snapshots":` + snapshots + `
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func TestBudgetRESTOwnership(t *testing.T) {
	for _, tc := range []struct {
		name              string
		existingNamespace bool
		failure           string
	}{
		{name: "existing namespace and table", existingNamespace: true},
		{name: "partial seed with conflicting table"},
		{name: "partial seed with rejected table", failure: "rejected"},
		{name: "partial seed with unknown table outcome", failure: "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			namespace := tc.existingNamespace
			tables := map[string]bool{}
			if tc.failure == "" {
				tables["partition_orders"] = true
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/v1/config"):
					_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/namespaces"):
					if namespace {
						w.WriteHeader(http.StatusConflict)
					} else {
						namespace = true
						w.WriteHeader(http.StatusCreated)
					}
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/tables"):
					var body struct {
						Name string `json:"name"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("decode create: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if body.Name == "partition_orders" && tc.failure != "" {
						if tc.failure == "unknown" {
							tables[body.Name] = true
							conn, _, err := w.(http.Hijacker).Hijack()
							if err != nil {
								t.Errorf("hijack: %v", err)
								return
							}
							_ = conn.Close()
						} else {
							w.WriteHeader(http.StatusInternalServerError)
						}
						return
					}
					if tables[body.Name] {
						w.WriteHeader(http.StatusConflict)
						return
					}
					tables[body.Name] = true
					_, _ = w.Write([]byte(`{"metadata-location":"s3://warehouse/metadata.json","config":{"table-uuid":"uuid-1"}}`))
				case strings.Contains(r.URL.Path, "/tables/"):
					name := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
					if r.Method == http.MethodDelete {
						delete(tables, name)
						w.WriteHeader(http.StatusNoContent)
					} else if !tables[name] {
						w.WriteHeader(http.StatusNotFound)
					}
				case r.Method == http.MethodDelete:
					if len(tables) > 0 {
						w.WriteHeader(http.StatusConflict)
					} else {
						namespace = false
						w.WriteHeader(http.StatusNoContent)
					}
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)
			cfg := localE2ETestConfig()
			cfg.CatalogURI = server.URL + "/iceberg"
			owned := &budgetRESTResources{}
			if err := seedRESTTablesOwned(context.Background(), cfg, owned); err == nil {
				t.Fatal("expected conflict")
			}
			result := (&caseRunner{cfg: cfg}).cleanupBudgetCase(context.Background(), owned)
			if (tc.existingNamespace || tc.failure == "rejected") && result.Status != "passed" {
				t.Fatalf("unowned namespace cleanup: %+v", result)
			}
			if !tc.existingNamespace && tc.failure != "rejected" && result.Status != "failed" {
				t.Fatalf("nonempty namespace must report cleanup failure: %+v", result)
			}
			wantRetained := tc.failure != "rejected"
			if namespace != wantRetained || tables["partition_orders"] != wantRetained || tables["append_orders"] {
				t.Fatalf("unexpected resources after cleanup: namespace=%v tables=%v", namespace, tables)
			}
		})
	}
}

func TestBudgetDatabaseOwnership(t *testing.T) {
	for _, created := range []bool{false, true} {
		t.Run(fmt.Sprintf("created=%v", created), func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			defer db.Close()
			mock.ExpectQuery("SELECT name FROM mo_catalog.mo_iceberg_catalogs").WillReturnRows(sqlmock.NewRows([]string{"name"}).AddRow("ci_catalog"))
			create := mock.ExpectExec("CREATE DATABASE")
			if !created {
				create.WillReturnError(errors.New("database exists"))
			} else {
				create.WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("CREATE EXTERNAL TABLE").WillReturnError(errors.New("setup failed"))
				mock.ExpectExec("DROP DATABASE IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectQuery("SHOW DATABASES LIKE").WillReturnRows(sqlmock.NewRows([]string{"name"}))
				mock.ExpectQuery("SELECT table_name FROM mo_catalog.mo_iceberg_tables").WillReturnRows(sqlmock.NewRows([]string{"name"}))
			}
			runner := &caseRunner{cfg: localE2ETestConfig(), db: db, lowBudget: true}
			if err := runner.setup(context.Background()); err == nil {
				t.Fatal("expected setup failure")
			}
			if result := runner.cleanupBudgetCase(context.Background(), nil); result.Status != "passed" {
				t.Fatalf("cleanup failed: %+v", result)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestQACleanupContinuesAfterDeleteError(t *testing.T) {
	deletedSecond := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/v1/config"):
			_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/tables/first"):
			w.WriteHeader(http.StatusInternalServerError)
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/tables/second"):
			deletedSecond = true
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	cfg := localE2ETestConfig()
	cfg.CatalogURI = server.URL + "/iceberg"
	result := (&caseRunner{cfg: cfg}).cleanupBudgetCase(context.Background(), &budgetRESTResources{namespace: true, tables: []string{"first", "second"}})
	if result.Status != "failed" {
		t.Fatalf("expected failure: %+v", result)
	}
	if !deletedSecond {
		t.Fatal("cleanup abandoned second owned table after first delete failed")
	}
}

func TestBudgetCleanupPreservesErrorsAndContinues(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("DROP DATABASE IF EXISTS").WillReturnError(errors.New("sql drop failed"))
	var deleted []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/v1/config"):
			_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
		case r.Method == http.MethodDelete:
			deleted = append(deleted, r.URL.Path)
			if strings.HasSuffix(r.URL.Path, "/tables/first") {
				w.WriteHeader(http.StatusInternalServerError)
			} else {
				w.WriteHeader(http.StatusNoContent)
			}
		case strings.HasSuffix(r.URL.Path, "/tables/second"):
			w.WriteHeader(http.StatusOK) // deletion could not be verified
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	cfg := localE2ETestConfig()
	cfg.CatalogURI = server.URL + "/iceberg"
	result := (&caseRunner{cfg: cfg, db: db, ownedDatabase: true}).cleanupBudgetCase(context.Background(), &budgetRESTResources{namespace: true, tables: []string{"first", "second"}})
	for _, want := range []string{"sql drop failed", "REST cleanup returned 500", "REST cleanup verification returned 200"} {
		if result.Status != "failed" || !strings.Contains(result.Error, want) {
			t.Fatalf("missing cleanup error %q: %+v", want, result)
		}
	}
	if len(deleted) != 3 || !strings.HasSuffix(deleted[2], "/namespaces/"+cfg.Namespace) {
		t.Fatalf("cleanup did not attempt every owned resource: %v", deleted)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestBudgetCleanupContinuesAfterSQLVerificationFailures(t *testing.T) {
	db, mock := newLocalE2ESQLMock(t)
	defer db.Close()
	mock.ExpectExec("DROP DATABASE IF EXISTS").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SHOW DATABASES LIKE").WillReturnRows(sqlmock.NewRows([]string{"name"}).AddRow("remaining_db"))
	mock.ExpectQuery("SELECT table_name FROM mo_catalog.mo_iceberg_tables").WillReturnError(errors.New("catalog verification failed"))
	deletes := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/v1/config"):
			_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
		case r.Method == http.MethodDelete:
			deletes <- r.URL.Path
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	cfg := localE2ETestConfig()
	cfg.CatalogURI = server.URL + "/iceberg"
	result := (&caseRunner{cfg: cfg, db: db, ownedDatabase: true}).cleanupBudgetCase(context.Background(), &budgetRESTResources{namespace: true, tables: []string{"first"}})
	for _, want := range []string{"remaining_db", "catalog verification failed"} {
		if result.Status != "failed" || !strings.Contains(result.Error, want) {
			t.Fatalf("missing SQL verification error %q: %+v", want, result)
		}
	}
	if len(deletes) != 2 || !strings.HasSuffix(<-deletes, "/tables/first") || !strings.HasSuffix(<-deletes, "/namespaces/"+cfg.Namespace) {
		t.Fatal("cleanup did not delete both owned REST resources")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

// The harness must reject a false positive even when the SQL itself succeeds.
func TestAppendBudgetRowsOracles(t *testing.T) {
	for _, tc := range []struct {
		name, added, wantErr string
		lowBudget            bool
		badRows              bool
	}{
		{name: "default budget control"},
		{name: "rotated files", lowBudget: true, added: "2"},
		{name: "single file is not rotation", lowBudget: true, added: "1", wantErr: "expected multiple committed data files"},
		{name: "invalid file count", lowBudget: true, added: "invalid", wantErr: "invalid syntax"},
		{name: "wrong readback", badRows: true, wantErr: "append rows mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			t.Cleanup(func() { db.Close() })
			cfg := localE2ETestConfig()
			if tc.lowBudget {
				cfg.CatalogURI = newBudgetSnapshotServer(t, 100, 100, tc.added).URL + "/iceberg"
			}
			mock.ExpectExec("INSERT INTO").WillReturnResult(sqlmock.NewResult(0, 128))
			count := 128
			if tc.badRows {
				count = 127
			}
			mock.ExpectQuery("SELECT count").WillReturnRows(sqlmock.NewRows([]string{"count", "distinct", "sum", "bytes", "mismatches"}).AddRow(count, 128, 8256, 4194304, 0))
			result := (&caseRunner{cfg: cfg, db: db, lowBudget: tc.lowBudget}).appendBudgetRowsCase(context.Background())
			assertBudgetCaseResult(t, result, tc.wantErr)
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAppendBudgetRejectionOracles(t *testing.T) {
	budgetErr := &mysql.MySQLError{Number: 20400, Message: "ICEBERG_PLANNING_LIMIT_EXCEEDED used_bytes=4190000 requested_bytes=65536 limit_bytes=4194304 iceberg.write.dml_max_memory dml-max-memory"}
	for _, tc := range []struct {
		name, wantErr string
		err           error
		after         int64
		rows          int
	}{
		{"atomic rejection", "", budgetErr, 100, 1},
		{"unexpected success", "expected MySQL error 20400", nil, 100, 1},
		{"unrelated SQL error", "expected MySQL error 20400", &mysql.MySQLError{Number: 1064}, 100, 1},
		{"missing accounting", "budget error missing", &mysql.MySQLError{Number: 20400, Message: "memory exhausted"}, 100, 1},
		{"snapshot changed", "snapshot changed", budgetErr, 101, 1},
		{"partial data visible", "partial commit", budgetErr, 100, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := newLocalE2ESQLMock(t)
			t.Cleanup(func() { db.Close() })
			cfg := localE2ETestConfig()
			cfg.CatalogURI = newBudgetSnapshotServer(t, 100, tc.after, "2").URL + "/iceberg"
			mock.ExpectExec("INSERT INTO .* VALUES").WillReturnResult(sqlmock.NewResult(0, 1))
			insert := mock.ExpectExec("INSERT INTO .* SELECT")
			if tc.err != nil {
				insert.WillReturnError(tc.err)
			} else {
				insert.WillReturnResult(sqlmock.NewResult(0, 512))
			}
			if tc.wantErr == "" || tc.wantErr == "partial commit" {
				mock.ExpectQuery("SELECT count").WillReturnRows(sqlmock.NewRows([]string{"count", "ids", "amount"}).AddRow(tc.rows, 1, 1))
			}
			result := (&caseRunner{cfg: cfg, db: db}).appendBudgetRejectionCase(context.Background())
			assertBudgetCaseResult(t, result, tc.wantErr)
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func assertBudgetCaseResult(t *testing.T, result caseResult, wantErr string) {
	t.Helper()
	if wantErr == "" {
		if result.Status != "passed" || result.Error != "" {
			t.Fatalf("expected passing case: %+v", result)
		}
	} else if result.Status != "failed" || !strings.Contains(result.Error, wantErr) {
		t.Fatalf("expected failure %q: %+v", wantErr, result)
	}
}

func newBudgetSnapshotServer(t *testing.T, before, after int64, added string) *httptest.Server {
	t.Helper()
	loads := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/v1/config"):
			_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
		case strings.Contains(r.URL.Path, "/namespaces/ci_ns/tables/"):
			current := before
			if loads > 0 {
				current = after
			}
			loads++
			_, _ = fmt.Fprintf(w, `{"metadata-location":"s3://warehouse/metadata.json","metadata":{"format-version":2,"table-uuid":"uuid-1","current-snapshot-id":%d,"snapshots":[{"snapshot-id":%d,"summary":{"added-data-files":%q}}]}}`, current, current, added)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func TestBudgetRunReportsSeedAndCleanupFailures(t *testing.T) {
	for _, cleanupFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("cleanupFails=%v", cleanupFails), func(t *testing.T) {
			deleted := make(chan struct{}, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/v1/config"):
					_, _ = w.Write([]byte(`{"defaults":{"prefix":"main"}}`))
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/namespaces"):
					w.WriteHeader(http.StatusCreated)
				case r.Method == http.MethodPost: // first table cannot be created
					w.WriteHeader(http.StatusBadRequest)
				case r.Method == http.MethodDelete:
					if cleanupFails {
						w.WriteHeader(http.StatusInternalServerError)
					} else {
						deleted <- struct{}{}
						w.WriteHeader(http.StatusNoContent)
					}
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)
			reports := t.TempDir()
			oldFlags, oldArgs := flag.CommandLine, os.Args
			t.Cleanup(func() { flag.CommandLine, os.Args = oldFlags, oldArgs })
			flag.CommandLine = flag.NewFlagSet("budget-run", flag.ContinueOnError)
			os.Args = []string{"budget-run", "--low-budget-regression", "--namespace=ci_ns", "--mo-catalog=ci_catalog", "--mo-db=ci_db", "--catalog-uri=" + server.URL + "/iceberg", "--report-dir=" + reports}
			err := run()
			if err == nil || !strings.Contains(err.Error(), "create Iceberg table") {
				t.Fatalf("seed failure lost: %v", err)
			}
			if cleanupFails != strings.Contains(err.Error(), "fixture cleanup") {
				t.Fatalf("cleanup failure not preserved: %v", err)
			}
			if (len(deleted) == 1) == cleanupFails {
				t.Fatalf("namespace cleanup: deleted=%v, cleanupFails=%v", len(deleted) == 1, cleanupFails)
			}
			data, err := os.ReadFile(filepath.Join(reports, "summary.json"))
			if err != nil {
				t.Fatal(err)
			}
			var summary runSummary
			if err := json.Unmarshal(data, &summary); err != nil {
				t.Fatal(err)
			}
			if summary.EndedAt == "" || len(summary.Cases) != 2 || summary.Cases[0].ID != "ICE-CI-E2E-000" || summary.Cases[0].Status != "failed" || summary.Cases[1].ID != "ICE-CI-E2E-028" {
				t.Fatalf("incomplete failure report: %+v", summary)
			}
			cleanupErr := ""
			if cleanupFails {
				cleanupErr = "REST cleanup returned 500"
			}
			assertBudgetCaseResult(t, summary.Cases[1], cleanupErr)
		})
	}
}
