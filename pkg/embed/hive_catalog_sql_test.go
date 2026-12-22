// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package embed

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	hms "github.com/beltran/gohive/v2/hive_metastore"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/stretchr/testify/require"
)

func TestHiveCatalogSQLLifecycle(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		db := openIcebergTestDB(t, c)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()

		socket, err := thrift.NewTServerSocketTimeout("127.0.0.1:0", 5*time.Second)
		require.NoError(t, err)
		server := thrift.NewTSimpleServer2(hms.NewThriftHiveMetastoreProcessor(hiveLifecycleMetastore{}), socket)
		server.SetLogContext(ctx)
		require.NoError(t, server.Listen())
		done := make(chan error, 1)
		go func() { done <- server.AcceptLoop() }()
		t.Cleanup(func() {
			require.NoError(t, server.Stop())
			require.NoError(t, <-done)
		})
		uri := "thrift://" + socket.Addr().String()

		var lists atomic.Int32
		store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodHead && r.URL.Path == "/warehouse":
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodGet && r.URL.Path == "/warehouse" && r.URL.Query().Get("prefix") == "events/":
				lists.Add(1)
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated></ListBucketResult>`)
			default:
				http.Error(w, "unexpected S3 request", http.StatusBadRequest)
			}
		}))
		t.Cleanup(store.Close)

		const name = "hive_lifecycle"
		const stage = "hive_lifecycle_store"
		const alias = "hive_lifecycle_db.events"
		exec := func(stmt string) {
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		reject := func(stmt, reason string) {
			_, err := db.ExecContext(ctx, stmt)
			require.ErrorContains(t, err, reason, stmt)
		}
		cleanup := func(stmt string) {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_, err := db.ExecContext(cleanupCtx, stmt)
			require.NoError(t, err, stmt)
		}
		createOptions := " with (metastore_uri=" + sqlquote.String(uri) + ", storage_stage='" + stage + "')"
		exec("create database hive_lifecycle_db")
		defer cleanup("drop database hive_lifecycle_db")
		exec("create stage " + stage + " url='s3://warehouse/' credentials={'AWS_KEY_ID'='id','AWS_SECRET_KEY'='secret','AWS_REGION'='us-east-1','PROVIDER'='amazon','ENDPOINT'=" + sqlquote.String(store.URL) + "} enable=true")
		defer cleanup("drop stage " + stage)
		reject("create hive catalog "+name+" with (metastore_uri="+sqlquote.String(uri)+")", "invalid Hive catalog configuration")
		exec("create hive catalog " + name + createOptions)
		defer cleanup("drop hive catalog if exists " + name)
		reject("create hive catalog "+name+createOptions, "Duplicate entry")
		exec("create hive catalog if not exists " + name + " with (metastore_uri='thrift://127.0.0.1:1', storage_stage='other_stage')")

		var actualName, endpoint, storageStage string
		require.NoError(t, db.QueryRowContext(ctx, "show hive catalogs").Scan(&actualName, &endpoint, &storageStage))
		require.Equal(t, name, actualName)
		require.Equal(t, uri, endpoint)
		require.Equal(t, stage, storageStage)

		var database, table string
		require.NoError(t, db.QueryRowContext(ctx, "show hive databases in catalog "+name).Scan(&database))
		require.Equal(t, "sales", database)
		require.NoError(t, db.QueryRowContext(ctx, "show hive tables in database sales in catalog "+name).Scan(&table))
		require.Equal(t, "events", table)

		exec("create external table " + alias + " from hive catalog " + name + " database sales table events")
		var count int
		require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+alias).Scan(&count))
		require.Zero(t, count)
		require.Positive(t, lists.Load())

		exec("drop hive catalog " + name)
		reject("show hive databases in catalog "+name, "does not exist")
		reject("drop hive catalog "+name, "does not exist")
		exec("drop hive catalog if exists " + name)
		exec("create hive catalog " + name + createOptions)

		before := lists.Load()
		reject("select count(*) from "+alias, "Hive catalog was replaced; recreate the table binding")
		require.Equal(t, before, lists.Load())
	})
}

type hiveLifecycleMetastore struct {
	hms.ThriftHiveMetastore
}

func (hiveLifecycleMetastore) GetAllDatabases(context.Context) ([]string, error) {
	return []string{"sales"}, nil
}

func (hiveLifecycleMetastore) GetAllTables(_ context.Context, database string) ([]string, error) {
	if database != "sales" {
		return nil, fmt.Errorf("unknown database %q", database)
	}
	return []string{"events"}, nil
}

func (hiveLifecycleMetastore) GetTable(_ context.Context, database, table string) (*hms.Table, error) {
	if database != "sales" || table != "events" {
		return nil, fmt.Errorf("unknown table %s.%s", database, table)
	}
	return &hms.Table{
		DbName: database, TableName: table, TableType: "EXTERNAL_TABLE",
		Sd: &hms.StorageDescriptor{
			Cols:        []*hms.FieldSchema{{Name: "id", Type: "int"}},
			Location:    "s3://warehouse/events",
			InputFormat: "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
			SerdeInfo:   &hms.SerDeInfo{SerializationLib: "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
		},
	}, nil
}
