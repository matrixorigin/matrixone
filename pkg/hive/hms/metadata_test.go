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
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	api "github.com/beltran/gohive/v2/hive_metastore"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func sample() *api.Table {
	return &api.Table{DbName: "sales", TableName: "events", TableType: "EXTERNAL_TABLE",
		Sd:            &api.StorageDescriptor{Cols: []*api.FieldSchema{{Name: "id", Type: "int"}}, Location: "s3://data/events", InputFormat: parquetInput, SerdeInfo: &api.SerDeInfo{SerializationLib: parquetSerde}},
		PartitionKeys: []*api.FieldSchema{{Name: "region", Type: "string"}},
	}
}

func TestTableContract(t *testing.T) {
	for name, change := range map[string]func(*api.Table){
		"wrong table":         func(r *api.Table) { r.TableName = "other" },
		"view":                func(r *api.Table) { r.TableType = "VIRTUAL_VIEW" },
		"acid":                func(r *api.Table) { r.Parameters = map[string]string{"transactional": "true"} },
		"storage handler":     func(r *api.Table) { r.Parameters = map[string]string{"storage_handler": "custom"} },
		"serde":               func(r *api.Table) { r.Sd.SerdeInfo = nil },
		"input":               func(r *api.Table) { r.Sd.InputFormat = "orc" },
		"subdirs":             func(r *api.Table) { v := true; r.Sd.StoredAsSubDirectories = &v },
		"duplicate column":    func(r *api.Table) { r.PartitionKeys[0].Name = "ID" },
		"complex column":      func(r *api.Table) { r.Sd.Cols[0].Type = "array<string>" },
		"timestamp partition": func(r *api.Table) { r.PartitionKeys[0].Type = "timestamp" },
		"empty location":      func(r *api.Table) { r.Sd.Location = "" },
	} {
		t.Run(name, func(t *testing.T) {
			r := sample()
			change(r)
			_, err := bindTable(r, "sales", "events")
			require.Error(t, err)
		})
	}
}

type fixture struct {
	api.ThriftHiveMetastore
	names []string
	reply func([]string) []*api.Partition
}

func (f fixture) GetTable(context.Context, string, string) (*api.Table, error) { return sample(), nil }
func (f fixture) GetAllDatabases(context.Context) ([]string, error)            { return []string{"sales"}, nil }
func (f fixture) GetAllTables(context.Context, string) ([]string, error) {
	return []string{"events"}, nil
}
func (f fixture) GetPartitionNames(_ context.Context, _ string, _ string, max int16) ([]string, error) {
	if max != maxPartitions+1 {
		return nil, errors.New("expected bounded get_partition_names")
	}
	return f.names, nil
}
func (f fixture) GetPartitionsByNames(_ context.Context, _, _ string, names []string) ([]*api.Partition, error) {
	if len(names) > batchSize {
		return nil, errors.New("oversized partition batch")
	}
	return f.reply(names), nil
}

func listen(t *testing.T, handler func(net.Conn)) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			handler(conn)
			conn.Close()
		}
	}()
	t.Cleanup(func() { l.Close(); <-done })
	return "thrift://" + l.Addr().String()
}

func serve(t *testing.T, f fixture) string {
	return listen(t, func(conn net.Conn) {
		p := thrift.NewTBinaryProtocolConf(thrift.NewStreamTransport(conn, conn), nil)
		server := api.NewThriftHiveMetastoreProcessor(f)
		for {
			ok, err := server.Process(context.Background(), p, p)
			if !ok || err != nil {
				return
			}
		}
	})
}

func part(value string) *api.Partition {
	r := sample()
	r.Sd.Location = "s3://data/archive/misleading"
	return &api.Partition{Values: []string{value}, DbName: r.DbName, TableName: r.TableName, Sd: r.Sd}
}

func TestBinaryService(t *testing.T) {
	f := fixture{names: []string{"region=a%2Fb", "region=x+y", "region=__HIVE_DEFAULT_PARTITION__"}}
	f.reply = func(_ []string) []*api.Partition {
		return []*api.Partition{part("x+y"), part(DefaultPartition), part("a/b")}
	}
	uri := serve(t, f)
	dbs, err := Databases(t.Context(), uri)
	require.NoError(t, err)
	require.Equal(t, []string{"sales"}, dbs)
	tables, err := Tables(t.Context(), uri, "sales")
	require.NoError(t, err)
	require.Equal(t, []string{"events"}, tables)
	table, err := GetTable(t.Context(), uri, "sales", "events")
	require.NoError(t, err)
	result, err := GetPartitions(t.Context(), uri, table)
	require.NoError(t, err)
	require.Len(t, result, 3)
	require.Equal(t, []string{"a/b"}, result[2].Values)
	require.Equal(t, "s3://data/archive/misleading", result[2].Location)
}

func TestBatchAndPartitionIdentity(t *testing.T) {
	table, err := bindTable(sample(), "sales", "events")
	require.NoError(t, err)
	names := make([]string, batchSize+1)
	for i := range names {
		names[i] = fmt.Sprintf("region=%d", i)
	}
	f := fixture{names: names, reply: func(names []string) []*api.Partition {
		result := make([]*api.Partition, 0, len(names))
		for _, name := range names {
			result = append(result, part(strings.TrimPrefix(name, "region=")))
		}
		slices.Reverse(result)
		return result
	}}
	result, err := GetPartitions(t.Context(), serve(t, f), table)
	require.NoError(t, err)
	require.Len(t, result, len(names))
	evolved := *table
	evolved.Columns = append(slices.Clone(table.Columns), Column{"new_field", "string"})
	result, err = GetPartitions(t.Context(), serve(t, fixture{names: []string{"region=1"}, reply: func([]string) []*api.Partition { return []*api.Partition{part("1")} }}), &evolved)
	require.NoError(t, err)
	require.Len(t, result, 1)
	for name, f := range map[string]fixture{
		"missing descriptor": {names: []string{"region=1"}, reply: func([]string) []*api.Partition { return nil }},
		"unexpected value":   {names: []string{"region=1"}, reply: func([]string) []*api.Partition { return []*api.Partition{part("x")} }},
		"duplicate name":     {names: []string{"region=1", "region=1"}},
		"wrong key":          {names: []string{"other=1"}},
		"partition limit":    {names: make([]string, maxPartitions+1)},
		"schema drift": {names: []string{"region=1"}, reply: func([]string) []*api.Partition {
			p := part("1")
			p.Sd.Cols[0].Type = "bigint"
			return []*api.Partition{p}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			result, err := GetPartitions(t.Context(), serve(t, f), table)
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}

func TestURIAndCancellation(t *testing.T) {
	for _, uri := range []string{"", "https://a:1", "thrift://h", "thrift://a:0", "thrift://a:65536", "thrift://u:p@h:1", "thrift://h:2/path", "thrift://h:3?x=y"} {
		require.True(t, moerr.IsMoErrCode(ValidateURI(uri), moerr.ErrInvalidInput), "URI %q", uri)
	}
	require.NoError(t, ValidateURI("thrift://[::1]:9083"))
	ctx, cancel := context.WithCancel(t.Context())
	accepted := make(chan struct{})
	uri := listen(t, func(c net.Conn) {
		close(accepted)
		buf := make([]byte, 64)
		for {
			if _, err := c.Read(buf); err != nil {
				return
			}
		}
	})
	done := make(chan error, 1)
	go func() { _, err := GetTable(ctx, uri, "sales", "events"); done <- err }()
	<-accepted
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation did not unblock HMS RPC")
	}
}

func TestHMSPlanningDeadlineCause(t *testing.T) {
	cause := moerr.NewInternalError(moerr.NoReportContext(), "caller planning limit")
	ctx, cancel := context.WithDeadlineCause(t.Context(), time.Now().Add(-time.Second), cause)
	defer cancel()

	_, err := Databases(ctx, "thrift://127.0.0.1:1")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, cause)
}

// The SQL integration fixture starts a Java Hive 2.3.10 metastore and registers
// events with a misleading custom location. This check isolates the wire contract
// from subsequent distributed reader and object storage checks.
func TestHiveMetastoreCompatibility(t *testing.T) {
	uri := os.Getenv("MO_HIVE_TEST_HMS_URI")
	if uri == "" {
		t.Skip("set MO_HIVE_TEST_HMS_URI for the real Hive fixture")
	}
	const db = "hive34069"
	dbs, err := Databases(t.Context(), uri)
	require.NoError(t, err)
	require.Contains(t, dbs, db)
	tables, err := Tables(t.Context(), uri, db)
	require.NoError(t, err)
	require.Contains(t, tables, "events")
	table, err := GetTable(t.Context(), uri, db, "events")
	require.NoError(t, err)
	require.Equal(t, []Column{{"id", "int"}}, table.Columns)
	require.Equal(t, []Column{{"region", "string"}}, table.PartitionKeys)
	parts, err := GetPartitions(t.Context(), uri, table)
	require.NoError(t, err)
	actual := map[string]string{}
	for _, p := range parts {
		require.Len(t, p.Values, 1)
		actual[p.Values[0]] = p.Location
	}
	require.Contains(t, actual["west"], "/archive/region=wrong")
	require.Contains(t, actual["east"], "/region=east")
	require.NotContains(t, actual, "orphan")
	limited, err := getPartitions(t.Context(), uri, table, 1)
	require.Nil(t, limited)
	require.ErrorContains(t, err, "Hive partition count exceeds 1")
	_, err = GetTable(t.Context(), uri, db, "missing_hive34069")
	require.Error(t, err)
}

// Uses a unique metadata database and host-local temporary directory. Only
// enable against a development metastore running on the same host.
func TestHiveMetastoreRejectedTables(t *testing.T) {
	uri := os.Getenv("MO_HIVE_TEST_ADMIN_URI")
	if uri == "" {
		t.Skip("set MO_HIVE_TEST_ADMIN_URI for isolated, mutable HMS metadata")
	}
	root := t.TempDir()
	db := fmt.Sprintf("hms_negative_%d", time.Now().UnixNano())
	source := "file://" + root
	admin := func(ctx context.Context, f func(context.Context, *client) error) error {
		_, err := run(ctx, uri, func(ctx context.Context, c *client) (struct{}, error) { return struct{}{}, f(ctx, c) })
		return err
	}
	require.NoError(t, admin(t.Context(), func(ctx context.Context, c *client) error {
		return c.CreateDatabase(ctx, &api.Database{Name: db, LocationUri: source})
	}))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
		defer cancel()
		require.NoError(t, admin(ctx, func(ctx context.Context, c *client) error { return c.DropDatabase(ctx, db, false, true) }))
	})
	for _, name := range []string{"text_file", "acid_orc"} {
		t.Run(name, func(t *testing.T) {
			raw := sample()
			raw.DbName = db
			raw.TableName = name
			raw.PartitionKeys = nil
			raw.Sd.Location = "file://" + filepath.Join(root, name)
			raw.Sd.InputFormat = "org.apache.hadoop.mapred.TextInputFormat"
			raw.Sd.OutputFormat = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
			raw.Sd.SerdeInfo.SerializationLib = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
			expected := "only ordinary Hive Parquet"
			if name == "acid_orc" {
				raw.TableType = "MANAGED_TABLE"
				raw.Parameters = map[string]string{"transactional": "true"}
				raw.Sd.NumBuckets = 2
				raw.Sd.BucketCols = []string{"id"}
				raw.Sd.InputFormat = "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat"
				raw.Sd.OutputFormat = "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat"
				raw.Sd.SerdeInfo.SerializationLib = "org.apache.hadoop.hive.ql.io.orc.OrcSerde"
				expected = "transactional Hive table"
			}
			require.NoError(t, admin(t.Context(), func(ctx context.Context, c *client) error { return c.CreateTable(ctx, raw) }))
			_, err := GetTable(t.Context(), uri, db, name)
			require.ErrorContains(t, err, expected)
		})
	}
}
