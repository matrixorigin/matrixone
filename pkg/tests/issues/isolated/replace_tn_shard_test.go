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

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

// A restarting TN can advertise its addresses before its shard is ready.
// Never mutate the cluster's shared service list.
type unreportedShardCluster struct {
	clusterservice.MOCluster
}

func (c unreportedShardCluster) GetAllTNServices() []metadata.TNService {
	stores := slices.Clone(c.MOCluster.GetAllTNServices())
	for i := range stores {
		stores[i].Shards = []metadata.TNShard{}
	}
	return stores
}

func TestReplaceCommitRequiresReportedTNShard(t *testing.T) {
	// Keep the frontend socket path short on Darwin.
	dir, err := os.MkdirTemp("", "mo-tn-")
	require.NoError(t, err)
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithDataPath(dir))
	t.Cleanup(func() {
		if cluster != nil {
			require.NoError(t, cluster.Close())
		}
		require.NoError(t, os.RemoveAll(dir))
	})
	require.NoError(t, err)
	writer, id := openSnapshotLockSQL(t, cluster, 0)
	reader, _ := openSnapshotLockSQL(t, cluster, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	for _, stmt := range []string{
		"create database shard_test",
		"create table shard_test.telemetry(run_id varchar(32), sequence_id bigint unsigned, payload varchar(32), primary key(run_id, sequence_id))",
		"insert into shard_test.telemetry values ('run',9571999,'before'),('run',9573000,'after')",
	} {
		_, err = writer.ExecContext(ctx, stmt)
		require.NoError(t, err)
	}

	type record struct {
		run     string
		seq     int
		payload string
	}
	checkRows := func(want []record) {
		t.Helper()
		waitSnapshotLockCommit(t, cluster, 0, 1)
		rows, err := reader.QueryContext(ctx, "select run_id, sequence_id, payload from shard_test.telemetry order by sequence_id")
		require.NoError(t, err)
		defer rows.Close()
		var got []record
		for rows.Next() {
			var r record
			require.NoError(t, rows.Scan(&r.run, &r.seq, &r.payload))
			got = append(got, r)
		}
		require.NoError(t, rows.Err())
		require.Equal(t, want, got)
	}

	const start, size = 9572000, 1000
	before, after := record{"run", start - 1, "before"}, record{"run", start + size, "after"}
	want := []record{before}
	values := make([]string, size)
	for i := range values {
		payload := fmt.Sprintf("value-%d", i)
		values[i] = fmt.Sprintf("('run',%d,'%s')", start+i, payload)
		want = append(want, record{"run", start + i, payload})
	}
	replace := "replace into shard_test.telemetry values " + strings.Join(values, ",")
	begin := func() *sql.Tx {
		t.Helper()
		tx, err := writer.BeginTx(ctx, nil)
		require.NoError(t, err)
		return tx
	}
	writeBatch := func(tx *sql.Tx) error {
		t.Helper()
		defer tx.Rollback()
		_, err := tx.ExecContext(ctx, replace)
		require.NoError(t, err)
		return tx.Commit()
	}

	// Only BEGIN sees the empty shard list. Restoring discovery does not
	// change the TN snapshot already captured by this transaction.
	tx := func() *sql.Tx {
		rt := runtime.ServiceRuntime(id)
		services := clusterservice.GetMOCluster(id)
		stores := services.GetAllTNServices()
		require.NotEmpty(t, stores)
		require.NotEmpty(t, stores[0].Shards)
		rt.SetGlobalVariables(runtime.ClusterService, unreportedShardCluster{services})
		defer rt.SetGlobalVariables(runtime.ClusterService, services)
		return begin()
	}()
	commitErr := writeBatch(tx)
	checkRows([]record{before, after})
	var sqlErr *mysql.MySQLError
	require.ErrorAs(t, commitErr, &sqlErr)
	require.Equal(t, moerr.ErrServiceUnavailable, sqlErr.Number)
	require.ErrorContains(t, commitErr, "has no reported shard")

	require.NoError(t, writeBatch(begin()))
	checkRows(append(want, after))
}
