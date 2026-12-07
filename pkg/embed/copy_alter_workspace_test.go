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
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/stretchr/testify/require"
)

func TestCopyAlterCompactsBackfillInSameTransaction(t *testing.T) {
	// The frontend socket lives under dataPath. Keep its path short on Darwin.
	dataPath, err := os.MkdirTemp("", "mo-alter-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dataPath)) })
	cluster, err := StartTestCluster(WithCNCount(1), WithDataPath(dataPath))
	if cluster != nil {
		defer func() {
			if closeErr := cluster.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		}()
	}
	require.NoError(t, err)

	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	const database = "copy_alter_workspace_backfill"
	_, err = db.ExecContext(ctx, "create database "+database)
	require.NoError(t, err)
	defer func() {
		cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stop()
		_, err := db.ExecContext(cleanupCtx, "drop database "+database)
		if err != nil {
			t.Error(err)
		}
	}()

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	for _, query := range []string{
		"use " + database,
		"create table task (id int primary key)",
		"insert into task values (1), (2)",
	} {
		_, err = conn.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}

	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	func() {
		// Restrict forced workspace spilling to the COPY ALTER.
		if fault.Enable() {
			defer fault.Disable()
		}
		removeForceFlush, err := objectio.SimpleInject(objectio.FJ_CNWorkspaceForceFlush)
		require.NoError(t, err)
		defer removeForceFlush()

		_, err = tx.ExecContext(ctx, "alter table task algorithm=copy, add column discriminator varchar(36) not null default ''")
		require.NoError(t, err)
	}()
	// Before any backfill, verify that the replacement row comes from a real object.
	var rowIDText string
	require.NoError(t, tx.QueryRowContext(ctx, "select __mo_rowid from task where id = 1").Scan(&rowIDText))
	require.Greater(t, len(rowIDText), types.SegmentidSize*2+4)
	rowID, err := types.ParseRowIdFromString(rowIDText)
	require.NoError(t, err)
	objectName := objectio.BuildObjectNameWithObjectID(rowID.BorrowObjectID()).String()
	fs := cn.RawService().(cnservice.Service).GetEngine().(*disttae.Engine).FS()
	_, err = fs.StatFile(ctx, objectName)
	require.NoError(t, err, "COPY ALTER did not spill the replacement row")

	_, err = tx.ExecContext(ctx, "update task set discriminator = cast(id as varchar) where id = 1")
	require.NoError(t, err)

	stmt, err := tx.PrepareContext(ctx, `select exists (select 1 from information_schema.statistics
			where table_schema = database() and table_name = ? and index_name = ?)`)
	require.NoError(t, err)
	defer stmt.Close()
	var exists bool
	require.NoError(t, stmt.QueryRowContext(ctx, "task", "PRIMARY").Scan(&exists))
	require.True(t, exists)
	require.NoError(t, stmt.QueryRowContext(ctx, "task", "missing_idx").Scan(&exists))
	require.False(t, exists)
	require.NoError(t, tx.Commit())

	var rows, distinctIDs, backfilled, untouched int
	require.NoError(t, conn.QueryRowContext(ctx, `select count(*), count(distinct id),
			sum(case when id = 1 and discriminator = cast(id as varchar) then 1 else 0 end),
			sum(case when id = 2 and discriminator = '' then 1 else 0 end) from task`,
	).Scan(&rows, &distinctIDs, &backfilled, &untouched))
	require.Equal(t, 2, rows)
	require.Equal(t, rows, distinctIDs)
	require.Equal(t, 1, backfilled)
	require.Equal(t, 1, untouched)
}
