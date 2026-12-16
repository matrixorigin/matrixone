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

package sqlintegration

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestReleaseProducedLegacyDecimalSelfFK(t *testing.T) {
	// Official MatrixOne v1.0.0 Linux release (6d1f96eb9786b), exported
	// from mo_catalog.mo_tables.constraint after ALTER TABLE legacy_fk.t
	// ADD CONSTRAINT legacy_self FOREIGN KEY (parent_id) REFERENCES t(id).
	// The schema and rows below reproduce the seed used before that ALTER.
	const sourceID uint64 = 272463
	const constraintHex = "030000000000000008220269642a02696402000000000000000100000000000000170a0b6c65" +
		"676163795f73656c6612010218cfd010220101010000000000000001000000000004284f"
	raw, err := hex.DecodeString(constraintHex)
	require.NoError(t, err)
	var released engine.ConstraintDef
	require.NoError(t, released.UnmarshalBinary(raw))
	var releaseFK *engine.ForeignKeyDef
	for _, part := range released.Cts {
		if fk, ok := part.(*engine.ForeignKeyDef); ok {
			require.Nil(t, releaseFK)
			releaseFK = fk
		}
	}
	require.NotNil(t, releaseFK)
	require.Len(t, releaseFK.Fkeys, 1)
	fk := releaseFK.Fkeys[0]
	require.Equal(t, "legacy_self", fk.Name)
	require.Equal(t, sourceID, fk.ForeignTbl)

	runSQLIntegration(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?readTimeout=45s", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), 0), 90*time.Second)
		defer cancel()
		mustExec := func(statement string) {
			t.Helper()
			_, err := db.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		readRows := func(conn *sql.DB) []string {
			t.Helper()
			rows, err := conn.QueryContext(ctx, "select id, parent_id from legacy_fk.t order by id")
			require.NoError(t, err)
			defer rows.Close()
			var result []string
			for rows.Next() {
				var id string
				var parent sql.NullString
				require.NoError(t, rows.Scan(&id, &parent))
				if parent.Valid {
					result = append(result, id+"/"+parent.String)
				} else {
					result = append(result, id+"/NULL")
				}
			}
			require.NoError(t, rows.Err())
			return result
		}
		mustExec("create database legacy_fk")
		defer cleanupSQLIntegration(t, cn, "drop database if exists legacy_fk")
		mustExec("create table legacy_fk.t (id decimal(10,2) primary key, parent_id decimal(10,3))")
		mustExec("insert into legacy_fk.t values (1.25,NULL),(2.50,1.250)")
		svc := cn.RawService().(cnservice.Service)
		var targetID uint64
		err = svc.GetSQLExecutor().ExecTxn(ctx, func(tx executor.TxnExecutor) error {
			database, err := svc.GetEngine().Database(ctx, "legacy_fk", tx.Txn())
			if err != nil {
				return err
			}
			rel, err := database.Relation(ctx, "t", nil)
			if err != nil {
				return err
			}
			def := rel.GetTableDef(ctx)
			require.Equal(t, []uint64{def.Cols[def.Name2ColIndex["parent_id"]].ColId}, fk.Cols)
			require.Equal(t, []uint64{def.Cols[def.Name2ColIndex["id"]].ColId}, fk.ForeignCols)
			targetID = rel.GetTableID(ctx)
			require.NotZero(t, targetID)
			// Only relocate the physical table identity to the isolated database.
			// Preserve the release's FK column IDs and serialized semantics.
			fk.ForeignTbl = targetID
			defs, err := rel.TableDefs(ctx)
			if err != nil {
				return err
			}
			for _, item := range defs {
				if ct, ok := item.(*engine.ConstraintDef); ok {
					ct.Cts = append(ct.Cts, releaseFK)
					return rel.UpdateConstraint(ctx, ct)
				}
			}
			return fmt.Errorf("missing destination PK constraint definition")
		}, executor.Options{}.WithWaitCommittedLogApplied())
		require.NoError(t, err)

		var stored []byte
		require.NoError(t, db.QueryRowContext(ctx, "select `constraint` from mo_catalog.mo_tables where reldatabase='legacy_fk' and relname='t'").Scan(&stored))
		var reopened engine.ConstraintDef
		require.NoError(t, reopened.UnmarshalBinary(stored))
		var storedFK *engine.ForeignKeyDef
		for _, part := range reopened.Cts {
			if current, ok := part.(*engine.ForeignKeyDef); ok {
				require.Nil(t, storedFK)
				storedFK = current
			}
		}
		require.NotNil(t, storedFK)
		require.Equal(t, releaseFK.Fkeys, storedFK.Fkeys)
		require.Equal(t, targetID, storedFK.Fkeys[0].ForeignTbl)
		require.Equal(t, []string{"1.25/NULL", "2.50/1.250"}, readRows(db))
		mustExec("insert into legacy_fk.t values (3.75,1.250)")
		_, err = db.ExecContext(ctx, "insert into legacy_fk.t values (4.50,9.999)")
		var mysqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &mysqlErr)
		require.EqualValues(t, 1452, mysqlErr.Number)
		other, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer other.Close()
		require.Equal(t, []string{"1.25/NULL", "2.50/1.250", "3.75/1.250"}, readRows(other))
	})
}
