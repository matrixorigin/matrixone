// Copyright 2022 Matrix Origin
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

package db_holder

import (
	"context"
	"database/sql"
	"fmt"
	"hash/fnv"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const StatementFenceTable = "statement_export_fence"
const CreateStatementFenceSQL = "CREATE TABLE IF NOT EXISTS system." + StatementFenceTable + " (shard INT UNSIGNED PRIMARY KEY, generation BIGINT UNSIGNED NOT NULL)"
const statementFenceShards = 256

func IsStatementInfo(database, table string) bool {
	return database == "system" && table == "statement_info"
}

func statementFenceShard(id string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return h.Sum32() % statementFenceShards
}

// lockStatementBatch serializes copies of a batch using its first statement ID.
// The fence rows are created lazily and bounded by statementFenceShards. A real
// write is necessary: a read-only lock cannot prevent conflicting SI commits.
// The existence check runs after the write, in the same transaction as the LOADs.
// All exporters and ETL workers must use this protocol. Drain legacy writers
// and their in-flight transactions before relying on it after an upgrade.
func lockStatementBatch(ctx context.Context, tx *sql.Tx, first []string) (bool, error) {
	if len(first) <= 16 || first[0] == "" {
		return false, moerr.NewInvalidInput(ctx, "invalid statement_info first row")
	}
	query := fmt.Sprintf("INSERT INTO system.%s (shard, generation) VALUES (%d, 1) ON DUPLICATE KEY UPDATE generation = generation + 1", StatementFenceTable, statementFenceShard(first[0]))
	if _, err := tx.ExecContext(ctx, query); err != nil {
		return false, err
	}
	return isStatementRecordExisted(ctx, tx, first)
}

func isStatementRecordExisted(ctx context.Context, tx interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, record []string) (bool, error) {
	accountID, err := strconv.ParseUint(record[4], 10, 32)
	if err != nil {
		return false, err
	}
	var exists bool
	query := "SELECT EXISTS(SELECT 1 FROM `system`.statement_info WHERE statement_id = ? AND status = ? AND request_at = ? AND account_id = ?)"
	err = tx.QueryRowContext(ctx, query, record[0], record[16], record[13], uint32(accountID)).Scan(&exists)
	return exists, err
}

// WriteStatementBatch uses the identical fence protocol as CSV recovery. An
// uncertain commit is returned to the caller so the CSV copy can be retained.
func WriteStatementBatch(ctx context.Context, db *sql.DB, first []string, loadSQL string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	exists, err := lockStatementBatch(ctx, tx, first)
	if err != nil || exists {
		return err
	}
	if _, err := tx.ExecContext(ctx, loadSQL); err != nil {
		return err
	}
	return tx.Commit()
}
