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

const statementFenceShards = 256

func IsStatementInfo(database, table string) bool {
	return database == "system" && table == "statement_info"
}

func statementFenceShard(id string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return h.Sum32() % statementFenceShards
}

// lockStatementBatch acquires a transaction-scoped lock for the first ID.
// Live writers acquire this before LOAD; recovery acquires it before checking
// visibility. A live batch is attempted once and handed to CSV on any error.
// All writers and recovery workers must participate. Drain legacy writers and
// their in-flight transactions before relying on this protocol after upgrade.
func lockStatementBatch(ctx context.Context, tx *sql.Tx, first []string, replay bool, originalFirstID ...string) error {
	if len(first) <= 16 || first[0] == "" {
		return moerr.NewInvalidInput(ctx, "invalid statement_info first row")
	}
	mode := "write"
	if replay {
		mode = "replay"
	}
	id := first[0]
	if len(originalFirstID) > 0 && originalFirstID[0] != "" {
		id = originalFirstID[0]
	}
	query := fmt.Sprintf("SELECT mo_ctl('cn','STATEMENTEXPORTLOCK','%d:%s')", statementFenceShard(id), mode)
	var result string
	return tx.QueryRowContext(ctx, query).Scan(&result)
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
	if err := lockStatementBatch(ctx, tx, first, false); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, loadSQL); err != nil {
		return err
	}
	return tx.Commit()
}
