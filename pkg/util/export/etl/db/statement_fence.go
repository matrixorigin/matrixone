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
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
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
// All live writers and recovery workers must participate. Drain legacy
// writers and their in-flight transactions before relying on the protocol.
func lockStatementBatch(ctx context.Context, tx *sql.Tx, key statementKey, replay bool) error {
	mode := "write"
	if replay {
		mode = "replay"
	}
	query := fmt.Sprintf("SELECT mo_ctl('cn','STATEMENTEXPORTLOCK','%d:%s')", statementFenceShard(key.id), mode)
	var result string
	return tx.QueryRowContext(ctx, query).Scan(&result)
}

type statementKey struct {
	id, status, requestAt string
	accountID             uint32
}

// Resolve the identity using the named layout, including historical CSV files.
// The positional defaults support the existing descriptors without column names.
func statementRecordKey(record []string, columns []table.Column) (statementKey, error) {
	id, account, request, status := 0, 4, 13, 16
	if len(columns) > 0 {
		if len(record) != len(columns) {
			return statementKey{}, ErrIncompatibleStatementInfoRecord
		}
		id, account, request, status = -1, -1, -1, -1
		for i, col := range columns {
			var index *int
			switch col.Name {
			case "statement_id":
				index = &id
			case "account_id":
				index = &account
			case "request_at":
				index = &request
			case "status":
				index = &status
			}
			if index != nil {
				if *index >= 0 {
					return statementKey{}, moerr.NewInternalErrorNoCtx("ambiguous statement_info identity columns")
				}
				*index = i
			}
		}
		if min(id, account, request, status) < 0 {
			return statementKey{}, moerr.NewInternalErrorNoCtx("missing statement_info identity columns")
		}
	}
	if max(id, account, request, status) >= len(record) || record[id] == "" {
		return statementKey{}, ErrIncompatibleStatementInfoRecord
	}

	accountID, err := strconv.ParseUint(record[account], 10, 32)
	if err != nil {
		return statementKey{}, ErrIncompatibleStatementInfoRecord
	}
	return statementKey{id: record[id], accountID: uint32(accountID), requestAt: record[request], status: record[status]}, nil
}

func isStatementRecordExisted(ctx context.Context, tx interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, key statementKey) (bool, error) {
	var exists bool
	query := "SELECT EXISTS(SELECT 1 FROM `system`.statement_info WHERE statement_id = ? AND status = ? AND request_at = ? AND account_id = ?)"
	err := tx.QueryRowContext(ctx, query, key.id, key.status, key.requestAt, key.accountID).Scan(&exists)
	return exists, err
}

// WriteStatementBatch uses the identical fence protocol as CSV recovery. An
// uncertain commit is returned to the caller so the CSV copy can be retained.
func WriteStatementBatch(ctx context.Context, db *sql.DB, first []string, columns []table.Column, loadSQL string) error {
	return writeStatementBatch(ctx, db, first, columns, false, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, loadSQL)
		return err
	})
}

func writeStatementBatch(ctx context.Context, db *sql.DB, first []string, columns []table.Column, replay bool, load func(*sql.Tx) error) error {
	key, err := statementRecordKey(first, columns)
	if err != nil {
		return err
	}
	// The one-shot isolation option also identifies the internal logger's
	// explicit fence transaction to the frontend. It must use pessimistic RC
	// even when the CN default is optimistic/SI.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockStatementBatch(ctx, tx, key, replay); err != nil {
		return err
	}
	if replay {
		exists, err := isStatementRecordExisted(ctx, tx, key)
		if err != nil {
			return err
		}
		if exists {
			v2.TraceETLMergeExistCounter.Inc()
			return nil
		}
	}
	if err := load(tx); err != nil {
		return err
	}
	return tx.Commit()
}
