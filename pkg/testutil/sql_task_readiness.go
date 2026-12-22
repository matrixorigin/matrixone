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

package testutil

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// WaitSQLTaskReady observes the frontend publication AND storage-read boundary.
// There is no event for this combined condition; only these two startup errors
// are polled. Business statements and unrelated query errors are never retried.
// The caller owns the setup deadline and the borrowed DB's lifetime.
func WaitSQLTaskReady(ctx context.Context, db *sql.DB) error {
	return waitSQLTaskReadiness(ctx, func(ctx context.Context) error {
		return observeSQLTaskReadiness(ctx, db)
	}, func(ctx context.Context) error {
		timer := time.NewTimer(100 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	})
}

func observeSQLTaskReadiness(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, "show tasks")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		// Drain the result: a successful QueryContext alone need not mean the
		// complete response was received. No task data is retained or changed.
	}
	return rows.Err()
}

func waitSQLTaskReadiness(ctx context.Context, observe, wait func(context.Context) error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := observe(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			return nil
		}
		var serverErr *mysql.MySQLError
		if !errors.As(err, &serverErr) ||
			!(serverErr.Number == moerr.ErrInvalidState && serverErr.Message == "invalid state task store not ready" ||
				serverErr.Number == moerr.ErrInternal && serverErr.Message == "internal error: task service not ready yet, please try again later.") {
			return err
		}
		if err := wait(ctx); err != nil {
			return err
		}
	}
}
