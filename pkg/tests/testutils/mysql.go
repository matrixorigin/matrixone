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

package testutils

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	_ "github.com/go-sql-driver/mysql"

	"github.com/matrixorigin/matrixone/pkg/embed"
)

// RequireCN selects the requested service without changing cluster ownership.
func RequireCN(t testing.TB, c embed.Cluster, index int) embed.ServiceOperator {
	t.Helper()
	cn, err := c.GetCNService(index)
	if err != nil {
		t.Fatalf("get CN %d failed with %v", index, err)
	}
	return cn
}

// OpenCN connects to the default system account. The caller closes the pool
// before the cluster callback returns.
func OpenCN(t testing.TB, cn embed.ServiceOperator) *sql.DB {
	t.Helper()
	return OpenMySQL(t, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
}

// OpenMySQL leaves credentials, protocol options and connection limits to the
// scenario. Opening the pool does not ping the server.
func OpenMySQL(t testing.TB, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("open MySQL pool failed with %v", err)
	}
	return db
}

// RequireConn returns a pinned session. The caller closes it before its pool.
func RequireConn(t testing.TB, ctx context.Context, db *sql.DB) *sql.Conn {
	t.Helper()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("get dedicated MySQL connection failed with %v", err)
	}
	return conn
}

// RequireExec checks successful statements on the caller's pool, connection
// or transaction. Use ExecContext directly to inspect results or errors.
func RequireExec(t testing.TB, ctx context.Context, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, statement string, args ...any) {
	t.Helper()
	_, err := db.ExecContext(ctx, statement, args...)
	if err != nil {
		t.Fatalf("exec %s failed with %v", statement, err)
	}
}

// RequirePrepare returns a statement owned by the caller.
func RequirePrepare(t testing.TB, ctx context.Context, db interface {
	PrepareContext(context.Context, string) (*sql.Stmt, error)
}, statement string) *sql.Stmt {
	t.Helper()
	stmt, err := db.PrepareContext(ctx, statement)
	if err != nil {
		t.Fatalf("prepare %s failed with %v", statement, err)
	}
	return stmt
}
