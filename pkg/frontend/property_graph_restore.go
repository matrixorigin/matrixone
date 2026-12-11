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

package frontend

import (
	"context"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// Database clone and logical restore copy tables by cloning their data, which
// a property graph does not have. Their table lists leave graphs out, and the
// graphs of the source are recreated from their stored declarations once the
// tables exist and before views, which may query a graph. The declaration
// names tables without a database, so it binds to the tables of whichever
// database it is replayed in.

// storedPropertyGraph is one graph of the source.
type storedPropertyGraph struct {
	database    string
	name        string
	declaration string
}

// loadStoredPropertyGraphs reads the graphs of an account at ts, or as the
// transaction sees them when ts is empty. database limits the result to one
// database.
func loadStoredPropertyGraphs(ctx context.Context, bh BackgroundExec, ts timestamp.Timestamp, account uint32, database string) ([]storedPropertyGraph, error) {
	at := moTimestampSQL(ts)
	query := fmt.Sprintf("select reldatabase, relname, rel_createsql from %s.mo_tables%s where account_id = %d and relkind = %s",
		moCatalog, at, account, quoteSQLStringLiteral(catalog.SystemGraphRel))
	if database != "" {
		query += " and reldatabase = " + quoteSQLStringLiteral(database)
	}
	rows, err := getStringColsList(defines.AttachAccountId(ctx, account), bh, query+" order by reldatabase, relname", 0, 1, 2)
	if err != nil {
		return nil, err
	}
	graphs := make([]storedPropertyGraph, 0, len(rows))
	for _, row := range rows {
		graphs = append(graphs, storedPropertyGraph{database: row[0], name: row[1], declaration: row[2]})
	}
	return graphs, nil
}

// replayPropertyGraphs creates the graphs in the target account. database
// maps the database a graph was read from to the one it is created in. A
// graph that is already there, as in a database the restore left in place,
// is kept. The declarations are not checked against the tables.
func replayPropertyGraphs(ctx context.Context, bh BackgroundExec, toAccount uint32, graphs []storedPropertyGraph, database func(string) string) error {
	const head = "create property graph "
	// A stored declaration is recreated as it is, even when it no longer
	// fits its tables: the source may hold a graph that is INVALID.
	toCtx := plan.WithStoredGraphDeclaration(defines.AttachAccountId(ctx, toAccount))
	for _, g := range graphs {
		if !strings.HasPrefix(g.declaration, head) {
			return moerr.NewInternalErrorf(ctx, "invalid declaration of property graph %s.%s", g.database, g.name)
		}
		if err := bh.Exec(toCtx, useDatabaseSQL(database(g.database))); err != nil {
			return err
		}
		// A restore recreates the graph as the user and role that created it,
		// as it does a table or a view; the engine records them as creator
		// and owner. A clone carries no historical identity and creates the
		// graph as its caller.
		createCtx, err := restoreDDLContext(toCtx, g.database, g.name)
		if err != nil {
			return err
		}
		if err = bh.Exec(createCtx, head+"if not exists "+g.declaration[len(head):]); err != nil {
			return err
		}
	}
	return nil
}

// restorePropertyGraphs recreates the graphs of the source scope under the
// same database names.
func restorePropertyGraphs(ctx context.Context, bh BackgroundExec, ts int64, fromAccount, toAccount uint32, database string) error {
	graphs, err := loadStoredPropertyGraphs(ctx, bh, timestamp.Timestamp{PhysicalTime: ts}, fromAccount, database)
	if err != nil {
		return err
	}
	return replayPropertyGraphs(ctx, bh, toAccount, graphs, func(source string) string { return source })
}
