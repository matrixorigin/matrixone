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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func execSQLRequire(t *testing.T, ctx context.Context, db *sql.DB, statement string) {
	t.Helper()
	_, err := db.ExecContext(ctx, statement)
	require.NoErrorf(t, err, "exec failed: %s", statement)
}

// waitCrossCN orders the next statement on the reader after the writer's latest commit.
// Wait for logtail application so the SQL result can be checked once, without
// retrying a mutation or masking an incorrect result.
func waitCrossCN(t *testing.T, writer, reader embed.ServiceOperator) {
	t.Helper()
	commitTS := writer.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
	require.False(t, commitTS.IsEmpty())
	testutils.WaitLogtailApplied(t, commitTS, reader)
}
