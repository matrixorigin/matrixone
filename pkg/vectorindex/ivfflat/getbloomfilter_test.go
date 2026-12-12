// Copyright 2022 Matrix Origin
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

package ivfflat

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

func TestExactRelationMembershipScanThreshold(t *testing.T) {
	makeSQLProc := func(t *testing.T, rows int) *sqlexec.SqlProcess {
		t.Helper()
		sqlproc := sqlexec.NewSqlProcess(testutil.NewProc(t))
		sqlproc.RelationScanner = &scriptedRelationScanner{}
		sqlproc.IvfHasMembershipFilter = true
		sqlproc.IvfMembershipCount = uint64(rows)
		return sqlproc
	}

	exact, empty, err := exactRelationMembershipScan(makeSQLProc(t, exactPkFilterThreshold))
	require.NoError(t, err)
	require.True(t, exact)
	require.False(t, empty)

	exact, empty, err = exactRelationMembershipScan(makeSQLProc(t, exactPkFilterThreshold+1))
	require.NoError(t, err)
	require.False(t, exact)
	require.False(t, empty)

	sqlproc := makeSQLProc(t, 1)
	sqlproc.IvfMembershipCount = 0
	exact, empty, err = exactRelationMembershipScan(sqlproc)
	require.NoError(t, err)
	require.False(t, exact)
	require.True(t, empty)

	testutil.AssertInvalidRuntimeKeys(t, []byte("not-a-vector"))
}
