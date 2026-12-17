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

package embed

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPitrRejectsTimestampOutsideUnixNanoRange(t *testing.T) {
	cluster, err := StartTestCluster(WithCNCount(1), WithTestAdmissionContext(t.Context()))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db := recoverySQLClient(t, cn)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for _, statement := range []string{
			"drop pitr if exists pitr_timestamp_34615",
			"drop database if exists pitr_timestamp_34615",
		} {
			_, err := db.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
	})

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	for _, statement := range []string{
		"create database pitr_timestamp_34615",
		"create pitr pitr_timestamp_34615 for database pitr_timestamp_34615 range 1 'h'",
		"create table pitr_timestamp_34615.t (id int primary key)",
		"insert into pitr_timestamp_34615.t values (7)",
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	assertUnchanged := func(t *testing.T) {
		t.Helper()
		var id int
		require.NoError(t, db.QueryRowContext(ctx, "select id from pitr_timestamp_34615.t").Scan(&id))
		require.Equal(t, 7, id)
	}
	for _, input := range []string{"2611-07-05 11:14:26", "2999-01-01 00:00:00"} {
		t.Run(input, func(t *testing.T) {
			statement := fmt.Sprintf("restore database pitr_timestamp_34615 from pitr pitr_timestamp_34615 '%s'", input)
			_, err := db.ExecContext(ctx, statement)
			require.ErrorContains(t, err, "outside the range representable by UnixNano")
			assertUnchanged(t)
		})
	}
}
