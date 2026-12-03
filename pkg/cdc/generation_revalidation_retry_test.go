// Copyright 2024 Matrix Origin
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

package cdc

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// TestCDCRevalidationWrapsPreserveTransientCause proves the generation
// revalidation error wraps keep the typed backend cause discoverable: an
// injected MO transient (txn-need-retry) and a MySQL deadlock stay retryable
// through ClassifyRetryableError, while the permission-equivalent MySQL code
// stays classified and non-retryable. Losing the cause would flip a
// replayable unacknowledged range into a permanent stream stop.
func TestCDCRevalidationWrapsPreserveTransientCause(t *testing.T) {
	tblDef := &plan.TableDef{Cols: []*plan.ColDef{{Name: "id"}, {Name: "a"}}}
	contract := CDCOmitGeneratedContractFor(tblDef)
	// The revalidation fence short-circuits contracts that are provably not
	// projection-sensitive (no generated slot on either side), so the oracle
	// pins a projection-sensitive mapping: one omitted generated column.
	contract.Copy = []bool{true, false}
	contract.GeneratedOrdinals = []int32{1}
	contract.ProjectionSensitive = true
	info := &DbTableInfo{
		SinkDbName:         "d",
		SinkTblName:        "t",
		TargetSinkType:     CDCSinkType_MO,
		GenerationContract: contract,
	}
	ctx := context.Background()

	newMockTx := func(t *testing.T) (*sql.Tx, sqlmock.Sqlmock) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		mock.ExpectBegin()
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		return tx, mock
	}

	// MO native transient: the wrapped error must stay classified retryable.
	tx, mock := newMockTx(t)
	mock.ExpectQuery("mo_cdc_target_generation_signature").WillReturnError(moerr.NewTxnNeedRetryNoCtx())
	err := revalidateCDCTargetGeneration(ctx, tx, info)
	require.Error(t, err, "a transient revalidation failure must return an error, not a silent pass")
	require.Contains(t, err.Error(), "generation signature revalidation failed", "the wrap keeps its operator context")
	var native *moerr.Error
	require.True(t, errors.As(err, &native), "the MO typed cause survives the wrap")
	nativeRetryable, nativeClassified := ClassifyRetryableError(err)
	require.True(t, nativeClassified, "the wrapped MO error stays classified by the retry policy")
	require.True(t, nativeRetryable, "an MO txn-need-retry transient must replay the unacknowledged range")
	mock.ExpectRollback()
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())

	// MySQL backend transient: the same contract across the wire protocol.
	tx, mock = newMockTx(t)
	mock.ExpectQuery("mo_cdc_target_generation_signature").WillReturnError(
		&mysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"})
	err = revalidateCDCTargetGeneration(ctx, tx, info)
	require.Error(t, err)
	var wireErr *mysql.MySQLError
	require.True(t, errors.As(err, &wireErr), "the MySQL typed cause survives the wrap")
	wireRetryable, wireClassified := ClassifyRetryableError(err)
	require.True(t, wireClassified, "the wrapped MySQL error stays classified by the retry policy")
	require.True(t, wireRetryable, "a MySQL deadlock transient must replay the unacknowledged range")
	mock.ExpectRollback()
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())

	// Non-retryable permission code: typed, classified, and never replayed.
	tx, mock = newMockTx(t)
	mock.ExpectQuery("mo_cdc_target_generation_signature").WillReturnError(
		&mysql.MySQLError{Number: 1142, Message: "SELECT command denied"})
	err = revalidateCDCTargetGeneration(ctx, tx, info)
	permRetryable, permClassified := ClassifyRetryableError(err)
	require.True(t, permClassified, "a permission denial is classified")
	require.False(t, permRetryable, "a permission denial must never replay")
	mock.ExpectRollback()
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}
