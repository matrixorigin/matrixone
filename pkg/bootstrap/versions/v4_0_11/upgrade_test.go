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

package v4_0_11

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

type stubTxnOp struct {
	client.TxnOperator
}

func (s *stubTxnOp) Txn() txn.TxnMeta {
	return txn.TxnMeta{}
}

func (s *stubTxnOp) TxnOptions() txn.TxnOptions {
	return txn.TxnOptions{AccountID: catalog.System_Account}
}

type stubTxnExecutor struct {
	usedDB string
	sqls   []string
	execFn func(sql string) (executor.Result, error)
}

func (s *stubTxnExecutor) Use(db string) {
	s.usedDB = db
}

func (s *stubTxnExecutor) LockTable(string) error {
	return nil
}

func (s *stubTxnExecutor) Exec(sql string, _ executor.StatementOption) (executor.Result, error) {
	s.sqls = append(s.sqls, sql)
	if s.execFn != nil {
		return s.execFn(sql)
	}
	return executor.Result{}, nil
}

func (s *stubTxnExecutor) Txn() client.TxnOperator {
	return &stubTxnOp{}
}

func newColumnExistsResult(t *testing.T, exists bool) executor.Result {
	t.Helper()
	mp := mpool.MustNewZero()
	if !exists {
		return executor.Result{Mp: mp}
	}
	bat := batch.NewWithSize(10)
	strVec := func(val string) *vector.Vector {
		v := vector.NewVec(types.T_varchar.ToType(), mp)
		if exists {
			require.NoError(t, vector.AppendBytes(v, []byte(val), false, mp))
		}
		return v
	}
	i64Vec := func(val int64) *vector.Vector {
		v := vector.NewVec(types.T_int64.ToType(), mp)
		if exists {
			require.NoError(t, vector.AppendFixed(v, val, false, mp))
		}
		return v
	}
	i32Vec := func(val int32) *vector.Vector {
		v := vector.NewVec(types.T_int32.ToType(), mp)
		if exists {
			require.NoError(t, vector.AppendFixed(v, val, false, mp))
		}
		return v
	}
	bat.Vecs[0] = strVec("SMALLINT UNSIGNED")
	bat.Vecs[1] = strVec("NO")
	bat.Vecs[2] = i64Vec(0)
	bat.Vecs[3] = i64Vec(16)
	bat.Vecs[4] = i64Vec(0)
	bat.Vecs[5] = i64Vec(0)
	bat.Vecs[6] = i32Vec(10)
	bat.Vecs[7] = strVec("0")
	bat.Vecs[8] = strVec("")
	bat.Vecs[9] = strVec("")
	if exists {
		bat.SetRowCount(1)
	}
	return executor.Result{
		Mp:      mp,
		Batches: []*batch.Batch{bat},
	}
}

func TestV4011MetadataAndBasicMethods(t *testing.T) {
	meta := Handler.Metadata()
	require.Equal(t, "4.0.11", meta.Version)
	require.Equal(t, "4.0.10", meta.MinUpgradeVersion)
	require.Equal(t, versions.Yes, meta.UpgradeCluster)
	require.Equal(t, versions.No, meta.UpgradeTenant)
	require.Equal(t, uint32(1), meta.VersionOffset)

	exec := &stubTxnExecutor{}
	require.NoError(t, Handler.Prepare(context.Background(), exec, true))
	require.Equal(t, catalog.MO_CATALOG, exec.usedDB)
	require.NoError(t, Handler.HandleTenantUpgrade(context.Background(), 100, exec))
	require.Error(t, Handler.HandleCreateFrameworkDeps(exec))
}

func TestV4011ClusterUpgradeAddColumnAndIdempotent(t *testing.T) {
	var altered bool
	exec := &stubTxnExecutor{
		execFn: func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "mo_catalog.mo_columns") {
				return newColumnExistsResult(t, altered), nil
			}
			if strings.Contains(sql, "alter table mo_catalog.mo_account add column view_metadata_version") {
				altered = true
				return executor.Result{}, nil
			}
			return executor.Result{}, moerr.NewInternalErrorNoCtxf("unexpected sql: %s", sql)
		},
	}

	require.NoError(t, Handler.HandleClusterUpgrade(context.Background(), exec))
	require.True(t, altered)
	require.Len(t, exec.sqls, 2)

	// Re-running after column exists must skip ALTER TABLE (idempotent).
	exec.sqls = nil
	require.NoError(t, Handler.HandleClusterUpgrade(context.Background(), exec))
	require.Len(t, exec.sqls, 1)
}

func TestV408ClusterUpgradeCheckError(t *testing.T) {
	exec := &stubTxnExecutor{
		execFn: func(sql string) (executor.Result, error) {
			return executor.Result{}, moerr.NewInternalErrorNoCtx("catalog read failed")
		},
	}
	err := Handler.HandleClusterUpgrade(context.Background(), exec)
	require.Error(t, err)
	require.Contains(t, err.Error(), "catalog read failed")
}
