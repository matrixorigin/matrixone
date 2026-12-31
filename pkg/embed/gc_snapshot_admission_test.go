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

package embed

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	txnclient "github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// The statement on CN2 owns A before it opens any transaction. Keep an
// earlier transaction T on CN1 throughout, so neither a minimum-only check
// nor deferring the entire window can satisfy both physical file assertions.
func TestGCProtectsSnapshotAdmissionAcrossCNs(t *testing.T) {
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	root := t.TempDir()
	c, err := NewCluster(WithTesting(), WithTestAdmissionContext(t.Context()), WithCNCount(2),
		func(c *cluster) { c.options.dataPath = root },
		WithPreStart(func(svc ServiceOperator) {
			adjustBasicClusterService(svc)
			if svc.ServiceType() != metadata.ServiceType_TN {
				return
			}
			svc.Adjust(func(cfg *ServiceConfig) {
				tn := cfg.TN_please_use_getTNServiceConfig
				if tn == nil {
					tn = cfg.TNCompatible
				}
				tn.GCCfg.CatalogGCInterval.Duration = time.Second
				tn.GCCfg.ScanGCInterval.Duration = 2 * time.Second
				tn.GCCfg.GCTTL.Duration = time.Millisecond
				tn.GCCfg.GCInMemoryTTL.Duration = time.Millisecond
				tn.Ckp.IncrementalInterval.Duration = 2 * time.Second
			})
		}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	require.NoError(t, c.Start())
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), 0), 3*time.Minute)
	defer cancel()
	cn1, err := c.GetCNService(0)
	require.NoError(t, err)
	cn2, err := c.GetCNService(1)
	require.NoError(t, err)
	writer := cn1.RawService().(cnservice.Service)
	reader := cn2.RawService().(cnservice.Service)
	db := recoverySQLClient(t, cn1)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	exec := func(sql string) {
		t.Helper()
		_, err := db.ExecContext(ctx, sql)
		require.NoError(t, err, sql)
	}
	names := func() []string {
		t.Helper()
		rows, err := db.QueryContext(ctx, "select distinct object_name from metadata_scan('gc_admission.t','id') m")
		require.NoError(t, err)
		defer rows.Close()
		var result []string
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			result = append(result, name)
		}
		require.NoError(t, rows.Err())
		return result
	}
	wait := func(phase string, interval time.Duration, ready func() bool) {
		t.Helper()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatalf("%s: %v", phase, ctx.Err())
			case <-ticker.C:
			}
		}
	}
	file := func(name string) string { return filepath.Join(root, "s3", name) }
	reclaim := func(objects []string) {
		t.Helper()
		// A later global checkpoint lets the automatic cleaner revisit the
		// retained window. The manual force_gc command has a different gate.
		wait("reclaim "+objects[0], 2*time.Second, func() bool {
			for _, name := range objects {
				if _, err := os.Stat(file(name)); err == nil {
					exec("select mo_ctl('dn','globalcheckpoint','')")
					return false
				} else {
					require.ErrorIs(t, err, os.ErrNotExist)
				}
			}
			return true
		})
	}

	exec("create database gc_admission")
	exec("create table gc_admission.t(id int primary key)")
	old, err := writer.GetTxnClient().New(ctx, writer.GetTimestampWaiter().LatestTS(),
		txnclient.WithTxnReadyOnly(), txnclient.WithTxnIsolation(txn.TxnIsolation_SI))
	require.NoError(t, err)
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stop()
		require.NoError(t, old.Rollback(cleanup))
	}()
	const flush = "select mo_ctl('dn','flush','gc_admission.t')"
	exec("insert into gc_admission.t values (1),(2)")
	exec(flush)
	first := names()
	require.NotEmpty(t, first)
	for _, name := range first {
		require.FileExists(t, file(name))
	}

	func() {
		// Use CN1's applied frontier after observing the actual flush files,
		// not just the earlier INSERT commit timestamp.
		admission, supported, err := txnclient.AcquireSnapshotAdmission(ctx, reader.GetTxnClient(), writer.GetTimestampWaiter().LatestTS())
		require.NoError(t, err)
		require.True(t, supported)
		require.NotNil(t, admission)
		defer admission.End()

		exec("insert into gc_admission.t values (3),(4)")
		exec(flush)
		second := slices.DeleteFunc(names(), func(name string) bool { return slices.Contains(first, name) })
		require.NotEmpty(t, second)
		for _, name := range second {
			require.FileExists(t, file(name))
		}
		t.Logf("before A: %v, after A: %v", first, second)
		exec("select mo_ctl('dn','inspect','merge trigger -t gc_admission.t --kind l0 --l0-oneshot')")
		wait("merge both sets of files", 200*time.Millisecond, func() bool {
			current := names()
			return len(current) > 0 && !slices.ContainsFunc(current, func(name string) bool {
				return slices.Contains(first, name) || slices.Contains(second, name)
			})
		})
		reclaim(second)
		for _, name := range first {
			require.FileExists(t, file(name), "the unclaimed admission still needs %s", name)
		}

		read := func(opts executor.Options) []int32 {
			t.Helper()
			res, err := reader.GetSQLExecutor().Exec(ctx, "select id from gc_admission.t order by id", opts.WithAccountID(0))
			require.NoError(t, err)
			defer res.Close()
			var ids []int32
			res.ReadRows(func(_ int, cols []*vector.Vector) bool {
				ids = append(ids, executor.GetFixedRows[int32](cols[0])...)
				return true
			})
			return ids
		}
		require.Equal(t, []int32{1, 2, 3, 4}, read(executor.Options{}.WithMinCommittedTS(writer.GetTimestampWaiter().LatestTS())))
		require.Equal(t, []int32{1, 2}, read(executor.Options{}.WithAuthorizationSnapshot(admission)))
	}()

	// Only A has ended. T predates both cohorts and cannot pin either.
	exec("insert into gc_admission.t values (5)")
	reclaim(first)
}
