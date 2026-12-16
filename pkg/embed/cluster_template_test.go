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
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestBasicClusterTemplate(t *testing.T) {
	// Tests in this process may leave a shared fixture idle; this test needs
	// the only complete cluster in the process.
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	t.Setenv(ClusterTemplateDirEnv, t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	exercise := func(t *testing.T, c Cluster, name string) {
		t.Helper()
		for i := 0; i < 2; i++ {
			cn, err := c.GetCNService(i)
			require.NoError(t, err)
			db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			database := fmt.Sprintf("%s_%d", name, i)
			for _, stmt := range []string{
				"create database " + database,
				"create table " + database + ".t(a int primary key, b varchar(10))",
				"insert into " + database + ".t values (1, 'x'), (2, 'y')",
				"create account " + database + "_acc admin_name 'root' identified by '111'",
			} {
				_, err := db.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			var n int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+database+".t").Scan(&n))
			require.Equal(t, 2, n)
			require.NoError(t, db.Close())
		}
	}

	// The first fixture bootstraps and publishes a template instance named
	// by its cluster ID.
	creator, err := startBasicCluster(2, nil)
	require.NoError(t, err)
	shape := clusterTemplateShapeDir(2)
	meta, err := readClusterTemplateMeta(clusterTemplateInstanceDir(shape, creator.ID()))
	require.NoError(t, err)
	require.Equal(t, creator.ID(), meta.ID)
	require.Equal(t, 2, meta.CN)
	exercise(t, creator, "creator")

	// While the creator is live its ID is taken host-wide: another fixture
	// may not run a copy beside it and creates a second instance instead.
	busy, err := NewCluster(WithTesting(), WithCNCount(2), WithPreStart(adjustBasicClusterService), withBootstrapTemplate())
	require.NoError(t, err)
	bc := busy.(*cluster)
	bc.Lock()
	tpl := bc.prepareTemplateLocked()
	bc.Unlock()
	require.NotNil(t, tpl)
	require.Equal(t, clusterTemplateCreate, tpl.action)
	tpl.release()
	require.NoError(t, busy.Close())
	creatorBase := creator.(*cluster).portLeaseBase
	require.NoError(t, creator.Close())
	// Hold the creator's ports so the template must move to new ones.
	hold, locked, err := tryAcquireClusterPortLease(creatorBase)
	require.NoError(t, err)
	require.True(t, locked)
	defer func() { require.NoError(t, hold.lock.Close()) }()

	// Now a fixture starts from the template, on its own ports and data.
	started := time.Now()
	applied, err := startBasicCluster(2, nil)
	require.NoError(t, err)
	t.Logf("template start took %v", time.Since(started))
	require.Equal(t, meta.ID, applied.ID())
	ac := applied.(*cluster)
	require.NotEqual(t, creatorBase, ac.portLeaseBase)
	require.NoError(t, ac.waitTemplateAddressesLocked(
		metadata.ServiceType_LOG, metadata.ServiceType_TN, metadata.ServiceType_CN))
	exercise(t, applied, "applied")
	require.NoError(t, applied.Close())

	// Without the environment variable no template is used or published.
	t.Setenv(ClusterTemplateDirEnv, "")
	plain, err := startBasicCluster(1, nil)
	require.NoError(t, err)
	require.False(t, plain.(*cluster).templateApplied)
	require.NoError(t, plain.Close())
	entries, err := filepath.Glob(filepath.Join(filepath.Dir(shape), "*"))
	require.NoError(t, err)
	require.Equal(t, []string{shape}, entries, "no one-CN template")
}

func TestClusterTemplateDataDirCleanup(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cn-0.toml"), []byte("x"), 0o644))
	require.True(t, onlyGeneratedConfigs(dir))

	// A partial copy: nested data and a stray top-level file.
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "logservice-data", "u"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "logservice-data", "u", "f"), []byte("x"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "lock"), nil, 0o644))
	require.False(t, onlyGeneratedConfigs(dir))

	require.NoError(t, removeCopiedData(dir))
	require.True(t, onlyGeneratedConfigs(dir))
	_, err := os.Stat(filepath.Join(dir, "cn-0.toml"))
	require.NoError(t, err)

	// Copies skip the generated configs: each cluster writes its own.
	dst := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "tn-data"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tn-data", "x.toml"), []byte("x"), 0o644))
	require.NoError(t, copyClusterTemplateData(dir, dst))
	_, err = os.Stat(filepath.Join(dst, "cn-0.toml"))
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(filepath.Join(dst, "tn-data", "x.toml"))
	require.NoError(t, err)
}
