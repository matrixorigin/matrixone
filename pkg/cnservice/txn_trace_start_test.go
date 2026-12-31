// Copyright 2023 Matrix Origin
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

package cnservice

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
)

func newTraceOwner(t *testing.T, root, id string, enabled bool) *service {
	t.Helper()
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(id, rt)
	s := &service{cfg: &Config{UUID: id}}
	s.cfg.Txn.Trace.BufferSize = 8
	s.cfg.Txn.Trace.Enable = enabled
	s.options.traceDataPath = root
	t.Cleanup(func() {
		require.NoError(t, s.closeTxnTraceService())
		runtime.RemoveServiceBasedRuntime(id, rt)
	})
	return s
}

func TestTxnTracePreservesSiblingSpools(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			root := t.TempDir()
			legacy := filepath.Join(root, "previous-trace")
			require.NoError(t, os.WriteFile(legacy, []byte("previous"), 0600))
			var markers []string
			var owners []*service
			for _, id := range []string{"trace-cn-a", "TRACE-CN-A", strings.Repeat("b", 127)} {
				s := newTraceOwner(t, root, id, enabled)
				require.NoError(t, s.initTxnTraceService())
				dir := filepath.Join(root, fmt.Sprintf("cn-%x", sha256.Sum256([]byte(id))))
				marker := filepath.Join(dir, "owner")
				require.NoError(t, os.WriteFile(marker, []byte(id), 0600))
				markers = append(markers, marker)
				owners = append(owners, s)
			}
			for _, m := range markers {
				require.FileExists(t, m)
			}
			require.NoError(t, owners[1].closeTxnTraceService())
			require.NoError(t, owners[1].initTxnTraceService())
			require.FileExists(t, legacy)
			require.FileExists(t, markers[0])
			require.NoFileExists(t, markers[1])
			require.FileExists(t, markers[2])
		})
	}
}

func TestTxnTraceInitErrorReturnsToBootstrap(t *testing.T) {
	root := t.TempDir()
	blocked := filepath.Join(root, "file")
	require.NoError(t, os.WriteFile(blocked, []byte("unchanged"), 0600))
	s := newTraceOwner(t, blocked, "trace-start-failure", false)
	require.Error(t, s.initTxnTraceService())
	require.Nil(t, s.txnTraceService)
	_, ok := runtime.ServiceRuntime(s.cfg.UUID).GetGlobalVariables(runtime.TxnTraceService)
	require.False(t, ok)
	require.FileExists(t, blocked)
}

func TestTxnTraceRequiresSpoolOwner(t *testing.T) {
	s := &service{cfg: &Config{UUID: "trace-cn-no-root"}}
	require.Error(t, s.initTxnTraceService())
	s.cfg.UUID = ""
	s.options.traceDataPath = t.TempDir()
	require.Error(t, s.initTxnTraceService())
}
