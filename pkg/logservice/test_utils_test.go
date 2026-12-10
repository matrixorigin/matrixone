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

package logservice

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// useTestRPCSocket gives a fixture a private address that can be reused to
// check listener cleanup without racing unrelated TCP port allocations.
func useTestRPCSocket(t *testing.T, cfg *Config) {
	t.Helper()
	dir, err := os.MkdirTemp("", "mo-log-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	socket := filepath.Join(dir, "rpc.sock")
	// Unix socket paths are limited to 103 bytes on Darwin. Fall back to a
	// short temporary root when TMPDIR is longer, including without procfs.
	if len(socket) > 103 {
		shortDir, err := os.MkdirTemp("/tmp", "mo-log-")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, os.RemoveAll(shortDir)) })
		socket = filepath.Join(shortDir, "rpc.sock")
	}
	addr := "unix://" + socket
	cfg.LogServicePort = 0
	cfg.ServiceListenAddress = addr
	cfg.ServiceAddress = addr
}
