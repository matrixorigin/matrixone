// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package multicn

import (
	"fmt"
	"os"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	code := m.Run()
	if err := embed.CloseBaseClusterTests(); err != nil {
		fmt.Fprintf(os.Stderr, "close multi-CN SQL integration fixture: %v\n", err)
		code = 1
	}
	os.Exit(code)
}

// The shared cluster owns an admission slot even while idle. Release it before
// entering a test whose configuration or lifecycle requires a private cluster.
func startPrivateMultiCNCluster(t *testing.T, opts ...embed.Option) embed.Cluster {
	t.Helper()
	require.NoError(t, embed.CloseBaseClusterTests())
	cluster, err := embed.StartTestCluster(append([]embed.Option{embed.WithCNCount(2)}, opts...)...)
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	return cluster
}
