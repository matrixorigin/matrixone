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

package multicn

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/sqlintegration/internal/rolegrant"
	"github.com/stretchr/testify/require"
)

// Two disjoint GRANTs issued through different CNs must validate against the
// same committed role graph. The one-CN variant runs in sqlintegration.
func TestConcurrentRoleGrantCannotCommitCycleTwoCN(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		firstCN, err := cluster.GetCNService(0)
		require.NoError(t, err)
		secondCN, err := cluster.GetCNService(1)
		require.NoError(t, err)
		rolegrant.RunConcurrentCycle(t, firstCN, secondCN)
	})
}
