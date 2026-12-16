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

package sqlintegration

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/sqlintegration/internal/correlatedexists"
)

// Correlated grouped EXISTS on the shared one-CN cluster. The two-CN pass,
// with each CN as the coordinator, runs in the multicn package.
func TestCorrelatedGroupedExists(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		correlatedexists.Run(t, cluster, 1)
	})
}
