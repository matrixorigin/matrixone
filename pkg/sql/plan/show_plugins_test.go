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

package plan

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// SHOW PLUGINS reports MySQL's five columns instead of a bogus column "1"
// with no rows (#34280).
func TestShowPluginsColumns(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	logicPlan, err := runOneStmt(mock, t, "show plugins")
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	require.NotNil(t, query)
	names := query.Headings
	require.Equal(t, []string{"Name", "Status", "Type", "Library", "License"}, names)
}
