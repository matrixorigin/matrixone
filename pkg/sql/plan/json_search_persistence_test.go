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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestJSONSearchViewUsesExistingCatalogAdmission(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	const sql = `create view v_json_search as select JSON_SEARCH('{"a":"x"}','one','x') as loc`
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()

	created, err := BuildPlan(&rootSQLCompilerContext{MockCompilerContext: ctx, rootSQL: sql}, stmt, false, nil)
	require.NoError(t, err)
	var data ViewData
	require.NoError(t, json.Unmarshal(
		[]byte(created.GetDdl().GetCreateView().GetTableDef().GetViewSql().GetView()),
		&data,
	))
	require.Nil(t, data.RequiredProtocolVersion)
}
