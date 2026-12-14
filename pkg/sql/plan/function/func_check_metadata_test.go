// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestCheckEnforcementJSON(t *testing.T) {
	extra := &api.SchemaExtra{Checks: []*plan.CheckDef{{Name: "qty"}, {Name: "cap"}}}
	buf, err := checkEnforcementJSON(api.MustMarshalTblExtra(extra))
	require.NoError(t, err)
	require.JSONEq(t, `{"qty":"YES","cap":"YES"}`, string(buf))
	extra.NotEnforcedChecks = []string{"qty", "missing"}
	buf, err = checkEnforcementJSON(api.MustMarshalTblExtra(extra))
	require.NoError(t, err)
	require.JSONEq(t, `{"qty":"NO","cap":"YES"}`, string(buf))
	buf, err = checkEnforcementJSON(nil)
	require.NoError(t, err)
	require.JSONEq(t, "{}", string(buf))
	_, err = checkEnforcementJSON([]byte{0xff})
	require.Error(t, err)
}
