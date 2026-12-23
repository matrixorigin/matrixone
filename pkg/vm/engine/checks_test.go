// Copyright 2021 Matrix Origin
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

package engine

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestCheckEnforcementMetadataRoundTrip(t *testing.T) {
	def := &plan.TableDef{
		Checks: []*plan.CheckDef{{Name: "qty"}, {Name: "cap"}},
		Props:  []*plan.PropertyDef{{Key: "other", Value: "keep"}},
	}
	require.Len(t, def.EnforcedChecks(), 2)
	_, before, err := PlanDefsToExeDefs(def)
	require.NoError(t, err)
	legacy := api.MustMarshalTblExtra(&api.SchemaExtra{Checks: def.Checks})
	require.Equal(t, legacy, api.MustMarshalTblExtra(before))
	require.Empty(t, api.MustUnmarshalTblExtra(legacy).NotEnforcedChecks)

	def.SetCheckEnforced("qty", false)
	def.SetCheckEnforced("qty", false)
	buf, err := def.Marshal()
	require.NoError(t, err)
	var restored plan.TableDef
	require.NoError(t, restored.Unmarshal(buf))
	require.Equal(t, []string{"qty"}, restored.NotEnforcedChecks())
	require.Len(t, restored.EnforcedChecks(), 1)
	require.Equal(t, "cap", restored.EnforcedChecks()[0].Name)
	_, after, err := PlanDefsToExeDefs(&restored)
	require.NoError(t, err)
	decoded := api.MustUnmarshalTblExtra(api.MustMarshalTblExtra(after))
	require.Equal(t, []string{"qty"}, decoded.NotEnforcedChecks)
	require.Len(t, decoded.Checks, 2)
	cloned := api.CloneExtra(decoded)
	cloned.NotEnforcedChecks[0] = "cap"
	require.Equal(t, []string{"qty"}, decoded.NotEnforcedChecks)
	restored.SetCheckEnforced("qty", true)
	restored.SetCheckEnforced("qty", true)
	require.Len(t, restored.EnforcedChecks(), 2)
	require.Len(t, restored.Props, 1)
	require.Equal(t, "keep", restored.Props[0].Value)
}
