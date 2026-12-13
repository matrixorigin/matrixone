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

package plan

import (
	"encoding/base64"
	"testing"

	"github.com/gogo/protobuf/proto"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// Wire bytes written by DUMP TABLE v3 on 6a1275e33551, before temporal
// selectors preserved the integer policy of implicit DATE arms.
const tableDumpTemporalSelectorWire = "IiESAmlkKhkIFhABICAo////////////ATIGc2FtcGxlOgAiExIBZCoKCDIyBnNhbXBsZToCGAEiFBICZHQqCgg0MgZzYW1wbGU6AhgBItUDEgFnKhcIFyBAKP///////////wEyBnNhbXBsZToCGAGiAbEDCvICCg8IFyBAKP///////////wE63gIKCyCAgICAkA5CAmlmEqkBCgIICjqiAQoDQgE9EjYKBAghICY6LgoNIICAgIDQAkIEY2FzdBITCg8IFiAgKP///////////wEqABIICgQIISAmWgASYwoGCCEQASAmOlkKDSCAgICA0AJCBGNhc3QSPAoGCCAQASAGOjIKDSCBgICA0AJCBGNhc3QSFQoICD0QASABQAESCVoBAcgBAeABAxIKCgYIIBABIAZaABIKCgYIIRABICZaABJgCg8IFyBAKP///////////wE6TQoNIIGAgIDQAkIEY2FzdBInCgIINDohCg0ggICAgNACQgRjYXN0EggKAggyKgIQARIGCgIINFoAEhMKDwgXIEAo////////////AVoAEkEKDwgXIEAo////////////ATouCg0ggYCAgNACQgRjYXN0EggKAgg0KgIQAhITCg8IFyBAKP///////////wFaABI4Y2FzdChJRihpZCA9IGNhc3QoMHgwMSBhcyBkZWNpbWFsKDYpKSwgZCwgZHQpIGFzIHNpZ25lZCkYASL2AhIGc2FtZV9nKhcIFyBAKP///////////wEyBnNhbXBsZToCGAGiAc0CCo8CCg8IFyBAKP///////////wE6+wEKDSCBgICA0AJCBGNhc3QS1AEKAggyOs0BCgsggICAgJAOQgJpZhKpAQoCCAo6ogEKA0IBPRI2CgQIISAmOi4KDSCAgICA0AJCBGNhc3QSEwoPCBYgICj///////////8BKgASCAoECCEgJloAEmMKBgghEAEgJjpZCg0ggICAgNACQgRjYXN0EjwKBgggEAEgBjoyCg0ggYCAgNACQgRjYXN0EhUKCAg9EAEgAUABEglaAQHIAQHgAQMSCgoGCCAQASAGWgASCgoGCCEQASAmWgASCAoCCDIqAhABEggKAggyKgIQARITCg8IFyBAKP///////////wFaABI3Y2FzdChJRihpZCA9IGNhc3QoMHgwMSBhcyBkZWNpbWFsKDYpKSwgZCwgZCkgYXMgc2lnbmVkKRgBIk4SAXQqCgg1MgZzYW1wbGU6PQokCgQINRABOhwKGiCAgICAkAtCEWN1cnJlbnRfdGltZXN0YW1wEhNDVVJSRU5UX1RJTUVTVEFNUCgpGAEiHhIKX19tb19yb3dpZBgBKgwIZRABMgZzYW1wbGU6AA=="

func TestTableDumpPriorTemporalSelector(t *testing.T) {
	const ddl = `CREATE TABLE sample (
  id int NOT NULL,
  d date,
  dt datetime,
  g bigint GENERATED ALWAYS AS (cast(IF(id = cast(0x01 as decimal(6)), d, dt) as signed)) STORED,
  same_g bigint GENERATED ALWAYS AS (cast(IF(id = cast(0x01 as decimal(6)), d, d) as signed)) STORED,
  t timestamp DEFAULT CURRENT_TIMESTAMP(),
  PRIMARY KEY (id)
) COLLATE=utf8mb4_general_ci`
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	target := tableDumpDDLCreate(t, compiler, ddl)
	data, err := base64.StdEncoding.DecodeString(tableDumpTemporalSelectorWire)
	require.NoError(t, err)
	supplied := new(planpb.TableDef)
	require.NoError(t, supplied.Unmarshal(data))
	require.Len(t, supplied.Cols, len(target.Cols)+1)
	require.True(t, supplied.Cols[len(target.Cols)].Hidden)

	// LOAD carries the bound expressions over the provisional replay DDL.
	restored := proto.Clone(target).(*planpb.TableDef)
	for i := range restored.Cols {
		column := supplied.Cols[i]
		require.Equal(t, restored.Cols[i].Name, column.Name)
		restored.Cols[i].Default = column.Default
		restored.Cols[i].GeneratedCol = column.GeneratedCol
	}
	original := proto.Clone(restored).(*planpb.TableDef)
	require.False(t, hasLegacyTemporalSelectorIntegerArm(target.Cols[3].GeneratedCol.Expr))
	require.True(t, hasLegacyTemporalSelectorIntegerArm(restored.Cols[3].GeneratedCol.Expr))
	require.False(t, hasLegacyTemporalSelectorIntegerArm(restored.Cols[4].GeneratedCol.Expr))
	_, err = AnalyzeTableDumpBindings(compiler, target, restored)
	require.NoError(t, err)
	require.True(t, proto.Equal(original, restored), "verification must preserve the archived tree")

	forged := proto.Clone(restored).(*planpb.TableDef)
	condition := forged.Cols[3].GeneratedCol.Expr.GetF().Args[0].GetF()
	require.NotNil(t, condition)
	cast := condition.Args[0].GetF()
	require.NotNil(t, cast)
	column := cast.Args[0].GetCol()
	require.NotNil(t, column)
	column.ColPos = 1
	_, err = AnalyzeTableDumpBindings(compiler, target, forged)
	require.ErrorContains(t, err, "cannot verify bound generated expression g")
}
