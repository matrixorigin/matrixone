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

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestCreateEnumDuplicateDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		identity   uint32
		wantError  bool
		wantNote   bool
	}{
		{"binary", "STRICT_TRANS_TABLES", types.EnumCollationUTF8Bin, false, false},
		{"strict", "STRICT_TRANS_TABLES", types.EnumCollationGeneralCI, true, false},
		{"non-strict", "", types.EnumCollationGeneralCI, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return tc.mode, nil })
			sink := &remoteWarningCollector{}
			proc.Session = sink
			payload, encoding, err := types.EncodeEnumMembers([]string{"A", "a"})
			require.NoError(t, err)
			qry := &plan.CreateTable{TableDef: &plan.TableDef{Cols: []*plan.ColDef{{Name: "e", Typ: plan.Type{
				Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding, EnumCollation: tc.identity,
			}}}}}
			err = (&Compile{proc: proc}).validateCreateEnumDomains(qry)
			if tc.wantError {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrDupValueInType), "%v", err)
			} else {
				require.NoError(t, err)
			}
			total, records := sink.SnapshotWarnings()
			if tc.wantNote {
				require.Equal(t, uint64(1), total)
				require.Equal(t, []remoteWarningDiagnostic{{Code: 1291, Message: "Column 'e' has duplicated value 'A' in ENUM", Level: "Note"}}, records)
			} else {
				require.Zero(t, total)
			}
			sink.closeWarnings(false)
		})
	}
}
