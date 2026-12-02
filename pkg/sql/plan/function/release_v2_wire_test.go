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

package function

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestReleasedCompressionV2PlansExecute(t *testing.T) {
	wantRaw := bytes.Repeat([]byte{'A'}, 40)
	wantV2, err := hex.DecodeString("28000000002800d7ff414141414141414141414141414141414141414141414141414141414141414141414141414141410300")
	require.NoError(t, err)
	wantV1, err := hex.DecodeString("2800000072241200020000ffff")
	require.NoError(t, err)
	for i, oid := range []types.T{types.T_varchar, types.T_char, types.T_text, types.T_blob} {
		t.Run(oid.String(), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			pool := proc.Mp()
			typ := oid.ToType()

			for _, tc := range []struct {
				name string
				id   int64
				src  [][]byte
				want [][]byte
			}{
				{"compress_v2", 639, [][]byte{wantRaw}, [][]byte{wantV2}},
				{"uncompress_v2", 640, [][]byte{wantV2, {0}, wantV1}, [][]byte{wantRaw, nil, wantRaw}},
			} {
				// The name/encoded overload are the released catalog identity.
				released := tc.id<<32 | int64(i)
				expr := &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: tc.name, Obj: released},
					Args: []*planpb.Expr{{Typ: planpb.Type{Id: int32(oid)}}},
				}}}
				wire, err := expr.Marshal()
				require.NoError(t, err)
				var restored planpb.Expr
				require.NoError(t, restored.Unmarshal(wire))
				require.Equal(t, released, restored.GetF().Func.Obj)
				bound, err := GetFunctionByName(t.Context(), tc.name, []types.Type{typ})
				require.NoError(t, err)
				require.Equal(t, released, bound.GetEncodedOverloadID())
				require.Equal(t, types.T_blob.ToType(), bound.GetReturnType())

				input := vector.NewVec(typ, pool)
				defer input.Free(pool)
				for _, source := range tc.src {
					require.NoError(t, vector.AppendBytes(input, source, false, pool))
				}
				require.NoError(t, vector.AppendBytes(input, nil, true, pool))
				result, err := RunFunctionDirectly(proc, restored.GetF().Func.Obj, []*vector.Vector{input}, len(tc.src)+1)
				require.NoError(t, err)
				defer result.Free(pool)
				require.Equal(t, types.T_blob, result.GetType().Oid)
				require.Equal(t, len(tc.src)+1, result.Length())
				for row, want := range tc.want {
					if want == nil {
						require.True(t, result.IsNull(uint64(row)))
					} else {
						require.False(t, result.IsNull(uint64(row)))
						require.Equal(t, want, result.GetBytesAt(row))
					}
				}
				require.True(t, result.IsNull(uint64(len(tc.src))))
			}
		})
	}
}
