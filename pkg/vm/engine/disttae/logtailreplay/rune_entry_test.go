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

package logtailreplay

import (
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestAppendFromEntryRune copies RuneX rows, NULL included.
func TestAppendFromEntryRune(t *testing.T) {
	mp := mpool.MustNewZero()
	typ, _ := types.NewRuneType(3, false, types.CharsetUTF8)
	appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
	require.NoError(t, err)
	src := vector.NewVec(typ, mp)
	dst := vector.NewVec(typ, mp)
	require.NoError(t, appendText(src, "中é", mp))
	require.NoError(t, vector.AppendAny(src, nil, true, mp))
	require.NoError(t, appendFromEntry(src, dst, 1, mp))
	require.NoError(t, appendFromEntry(src, dst, 0, mp))
	require.Equal(t, 2, dst.Length())
	require.True(t, dst.IsNull(0))
	require.Equal(t, "中é", types.ValueText(typ, vector.GetAny(dst, 1, false)))
	src.Free(mp)
	dst.Free(mp)
	require.Zero(t, mp.CurrNB())
}
