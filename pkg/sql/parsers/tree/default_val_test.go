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

package tree

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

type noopVisitor struct{}

func (noopVisitor) Enter(n Expr) (Expr, bool) { return n, false }
func (noopVisitor) Exit(n Expr) (Expr, bool)  { return n, true }

func TestDefaultValFormatAcceptAndPredicate(t *testing.T) {
	bare := &DefaultVal{}
	require.True(t, IsBareDefaultVal(bare))
	require.False(t, IsBareDefaultVal(nil))
	require.False(t, IsBareDefaultVal(NewNumVal("1", "1", false, P_int64)))

	ctx := NewFmtCtx(dialect.MYSQL)
	bare.Format(ctx)
	require.Equal(t, "default", ctx.String())

	visited, ok := bare.Accept(noopVisitor{})
	require.True(t, ok)
	require.Same(t, bare, visited)

	col := NewUnresolvedColName("a")
	withCol := NewDefaultVal(col)
	require.False(t, IsBareDefaultVal(withCol))

	ctx2 := NewFmtCtx(dialect.MYSQL)
	withCol.Format(ctx2)
	require.Equal(t, "default(a)", ctx2.String())

	visited2, ok2 := withCol.Accept(noopVisitor{})
	require.True(t, ok2)
	require.Same(t, withCol, visited2)

	for _, tc := range []struct {
		name string
		want string
	}{
		{name: "with space", want: "default(`with space`)"},
		{name: "a`b", want: "default(`a``b`)"},
		{name: "123abc", want: "default(`123abc`)"},
	} {
		c := NewFmtCtx(dialect.MYSQL)
		NewDefaultVal(NewUnresolvedColName(tc.name)).Format(c)
		require.Equal(t, tc.want, c.String(), tc.name)
	}
}
