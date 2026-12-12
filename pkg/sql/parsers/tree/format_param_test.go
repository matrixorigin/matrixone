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

package tree

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func TestParamExprFormattingKeepsOffsetsOptIn(t *testing.T) {
	param := NewParamExpr(7)

	require.Equal(t, "?", String(param, dialect.MYSQL))
	require.Equal(t, "?7", StringWithOpts(param, dialect.MYSQL, WithParamExprOffset()))
}

func TestLimitFormattingPreservesParameterOrder(t *testing.T) {
	first, second := NewParamExpr(1), NewParamExpr(2)
	page := NewLimit(first, second)
	require.Equal(t, "limit ?, ?", String(page, dialect.MYSQL))
	require.Equal(t, 2, ParameterCount(page))
	page.Offset = &ParenExpr{Expr: first}
	require.Equal(t, "limit (?1), ?2", StringWithOpts(page, dialect.MYSQL, WithParamExprOffset()))
	require.Equal(t, "limit ?1 offset ?2", StringWithOpts(NewLimit(second, first), dialect.MYSQL, WithParamExprOffset()))
}
