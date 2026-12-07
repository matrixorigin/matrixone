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

package mysql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestAlterAccountViewMetadataSyntax(t *testing.T) {
	ctx := context.Background()

	stmts, err := Parse(ctx, "alter account tenant1 set view_metadata = 'DERIVED'", 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	aa, ok := stmts[0].(*tree.AlterAccount)
	require.True(t, ok)
	require.True(t, aa.HasViewMetadata)
	require.Equal(t, "DERIVED", aa.ViewMetadataValue)
	require.Equal(t, "alter account tenant1 set view_metadata = 'DERIVED'", tree.String(aa, 0))
	aa.Free()

	// IF EXISTS is not supported for SET VIEW_METADATA.
	_, err = Parse(ctx, "alter account if exists tenant1 set view_metadata = 'DERIVED'", 1)
	require.Error(t, err)

	// Unknown identifier after SET must fail.
	_, err = Parse(ctx, "alter account tenant1 set unknown_opt = 'DERIVED'", 1)
	require.Error(t, err)

	// view_metadata remains a normal unreserved identifier for tables/columns.
	stmts, err = Parse(ctx, "select view_metadata from view_metadata", 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	stmts[0].Free()
}
