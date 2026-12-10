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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/objectkey"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestBuildViewColumnsRejectsDirectUse(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"select * from nation cross apply mo_view_columns(n_nationkey) mc", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = BuildPlan(ctx, stmt, false, nil)
	require.ErrorContains(t, err, "private to information_schema metadata views")
}

func TestResolveSubscriptionViewCandidate(t *testing.T) {
	for _, tc := range []struct {
		name        string
		alias       string
		publisherID uint32
		relationID  uint64
		kind        string
		wantMatch   bool
	}{
		{"matching View", "subscriber_db", 12, 34, catalog.SystemViewRel, true},
		{"different alias", "other_alias", 12, 34, catalog.SystemViewRel, false},
		{"different publisher", "subscriber_db", 56, 34, catalog.SystemViewRel, false},
		{"different relation", "subscriber_db", 12, 56, catalog.SystemViewRel, false},
		{"ordinary relation", "subscriber_db", 12, 34, catalog.SystemOrdinaryRel, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext2(gomock.NewController(t))
			snapshot := &Snapshot{}
			obj := &ObjectRef{SchemaName: "publisher_db", ObjName: "v", SubscriptionName: tc.alias, Obj: int64(tc.relationID), PubInfo: &planpb.PubInfo{TenantId: int32(tc.publisherID)}}
			def := &TableDef{TableType: tc.kind, ViewSql: &planpb.ViewDef{View: "definition"}}
			ctx.EXPECT().GetSnapshot().Return(snapshot)
			ctx.EXPECT().Resolve("subscriber_db", "v", snapshot, nil).Return(obj, def, nil)
			resolved, resolvedDef, err := ResolveSubscriptionViewCandidate(ctx, "subscriber_db", "v", 12, 34)
			if !tc.wantMatch {
				require.ErrorIs(t, err, ErrViewSchemaChanged)
				require.Nil(t, resolved)
				require.Nil(t, resolvedDef)
				return
			}
			require.NoError(t, err)
			require.Same(t, obj, resolved)
			require.Same(t, def, resolvedDef)
		})
	}
}

func TestBuildDerivedViewColumnsPreservesNamesAndDisablesCache(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	r := NewViewMetadataRequest(t.Context(), f.provider)
	defer r.Close()
	compiler := &viewMetadataTestCompiler{viewSchemaTestCompiler: f.compiler, ctx: r.Context()}
	for _, name := range []string{ViewColumnsFunctionName, SubscriptionViewColumnsFunctionName} {
		builder := NewQueryBuilder(planpb.Query_SELECT, compiler, false, true)
		builder.persistedViewTarget = objectkey.Encode("information_schema", "columns")
		ctx := NewBindContext(builder, nil)
		tf := &tree.TableFunction{Func: &tree.FuncExpr{FuncName: tree.NewCStr(name, 1)}}
		args := []*Expr{makePlan2StringConstExprWithType("database"), makePlan2StringConstExprWithType("view_name"), makePlan2Uint64ConstExprWithType(10)}
		nodeID, err := builder.buildViewColumns(tf, ctx, args, nil)
		require.NoError(t, err)
		node := builder.qry.Nodes[nodeID]
		require.True(t, node.NotCacheable)
		for _, arg := range node.TblFuncExprList[:2] {
			require.Equal(t, int32(types.MaxVarcharLen), arg.Typ.Width)
		}
		_, err = builder.buildViewColumns(tf, ctx, args[:1], nil)
		require.Error(t, err)
		builder.persistedViewTarget = ""
		_, err = builder.buildViewColumns(tf, ctx, args, nil)
		require.ErrorContains(t, err, "private to information_schema")
	}
}
