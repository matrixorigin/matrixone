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

package frontend

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// Exhaust all labeled forward DAGs on five views and all combinations of
// direct subscriber dependencies. The independent reverse traversal oracle
// checks both closure and absence of deferral for unrelated views.
func TestPropagateDeferredRestoreViews(t *testing.T) {
	names := []string{"a", "b", "c", "d", "e"}
	var pairs [][2]int
	for i := range names {
		for j := i + 1; j < len(names); j++ {
			pairs = append(pairs, [2]int{i, j})
		}
	}
	for graph := 0; graph < 1<<len(pairs); graph++ {
		g := toposort{next: make(map[string][]string)}
		reverse := make([][]int, len(names))
		for _, name := range names {
			g.addVertex(name)
		}
		for bit, pair := range pairs {
			if graph&(1<<bit) != 0 {
				g.addEdge(names[pair[0]], names[pair[1]])
				reverse[pair[1]] = append(reverse[pair[1]], pair[0])
			}
		}
		order, err := g.sort()
		if err != nil {
			t.Fatalf("valid DAG %d: %v", graph, err)
		}
		for seeds := 0; seeds < 1<<len(names); seeds++ {
			deferred := make(map[string]bool)
			for i, name := range names {
				if seeds&(1<<i) != 0 {
					deferred[name] = true
				}
			}
			propagateDeferredRestoreViews(order, g.next, deferred)
			for i, name := range names {
				var reachable func(int) bool
				reachable = func(v int) bool {
					if seeds&(1<<v) != 0 {
						return true
					}
					for _, parent := range reverse[v] {
						if reachable(parent) {
							return true
						}
					}
					return false
				}
				if got, want := deferred[name], reachable(i); got != want {
					t.Fatalf("graph %d seeds %d view %s: deferred %v, want %v", graph, seeds, name, got, want)
				}
			}
		}
	}
}

// Only the recipient's authorization identity is needed by the normal
// subscription metadata validator; unexpected logging is inert in this fixture.
type restoredClusterViewTestSession struct{ FeSession }

func (restoredClusterViewTestSession) Error(context.Context, string, ...zap.Field) {}

func TestResolveRestoredClusterViewSubscription(t *testing.T) {
	const catalogAccount uint32 = 20
	setup := func(row []interface{}, grant string) (context.Context, *subscriptionRestoreExec) {
		ctx := trackQueryPublicationRestore(defines.AttachAccountId(t.Context(), 0))
		bh := &backgroundExecTest{}
		bh.init()
		add := func(sql string, rows [][]interface{}) {
			bh.sql2result[sql] = newMrsForRestoreStringRows(make([]string, len(rows[0])), rows)
		}
		add("select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'", [][]interface{}{{int64(1)}})
		if row != nil {
			add(getSubsSql+" and sub_account_id = 20 and sub_name = 'subdb'", [][]interface{}{row})
		}
		accountSQL, err := getSqlForAccountIdAndStatus(ctx, "publisher", true)
		require.NoError(t, err)
		add(accountSQL, [][]interface{}{{int64(30), "open", uint64(0)}})
		add("select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = 'account_name'", [][]interface{}{{int64(1)}})
		add(fmt.Sprintf(getPubInfoSql, 30)+" and pub_name = 'p'", [][]interface{}{{int64(30), "publisher", "p", "app", uint64(300), "*", grant, "", nil, uint64(2), uint64(0), ""}})
		return ctx, &subscriptionRestoreExec{backgroundExecTest: bh}
	}
	normalRow := func() []interface{} {
		return []interface{}{int64(20), "subscriber", "subdb", "", int64(30), "publisher", "p", "app", "*", "", "", int64(pubsub.SubStatusNormal)}
	}
	key := queryPublicationRestoreSource{account: catalogAccount, db: "subdb"}
	t.Run("verified and cached target alias", func(t *testing.T) {
		ctx, bh := setup(normalRow(), "subscriber")
		meta, err := resolveRestoredClusterViewSubscription(ctx, restoredClusterViewTestSession{}, bh, catalogAccount, "subscriber", "subdb")
		require.NoError(t, err)
		require.NotNil(t, meta)
		require.Equal(t, int32(30), meta.AccountId)
		require.Equal(t, "app", meta.DbName)
		require.Equal(t, "*", meta.Tables)
		require.Equal(t, "subscriber", queryPublicationRestoreState(ctx).subscriptionAliases[key].recipient)
		n := len(bh.executedSQLs)
		again, err := resolveRestoredClusterViewSubscription(ctx, restoredClusterViewTestSession{}, bh, catalogAccount, "subscriber", "subdb")
		require.NoError(t, err)
		require.Equal(t, meta, again)
		require.Len(t, bh.executedSQLs, n)
	})
	for _, tc := range []struct {
		name  string
		index int
		value interface{}
		grant string
	}{
		{"missing", -1, nil, "subscriber"},
		{"wrong recipient", 0, int64(21), "subscriber"},
		{"wrong alias", 2, "other", "subscriber"},
		{"inactive", 11, int64(99), "subscriber"},
		{"wrong publisher id", 4, int64(31), "subscriber"},
		{"wrong published db", 7, "other", "subscriber"},
		{"wrong physical scope", 8, "other", "subscriber"},
		{"denied recipient", -2, nil, "unrelated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := normalRow()
			if tc.index == -1 {
				row = nil
			} else if tc.index >= 0 {
				row[tc.index] = tc.value
			}
			ctx, bh := setup(row, tc.grant)
			_, err := resolveRestoredClusterViewSubscription(ctx, restoredClusterViewTestSession{}, bh, catalogAccount, "subscriber", "subdb")
			require.Error(t, err)
			_, found := queryPublicationRestoreState(ctx).subscriptionAliases[key]
			require.False(t, found)
		})
	}
	t.Run("existing skipped query alias is not remapped", func(t *testing.T) {
		ctx, bh := setup(normalRow(), "subscriber")
		queryPublicationRestoreState(ctx).rememberSubscriptionAlias(catalogAccount, "subdb", queryPublicationRestoreAlias{})
		_, err := resolveRestoredClusterViewSubscription(ctx, restoredClusterViewTestSession{}, bh, catalogAccount, "subscriber", "subdb")
		require.True(t, errors.Is(err, errRestoreViewSkippedAlias), err)
		require.Empty(t, bh.executedSQLs)
	})
}
