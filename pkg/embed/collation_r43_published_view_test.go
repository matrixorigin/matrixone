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

package embed

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestR43PublishedViewCollationOverMySQLProtocol(t *testing.T) {
	testPublishedViewCollationOverMySQLProtocol(t, false)
}

func TestR44PublishedViewCollationOverMySQLProtocol(t *testing.T) {
	testPublishedViewCollationOverMySQLProtocol(t, true)
}

func testPublishedViewCollationOverMySQLProtocol(t *testing.T, projections bool) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		open := func(user string) *sql.Conn {
			t.Helper()
			db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", user, port))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			return conn
		}
		exec := func(conn *sql.Conn, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		sys := open("dump")
		for _, account := range []string{"r43_publisher", "r43_subscriber"} {
			exec(sys, "create account "+account+" admin_name 'admin' identified by '111'")
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
				defer stop()
				_, err := sys.ExecContext(cleanup, "drop account "+account)
				require.NoError(t, err)
			})
		}
		pub := open("r43_publisher#admin#accountadmin")
		sub := open("r43_subscriber#admin#accountadmin")
		var publisherID uint32
		require.NoError(t, sys.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='r43_publisher'").Scan(&publisherID))
		exec(pub, "create database r43_source")
		exec(pub, "use r43_source")
		exec(pub, "set view_security_type='DEFINER'")
		exec(pub, "set sql_mode=''")
		columns := "id int primary key, e enum('a','A') collate utf8mb4_general_ci, s set('a','A') collate utf8mb4_general_ci, v varchar(32)"
		if projections {
			columns += ", e_members enum('a','B') collate utf8mb4_general_ci, s_members set('a','B') collate utf8mb4_general_ci, e_collation enum('a','A') collate utf8mb4_bin, s_collation set('a','A') collate utf8mb4_bin"
		}
		exec(pub, "create table t ("+columns+")")
		exec(pub, "insert ignore into t (id,e,s,v) values (1,1,1,'a'),(2,2,2,'A')")
		var creator, owner uint32
		require.NoError(t, pub.QueryRowContext(ctx, "select creator, owner from mo_catalog.mo_tables where reldatabase='r43_source' and relname='t'").Scan(&creator, &owner))
		publisherCtx := defines.AttachAccount(ctx, publisherID, creator, owner)
		nestedCtx := publisherCtx
		if projections {
			// A stored view's definer must have a real VIEW SELECT grant on
			// its nested dependency. Accountadmin's ordinary SQL bypass is
			// insufficient for the private published-source grant check.
			exec(pub, "create role r44_owner")
			exec(pub, "create user r44_creator identified by '111' default role r44_owner")
			exec(pub, "grant connect on account * to r44_owner")
			exec(pub, "grant create view on database r43_source to r44_owner")
			exec(pub, "grant select on table r43_source.t to r44_owner")
			var nestedCreator, nestedOwner uint32
			require.NoError(t, pub.QueryRowContext(ctx, "select user_id from mo_catalog.mo_user where user_name='r44_creator'").Scan(&nestedCreator))
			require.NoError(t, pub.QueryRowContext(ctx, "select role_id from mo_catalog.mo_role where role_name='r44_owner'").Scan(&nestedOwner))
			nestedCtx = defines.AttachAccount(ctx, publisherID, nestedCreator, nestedOwner)
		}
		type viewCase struct {
			name, collation string
			count           int
			reject          bool
		}
		var cases []viewCase
		var names []string
		if !projections {
			for _, col := range []string{"e", "s", "v"} {
				for i, tc := range []struct {
					collation string
					count     int
				}{
					{"utf8mb4_bin", 1}, {"utf8mb4_general_ci", 2}, {"utf8mb4_unicode_ci", 2}, {"utf8mb4_0900_ai_ci", 2}, {"utf8mb4_0900_as_cs", 1},
				} {
					for _, kind := range []string{"fresh", "legacy"} {
						if col == "v" && kind == "legacy" {
							continue
						}
						name := fmt.Sprintf("%s_%s_%d", kind, col, i)
						ddl := "create view " + name + " as select " + col + " collate " + tc.collation + " as x from t"
						if kind == "fresh" {
							exec(pub, ddl)
						} else {
							// The released parser ignored COLLATE but stored the original SQL.
							// Seed the original member column type through the engine's
							// catalog creation path, using the actual source domain.
							seedR43LegacyMemberView(t, publisherCtx, cn, name, col, ddl)
							var id uint64
							var stored string
							require.NoError(t, pub.QueryRowContext(ctx, "select rel_id, viewdef from mo_catalog.mo_tables where reldatabase='r43_source' and relname=?", name).Scan(&id, &stored))
							require.NotZero(t, id)
							var data plan.ViewData
							require.NoError(t, json.Unmarshal([]byte(stored), &data))
							require.Equal(t, ddl, data.Stmt)
						}
						cases = append(cases, viewCase{name: name, collation: tc.collation, count: tc.count})
						names = append(names, name)
					}
				}
			}
		} else {
			for _, col := range []string{"e", "s"} {
				for i, tc := range []struct {
					collation string
					count     int
				}{
					{"utf8mb4_bin", 1}, {"utf8mb4_unicode_ci", 2},
					{"utf8_unicode_ci", 2}, {"utf8mb3_general_ci", 2}, {"utf8mb3_bin", 1},
					{"utf8mb3_unicode_ci", 2}, {"binary", 1}, {"utf8mb4_bin collate utf8mb4_general_ci", 2},
				} {
					inner := "select " + col + " collate " + tc.collation + " as x from t"
					innerName := fmt.Sprintf("inner_%s_%d", col, i)
					seedR43LegacyMemberView(t, nestedCtx, cn, innerName, col, "create view "+innerName+" as "+inner)
					exec(pub, "grant select on view r43_source."+innerName+" to r44_owner")
					shapes := []struct{ name, body string }{
						{"derived", "select d.x from (" + inner + ") d"},
						{"nested", "select q.y as x from (select d.x as y from (" + inner + ") d) q"},
						{"cte", "with c as (" + inner + ") select x from c"},
						{"chain", "with c as (" + inner + "), d as (select x as y from c) select y as x from d"},
						{"view", "select x from " + innerName},
					}
					// Cover every transparent shape for the native/Unicode cases,
					// and the additional COLLATE AST forms through a derived alias.
					if i >= 2 {
						shapes = shapes[:1]
						name := fmt.Sprintf("fresh_%s_%d", col, i)
						exec(pub, "create view "+name+" as "+inner)
						cases = append(cases, viewCase{name: name, collation: tc.collation, count: tc.count})
						names = append(names, name)
					}
					for _, shape := range shapes {
						name := fmt.Sprintf("%s_%s_%d", shape.name, col, i)
						viewCtx := publisherCtx
						if shape.name == "view" {
							viewCtx = nestedCtx
						}
						seedR43LegacyMemberView(t, viewCtx, cn, name, col, "create view "+name+" as "+shape.body)
						cases = append(cases, viewCase{name: name, collation: tc.collation, count: tc.count})
						names = append(names, name)
					}
				}
				for i, expr := range []string{"concat(" + col + ", '')", "cast(" + col + " as char)", "v", col + "_members", col + "_collation"} {
					name := fmt.Sprintf("reject_%s_%d", col, i)
					body := "select d.x from (select " + expr + " collate utf8mb3_bin as x from t) d"
					seedR43LegacyMemberView(t, publisherCtx, cn, name, col, "create view "+name+" as "+body)
					cases = append(cases, viewCase{name: name, reject: true})
					names = append(names, name)
				}
			}
		}
		exec(pub, "create publication r43_pub database r43_source table "+strings.Join(names, ",")+" account r43_subscriber")
		exec(sub, "create database r43_alias from r43_publisher publication r43_pub")
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				source := "r43_alias." + tc.name
				if tc.reject {
					rows, err := sub.QueryContext(ctx, "select x from "+source)
					if rows != nil {
						defer rows.Close()
						require.NoError(t, rows.Err())
					}
					require.Error(t, err)
					return
				}
				rows, err := sub.QueryContext(ctx, "select x, count(*) over (partition by x) from "+source+" order by hex(x)")
				require.NoError(t, err)
				defer rows.Close()
				var labels []string
				var counts []int
				for rows.Next() {
					var label string
					var n int
					require.NoError(t, rows.Scan(&label, &n))
					labels = append(labels, label)
					counts = append(counts, n)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []string{"A", "a"}, labels)
				require.Equal(t, []int{tc.count, tc.count}, counts)
				var groups int
				require.NoError(t, sub.QueryRowContext(ctx, "select count(*) from (select count(*) from "+source+" group by x) q").Scan(&groups))
				require.Equal(t, 2/tc.count, groups)
				if tc.collation == "utf8mb4_bin" || tc.collation == "utf8mb3_bin" || tc.collation == "binary" {
					rows, err := sub.QueryContext(ctx, "select x from "+source+" order by x")
					require.NoError(t, err)
					defer rows.Close()
					var ordered []string
					for rows.Next() {
						var label string
						require.NoError(t, rows.Scan(&label))
						ordered = append(ordered, label)
					}
					require.NoError(t, rows.Err())
					require.Equal(t, []string{"A", "a"}, ordered)
				}
			})
		}
	})
}

// Use the same engine create path as createStoredTestView, with the tenant
// identity taken from the publisher and the exact member type from its table.
func seedR43LegacyMemberView(t *testing.T, ctx context.Context, cn ServiceOperator, name, member, ddl string) {
	t.Helper()
	svc := cn.RawService().(cnservice.Service)
	txn, err := svc.GetTxnClient().New(ctx, svc.GetTxnClient().GetLatestCommitTS())
	require.NoError(t, err)
	committed := false
	defer func() {
		if !committed {
			require.NoError(t, txn.Rollback(ctx))
		}
	}()
	require.NoError(t, svc.GetEngine().New(ctx, txn))
	db, err := svc.GetEngine().Database(ctx, "r43_source", txn)
	require.NoError(t, err)
	rel, err := db.Relation(ctx, "t", nil)
	require.NoError(t, err)
	var typ *pb.Type
	for _, col := range rel.CopyTableDef(ctx).Cols {
		if col.Name == member {
			typ = &col.Typ
			break
		}
	}
	require.NotNil(t, typ)
	sqlMode := ""
	data, err := json.Marshal(plan.ViewData{Stmt: ddl, DefaultDatabase: "r43_source", SQLMode: &sqlMode, SecurityType: "DEFINER"})
	require.NoError(t, err)
	def := &pb.TableDef{
		Name:    name,
		Cols:    []*pb.ColDef{{Name: "x", Typ: *typ, Alg: pb.CompressType_Lz4, Default: &pb.Default{NullAbility: true}}},
		ViewSql: &pb.ViewDef{View: string(data)},
		Defs: []*pb.TableDef_DefType{{Def: &pb.TableDef_DefType_Properties{Properties: &pb.PropertiesDef{
			Properties: []*pb.Property{{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemViewRel}, {Key: catalog.SystemRelAttr_CreateSQL, Value: ddl}},
		}}}},
	}
	cols := engine.PlanColsToExeCols(def.Cols)
	defs, _, err := engine.PlanDefsToExeDefs(def)
	require.NoError(t, err)
	require.NoError(t, db.Create(context.WithValue(ctx, defines.SqlKey{}, ddl), name, append(cols, defs...)))
	require.NoError(t, txn.Commit(ctx))
	committed = true
	_, err = svc.GetTxnClient().WaitLogTailAppliedAt(ctx, txn.Txn().CommitTS)
	require.NoError(t, err)
}
