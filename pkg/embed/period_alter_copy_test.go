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

package embed

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type periodWire struct {
	ctx      context.Context
	conn     *sql.Conn
	svc      cnservice.Service
	database string
}

func (w periodWire) exec(t *testing.T, q string) {
	t.Helper()
	_, err := w.conn.ExecContext(w.ctx, q)
	require.NoError(t, err, q)
}

func (w periodWire) value(t *testing.T, q string, want sql.NullInt64) {
	t.Helper()
	var got sql.NullInt64
	require.NoError(t, w.conn.QueryRowContext(w.ctx, q).Scan(&got), q)
	require.Equal(t, want, got, q)
}

func runPeriodWire(t *testing.T, database string, run func(periodWire)) {
	t.Helper()
	defer func() { require.NoError(t, CloseBaseClusterTests()) }()
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		w := periodWire{ctx: ctx, conn: conn, svc: cn.RawService().(cnservice.Service), database: database}
		exec := func(q string) { t.Helper(); w.exec(t, q) }
		exec("DROP DATABASE IF EXISTS " + database)
		exec("CREATE DATABASE " + database)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			_, err := db.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS "+database)
			if err != nil {
				t.Errorf("cleanup %s: %v", database, err)
			}
		}()
		exec("USE " + database)
		run(w)
	})
}

func TestAlterCopyWidensLegacyPeriodCheckAndGeneratedColumn(t *testing.T) {
	runPeriodWire(t, "issue_34586_period_alter_copy", func(w periodWire) {
		ctx, conn := w.ctx, w.conn
		exec := func(q string) { t.Helper(); w.exec(t, q) }

		// Exercise fresh SQL independently from the fixture that preserves the historical IDs.
		for _, tc := range []struct {
			query string
			want  sql.NullInt64
		}{
			{"SELECT PERIOD_DIFF(9912,0001)", sql.NullInt64{Int64: -1, Valid: true}},
			{"SELECT PERIOD_DIFF(0001,9912)", sql.NullInt64{Int64: 1, Valid: true}},
			{"SELECT PERIOD_ADD(0001,-1)", sql.NullInt64{Int64: 199912, Valid: true}},
			{"SELECT PERIOD_ADD(6912,1)", sql.NullInt64{Int64: 207001, Valid: true}},
			{"SELECT PERIOD_ADD(7001,-1)", sql.NullInt64{Int64: 196912, Valid: true}},
			{"SELECT PERIOD_ADD(999912,1)", sql.NullInt64{Int64: 1000001, Valid: true}},
			{"SELECT PERIOD_ADD(NULL,1)", sql.NullInt64{}},
			{"SELECT PERIOD_ADD(202413,1)", sql.NullInt64{}},
			{"SELECT PERIOD_DIFF(9912,NULL)", sql.NullInt64{}},
			{"SELECT PERIOD_DIFF(202400,200001)", sql.NullInt64{}},
		} {
			t.Run(tc.query, func(t *testing.T) {
				var got sql.NullInt64
				require.NoError(t, conn.QueryRowContext(ctx, tc.query).Scan(&got))
				require.Equal(t, tc.want, got)
			})
		}

		t.Run("invalid non-null column", func(t *testing.T) {
			w.exec(t, "CREATE TABLE period_nn(p BIGINT NOT NULL)")
			w.exec(t, "INSERT INTO period_nn VALUES (202400), (9912)")
			var count int64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM period_nn WHERE PERIOD_DIFF(p,1) IS NULL").Scan(&count))
			require.Equal(t, int64(1), count)
		})

		const columnsFmt = " (id INT PRIMARY KEY, p INT, g BIGINT GENERATED ALWAYS AS (PERIOD_DIFF(p, 200001)) STORED, CONSTRAINT %s CHECK (PERIOD_DIFF(p, 200001) IS NOT NULL))"

		// Install legacy PERIOD_DIFF slot 0 with the real binder's complete
		// conversion and assignment metadata so the source has a DUMP witness.
		w.legacyTable(t, "legacy_t", fmt.Sprintf(columnsFmt, "chk_period"))

		queryG := func(table string, id int) int64 {
			t.Helper()
			var got int64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT g FROM "+table+" WHERE id = ?", id).Scan(&got))
			return got
		}

		expectCheckRejection := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			var sqlErr *mysql.MySQLError
			if assert.ErrorAs(t, err, &sqlErr, query) {
				assert.EqualValues(t, 3819, sqlErr.Number, query)
			}
		}

		// Before widening: legacy PERIOD_DIFF(1, 200001) returns NULL, so CHECK rejects p=1.
		exec("INSERT INTO legacy_t (id, p) VALUES (1, 200002)")
		require.Equal(t, int64(1), queryG("legacy_t", 1))
		expectCheckRejection("INSERT INTO legacy_t (id, p) VALUES (2, 1)")

		// Same-name COPY widening INT -> BIGINT must keep legacy PERIOD_DIFF semantics.
		exec("ALTER TABLE legacy_t CHANGE COLUMN p p BIGINT, ALGORITHM=COPY")
		expectCheckRejection("INSERT INTO legacy_t (id, p) VALUES (2, 1)")
		exec("INSERT INTO legacy_t (id, p) VALUES (3, 200003)")
		require.Equal(t, int64(2), queryG("legacy_t", 3))
		require.Equal(t, int64(1), queryG("legacy_t", 1))

		// Refuse a domain that no longer fits the retained signed argument.
		_, err := conn.ExecContext(ctx, "ALTER TABLE legacy_t CHANGE COLUMN p p BIGINT UNSIGNED, ALGORITHM=COPY")
		require.ErrorContains(t, err, "stored PERIOD overload")
		expectCheckRejection("INSERT INTO legacy_t (id, p) VALUES (4, 1)")
		exec("INSERT INTO legacy_t (id, p) VALUES (5, 200004)")
		require.Equal(t, int64(3), queryG("legacy_t", 5))

		// Fresh definition control: PERIOD_DIFF(1, 200001) = 0 (non-NULL) before and after widening.
		exec("CREATE TABLE fresh_t" + fmt.Sprintf(columnsFmt, "chk_period_fresh"))
		exec("INSERT INTO fresh_t (id, p) VALUES (1, 1)")
		require.Equal(t, int64(0), queryG("fresh_t", 1))
		exec("ALTER TABLE fresh_t CHANGE COLUMN p p BIGINT, ALGORITHM=COPY")
		exec("INSERT INTO fresh_t (id, p) VALUES (2, 1)")
		require.Equal(t, int64(0), queryG("fresh_t", 2))
	})
}

func (w periodWire) seed(t *testing.T, ctx context.Context, sql string) {
	t.Helper()
	res, err := w.svc.GetSQLExecutor().Exec(defines.AttachAccountId(ctx, 0), sql,
		executor.Options{}.WithDatabase(w.database).WithWaitCommittedLogApplied())
	require.NoError(t, err, sql)
	res.Close()
}

// Install the pre-change main shape. Keep the real binder's integer conversion,
// DEFAULT expansion and sibling operators; change only the PERIOD dispatch IDs.
// All PERIOD calls in these fixtures have a nullable column argument.
func (w periodWire) legacyTable(t *testing.T, name, columns string) {
	t.Helper()
	w.legacyTableWith(t, name, columns, nil)
}

func (w periodWire) legacyTableWith(t *testing.T, name, columns string, adapt func(*plan.Expr)) {
	t.Helper()
	ctx := defines.AttachAccountId(w.ctx, 0)
	const seed = "period_template"
	w.exec(t, "CREATE TABLE "+seed+columns)
	var def *plan.TableDef
	err := w.svc.GetSQLExecutor().ExecTxn(ctx, func(tx executor.TxnExecutor) error {
		db, err := w.svc.GetEngine().Database(ctx, w.database, tx.Txn())
		if err != nil {
			return err
		}
		rel, err := db.Relation(ctx, seed, nil)
		if err != nil {
			return err
		}
		def = rel.CopyTableDef(ctx)
		return nil
	}, executor.Options{}.WithDatabase(w.database))
	require.NoError(t, err)
	require.NotNil(t, def)
	w.exec(t, "DROP TABLE "+seed)
	def.Name = name
	// Install the original CREATE scope. Catalog readback will add the
	// declared NOT NULL bits without modifying the bound expression tree.
	for _, col := range def.Cols {
		col.Typ.NotNullable = false
	}
	changed := 0
	legacy := func(expr *plan.Expr) {
		t.Helper()
		require.NoError(t, plan.VisitExprTree(expr, func(node *plan.Expr) error {
			f := node.GetF()
			if f != nil && function.IsPeriodOverload(f.GetFunc().GetObj()) {
				id, slot := function.DecodeOverloadID(f.Func.Obj)
				require.EqualValues(t, 7, slot)
				f.Func.Obj = function.EncodeOverloadID(id, 0)
				if adapt != nil {
					adapt(node)
				}
				changed++
			}
			return nil
		}))
	}
	for _, col := range def.Cols {
		legacy(col.GetDefault().GetExpr())
		legacy(col.GetGeneratedCol().GetExpr())
	}
	for _, check := range def.Checks {
		legacy(check.Check)
	}
	require.Positive(t, changed)
	w.seed(t, plan2.WithPersistedDDLReplay(ctx, def, def), "CREATE TABLE "+name+columns)
}

func TestPeriodR2Wire(t *testing.T) {
	runPeriodWire(t, "issue_34586_period_replay", func(w periodWire) {
		null := sql.NullInt64{}
		numeric := sql.NullInt64{Int64: 1000001, Valid: true}
		const columns = "(id INT PRIMARY KEY, p INT, g BIGINT AS (PERIOD_ADD(p, 1)) STORED)"
		for _, table := range []string{"fresh_t", "legacy_t"} {
			t.Run("dump_after_widening_"+table, func(t *testing.T) {
				want := numeric
				if table == "legacy_t" {
					w.legacyTable(t, table, columns)
					want = null
				} else {
					w.exec(t, "CREATE TABLE "+table+columns)
				}
				w.exec(t, "INSERT INTO "+table+"(id,p) VALUES (1,999912)")
				w.value(t, "SELECT g FROM "+table+" WHERE id=1", want)
				w.exec(t, "ALTER TABLE "+table+" MODIFY p BIGINT, ALGORITHM=COPY")
				w.exec(t, "INSERT INTO "+table+"(id,p) VALUES (2,999912)")
				for _, id := range []string{"1", "2"} {
					w.value(t, "SELECT g FROM "+table+" WHERE id="+id, want)
				}

				// DUMP verifies the actual post-COPY tree against the SQL origin.
				// Wait for the flushed objects to be visible to the dumping CN.
				w.exec(t, "SELECT mo_ctl('dn','flush','"+w.database+"."+table+"')")
				barrier, ok := w.svc.GetEngine().(engine.LogtailReadBarrier)
				require.True(t, ok)
				frontier, err := barrier.AcquireLogtailReadBarrier(w.ctx)
				require.NoError(t, err)
				require.False(t, frontier.IsEmpty())
				path := t.TempDir()
				w.exec(t, "DUMP TABLE "+table+" TO '"+path+"'")
				data, err := os.ReadFile(filepath.Join(path, "manifest.json"))
				require.NoError(t, err)
				var manifest struct {
					Version int    `json:"version"`
					Bound   []byte `json:"bound_expressions"`
				}
				require.NoError(t, json.Unmarshal(data, &manifest))
				require.Equal(t, 3, manifest.Version)
				require.NotEmpty(t, manifest.Bound)
				target := "restored_" + table
				w.exec(t, "LOAD TABLE "+target+" FROM '"+path+"'")
				w.exec(t, "INSERT INTO "+target+"(id,p) VALUES (3,999912)")
				for _, id := range []string{"1", "2", "3"} {
					w.value(t, "SELECT g FROM "+target+" WHERE id="+id, want)
				}
			})
		}

		t.Run("generated_rename", func(t *testing.T) {
			w.legacyTable(t, "renamed", "(id INT PRIMARY KEY, p BIGINT, d BIGINT DEFAULT 1, g BIGINT AS (PERIOD_ADD(p,DEFAULT(d))) STORED)")
			w.exec(t, "INSERT INTO renamed(id,p) VALUES (1,999912)")
			w.value(t, "SELECT g FROM renamed WHERE id=1", null)
			w.exec(t, "ALTER TABLE renamed ALGORITHM=COPY, RENAME COLUMN g TO g2")
			w.exec(t, "INSERT INTO renamed(id,p) VALUES (2,999912)")
			w.value(t, "SELECT g2 FROM renamed WHERE id=1", null)
			w.value(t, "SELECT g2 FROM renamed WHERE id=2", null)
			_, err := w.conn.ExecContext(w.ctx, "ALTER TABLE renamed ALGORITHM=COPY, RENAME COLUMN g2 TO g3, ALTER d SET DEFAULT 2")
			require.ErrorContains(t, err, "stored PERIOD overload")
			w.exec(t, "INSERT INTO renamed(id,p) VALUES (3,200001)")
			w.value(t, "SELECT g2 FROM renamed WHERE id=3", sql.NullInt64{Int64: 200002, Valid: true})
		})

		t.Run("unrelated_sibling", func(t *testing.T) {
			w.legacyTable(t, "siblings", `(id INT PRIMARY KEY, p BIGINT, q INT,
				d BIGINT DEFAULT (PERIOD_ADD(p, 1)+q),
				g BIGINT AS (PERIOD_ADD(p, 1)+q) STORED,
				CONSTRAINT chk_siblings CHECK (PERIOD_DIFF(p, 200001) IS NOT NULL AND q>=0))`)
			for i := 0; i < 2; i++ {
				if i == 1 {
					w.exec(t, "ALTER TABLE siblings MODIFY COLUMN q BIGINT, ALGORITHM=COPY")
				}
				w.exec(t, fmt.Sprintf("INSERT INTO siblings(id,p,q) VALUES (%d,999912,2),(%d,200001,2)", i*2+1, i*2+2))
				for _, col := range []string{"d", "g"} {
					for k := 0; k <= i; k++ {
						w.value(t, fmt.Sprintf("SELECT %s FROM siblings WHERE id=%d", col, k*2+1), null)
						w.value(t, fmt.Sprintf("SELECT %s FROM siblings WHERE id=%d", col, k*2+2), sql.NullInt64{Int64: 200004, Valid: true})
					}
				}
				_, err := w.conn.ExecContext(w.ctx, "INSERT INTO siblings(id,p,q) VALUES (9,1,2)")
				var check *mysql.MySQLError
				require.ErrorAs(t, err, &check)
				require.EqualValues(t, 3819, check.Number)
			}
		})

		t.Run("lossy_input", func(t *testing.T) {
			w.legacyTable(t, "guarded", columns)
			w.exec(t, "INSERT INTO guarded(id,p) VALUES (1,999912)")
			for _, typ := range []string{"BIGINT UNSIGNED", "DOUBLE"} {
				_, err := w.conn.ExecContext(w.ctx, "ALTER TABLE guarded MODIFY p "+typ+", ALGORITHM=COPY")
				require.ErrorContains(t, err, "stored PERIOD overload")
			}
			w.exec(t, "INSERT INTO guarded(id,p) VALUES (2,999912)")
			w.value(t, "SELECT g FROM guarded WHERE id=1", null)
			w.value(t, "SELECT g FROM guarded WHERE id=2", null)
		})

		t.Run("view", func(t *testing.T) {
			w.exec(t, "CREATE TABLE inputs(p BIGINT, q BIGINT)")
			w.exec(t, "INSERT INTO inputs VALUES (999912, 1)")
			const body = "period_v AS SELECT PERIOD_ADD(p, 1) AS a, PERIOD_DIFF(q, 200001) AS d FROM inputs"
			const ddl = "CREATE VIEW " + body
			w.seed(t, plan2.WithRestoredViewDefinition(w.ctx, w.database, "period_v", `{"DefaultDatabase":"`+w.database+`"}`, ddl), ddl)
			w.value(t, "SELECT a FROM period_v", null)
			w.value(t, "SELECT d FROM period_v", null)
			w.exec(t, "CREATE OR REPLACE VIEW "+body)
			w.value(t, "SELECT a FROM period_v", numeric)
			w.value(t, "SELECT d FROM period_v", sql.NullInt64{Valid: true})
		})

		t.Run("sql_udf", func(t *testing.T) {
			// A released SQL row has no active revision and no policy header.
			w.seed(t, w.ctx, `INSERT INTO mo_catalog.mo_user_defined_function
				(name,owner,args,rettype,body,language,db,definer,type,security_type,modified_time,created_time)
				VALUES ('period_next',2,'[{"name":"x","type":"bigint"}]','bigint','period_add($1,1)',
				'sql','`+w.database+`','root','SQL','INVOKER',now(),now())`)
			w.value(t, "SELECT period_next(999912)", null)
			w.exec(t, "CREATE OR REPLACE FUNCTION period_next(x BIGINT) RETURNS BIGINT LANGUAGE SQL AS 'period_add($1,1)'")
			w.value(t, "SELECT period_next(999912)", numeric)
		})
	})
}

func (w periodWire) roundTrip(t *testing.T, table string) string {
	t.Helper()
	w.exec(t, "SELECT mo_ctl('dn','flush','"+w.database+"."+table+"')")
	barrier, ok := w.svc.GetEngine().(engine.LogtailReadBarrier)
	require.True(t, ok)
	frontier, err := barrier.AcquireLogtailReadBarrier(w.ctx)
	require.NoError(t, err)
	require.False(t, frontier.IsEmpty())
	path := t.TempDir()
	w.exec(t, "DUMP TABLE "+table+" TO '"+path+"'")
	data, err := os.ReadFile(filepath.Join(path, "manifest.json"))
	require.NoError(t, err)
	var manifest struct {
		Version int    `json:"version"`
		Bound   []byte `json:"bound_expressions"`
	}
	require.NoError(t, json.Unmarshal(data, &manifest))
	require.Equal(t, 3, manifest.Version)
	require.NotEmpty(t, manifest.Bound)
	// CHECK names must be unique within a database. Restore the independent
	// archive after removing the source table and its constraint names.
	w.exec(t, "DROP TABLE "+table)
	target := "restored_" + table
	w.exec(t, "LOAD TABLE "+target+" FROM '"+path+"'")
	return target
}

func TestPeriodR3Wire(t *testing.T) {
	runPeriodWire(t, "issue_34586_period_r3", func(w periodWire) {
		for _, tc := range []struct {
			name, qtype, check, next, value string
		}{
			{"unsigned_sibling", "INT UNSIGNED", "q>=0", "BIGINT UNSIGNED", "18446744073709551615"},
			{"decimal_sibling", "INT", "q+1.5>0", "BIGINT", "10000000000"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w.legacyTable(t, tc.name, "(id INT PRIMARY KEY,p BIGINT,q "+tc.qtype+",CONSTRAINT ck_"+tc.name+" CHECK (PERIOD_DIFF(p,200001) IS NOT NULL AND "+tc.check+"))")
				w.exec(t, "INSERT INTO "+tc.name+" VALUES (1,200001,1)")
				w.exec(t, "ALTER TABLE "+tc.name+" MODIFY q "+tc.next+", ALGORITHM=COPY")
				w.exec(t, "INSERT INTO "+tc.name+" VALUES (2,200001,"+tc.value+")")
				dst := w.roundTrip(t, tc.name)
				w.exec(t, "INSERT INTO "+dst+" VALUES (3,200001,"+tc.value+")")
				w.value(t, "SELECT COUNT(*) FROM "+dst+" WHERE q="+tc.value, sql.NullInt64{Int64: 2, Valid: true})
			})
		}
		for _, tc := range []struct {
			name, columns, clause, before, after, g string
		}{
			{"nullable_to_required", "p INT,g BIGINT AS (PERIOD_DIFF(p,200001)) STORED", "MODIFY p BIGINT NOT NULL", "200002", "200002", "g"},
			{"required_rename", "p BIGINT NOT NULL,q BIGINT NOT NULL DEFAULT 1,g BIGINT AS (PERIOD_ADD(p,q)) STORED", "RENAME COLUMN g TO g2", "999912", "999912", "g2"},
			{"required_add", "p BIGINT NOT NULL,q BIGINT NOT NULL DEFAULT 1,g BIGINT AS (PERIOD_ADD(p,q)) STORED", "ADD COLUMN n INT", "999912", "999912", "g"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w.legacyTable(t, tc.name, "(id INT PRIMARY KEY,"+tc.columns+")")
				w.exec(t, "INSERT INTO "+tc.name+"(id,p) VALUES (1,"+tc.before+")")
				w.exec(t, "ALTER TABLE "+tc.name+" "+tc.clause+", ALGORITHM=COPY")
				w.exec(t, "INSERT INTO "+tc.name+"(id,p) VALUES (2,"+tc.after+")")
				dst := w.roundTrip(t, tc.name)
				w.exec(t, "INSERT INTO "+dst+"(id,p) VALUES (3,"+tc.after+")")
				want := sql.NullInt64{}
				if tc.name == "nullable_to_required" {
					want = sql.NullInt64{Int64: 1, Valid: true}
				}
				for id := 1; id <= 3; id++ {
					w.value(t, fmt.Sprintf("SELECT %s FROM %s WHERE id=%d", tc.g, dst, id), want)
				}
			})
		}
		t.Run("unsigned_narrowing", func(t *testing.T) {
			const name = "unsigned_narrowing"
			w.legacyTableWith(t, name, "(id INT PRIMARY KEY,p BIGINT UNSIGNED,q BIGINT,g BIGINT AS (PERIOD_ADD(p,q)) STORED,d BIGINT DEFAULT (PERIOD_DIFF(p,q)),CONSTRAINT ck_narrow CHECK (PERIOD_DIFF(p,q) IS NOT NULL))", func(node *plan.Expr) {
				f := node.GetF()
				id, _ := function.DecodeOverloadID(f.Func.Obj)
				f.Func.Obj = function.EncodeOverloadID(id, 1)
				require.NotNil(t, f.Args[0].GetF())
				f.Args[0] = f.Args[0].GetF().Args[0]
			})
			w.exec(t, "INSERT INTO "+name+"(id,p,q) VALUES (1,200001,200001)")
			_, err := w.conn.ExecContext(w.ctx, "ALTER TABLE "+name+" MODIFY p INT UNSIGNED, ALGORITHM=COPY")
			require.ErrorContains(t, err, "cannot verify bound generated", "the preserved slot no longer has a matching SQL witness")
			w.exec(t, "ALTER TABLE "+name+" ADD COLUMN n INT, ALGORITHM=COPY")
			dst := w.roundTrip(t, name)
			w.exec(t, "INSERT INTO "+dst+"(id,p,q) VALUES (2,200002,200001)")
			w.value(t, "SELECT d FROM "+dst+" WHERE id=2", sql.NullInt64{Int64: 1, Valid: true})
			w.value(t, "SELECT COUNT(*) FROM "+dst, sql.NullInt64{Int64: 2, Valid: true})
		})
		for _, defect := range []string{"slot", "nullability"} {
			t.Run("tampered_"+defect, func(t *testing.T) {
				name := "tampered_" + defect
				w.legacyTableWith(t, name, "(id INT PRIMARY KEY,p BIGINT,q BIGINT,g BIGINT AS (PERIOD_ADD(p,q)) STORED)", func(node *plan.Expr) {
					if defect == "slot" {
						node.GetF().Func.Obj = function.EncodeOverloadID(function.PERIOD_ADD, 1)
					} else {
						node.Typ.NotNullable = true
					}
				})
				_, err := w.conn.ExecContext(w.ctx, "DUMP TABLE "+name+" TO '"+t.TempDir()+"'")
				require.ErrorContains(t, err, "cannot verify bound generated")
				_, err = w.conn.ExecContext(w.ctx, "ALTER TABLE "+name+" ADD COLUMN n INT, ALGORITHM=COPY")
				require.ErrorContains(t, err, "cannot verify bound generated")
			})
		}
		t.Run("new_assignment", func(t *testing.T) {
			const name = "new_assignment"
			w.legacyTable(t, name, "(id INT PRIMARY KEY,p BIGINT,q INT UNSIGNED,d BIGINT DEFAULT (PERIOD_ADD(p,1)+q),g BIGINT AS (PERIOD_ADD(p,1)+q) STORED)")
			w.exec(t, "INSERT INTO "+name+"(id,p,q) VALUES (1,200001,1)")
			w.exec(t, "ALTER TABLE "+name+" MODIFY q BIGINT UNSIGNED, ALGORITHM=COPY")
			w.exec(t, "INSERT INTO "+name+"(id,p,q) VALUES (2,200001,10000000000)")
			dst := w.roundTrip(t, name)
			w.exec(t, "INSERT INTO "+dst+"(id,p,q) VALUES (3,200001,10000000000)")
			w.value(t, "SELECT COUNT(*) FROM "+dst+" WHERE g=10000200002 AND d=g", sql.NullInt64{Int64: 2, Valid: true})
		})
		t.Run("assignment_sibling", func(t *testing.T) {
			const name = "assignment_sibling"
			w.legacyTable(t, name, "(id INT PRIMARY KEY,p BIGINT,q INT UNSIGNED,d DECIMAL(30,1) DEFAULT (PERIOD_ADD(p,1)+q+1.5),g DECIMAL(30,1) AS (PERIOD_ADD(p,1)+q+1.5) STORED)")
			w.exec(t, "INSERT INTO "+name+"(id,p,q) VALUES (1,200001,1)")
			w.exec(t, "ALTER TABLE "+name+" MODIFY q BIGINT UNSIGNED, ALGORITHM=COPY")
			w.exec(t, "INSERT INTO "+name+"(id,p,q) VALUES (2,200001,10000000000)")
			dst := w.roundTrip(t, name)
			w.exec(t, "INSERT INTO "+dst+"(id,p,q) VALUES (3,200001,10000000000)")
			w.value(t, "SELECT COUNT(*) FROM "+dst+" WHERE g=10000200003.5 AND d=g", sql.NullInt64{Int64: 2, Valid: true})
		})
	})
}

func TestPeriodCR1FractionalViewWire(t *testing.T) {
	runPeriodWire(t, "issue_34586_cr1_view", func(w periodWire) {
		w.exec(t, "CREATE TABLE inputs(id INT PRIMARY KEY,p BIGINT,d DOUBLE,q DOUBLE)")
		w.exec(t, "INSERT INTO inputs VALUES (1,202401,1.5,202401.6),(2,202401,-1.5,202401.6),(3,202401,0.6,202401.6)")
		const body = " AS SELECT id, PERIOD_ADD(p,d) AS a, PERIOD_DIFF(p,q) AS b FROM inputs"
		const oldDDL = "CREATE VIEW released_v" + body
		// Captured markerless viewdef bytes from v4.2.9 (6c05e42).
		const definition = `{"Stmt":"CREATE VIEW released_v AS SELECT id, PERIOD_ADD(p,d) AS a, PERIOD_DIFF(p,q) AS b FROM inputs","DefaultDatabase":"issue_34586_cr1_view","sql_mode":"","security_type":"DEFINER"}`
		w.seed(t, plan2.WithRestoredViewDefinition(w.ctx, w.database, "released_v", definition, oldDDL), oldDDL)
		w.exec(t, "CREATE VIEW fresh_v"+body)
		for _, tc := range []struct{ id, old, fresh int64 }{
			{1, 202402, 202403}, {2, 202312, 202311}, {3, 202401, 202402},
		} {
			t.Run(fmt.Sprintf("row_%d", tc.id), func(t *testing.T) {
				w.value(t, fmt.Sprintf("SELECT a FROM fresh_v WHERE id=%d", tc.id), sql.NullInt64{Int64: tc.fresh, Valid: true})
				w.value(t, fmt.Sprintf("SELECT b FROM fresh_v WHERE id=%d", tc.id), sql.NullInt64{Int64: -1, Valid: true})
				t.Run("released_add", func(t *testing.T) {
					w.value(t, fmt.Sprintf("SELECT a FROM released_v WHERE id=%d", tc.id), sql.NullInt64{Int64: tc.old, Valid: true})
				})
				t.Run("released_diff", func(t *testing.T) {
					w.value(t, fmt.Sprintf("SELECT b FROM released_v WHERE id=%d", tc.id), sql.NullInt64{Valid: true})
				})
			})
		}
	})
}

func TestPeriodCR1AddPartitionWire(t *testing.T) {
	runPeriodWire(t, "issue_34586_cr1_partition", func(w periodWire) {
		const tail = " (p BIGINT) PARTITION BY LIST(coalesce(period_add(p,0),-1)) (PARTITION p0 VALUES IN (-1))"
		w.seed(t, function.WithPeriodBinding(w.ctx, function.PeriodBindingV42), "CREATE TABLE released_p"+tail)
		w.exec(t, "CREATE TABLE fresh_p"+tail)
		partitionWhere := func(table string) string {
			return " WHERE primary_table_id=(SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase='" + w.database + "' AND relname='" + table + "')"
		}
		partitionSQL := func(table string) string {
			return " FROM mo_catalog.mo_partition_tables" + partitionWhere(table)
		}
		// Install the actual released physical predicate on the empty test
		// table. The target is this run's unique database and its p0 member.
		const releasedPredicate = "0a04080a10013ab2010a0342013d12730a04081710013a6b0a112085808080a0094208636f616c6573636512410a0208173a3b0a132080808080f02e420a706572696f645f61646412180a0f0817204028ffffffffffffffffff012a0508011a0170120a0a04081710011202280012130a0408171001120b28ffffffffffffffffff0112360a04081710013a2e0a0d2080808080d00242046361737412130a0408171001120b28ffffffffffffffffff0112080a04081710015a00"
		wantReleased, err := hex.DecodeString(releasedPredicate)
		require.NoError(t, err)
		var releasedID uint64
		require.NoError(t, w.conn.QueryRowContext(w.ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname='released_p'", w.database).Scan(&releasedID))
		require.Positive(t, releasedID)
		res, err := w.svc.GetSQLExecutor().Exec(defines.AttachAccountId(w.ctx, 0), "UPDATE mo_catalog.mo_partition_tables SET partition_expression=? WHERE primary_table_id=? AND partition_name='p0'", executor.Options{}.WithDatabase(w.database).WithWaitCommittedLogApplied().WithStatementOption(executor.StatementOption{}.WithParams([]string{string(wantReleased), fmt.Sprint(releasedID)})))
		require.NoError(t, err)
		res.Close()
		require.LessOrEqual(t, res.AffectedRows, uint64(1))
		for _, tc := range []struct {
			table string
			slot  int32
		}{{"released_p", 0}, {"fresh_p", 7}} {
			var data []byte
			require.NoError(t, w.conn.QueryRowContext(w.ctx, "SELECT partition_expression"+partitionSQL(tc.table)).Scan(&data))
			if tc.slot == 0 {
				require.Equal(t, wantReleased, data)
			}
			var expr plan.Expr
			require.NoError(t, expr.Unmarshal(data))
			calls := 0
			require.NoError(t, plan.VisitExprTree(&expr, func(e *plan.Expr) error {
				if id := e.GetF().GetFunc().GetObj(); function.IsPeriodOverload(id) {
					require.Equal(t, function.EncodeOverloadID(function.PERIOD_ADD, tc.slot), id)
					calls++
				}
				return nil
			}))
			require.Positive(t, calls)
		}
		w.exec(t, "INSERT INTO released_p VALUES (1)")
		w.exec(t, "INSERT INTO fresh_p VALUES (202413)")
		const extension = " ADD PARTITION (PARTITION p1 VALUES IN (200001))"
		w.exec(t, "ALTER TABLE fresh_p"+extension)
		w.exec(t, "INSERT INTO fresh_p VALUES (1)")
		w.value(t, "SELECT COUNT(*)"+partitionSQL("fresh_p"), sql.NullInt64{Int64: 2, Valid: true})
		w.value(t, "SELECT COUNT(*) FROM fresh_p", sql.NullInt64{Int64: 2, Valid: true})
		var before, after []byte
		require.NoError(t, w.conn.QueryRowContext(w.ctx, "SELECT partition_expression"+partitionSQL("released_p")).Scan(&before))
		_, err = w.conn.ExecContext(w.ctx, "ALTER TABLE released_p"+extension)
		require.ErrorContains(t, err, "cannot preserve existing partition predicates")
		w.value(t, "SELECT COUNT(*)"+partitionSQL("released_p"), sql.NullInt64{Int64: 1, Valid: true})
		require.NoError(t, w.conn.QueryRowContext(w.ctx, "SELECT partition_expression"+partitionSQL("released_p")).Scan(&after))
		require.Equal(t, before, after)
		w.exec(t, "INSERT INTO released_p VALUES (1)")
		// Both inserted rows belong to the sole retained p0 member.
		w.value(t, "SELECT COUNT(*) FROM released_p", sql.NullInt64{Int64: 2, Valid: true})
	})
}
