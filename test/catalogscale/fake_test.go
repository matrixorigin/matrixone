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

package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	sqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

// fakeDatabase understands exactly the statements of this tool.
type fakeDatabase struct {
	sync.Mutex
	accounts map[string]map[string]fakeTable // account -> db.table -> rows
	logins   int
	// done runs before each login and statement, and returns true to end the
	// workload. So its length does not depend on time.
	done func() bool
	end  context.CancelFunc
	seen map[string]int // statements of each account in the workload
	// before runs ahead of each statement. An error is the result of the
	// statement, and skip makes it succeed without doing anything.
	before func(query string) (skip bool, err error)
}

func (db *fakeDatabase) environment() environment {
	return environment{db.connector, func(ctx context.Context, _ time.Duration) (context.Context, context.CancelFunc) {
		db.Lock()
		defer db.Unlock()
		ctx, db.end = context.WithCancel(ctx)
		db.seen = make(map[string]int)
		return ctx, db.end
	}}
}

func (db *fakeDatabase) checkDoneLocked() {
	if db.end != nil && db.done() {
		db.end()
	}
}

// eachAccountUsed ends a workload in which every account had many statements.
// The hot session has one account, so others have used the rest.
func (db *fakeDatabase) eachAccountUsed() bool {
	for account := range 3 {
		if db.seen[fmt.Sprintf("scale%06d", account)] < 200 {
			return false
		}
	}
	return true
}

type fakeTable map[int64]string // row number -> c_str

type fakeConn struct {
	db      *fakeDatabase
	account string // empty for the sys account
}

func (db *fakeDatabase) connector(cfg *sqldriver.Config) (driver.Connector, error) {
	return fakeConnector{db, cfg}, nil
}

type fakeConnector struct {
	db  *fakeDatabase
	cfg *sqldriver.Config
}

func (c fakeConnector) Driver() driver.Driver { return nil }

func (c fakeConnector) Connect(ctx context.Context) (driver.Conn, error) {
	c.db.Lock()
	defer c.db.Unlock()
	c.db.logins++
	c.db.checkDoneLocked()
	account, user, ok := strings.Cut(c.cfg.User, ":")
	if !ok {
		account = ""
	} else if user != "admin" || c.cfg.Passwd != adminPassword || c.db.accounts[account] == nil {
		return nil, fmt.Errorf("access denied for %s", c.cfg.User)
	}
	return &fakeConn{c.db, account}, ctx.Err()
}

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (c *fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }
func (c *fakeConn) Close() error                        { return nil }

var (
	fakeStatement = regexp.MustCompile(`^(create account if not exists|create database if not exists|create table if not exists|insert into|update|delete from|show tables from|select .* from) (\S+)`)
	fakeRow       = regexp.MustCompile(`\((\d+),'a\d+',.*?'(str\d+)'`)
	fakeKey       = regexp.MustCompile(` where k\d = '?[ab]?(\d+)`)
	fakeString    = regexp.MustCompile(`c_str = '(\w+)'`)
)

// run returns the affected rows, or the values that a query returns.
func (c *fakeConn) run(query string) (affected int64, values []driver.Value, err error) {
	c.db.Lock()
	defer c.db.Unlock()
	if c.db.end != nil {
		c.db.seen[c.account]++
		c.db.checkDoneLocked()
	}
	if c.db.before != nil {
		if skip, err := c.db.before(query); skip || err != nil {
			return 1, []driver.Value{int64(1)}, err
		}
	}
	m := fakeStatement.FindStringSubmatch(query)
	if m == nil {
		return 0, nil, fmt.Errorf("unexpected statement %q", query)
	}
	tables := c.db.accounts[c.account]
	switch m[1] {
	case "create account if not exists":
		if c.db.accounts[m[2]] == nil {
			c.db.accounts[m[2]] = make(map[string]fakeTable)
		}
		return 0, nil, nil
	case "create database if not exists":
		return 0, nil, nil
	case "create table if not exists":
		if tables[m[2]] == nil {
			tables[m[2]] = make(fakeTable)
		}
		return 0, nil, nil
	case "show tables from":
		for name := range tables {
			if table, ok := strings.CutPrefix(name, m[2]+"."); ok {
				values = append(values, table)
			}
		}
		return 0, values, nil
	}
	table := tables[m[2]]
	if table == nil {
		return 0, nil, fmt.Errorf("no such table %s", m[2])
	}
	if m[1] == "insert into" {
		for _, row := range fakeRow.FindAllStringSubmatch(query, -1) {
			n, _ := strconv.ParseInt(row[1], 10, 64)
			if _, ok := table[n]; ok {
				return 0, nil, fmt.Errorf("duplicate entry %d", n)
			}
			table[n] = row[2]
			affected++
		}
		return affected, nil, nil
	}
	key := int64(-1)
	if k := fakeKey.FindStringSubmatch(query); k != nil {
		key, _ = strconv.ParseInt(k[1], 10, 64)
	}
	_, found := table[key]
	if found {
		affected = 1
	}
	switch {
	case m[1] == "update":
		if found {
			table[key] = fakeString.FindStringSubmatch(query)[1]
		}
		return affected, nil, nil
	case m[1] == "delete from":
		delete(table, key)
		return affected, nil, nil
	case strings.HasPrefix(query, "select k1"):
		for n, s := range table {
			if s == fakeString.FindStringSubmatch(query)[1] {
				values = append(values, n)
			}
		}
		return 0, values, nil
	case key < 0:
		return 0, []driver.Value{int64(len(table))}, nil
	default:
		return 0, []driver.Value{affected}, nil
	}
}

func (c *fakeConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	affected, _, err := c.run(query)
	return driver.RowsAffected(affected), err
}

func (c *fakeConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	_, values, err := c.run(query)
	if err != nil {
		return nil, err
	}
	return &fakeRows{values}, nil
}

type fakeRows struct{ values []driver.Value }

func (r *fakeRows) Columns() []string { return []string{"v"} }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}
	dest[0], r.values = r.values[0], r.values[1:]
	return nil
}

func (db *fakeDatabase) command(name string, extra ...string) error {
	return run(append([]string{name, "-accounts", "3", "-databases", "2", "-tables", "5", "-rows", "4", "-sessions", "4",
		"-hot-sessions", "1", "-rounds", "2",
		"-max-first-query-p99", "0", "-max-cold-open-p50", "0", "-max-cold-open-p99", "0"}, extra...), db.environment())
}

func newFakeDatabase() *fakeDatabase {
	db := &fakeDatabase{accounts: map[string]map[string]fakeTable{"": nil}}
	db.done = db.eachAccountUsed
	return db
}

func (db *fakeDatabase) requireSeedsOnly(t *testing.T) {
	t.Helper()
	require.Len(t, db.accounts, 1+3)
	for account := range 3 {
		tables := db.accounts[fmt.Sprintf("scale%06d", account)]
		require.Len(t, tables, 2*5)
		for name, rows := range tables {
			require.Equal(t, fakeTable{0: "str0", 1: "str1", 2: "str2", 3: "str3"}, rows, name)
		}
	}
}

func TestCreateAndRun(t *testing.T) {
	db := newFakeDatabase()
	require.NoError(t, db.command("create"))
	db.requireSeedsOnly(t)

	// An interrupted create is completed: here a table without rows and a
	// missing one. Conflicts are retried.
	tables := db.accounts["scale000001"]
	clear(tables["db001.t00003"])
	delete(tables, "db001.t00004")
	conflicts, creates := 0, 0
	db.before = func(query string) (bool, error) {
		if strings.HasPrefix(query, "create table") {
			creates++
		}
		if strings.HasPrefix(query, "insert") && conflicts < 2 {
			conflicts++
			return false, errors.New("txn need retry in rc mode")
		}
		return false, nil
	}
	require.NoError(t, db.command("create"))
	require.Equal(t, 2, conflicts)
	require.Equal(t, 1, creates)
	db.requireSeedsOnly(t)

	db.before = nil
	require.NoError(t, db.command("run", "-think", "1us", "-slow", "1ns"))
}

func TestSomeTablesHaveNoRows(t *testing.T) {
	db := newFakeDatabase()
	require.NoError(t, db.command("create", "-filled-tables", "2"))
	require.Len(t, db.accounts["scale000001"], 2*5)
	for name, rows := range db.accounts["scale000001"] {
		filled := strings.HasSuffix(name, ".t00000") || strings.HasSuffix(name, ".t00001")
		require.Equal(t, filled, len(rows) == 4, name)
	}
	require.NoError(t, db.command("run", "-filled-tables", "2"))
	// The run must expect the same.
	require.ErrorContains(t, db.command("run"), "operations failed")
}

func TestCreateFails(t *testing.T) {
	db := newFakeDatabase()
	broken := errors.New("broken")
	for _, prefix := range []string{"create account", "create database", "show tables", "create table", "insert"} {
		db.before = func(query string) (bool, error) {
			if strings.HasPrefix(query, prefix) {
				return false, broken
			}
			return false, nil
		}
		require.ErrorIs(t, db.command("create"), broken, prefix)
	}
}

// The tool must notice each statement that is wrong or lost.
func TestRunNoticesWrongResults(t *testing.T) {
	for _, test := range []struct {
		prefix string
		lost   bool
	}{
		{"select count", false}, {"select k1", false}, {"insert", false}, {"update", false}, {"delete", false},
		{"select k1", true}, {"insert", true}, {"update", true},
	} {
		t.Run(fmt.Sprint(test.prefix, test.lost), func(t *testing.T) {
			t.Parallel()
			db := newFakeDatabase()
			require.NoError(t, db.command("create"))
			db.before = func(query string) (bool, error) {
				if !strings.HasPrefix(query, test.prefix) {
					return false, nil
				}
				if test.lost {
					return true, nil
				}
				return false, errors.New("broken")
			}
			// The only session logs in again after it has recorded a failure, or
			// after a complete visit that had none.
			logins := db.logins
			db.done = func() bool { return db.logins >= logins+2 }
			require.ErrorContains(t, db.command("run", "-sessions", "1", "-hot-sessions", "0"), "operations failed")
		})
	}
}

func TestArguments(t *testing.T) {
	db := newFakeDatabase()
	require.ErrorContains(t, run(nil, db.environment()), "usage")
	require.ErrorContains(t, db.command("drop"), "usage")
	require.NoError(t, db.command("run", "-h"))
	for _, args := range [][]string{{"-indexes", "3"}, {"-accounts", "0"}, {"-filled-tables", "6"}, {"-think", "-1s"}, {"-no-such-flag"}, {"extra"}, {"-process", "cn"}} {
		require.Error(t, db.command("run", args...), args)
	}
	require.Zero(t, db.logins)
}

func TestParallelStopsAtTheFirstError(t *testing.T) {
	broken := errors.New("broken")
	units := 0
	err := parallel(t.Context(), 1, 100, "units", func(ctx context.Context, _ int, next func() (int, bool)) error {
		for unit, ok := next(); ok; unit, ok = next() {
			units++
			if unit == 3 {
				return broken
			}
		}
		return nil
	})
	require.ErrorIs(t, err, broken)
	require.Equal(t, 4, units)
}
