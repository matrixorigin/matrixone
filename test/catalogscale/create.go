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
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
)

const adminPassword = "111"

// connect opens one new connection. It does not use a pool, so the caller can
// measure connection time.
func (c *config) connect(ctx context.Context, user, password string, seq int) (*session, error) {
	mc := mysql.NewConfig()
	mc.User, mc.Passwd = user, password
	mc.Net, mc.Addr = "tcp", c.addrs[seq%len(c.addrs)]
	connector, err := c.connector(mc)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	ctx, finish := operation(ctx, c.timeout)
	conn, err := db.Conn(ctx)
	if err = finish(err); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &session{db: db, conn: conn, timeout: c.timeout}, nil
}

func (c *config) connectAccount(ctx context.Context, account, seq int) (*session, error) {
	return c.connect(ctx, c.accountName(account)+":admin", adminPassword, seq)
}

var (
	errOperationTimeout = errors.New("the operation took too long")
	errRunOver          = errors.New("the run is over")
)

// operation returns the context for one connect or statement. The caller passes
// the error of the operation to finish, which marks it with errRunOver if the
// end of the run, and not the timeout, stopped the operation. This is decided
// here, because later the run may have ended after an unrelated failure.
func operation(ctx context.Context, timeout time.Duration) (_ context.Context, finish func(error) error) {
	ctx, cancel := context.WithTimeoutCause(ctx, timeout, errOperationTimeout)
	return ctx, func(err error) error {
		defer cancel()
		cause := context.Cause(ctx)
		if cause == nil || cause == errOperationTimeout {
			return err
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, driver.ErrBadConn) || errors.Is(err, mysql.ErrInvalidConn) {
			return fmt.Errorf("%w: %w", errRunOver, err)
		}
		return err
	}
}

type session struct {
	db      *sql.DB
	conn    *sql.Conn
	timeout time.Duration
	done    uint64 // statements that succeeded
}

func (s *session) close() {
	_ = s.conn.Close()
	_ = s.db.Close()
}

func (s *session) exec(ctx context.Context, query string) (int64, error) {
	ctx, finish := operation(ctx, s.timeout)
	res, err := s.conn.ExecContext(ctx, query)
	if err = finish(err); err != nil {
		return 0, err
	}
	s.done++
	return res.RowsAffected()
}

// queryInt runs a query that must return exactly one row with one integer.
func (s *session) queryInt(ctx context.Context, query string) (n int64, err error) {
	ctx, finish := operation(ctx, s.timeout)
	defer func() { err = finish(err) }()
	rows, err := s.conn.QueryContext(ctx, query)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	count := 0
	for ; rows.Next(); count++ {
		if err = rows.Scan(&n); err != nil {
			return 0, err
		}
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	s.done++
	if count != 1 {
		return 0, fmt.Errorf("got %d rows, want 1", count)
	}
	return n, nil
}

// create builds the accounts, databases and tables. It skips what exists, so an
// interrupted run can be repeated.
func create(ctx context.Context, c *config) error {
	total := int64(c.accounts) * int64(c.databases) * int64(c.tables)
	printf("creating %d accounts, %d tables, %d index tables\n", c.accounts, total, total*int64(c.indexes))
	before := sampleAll(ctx, c.processes)

	start := time.Now()
	err := parallel(ctx, c.sessions, c.accounts, "accounts", func(ctx context.Context, worker int, next func() (int, bool)) error {
		s, err := c.connect(ctx, c.sysUser, c.sysPassword, worker)
		if err != nil {
			return err
		}
		defer s.close()
		for account, ok := next(); ok; account, ok = next() {
			if err := retryDDL(ctx, s, fmt.Sprintf("create account if not exists %s admin_name 'admin' identified by '%s'",
				c.accountName(account), adminPassword)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	printf("accounts: %.1f/s\n", float64(c.accounts)/time.Since(start).Seconds())

	var created atomic.Int64
	start = time.Now()
	err = parallel(ctx, c.sessions, c.accounts*c.databases, "databases", func(ctx context.Context, worker int, next func() (int, bool)) error {
		for unit, ok := next(); ok; unit, ok = next() {
			n, err := c.createDatabase(ctx, unit/c.databases, unit%c.databases, worker)
			created.Add(n)
			if err != nil {
				return err
			}
		}
		return nil
	})
	elapsed := time.Since(start)
	printf("tables: %d created in %v, %.1f/s\n", created.Load(), elapsed.Round(time.Second), float64(created.Load())/elapsed.Seconds())
	if err != nil {
		return err
	}
	printMemory("memory before", before)
	printMemory("memory after", sampleAll(ctx, c.processes))
	return nil
}

// rowsOf returns the number of rows that create inserts into a table.
func (c *config) rowsOf(t tableRef) int {
	if t.table >= c.filled {
		return 0
	}
	return c.rows
}

func (c *config) createDatabase(ctx context.Context, account, database, worker int) (created int64, err error) {
	s, err := c.connectAccount(ctx, account, worker)
	if err != nil {
		return 0, err
	}
	defer s.close()
	if err = retryDDL(ctx, s, "create database if not exists "+databaseName(database)); err != nil {
		return 0, err
	}
	done, err := s.completeTables(ctx, databaseName(database))
	if err != nil {
		return 0, err
	}
	for table := range c.tables {
		t := tableRef{account, database, table}
		if done[tableName(table)] {
			// Rows follow the table in a separate statement, so the last table
			// of an interrupted run may lack them.
			if c.rowsOf(t) == 0 {
				continue
			}
			n, err := s.queryInt(ctx, fmt.Sprintf("select count(*) from %s", t))
			if err != nil {
				return created, err
			}
			if n > 0 {
				continue
			}
		} else {
			if err = retryDDL(ctx, s, t.createSQL(c.indexes)); err != nil {
				return created, err
			}
			created++
		}
		if rows := c.rowsOf(t); rows > 0 {
			if err = retryDDL(ctx, s, t.insertSQL(0, rows)); err != nil {
				return created, err
			}
		}
	}
	return created, nil
}

func (s *session) completeTables(ctx context.Context, database string) (map[string]bool, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	rows, err := s.conn.QueryContext(ctx, "show tables from "+database)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names[name] = true
	}
	return names, rows.Err()
}

// retryDDL retries the conflicts that concurrent DDL may report.
func retryDDL(ctx context.Context, s *session, query string) error {
	for attempt := 1; ; attempt++ {
		_, err := s.exec(ctx, query)
		if err == nil {
			return nil
		}
		msg := strings.ToLower(err.Error())
		if attempt == 10 || ctx.Err() != nil || !(strings.Contains(msg, "conflict") || strings.Contains(msg, "retry")) {
			return fmt.Errorf("%w; statement: %.120s", err, query)
		}
		time.Sleep(time.Duration(attempt*50+rand.IntN(50)) * time.Millisecond)
	}
}

// parallel runs body in several workers that take units from one counter, and
// prints progress. The first error stops all workers.
func parallel(ctx context.Context, workers, units int, what string, body func(context.Context, int, func() (int, bool)) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var taken atomic.Int64
	next := func() (int, bool) {
		if ctx.Err() != nil {
			return 0, false
		}
		n := int(taken.Add(1)) - 1
		return n, n < units
	}
	var wg sync.WaitGroup
	for worker := range min(workers, units) {
		wg.Go(func() {
			if err := body(ctx, worker, next); err != nil {
				cancel(err)
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	start := time.Now()
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return context.Cause(ctx)
		case <-ticker.C:
			n := min(taken.Load(), int64(units))
			printf("  %s: %d/%d, %.1f/s\n", what, n, units, float64(n)/time.Since(start).Seconds())
		}
	}
}
