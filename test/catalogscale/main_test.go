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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	sqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
)

func TestHistogramQuantiles(t *testing.T) {
	var a, b histogram
	for i := 1; i <= 1000; i++ {
		h := &a
		if i%2 == 0 {
			h = &b
		}
		h.add(time.Duration(i) * time.Millisecond)
	}
	a.merge(&b)
	require.EqualValues(t, 1000, a.count)
	require.InEpsilon(t, 500*time.Millisecond, a.quantile(0.5), 0.03)
	require.InEpsilon(t, 990*time.Millisecond, a.quantile(0.99), 0.03)
	require.Equal(t, time.Second, a.quantile(1))
	require.Zero(t, new(histogram).quantile(0.5))
}

func TestStatementsParse(t *testing.T) {
	for table := range len(primaryKeys) {
		ref := tableRef{table: table}
		for _, query := range []string{ref.createSQL(0), ref.createSQL(2), ref.insertSQL(5, 3), "select k1 from " + ref.String() + " where " + ref.where(7)} {
			_, err := mysql.ParseOne(context.Background(), query, 1)
			require.NoError(t, err, query)
		}
	}
}

func TestCheckLimits(t *testing.T) {
	var stats [stepCount]histogram
	l := limits{firstQuery: 500 * time.Millisecond, coldP50: 10 * time.Millisecond, coldP99: 50 * time.Millisecond}
	require.ErrorContains(t, check(l, &stats, 0), "too short")
	stats[stepFirstQuery].add(100 * time.Millisecond)
	stats[stepColdSelect].add(25 * time.Millisecond)
	stats[stepSelectKey].add(20 * time.Millisecond)
	require.NoError(t, check(l, &stats, 0))
	require.ErrorContains(t, check(l, &stats, 2), "2 operations failed")
	stats[stepFirstQuery].add(600 * time.Millisecond)
	require.ErrorContains(t, check(l, &stats, 0), "connect + first query p99")
	stats[stepColdSelect] = histogram{}
	stats[stepColdSelect].add(100 * time.Millisecond)
	err := check(l, &stats, 0)
	require.ErrorContains(t, err, "cold open p50")
	require.ErrorContains(t, err, "cold open p99")
}

func TestProcessMemory(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/debug/pprof/heap") && r.URL.Query().Get("gc") == "1" {
			_, _ = w.Write([]byte("heap profile\n# runtime.MemStats\n# HeapAlloc = 1048576\n"))
		}
	}))
	defer server.Close()
	ps, err := parseProcesses("cn=" + server.URL + "/@1,bad=" + server.URL + "/none")
	require.NoError(t, err)
	require.Equal(t, "1", ps[0].pid)
	require.EqualValues(t, 1<<20, ps[0].sample(context.Background()).live)
	require.Error(t, ps[1].sample(context.Background()).err)
	_, err = parseProcesses("cn")
	require.Error(t, err)
}

func TestQueryIntNeedsOneRow(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	s := &session{db: db, conn: conn, timeout: time.Minute}
	rows := func(values ...int64) *sqlmock.Rows {
		r := sqlmock.NewRows([]string{"k"})
		for _, v := range values {
			r.AddRow(v)
		}
		return r
	}
	mock.ExpectQuery("select").WillReturnRows(rows(7))
	n, err := s.queryInt(t.Context(), "select")
	require.NoError(t, err)
	require.EqualValues(t, 7, n)
	for _, values := range [][]int64{nil, {7, 7}} {
		mock.ExpectQuery("select").WillReturnRows(rows(values...))
		_, err = s.queryInt(t.Context(), "select")
		require.ErrorContains(t, err, "rows, want 1")
	}
	require.EqualValues(t, 3, s.done, "all three statements succeeded on the server")
	broken := errors.New("broken")
	mock.ExpectQuery("select").WillReturnRows(rows(7, 8).RowError(1, broken))
	_, err = s.queryInt(t.Context(), "select")
	require.ErrorIs(t, err, broken)
	require.EqualValues(t, 3, s.done)
}

func TestErrorsAtTheEndOfTheRun(t *testing.T) {
	stopped := []error{context.DeadlineExceeded, context.Canceled, driver.ErrBadConn, sqldriver.ErrInvalidConn}
	for _, err := range stopped {
		run, end := context.WithCancel(t.Context())
		_, finish := operation(run, time.Minute)
		end()
		require.ErrorIs(t, finish(fmt.Errorf("connect: %w", err)), errRunOver)

		// The operation fails, and the run ends before anyone looks at the error.
		run, end = context.WithCancel(t.Context())
		_, finish = operation(run, time.Minute)
		failure := finish(err)
		end()
		require.ErrorIs(t, failure, err)
		require.NotErrorIs(t, failure, errRunOver)
	}
	run, end := context.WithCancel(t.Context())
	_, finish := operation(run, time.Minute)
	end()
	for _, err := range []error{errors.New("got 2, want 1"), &sqldriver.MySQLError{Number: 1146}} {
		require.Equal(t, err, finish(err), "the server answered, so the answer counts")
	}
	require.NoError(t, finish(nil))
}

// An operation that times out is a failure, even if the run ends before anyone
// looks at the error.
func TestTimeoutBeforeTheEndOfTheRun(t *testing.T) {
	run, end := context.WithCancel(t.Context())
	op, finish := operation(run, 0)
	<-op.Done()
	end()
	err := finish(op.Err())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, errRunOver)
}

func TestPassIsTheLastWord(t *testing.T) {
	interrupted, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		ctx   context.Context
		check error
		pass  bool
	}{
		{t.Context(), nil, true},
		{t.Context(), errors.New("too slow"), false},
		{interrupted, nil, false},
		{interrupted, errors.New("too slow"), false},
	} {
		var out strings.Builder
		err := conclude(&out, test.ctx, time.Second, test.check)
		require.Equal(t, test.pass, err == nil)
		require.Equal(t, test.pass, strings.Contains(out.String(), "PASS"))
		if test.check != nil {
			require.ErrorIs(t, err, test.check)
		}
	}
}

func TestInterruptedRunFails(t *testing.T) {
	c := &config{environment: realEnvironment, accounts: 1, databases: 1, tables: 1, sessions: 1, tablesPerVisit: 1, rounds: 1,
		addrs: []string{"127.0.0.1:1"}, duration: time.Minute, timeout: time.Second}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorContains(t, runWorkload(ctx, c), "interrupted")
	c.duration = time.Nanosecond
	require.NotContains(t, runWorkload(t.Context(), c).Error(), "interrupted")
}
