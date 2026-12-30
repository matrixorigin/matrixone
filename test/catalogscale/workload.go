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
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"sync"
	"time"
)

type step int

// The first statement on a table is always the same point select as
// stepSelectKey, so the difference between the two is the cost of a cold open.
const (
	stepConnect    step = iota // TCP connect and login
	stepFirstQuery             // connect plus the first query, account not used before in this run
	stepColdSelect             // first statement on a table not used before in this run
	stepColdInsert             // first insert into that table; also opens its index tables
	stepSelectKey
	stepInsert
	stepUpdate
	stepSelectIndex
	stepDelete
	stepHotSelectKey // the same statements in -hot-sessions
	stepHotDML
	stepCount
)

var stepNames = [stepCount]string{
	"connect", "connect + first query, new account", "cold table: first select", "cold table: first insert",
	"warm select by key", "warm insert", "warm update", "warm select by index", "warm delete",
	"hot sessions: select by key", "hot sessions: DML",
}

type limits struct {
	firstQuery, coldP50, coldP99 time.Duration
}

// touched remembers what this run has used. Restart the servers before a run:
// a table that was used before the run is counted as cold.
type touched struct {
	sync.Mutex
	accounts map[int]bool
	tables   map[tableRef]bool
}

func (t *touched) account(a int) (first bool) {
	t.Lock()
	defer t.Unlock()
	first = !t.accounts[a]
	t.accounts[a] = true
	return
}

func (t *touched) table(ref tableRef) (first bool) {
	t.Lock()
	defer t.Unlock()
	first = !t.tables[ref]
	t.tables[ref] = true
	return
}

type worker struct {
	*config
	id      int
	rnd     *rand.Rand
	seen    *touched
	stats   [stepCount]histogram
	errors  int
	done    uint64 // statements that succeeded
	samples []string
	nextRow int64
}

func runWorkload(ctx context.Context, c *config) error {
	total := c.accounts * c.databases * c.tables
	printf("%d accounts, %d tables, %d sessions, %d hot sessions, %v\n", c.accounts, total, c.sessions, c.hotSessions, c.duration)
	before := sampleAll(ctx, c.processes)

	seen := &touched{accounts: make(map[int]bool), tables: make(map[tableRef]bool)}
	workers := make([]*worker, c.sessions+c.hotSessions)
	runCtx, cancel := c.limitRun(ctx, c.duration)
	defer cancel()
	peak := watchRSS(runCtx, c.processes)
	start := time.Now()
	var wg sync.WaitGroup
	for i := range workers {
		w := &worker{config: c, id: i, rnd: rand.New(rand.NewPCG(c.seed, uint64(i))), seen: seen,
			// Rows of different sessions never collide, nor do those of repeated runs.
			nextRow: time.Now().Unix()%1_000_000*100 + 1_000_000 + int64(i)*100_000_000}
		workers[i] = w
		wg.Go(func() { w.loop(runCtx, i >= c.sessions) })
	}
	wg.Wait()
	elapsed := time.Since(start)
	peaks := peak()

	var stats [stepCount]histogram
	failed := 0
	var statements uint64
	var samples []string
	for _, w := range workers {
		for i := range stats {
			stats[i].merge(&w.stats[i])
		}
		failed += w.errors
		statements += w.done
		if len(samples) < 10 {
			samples = append(samples, w.samples...)
		}
	}
	printf("\n%-36s %10s %10s %10s %10s %10s\n", "", "count", "p50", "p95", "p99", "max")
	for i := range stats {
		h := &stats[i]
		if h.count == 0 {
			continue
		}
		printf("%-36s %10d %10v %10v %10v %10v\n", stepNames[i], h.count,
			round(h.quantile(0.5)), round(h.quantile(0.95)), round(h.quantile(0.99)), round(h.max))
	}
	printf("\naccounts used: %d, tables used: %d, statements: %.0f/s, errors: %d\n",
		len(seen.accounts), len(seen.tables), float64(statements)/elapsed.Seconds(), failed)
	for _, s := range samples[:min(len(samples), 10)] {
		printf("  error: %s\n", s)
	}
	printMemory("memory before", before)
	printMemory("memory after", sampleAll(ctx, c.processes))
	for i, p := range c.processes {
		if peaks[i] > 0 {
			printf("  %-6s peak RSS %d MiB\n", p.name, peaks[i]>>20)
		}
	}
	return conclude(os.Stdout, ctx, elapsed, check(c.limits, &stats, failed))
}

// conclude prints PASS only if nothing speaks against it.
func conclude(out io.Writer, ctx context.Context, elapsed time.Duration, err error) error {
	if ctx.Err() != nil {
		err = errors.Join(fmt.Errorf("interrupted after %v", elapsed.Round(time.Second)), err)
	}
	if err == nil {
		fmt.Fprintln(out, "PASS")
	}
	return err
}

func check(l limits, stats *[stepCount]histogram, failed int) error {
	var errs []error
	if failed > 0 {
		errs = append(errs, fmt.Errorf("%d operations failed", failed))
	}
	verify := func(what string, got, limit time.Duration) {
		if limit > 0 && got > limit {
			errs = append(errs, fmt.Errorf("%s is %v, limit %v", what, round(got), limit))
		}
	}
	if stats[stepFirstQuery].count == 0 || stats[stepColdSelect].count == 0 || stats[stepSelectKey].count == 0 {
		return errors.Join(append(errs, errors.New("the run is too short to judge"))...)
	}
	added := func(q float64) time.Duration {
		return stats[stepColdSelect].quantile(q) - stats[stepSelectKey].quantile(q)
	}
	verify("connect + first query p99", stats[stepFirstQuery].quantile(0.99), l.firstQuery)
	verify("cold open p50", added(0.5), l.coldP50)
	verify("cold open p99", added(0.99), l.coldP99)
	printf("\ncold open adds %v at p50 and %v at p99\n", round(added(0.5)), round(added(0.99)))
	return errors.Join(errs...)
}

func (w *worker) loop(ctx context.Context, hot bool) {
	account := w.rnd.IntN(w.accounts)
	if w.think > 0 {
		// Users do not all log in at the same moment.
		w.sleep(ctx, time.Duration(w.rnd.Int64N(int64(w.think*time.Duration(1+w.rounds*5)))))
	}
	for ctx.Err() == nil {
		if err := w.visit(ctx, account, hot); err != nil && !errors.Is(err, errRunOver) {
			w.fail(fmt.Errorf("account %s: %w", w.accountName(account), err))
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
		if !hot {
			account = w.rnd.IntN(w.accounts)
		}
	}
}

func (w *worker) fail(err error) {
	w.errors++
	if len(w.samples) < 3 {
		w.samples = append(w.samples, err.Error())
	}
}

// visit connects to one account, works on a few of its tables, and disconnects.
func (w *worker) visit(ctx context.Context, account int, hot bool) error {
	newAccount := w.seen.account(account)
	start := time.Now()
	s, err := w.connectAccount(ctx, account, w.id)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() {
		w.done += s.done
		s.close()
	}()
	if !hot {
		w.record(stepConnect, time.Since(start))
	}
	for i := range w.tablesPerVisit {
		t := tableRef{account, w.rnd.IntN(w.databases), w.rnd.IntN(w.tables)}
		if i%2 == 1 {
			t.table = w.rnd.IntN(w.filled)
		}
		if hot {
			t.database, t.table = 0, i%w.tables
		}
		if i > 0 {
			w.pause(ctx)
		}
		cold := w.seen.table(t)
		begin := time.Now()
		if err := w.selectSeed(ctx, s, t); err != nil {
			return err
		}
		switch {
		case hot:
		case i == 0:
			// This query also pays for the new account and session.
			if newAccount {
				w.record(stepFirstQuery, time.Since(start))
			}
		case cold:
			w.record(stepColdSelect, time.Since(begin))
		}
		for round := range w.rounds {
			if err := w.round(ctx, s, t, cold && round == 0, hot); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *worker) record(kind step, d time.Duration) {
	w.stats[kind].add(d)
	if w.slow > 0 && d > w.slow {
		printf("  slow: %s session %d %s %v\n", time.Now().UTC().Format("15:04:05.000"), w.id, stepNames[kind], round(d))
	}
}

// pause waits between 0 and twice the think time.
func (w *worker) pause(ctx context.Context) {
	if w.think == 0 {
		return
	}
	w.sleep(ctx, time.Duration(w.rnd.Int64N(int64(2*w.think))))
}

func (w *worker) sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func (w *worker) selectSeed(ctx context.Context, s *session, t tableRef) error {
	n, err := s.queryInt(ctx, fmt.Sprintf("select count(c_int) from %s where %s", t, t.where(0)))
	if err == nil && n != int64(min(w.rowsOf(t), 1)) {
		err = fmt.Errorf("found %d rows", n)
	}
	if err != nil {
		return fmt.Errorf("select seed row from %s: %w", t, err)
	}
	return nil
}

// round inserts, reads, updates and deletes one row, and checks every result.
func (w *worker) round(ctx context.Context, s *session, t tableRef, cold, hot bool) error {
	n := w.nextRow
	w.nextRow++
	do := func(kind step, want int64, op func(context.Context, string) (int64, error), query string) error {
		w.pause(ctx)
		start := time.Now()
		got, err := op(ctx, query)
		if err == nil && got != want {
			err = fmt.Errorf("got %d, want %d", got, want)
		}
		if err != nil {
			return fmt.Errorf("%w; statement: %.160s", err, query)
		}
		if hot {
			if kind == stepSelectKey {
				kind = stepHotSelectKey
			} else {
				kind = stepHotDML
			}
		}
		w.record(kind, time.Since(start))
		return nil
	}
	insert := stepInsert
	if cold {
		insert = stepColdInsert
	}
	// c_int is an int, so keep the indexed value in its range.
	indexed := n % 2_000_000_000
	row := t.where(n)
	for _, op := range []struct {
		kind  step
		want  int64
		op    func(context.Context, string) (int64, error)
		query string
	}{
		{insert, 1, s.exec, fmt.Sprintf(`insert into %s values (%d,'a%d','b%d',%d,%d,1.5,2.25,'str%d',now(),'{"n":%d}')`, t, n, n, n, indexed, n, n, n)},
		{stepSelectKey, 1, s.queryInt, fmt.Sprintf("select count(c_int) from %s where %s", t, row)},
		{stepUpdate, 1, s.exec, fmt.Sprintf("update %s set c_str = 'upd%d', c_float = c_float + 1 where %s", t, n, row)},
		{stepSelectIndex, n, s.queryInt, fmt.Sprintf("select k1 from %s where c_str = 'upd%d'", t, n)},
		{stepDelete, 1, s.exec, fmt.Sprintf("delete from %s where %s", t, row)},
	} {
		if err := do(op.kind, op.want, op.op, op.query); err != nil {
			return err
		}
	}
	return nil
}
