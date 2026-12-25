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

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

type workerControl struct{ gate, events *os.File }

func (c *workerControl) close() { _ = c.gate.Close(); _ = c.events.Close() }
func (c *workerControl) barrier(event string) error {
	if c == nil {
		return nil
	}
	if _, err := fmt.Fprintln(c.events, event); err != nil {
		return err
	}
	var b [1]byte
	_, err := io.ReadFull(c.gate, b[:])
	if err != nil {
		return err
	}
	if b[0] != 'g' {
		return errors.New("invalid controller gate")
	}
	return nil
}

func (c *workerControl) step(start bool, stream, query int, deadline int64) error {
	if c == nil {
		return nil
	}
	state := "end"
	if start {
		state = "start"
	}
	_, err := fmt.Fprintf(c.events, "%s %d %d %d\n", state, stream, query, deadline)
	return err
}

type waveClock struct {
	mu          sync.Mutex
	first, last time.Time
}

func (w *waveClock) start(t time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.first.IsZero() || t.Before(w.first) {
		w.first = t
	}
}
func (w *waveClock) finish(t time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if t.After(w.last) {
		w.last = t
	}
}
func (w *waveClock) elapsed() int64 {
	if w.first.IsZero() || w.last.IsZero() {
		return 0
	}
	return w.last.Sub(w.first).Nanoseconds()
}

func queryPermutation(queries []int, stream int, seed uint64) []int {
	out := slices.Clone(queries)
	if stream > 0 {
		rng := rand.New(rand.NewPCG(seed, uint64(stream)))
		rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	}
	return out
}

func runQueryStreams(ctx context.Context, db *sql.DB, first *sql.Conn, r WorkerRequest, d Dataset, control *workerControl, evidence *runtimeEvidence) (out []QueryReceipt, waveNS int64, retErr error) {
	seen := map[int]bool{}
	for _, n := range r.Queries {
		if n < 1 || n > 22 || seen[n] {
			return nil, 0, errors.New("invalid or duplicate query selection")
		}
		seen[n] = true
	}
	conns := []*sql.Conn{first}
	for i := 1; i < r.Clients; i++ {
		conn, err := configureConn(ctx, db, r.Engine)
		if err != nil {
			return nil, 0, err
		}
		defer func() { retErr = errors.Join(retErr, conn.Close()) }()
		conns = append(conns, conn)
	}
	if r.Warmup {
		warmQueries := allQueries()
		if r.WarmupSelected {
			warmQueries = r.Queries
		}
		for _, n := range slices.Repeat(warmQueries, max(r.WarmupPasses, 1)) {
			q := d.Queries[n-1].rendered(fmt.Sprintf("warm_%d_%d", os.Getpid(), n))
			path := filepath.Join(r.OutputRoot, fmt.Sprintf("warm-q%02d.rows", n))
			// The first pass may read all data from storage, so the scored
			// deadlines, which come from warm runs, do not apply.
			deadline := r.QueryDeadlineNS
			qctx, cancel := context.WithTimeoutCause(ctx, time.Duration(deadline), errors.New("warmup deadline"))
			if err := control.step(true, 0, n, deadline); err != nil {
				cancel()
				return nil, 0, err
			}
			_, err := executeUnitClock(qctx, first, q, path, captureDisk, r.discardFor(), nil, nil)
			cancel()
			err = errors.Join(err, control.step(false, 0, n, 0))
			if err != nil {
				return nil, 0, fmt.Errorf("warmup: %w", err)
			}
			if r.DiscardResults {
				continue
			}
			if err := os.Remove(path); err != nil {
				return nil, 0, err
			}
		}
	}
	if err := configureNativeProfile(ctx, first, r); err != nil {
		return nil, 0, err
	}
	finishProfile, err := workerProfileStart(r)
	if err != nil {
		return nil, 0, err
	}
	defer func() { retErr = errors.Join(retErr, finishProfile()) }()
	if r.Profile != nil && (r.Profile.Kind == "alloc" || r.Profile.Kind == "wait") {
		if err := goProfileSnapshot(r.OutputRoot, "before", r.Profile.Kind); err != nil {
			return nil, 0, err
		}
	}
	if evidence != nil {
		evidence.before = runtimeSnapshot()
	}
	if err := control.barrier("ready"); err != nil {
		return nil, 0, err
	}
	streamsCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	type streamResult struct {
		stream  int
		queries []QueryReceipt
		err     error
	}
	results := make(chan streamResult, r.Clients)
	start := make(chan struct{})
	clock := &waveClock{}
	for stream, conn := range conns {
		go func() {
			result := streamResult{stream: stream}
			defer func() { results <- result }()
			<-start
			for rep := 0; rep < r.Repetitions; rep++ {
				for _, n := range queryPermutation(r.Queries, stream, r.Seed) {
					q := d.Queries[n-1].rendered(fmt.Sprintf("%d_%d_%d_%d", os.Getpid(), stream, rep, n))
					var native *nativeProfile
					if r.Profile != nil && r.Profile.Kind == "operator" {
						native = &nativeProfile{engine: r.Engine.Name, root: r.OutputRoot, prefix: fmt.Sprintf("native-q%02d-s%d-r%d", n, stream, rep), selectIndex: q.ResultStatement, plainSelect: q.Statements[q.ResultStatement]}
						if r.Engine.Name == "mo" {
							q.Statements[q.ResultStatement] = "EXPLAIN ANALYZE " + q.Statements[q.ResultStatement]
							q.Columns = []Column{{Kind: "text"}}
						}
					}
					if r.Unlimited && q.Limit > 0 {
						q.Statements[q.ResultStatement] = strings.TrimSuffix(q.Statements[q.ResultStatement], fmt.Sprintf(" LIMIT %d", q.Limit))
						q.Limit = 0
					}
					deadline := r.QueryDeadlineNS
					if limit := r.DeadlinesNS[n]; limit > 0 {
						deadline = limit
					}
					qctx, qcancel := context.WithTimeoutCause(streamsCtx, time.Duration(deadline), fmt.Errorf("query Q%d deadline", n))
					if err := control.step(true, stream, n, deadline); err != nil {
						qcancel()
						result.err = err
						cancel(err)
						return
					}
					path := filepath.Join(r.OutputRoot, fmt.Sprintf("q%02d-s%02d-%04d.rows", n, stream, rep))
					cap, err := executeUnitClock(qctx, conn, q, path, captureDisk, r.discardFor(), clock, native)
					qcancel()
					err = errors.Join(err, control.step(false, stream, n, 0))
					receipt := QueryReceipt{Query: n, Repetition: rep, Stream: stream, Capture: cap}
					if err == nil && r.Reference {
						err = qualifyReference(r.DatasetRoot, d, q, r.OutputRoot, cap)
						receipt.Reference = "pass"
						if err != nil {
							receipt.Reference = "failed"
						}
					}
					if err != nil {
						receipt.Error = err.Error()
					}
					result.queries = append(result.queries, receipt)
					if err != nil {
						result.err = err
						cancel(err)
						return
					}
				}
			}
		}()
	}
	close(start)
	ordered := make([]streamResult, r.Clients)
	for range r.Clients {
		res := <-results
		ordered[res.stream] = res
		retErr = errors.Join(retErr, res.err)
	}
	waveNS = clock.elapsed()
	for _, res := range ordered {
		out = append(out, res.queries...)
	}
	if evidence != nil {
		evidence.after = runtimeSnapshot()
	}
	retErr = errors.Join(retErr, control.barrier("done"))
	if r.Profile != nil && (r.Profile.Kind == "alloc" || r.Profile.Kind == "wait") {
		retErr = errors.Join(retErr, goProfileSnapshot(r.OutputRoot, "after", r.Profile.Kind))
	}
	return out, waveNS, retErr
}

// runDelivered times plain queries, whose rows MO encodes and sends and the worker
// drops unread: one unscored pass, then as many passes as the scored window had.
func runDelivered(ctx context.Context, conn *sql.Conn, r WorkerRequest, d Dataset) (out []QueryReceipt, err error) {
	for _, n := range r.DeliveredQueries {
		for rep := -1; rep < r.Repetitions; rep++ {
			q := d.Queries[n-1].rendered(fmt.Sprintf("delivered_%d_%d_%d", os.Getpid(), n, rep+1))
			qctx, cancel := context.WithTimeoutCause(ctx, time.Duration(r.QueryDeadlineNS), fmt.Errorf("delivered Q%d deadline", n))
			got, err := executeUnitClock(qctx, conn, q, "", 0, "delivered", nil, nil)
			cancel()
			if err != nil {
				return out, fmt.Errorf("delivered Q%d: %w", n, err)
			}
			if rep >= 0 {
				out = append(out, QueryReceipt{Query: n, Repetition: rep, Capture: got})
			}
		}
	}
	return out, nil
}

// replacePause lets a burst of background work end before a run is repeated.
func (r WorkerRequest) replacePause() time.Duration {
	if r.Engine.Name == "mo" {
		return time.Second
	}
	return 10 * time.Millisecond
}

// maxReplacedRuns bounds, per query, the warm runs repeated for reading storage.
const maxReplacedRuns = 10

// runConsecutive runs each query r.Repetitions+1 times in a row. The first run
// finds no plan or result of the query in the engine and may read storage.
func runConsecutive(ctx context.Context, conn *sql.Conn, r WorkerRequest, d Dataset, control *workerControl, usage func() (read, write uint64, err error), out *WorkerReceipt) error {
	if r.Clients > 1 || r.Warmup || r.Profile != nil || r.Reference || r.Unlimited || !r.DiscardResults {
		return errors.New("consecutive runs need one client, discarded results and no warm-up or diagnostics")
	}
	if err := control.barrier("ready"); err != nil {
		return err
	}
	clock := &waveClock{}
	for _, n := range r.Queries {
		clean, replaced := 0, 0
		for run := 0; clean < r.Repetitions; run++ {
			q := d.Queries[n-1].rendered(fmt.Sprintf("%d_%d_%d", os.Getpid(), n, run))
			if err := control.step(true, 0, n, r.QueryDeadlineNS); err != nil {
				return err
			}
			read, write, err := usage()
			if err != nil {
				return err
			}
			qctx, cancel := context.WithTimeoutCause(ctx, time.Duration(r.QueryDeadlineNS), fmt.Errorf("query Q%d deadline", n))
			got, err := executeUnitClock(qctx, conn, q, "", 0, r.Engine.Name, clock, nil)
			cancel()
			if err != nil {
				return fmt.Errorf("Q%d run %d: %w", n, run+1, err)
			}
			readAfter, writeAfter, err := usage()
			if err == nil && (readAfter < read || writeAfter < write) {
				err = errors.New("a process left the application during a run")
			}
			if err = errors.Join(err, control.step(false, 0, n, 0)); err != nil {
				return err
			}
			receipt := QueryReceipt{Query: n, Repetition: clean, Capture: got, ReadBytes: readAfter - read, WriteBytes: writeAfter - write}
			switch {
			case run == 0:
				out.First = append(out.First, receipt)
			case r.RequireNoReads && receipt.ReadBytes > 0:
				out.Replaced = append(out.Replaced, receipt)
				if replaced++; replaced > maxReplacedRuns {
					return fmt.Errorf("Q%d: %d warm runs read from storage", n, replaced)
				}
				// MO starts short jobs of its own some seconds after startup.
				select {
				case <-time.After(r.replacePause()):
				case <-ctx.Done():
					return context.Cause(ctx)
				}
			default:
				out.Queries = append(out.Queries, receipt)
				clean++
			}
		}
	}
	out.WaveNS = clock.elapsed()
	return control.barrier("done")
}
