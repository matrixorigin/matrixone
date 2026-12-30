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

// catalogscale is the acceptance test for clusters with a very large catalog.
// See README.md.
package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

type config struct {
	addrs       []string
	sysUser     string
	sysPassword string
	prefix      string

	accounts, databases, tables, indexes, rows int
	// Only the first filled tables of each database have rows.
	filled int

	sessions       int
	hotSessions    int
	tablesPerVisit int
	rounds         int
	duration       time.Duration
	think          time.Duration
	slow           time.Duration
	timeout        time.Duration
	seed           uint64

	processes []process
	limits    limits

	environment
}

// environment is what a test replaces.
type environment struct {
	connector func(*mysql.Config) (driver.Connector, error)
	// limitRun returns the context of a workload with this duration.
	limitRun func(context.Context, time.Duration) (context.Context, context.CancelFunc)
}

var realEnvironment = environment{mysql.NewConnector, context.WithTimeout}

// printf writes a line of the report.
func printf(format string, args ...any) {
	fmt.Fprintf(os.Stdout, format, args...)
}

func main() {
	if err := run(os.Args[1:], realEnvironment); err != nil {
		fmt.Fprintln(os.Stderr, "catalogscale:", err)
		os.Exit(1)
	}
}

func run(args []string, env environment) error {
	if len(args) == 0 || (args[0] != "create" && args[0] != "run") {
		return fmt.Errorf("usage: catalogscale create|run [flags]")
	}
	cfg := config{environment: env}
	var addrs, processes string
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.StringVar(&addrs, "addr", "127.0.0.1:6001", "comma-separated SQL addresses; sessions are spread over them")
	fs.StringVar(&cfg.sysUser, "sys-user", "dump", "user of the sys account, used to create accounts")
	fs.StringVar(&cfg.sysPassword, "sys-password", "111", "password of -sys-user")
	fs.StringVar(&cfg.prefix, "prefix", "scale", "prefix of account names")
	fs.IntVar(&cfg.accounts, "accounts", 10000, "number of accounts")
	fs.IntVar(&cfg.databases, "databases", 10, "databases per account")
	fs.IntVar(&cfg.tables, "tables", 100, "tables per database")
	fs.IntVar(&cfg.indexes, "indexes", 2, "secondary indexes per table: 0, 1 or 2")
	fs.IntVar(&cfg.rows, "rows", 10, "rows inserted into each table by create")
	fs.IntVar(&cfg.filled, "filled-tables", 0, "tables per database that get rows; 0 means all. Every second table that a session uses is one of them")
	fs.IntVar(&cfg.sessions, "sessions", 1000, "concurrent sessions (create: concurrent DDL sessions)")
	fs.IntVar(&cfg.hotSessions, "hot-sessions", 0, "extra sessions that stay on one set of tables, to measure isolation")
	fs.IntVar(&cfg.tablesPerVisit, "visit-tables", 5, "tables used before a session moves to another account")
	fs.IntVar(&cfg.rounds, "rounds", 10, "insert/select/update/select/delete rounds per table")
	fs.DurationVar(&cfg.duration, "duration", 10*time.Minute, "how long to run")
	fs.DurationVar(&cfg.think, "think", 0, "average pause of a session before each statement; without one, many sessions measure the queue for the CPUs")
	fs.DurationVar(&cfg.slow, "slow", 0, "print each statement that takes longer, with the time when it ended; 0 disables")
	fs.DurationVar(&cfg.timeout, "timeout", time.Minute, "timeout of one statement")
	fs.Uint64Var(&cfg.seed, "seed", 1, "random seed")
	fs.StringVar(&processes, "process", "", "comma-separated name=debug-http-url[@pid] of the servers to sample memory from")
	fs.DurationVar(&cfg.limits.firstQuery, "max-first-query-p99", 500*time.Millisecond, "limit for connect plus first query; 0 disables")
	fs.DurationVar(&cfg.limits.coldP50, "max-cold-open-p50", 10*time.Millisecond, "limit for the time a cold open adds at p50; 0 disables")
	fs.DurationVar(&cfg.limits.coldP99, "max-cold-open-p99", 50*time.Millisecond, "limit for the time a cold open adds at p99; 0 disables")
	if err := fs.Parse(args[1:]); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if cfg.accounts < 1 || cfg.databases < 1 || cfg.tables < 1 || cfg.sessions < 1 ||
		cfg.tablesPerVisit < 1 || cfg.rounds < 1 || cfg.rows < 0 || cfg.think < 0 || cfg.filled < 0 || cfg.filled > cfg.tables || cfg.indexes < 0 || cfg.indexes > 2 {
		return fmt.Errorf("invalid size")
	}
	if cfg.filled == 0 {
		cfg.filled = cfg.tables
	}
	cfg.addrs = strings.Split(addrs, ",")
	var err error
	if cfg.processes, err = parseProcesses(processes); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if args[0] == "create" {
		return create(ctx, &cfg)
	}
	return runWorkload(ctx, &cfg)
}
