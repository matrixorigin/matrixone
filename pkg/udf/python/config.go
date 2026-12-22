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

package python

import (
	"context"
	"strconv"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote"
)

type Config struct {
	UUID    string `toml:"uuid"`
	Address string `toml:"address"`
	Path    string `toml:"path"`
	Python  string `toml:"python"`

	// The worker's slot and pool settings; zero takes the worker's default.
	// HandlerSlots is H, the calls the worker runs at once (default: one per
	// CPU it may run on, at least 8). PoolChildren is P, the live handler
	// children, idle or not (default 2H). An idle child retires after
	// PoolIdleTime (default 60s), any child after PoolMaxAge (default 10m)
	// or PoolWorkBatches batches. PoolMemory bounds the children's resident
	// total (default a quarter of the worker's memory limit), ChildMemory
	// one child's (default 2 GiB). PoolPinnedPerAccount bounds the children
	// an account's execution groups may pin (default H/2).
	HandlerSlots         int           `toml:"handler-slots"`
	PoolChildren         int           `toml:"pool-children"`
	PoolIdleTime         time.Duration `toml:"pool-idle-time"`
	PoolMaxAge           time.Duration `toml:"pool-max-age"`
	PoolWorkBatches      int64         `toml:"pool-work-batches"`
	PoolMemory           int64         `toml:"pool-memory"`
	ChildMemory          int64         `toml:"child-memory"`
	PoolPinnedPerAccount int           `toml:"pool-pinned-per-account"`
}

func (c *Config) Validate() error {
	if c.Address == "" {
		return moerr.NewInternalError(context.Background(), "missing python udf address")
	}
	if c.Path == "" {
		return moerr.NewInternalError(context.Background(), "missing python udf path")
	}
	if c.HandlerSlots < 0 || c.PoolChildren < 0 || c.PoolIdleTime < 0 || c.PoolMaxAge < 0 ||
		c.PoolWorkBatches < 0 || c.PoolMemory < 0 || c.ChildMemory < 0 || c.PoolPinnedPerAccount < 0 {
		return moerr.NewInternalError(context.Background(), "invalid python udf worker pool setting: a value is negative")
	}
	if c.HandlerSlots > 0 && c.PoolChildren > 0 && c.PoolChildren < c.HandlerSlots {
		return moerr.NewInternalError(context.Background(), "invalid python udf worker pool setting: pool-children is below handler-slots")
	}
	return nil
}

// workerArgs are the worker's command-line flags for the settings c sets.
func (c *Config) workerArgs() []string {
	var args []string
	add := func(flag string, value string) { args = append(args, "--"+flag+"="+value) }
	if c.HandlerSlots > 0 {
		add("handler-slots", strconv.Itoa(c.HandlerSlots))
	}
	if c.PoolChildren > 0 {
		add("pool-children", strconv.Itoa(c.PoolChildren))
	}
	if c.PoolIdleTime > 0 {
		add("pool-idle-seconds", strconv.FormatFloat(c.PoolIdleTime.Seconds(), 'f', -1, 64))
	}
	if c.PoolMaxAge > 0 {
		add("pool-max-age-seconds", strconv.FormatFloat(c.PoolMaxAge.Seconds(), 'f', -1, 64))
	}
	if c.PoolWorkBatches > 0 {
		add("pool-work-batches", strconv.FormatInt(c.PoolWorkBatches, 10))
	}
	if c.PoolMemory > 0 {
		add("pool-memory", strconv.FormatInt(c.PoolMemory, 10))
	}
	if c.ChildMemory > 0 {
		add("child-memory", strconv.FormatInt(c.ChildMemory, 10))
	}
	if c.PoolPinnedPerAccount > 0 {
		add("pool-pinned-per-account", strconv.Itoa(c.PoolPinnedPerAccount))
	}
	return args
}

type ClientConfig struct {
	// Enabled is deliberately false by default.  The Python worker is an
	// unisolated development adapter until the production sandbox contract is
	// deployed, so a generic CN launch must never attach it implicitly.
	Enabled         bool   `toml:"enabled"`
	AllowUnisolated bool   `toml:"allow-unisolated"`
	ServerAddress   string `toml:"server-address"`
	MaxBatchBytes   int64  `toml:"max-batch-bytes"`
	MaxBatchRows    int64  `toml:"max-batch-rows"`
	// MaxInvocationRows bounds the rows retained by one physical invocation.
	// It is checked before OpenInvocation so a large request cannot reserve a
	// worker or run user code before the CN has accepted its result shape.
	MaxInvocationRows int64 `toml:"max-invocation-rows"`
	// MaxInvocationResultBytes bounds the retained MO result vector for one
	// invocation.  Arrow frames remain subject to MaxBatchBytes; this separate
	// limit prevents many individually valid batches from accumulating an
	// unbounded result in the remote client.
	MaxInvocationResultBytes int64 `toml:"max-invocation-result-bytes"`
	// MaxActiveInvocations is K: a CN refuses a new physical invocation when
	// all slots are in use. It deliberately does not queue, because queued
	// execution would retain the caller's input vectors and their allocation
	// accounts while waiting for a worker slot.
	// Zero follows the worker's advertised H.
	MaxActiveInvocations int           `toml:"max-active-invocations"`
	RequestTimeout       time.Duration `toml:"request-timeout"`
	// MaxInflightResultBytes bounds the result bytes the CN's running remote
	// calls hold together (default 2 GiB); a call that would exceed it waits
	// within its deadline. It caps max-invocation-result-bytes.
	MaxInflightResultBytes int64 `toml:"max-inflight-result-bytes"`
	// Terminal limits cover both active and retained completion tombstones.
	// They are reserved before an invocation is sent, so a long stream of
	// short calls cannot grow the deduplication ledger without bound.
	MaxTerminalEntries int           `toml:"max-terminal-entries"`
	MaxTerminalBytes   int64         `toml:"max-terminal-bytes"`
	TerminalRecordTTL  time.Duration `toml:"terminal-record-ttl"`
}

func (c *ClientConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	if !c.AllowUnisolated {
		return moerr.NewInternalError(context.Background(), "python udf requires explicit allow-unisolated until the sandbox is configured")
	}
	if c.ServerAddress == "" {
		return moerr.NewInternalError(context.Background(), "missing python udf address")
	}
	cfg := c.Remote()
	return cfg.Validate()
}

// Remote is the remote endpoint configuration of c.
func (c *ClientConfig) Remote() remote.Config {
	return remote.Config{
		ServerAddress:            c.ServerAddress,
		MaxBatchBytes:            c.MaxBatchBytes,
		MaxBatchRows:             c.MaxBatchRows,
		MaxInvocationRows:        c.MaxInvocationRows,
		MaxInvocationResultBytes: c.MaxInvocationResultBytes,
		MaxActiveInvocations:     c.MaxActiveInvocations,
		MaxInflightResultBytes:   c.MaxInflightResultBytes,
		RequestTimeout:           c.RequestTimeout,
		MaxTerminalEntries:       c.MaxTerminalEntries,
		MaxTerminalBytes:         c.MaxTerminalBytes,
		TerminalRecordTTL:        c.TerminalRecordTTL,
	}
}
