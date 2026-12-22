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

package remote

import (
	"context"
	"slices"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// maxHandlerTimeout is part of the client/server payload contract: a server
// rejects a handler timeout above one hour. Reject it while loading the
// configuration, so a runtime cannot look healthy and then fail every call.
const maxHandlerTimeout = time.Hour

const (
	DefaultMaxActiveInvocations     = 8
	DefaultMaxInvocationRows        = 1 << 20
	DefaultMaxInvocationResultBytes = 256 << 20
	DefaultMaxTerminalEntries       = 8192
	DefaultMaxTerminalBytes         = 8 << 20
	DefaultTerminalRecordTTL        = 10 * time.Minute
	DefaultRequestTimeout           = 30 * time.Second
	// DefaultMaxInflightResultBytes is K = 8 calls of the default per-call
	// result limit.
	DefaultMaxInflightResultBytes = 2 << 30
)

// Config is one remote endpoint and the client's limits for it. A zero
// limit takes its default.
type Config struct {
	ServerAddress string
	MaxBatchBytes int64
	MaxBatchRows  int64
	// MaxInvocationRows bounds the rows of one call. It is checked before
	// OpenInvocation, so a large call cannot reserve a server slot or run
	// user code before the CN has accepted its result shape.
	MaxInvocationRows int64
	// MaxInvocationResultBytes bounds the result vectors one call retains.
	// Arrow frames are bounded by MaxBatchBytes; this bounds their sum.
	MaxInvocationResultBytes int64
	// MaxActiveInvocations is K: a new call is refused when every slot is
	// in use. It does not queue, because a queued call would hold its input
	// vectors and their allocation accounts while it waits. Zero follows the
	// server's advertised H, and DefaultMaxActiveInvocations until the
	// client has the server's capabilities.
	MaxActiveInvocations int
	// MaxInflightResultBytes bounds the result bytes the client's running
	// calls may hold together. A call that would exceed it waits, within its
	// deadline, for running calls to finish. It also caps
	// MaxInvocationResultBytes: one call never holds more than all of them
	// may.
	MaxInflightResultBytes int64
	RequestTimeout         time.Duration
	// The terminal limits cover active and retained completion tombstones.
	// They are reserved before a call is sent, so a stream of short calls
	// cannot grow the deduplication ledger without bound.
	MaxTerminalEntries int
	MaxTerminalBytes   int64
	TerminalRecordTTL  time.Duration
}

// Validate checks c. It does not fill in defaults.
func (c *Config) Validate() error {
	ctx := context.Background()
	if c.ServerAddress == "" {
		return moerr.NewInternalError(ctx, "missing remote udf server address")
	}
	if c.MaxBatchBytes < 0 || c.MaxBatchBytes > 1<<30 {
		return moerr.NewInternalError(ctx, "invalid remote udf max batch bytes")
	}
	if c.MaxBatchRows < 0 || c.MaxBatchRows > 1<<30 {
		return moerr.NewInternalError(ctx, "invalid remote udf max batch rows")
	}
	if c.MaxInvocationRows < 0 || c.MaxInvocationRows > 1<<32 {
		return moerr.NewInternalError(ctx, "invalid remote udf max invocation rows")
	}
	if c.MaxInvocationResultBytes < 0 || c.MaxInvocationResultBytes > 1<<40 {
		return moerr.NewInternalError(ctx, "invalid remote udf max invocation result bytes")
	}
	if c.MaxActiveInvocations < 0 || c.MaxActiveInvocations > 1<<20 {
		return moerr.NewInternalError(ctx, "invalid remote udf max active invocations")
	}
	if c.MaxInflightResultBytes < 0 || c.MaxInflightResultBytes > 1<<50 {
		return moerr.NewInternalError(ctx, "invalid remote udf max in-flight result bytes")
	}
	if c.RequestTimeout < 0 || c.RequestTimeout > maxHandlerTimeout {
		return moerr.NewInternalError(ctx, "invalid remote udf request timeout")
	}
	if c.MaxTerminalEntries < 0 || c.MaxTerminalEntries > 1<<30 {
		return moerr.NewInternalError(ctx, "invalid remote udf max terminal entries")
	}
	if c.MaxTerminalBytes < 0 || c.MaxTerminalBytes > 1<<40 {
		return moerr.NewInternalError(ctx, "invalid remote udf max terminal bytes")
	}
	if c.TerminalRecordTTL < 0 {
		return moerr.NewInternalError(ctx, "invalid remote udf terminal record ttl")
	}
	return nil
}

// withDefaults returns c with every zero limit set to its default.
func (c Config) withDefaults() Config {
	if c.MaxBatchBytes == 0 {
		c.MaxBatchBytes = DefaultMaxBatchBytes
	}
	if c.MaxBatchRows == 0 {
		c.MaxBatchRows = DefaultMaxBatchRows
	}
	if c.MaxInvocationRows == 0 {
		c.MaxInvocationRows = DefaultMaxInvocationRows
	}
	if c.MaxInvocationResultBytes == 0 {
		c.MaxInvocationResultBytes = DefaultMaxInvocationResultBytes
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = DefaultRequestTimeout
	}
	if c.MaxInflightResultBytes == 0 {
		c.MaxInflightResultBytes = DefaultMaxInflightResultBytes
	}
	// A call's result is checked against its own limit as it grows; that
	// limit is the CN's ceiling when the ceiling is lower.
	c.MaxInvocationResultBytes = min(c.MaxInvocationResultBytes, c.MaxInflightResultBytes)
	if c.MaxTerminalEntries == 0 {
		c.MaxTerminalEntries = DefaultMaxTerminalEntries
	}
	if c.MaxTerminalBytes == 0 {
		c.MaxTerminalBytes = DefaultMaxTerminalBytes
	}
	if c.TerminalRecordTTL == 0 {
		c.TerminalRecordTTL = DefaultTerminalRecordTTL
	}
	return c
}

// Endpoint is the address of the remote UDF server of one language.
type Endpoint struct {
	Language string `toml:"language"`
	Address  string `toml:"address"`
}

// Endpoints is the CN's [cn.xcall-remote] section: the remote UDF server
// of each language, as [[cn.xcall-remote.endpoints]] entries.
type Endpoints struct {
	Endpoints []Endpoint `toml:"endpoints"`
}

// Validate checks that every endpoint names a language and an address,
// that no language has two, and that every language is one of served:
// an endpoint no runtime reads would be silently ignored.
func (e Endpoints) Validate(served ...string) error {
	seen := make(map[string]struct{}, len(e.Endpoints))
	for _, endpoint := range e.Endpoints {
		if endpoint.Language == "" || endpoint.Address == "" {
			return moerr.NewInternalErrorNoCtx("cn.xcall-remote endpoint needs a language and an address")
		}
		if _, ok := seen[endpoint.Language]; ok {
			return moerr.NewInternalErrorNoCtxf("cn.xcall-remote has two endpoints for language %q", endpoint.Language)
		}
		seen[endpoint.Language] = struct{}{}
		if !slices.Contains(served, endpoint.Language) {
			return moerr.NewInternalErrorNoCtxf("cn.xcall-remote endpoint for language %q: no remote runtime serves it", endpoint.Language)
		}
	}
	return nil
}

// Address is the address of language's endpoint, or "" if it has none.
func (e Endpoints) Address(language string) string {
	for _, endpoint := range e.Endpoints {
		if endpoint.Language == language {
			return endpoint.Address
		}
	}
	return ""
}
