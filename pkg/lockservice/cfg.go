// Copyright 2023 Matrix Origin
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

package lockservice

import (
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

var (
	defaultLockListenAddress      = "127.0.0.1:6003"
	defaultMaxLockRowCount        = 20000
	defaultMaxFixedSliceSize      = 1 << 20 * 10 // 10mb
	defaultKeepRemoteLockDuration = time.Second
	defaultKeepBindTimeout        = time.Second * 10
	defaultRemoteLockTimeout      = time.Minute * 10
	defaultRemoteLockOwnerTimeout = time.Minute * 2
	defaultRemoteTxnTimeout       = time.Second * 10
	defaultMaxLockWaitDuration    = time.Hour
)

// Config lock service config
type Config struct {
	// ServiceID service id
	ServiceID string `toml:"-"`
	// RPC rpc config
	RPC morpc.Config `toml:"-"`
	// ServerOptions configures the lock RPC server in embedded clusters.
	ServerOptions []ServerOption `toml:"-"`
	// TxnIterFunc used to iterate all active transactions in current cn
	TxnIterFunc func(func([]byte) bool) `toml:"-"`
	// disconnectAfterRead for testing
	disconnectAfterRead      int           `toml:"-"`
	removeDisconnectDuration time.Duration `toml:"-"`

	// ListenAddress lock service listen address for receiving lock requests
	ListenAddress string `toml:"listen-address"`
	// ServiceAddress service address for communication, if this address is not set, use
	// ListenAddress as the communication address.
	ServiceAddress string `toml:"service-address"`
	// MaxFixedSliceSize limits keys per transaction and physical table, rounded
	// up to a power of two with room for at least one two-key range.
	// Database and relation name ledgers have a floor
	// of 1024 keys so catalog initialization can run with small data budgets.
	MaxFixedSliceSize toml.ByteSize `toml:"max-fixed-slice-size"`
	// KeepBindDuration Maintain the period of the locktable bound to the current service
	KeepBindDuration toml.Duration `toml:"keep-bind-duration"`
	// KeepRemoteLockDuration how often to send a heartbeat to maintain a lock on a remote
	// locktable.
	KeepRemoteLockDuration toml.Duration `toml:"keep-remote-lock-duration"`
	// RemoteLockTimeout how long does it take to receive a heartbeat that maintains the
	// remote lock before releasing the lock
	RemoteLockTimeout toml.Duration `toml:"remote-lock-timeout"`
	// RemoteLockOwnerWaitTimeout is the owner-side wait cap for remote Lock RPC
	// handling. A nil value uses the default. A non-nil zero duration disables it.
	RemoteLockOwnerWaitTimeout *toml.Duration `toml:"remote-lock-owner-wait-timeout"`
	// MaxLockWaitDuration is the lockservice safety ceiling for a waiter. It
	// applies when the caller omits LockWaitTimeout and caps larger caller
	// values. This keeps every lockservice wait bounded even if an internal
	// execution path forgets to propagate a session or task deadline. Callers
	// that retry across Lock calls still need to own and propagate a deadline.
	MaxLockWaitDuration toml.Duration `toml:"max-lock-wait-duration"`
	// MaxLockRowCount bounds lock keys retained for one transaction and physical lock table
	// only while its complete ownership consists of non-sharded Exclusive locks, which can be
	// conservatively coarsened to their observed range. Once the table records a Shared or
	// row-sharded lock, it stays exact for the rest of the transaction: an overlapping range
	// cannot preserve independent compatible ownership, and sharded endpoints can belong to
	// different physical tables. The planner upgrades cardinality-known Shared targets before
	// acquisition instead.
	MaxLockRowCount toml.ByteSize `toml:"max-row-lock-count"`
	// KeepBindTimeout when a locktable is assigned to a lockservice, the lockservice will
	// continuously hold the bind, and if no hold request is received after the configured time,
	// then all bindings for the service will fail.
	KeepBindTimeout toml.Duration `toml:"keep-bind-timeout"`
	// EnableRemoteLocalProxy enable remote local proxy. The proxy used to reduce remote shared
	// lock and unlock request.
	EnableRemoteLocalProxy bool `toml:"enable-remote-local-proxy"`
}

// Validate validate
func (c *Config) Validate() {
	if c.ServiceID == "" {
		panic("missing service id")
	}
	if c.ListenAddress == "" {
		c.ListenAddress = defaultLockListenAddress
	}
	if c.ServiceAddress == "" {
		c.ServiceAddress = c.ListenAddress
	}
	if c.MaxLockRowCount == 0 {
		c.MaxLockRowCount = toml.ByteSize(defaultMaxLockRowCount)
	}
	if c.MaxFixedSliceSize == 0 {
		c.MaxFixedSliceSize = toml.ByteSize(defaultMaxFixedSliceSize)
	}
	// Preserve the compatibility contract of existing deployments. Remote
	// cleanup is routed by table and transaction ID, so cumulative coarsening
	// must not require extra endpoint capacity in the origin-side key snapshot.
	if c.MaxLockRowCount > c.MaxFixedSliceSize {
		panic("This parameter configuration may trigger scenarios that violate MaxFixedSliceSize")
	}
	if c.KeepBindDuration.Duration == 0 {
		c.KeepBindDuration.Duration = time.Second
	}
	if c.KeepRemoteLockDuration.Duration == 0 {
		c.KeepRemoteLockDuration.Duration = defaultKeepRemoteLockDuration
	}
	if c.RemoteLockTimeout.Duration == 0 {
		c.RemoteLockTimeout.Duration = defaultRemoteLockTimeout
	}
	if c.RemoteLockOwnerWaitTimeout == nil {
		c.RemoteLockOwnerWaitTimeout = &toml.Duration{Duration: defaultRemoteLockOwnerTimeout}
	}
	if c.MaxLockWaitDuration.Duration < 0 {
		panic("max-lock-wait-duration must not be negative")
	}
	if c.MaxLockWaitDuration.Duration == 0 {
		c.MaxLockWaitDuration.Duration = defaultMaxLockWaitDuration
	}
	if c.KeepBindTimeout.Duration == 0 {
		c.KeepBindTimeout.Duration = defaultKeepBindTimeout
	}
	c.RPC.Adjust()
}
