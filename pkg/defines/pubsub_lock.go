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

package defines

import (
	"context"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

type exactCatalogRowsKey struct{}

// WithExactCatalogRows marks bounded internal catalog operations whose keys
// must remain independent of other accounts, even under lock budget pressure.
func WithExactCatalogRows(ctx context.Context) context.Context {
	return context.WithValue(ctx, exactCatalogRowsKey{}, true)
}

func ExactCatalogRows(ctx context.Context) bool {
	return ctx != nil && ctx.Value(exactCatalogRowsKey{}) == true
}

type queryPublicationSourcePublisherKey struct{}

// WithQueryPublicationSourcePublisher marks the internal account lock taken
// before source DDL in a pessimistic SI transaction.
func WithQueryPublicationSourcePublisher(ctx context.Context, account uint32) context.Context {
	return context.WithValue(ctx, queryPublicationSourcePublisherKey{}, account)
}

func QueryPublicationSourcePublisher(ctx context.Context) (uint32, bool) {
	if ctx == nil {
		return 0, false
	}
	account, ok := ctx.Value(queryPublicationSourcePublisherKey{}).(uint32)
	return account, ok
}

type queryPublicationPublisherLocksKey struct{}

// WithQueryPublicationPublisherLocks records the publisher rows already written
// by a restore transaction. Nested database DDL must reuse these writes.
func WithQueryPublicationPublisherLocks(ctx context.Context, accounts map[uint32]struct{}) context.Context {
	return context.WithValue(ctx, queryPublicationPublisherLocksKey{}, accounts)
}

func QueryPublicationPublisherLocked(ctx context.Context, account uint32) bool {
	accounts, _ := ctx.Value(queryPublicationPublisherLocksKey{}).(map[uint32]struct{})
	_, held := accounts[account]
	return held
}

type queryPublicationRestoreDropKey struct{}

type QueryPublicationRestoreDrop struct {
	account         uint32
	database, table string
	physicalID      uint64
	SchemaVersion   *uint32
	Deleted         atomic.Bool
}

// WithQueryPublicationRestoreDrop binds one internal DROP to the source
// generation proved by table restore. Other tables, including indexes, keep
// their ordinary DROP behavior.
func WithQueryPublicationRestoreDrop(ctx context.Context, account uint32, database, table string, physicalID uint64, version *uint32) context.Context {
	return context.WithValue(ctx, queryPublicationRestoreDropKey{}, &QueryPublicationRestoreDrop{
		account: account, database: database, table: table, physicalID: physicalID, SchemaVersion: version,
	})
}

func QueryPublicationRestoreDropState(ctx context.Context) *QueryPublicationRestoreDrop {
	drop, _ := ctx.Value(queryPublicationRestoreDropKey{}).(*QueryPublicationRestoreDrop)
	return drop
}

func QueryPublicationRestoreDropID(ctx context.Context, database, table string) uint64 {
	drop := QueryPublicationRestoreDropState(ctx)
	if drop == nil || drop.database != database || drop.table != table {
		return 0
	}
	account, err := GetAccountId(ctx)
	if err != nil || account != drop.account {
		return 0
	}
	return drop.physicalID
}

type queryPublicationRestoreCloneKey struct{}

// QueryPublicationRestoreClone binds a table origin to one verified internal
// historical clone after the current source was dropped.
type QueryPublicationRestoreClone struct {
	Account                uint32
	Database, Table        string
	SourceTableID          uint64
	SourceVersion          uint32
	Snapshot               int64
	OriginTableID          uint64
	OriginVersion          uint32
	RestoreSourceLogicalID uint64
	// RepairedTableID records the exact successor of the verified clone when
	// the restore must rebuild its stored generated decimal values.
	RepairedTableID *atomic.Uint64
}

func WithQueryPublicationRestoreClone(ctx context.Context, proof QueryPublicationRestoreClone) context.Context {
	return context.WithValue(ctx, queryPublicationRestoreCloneKey{}, proof)
}

func QueryPublicationRestoreCloneProof(ctx context.Context, database, table string) (QueryPublicationRestoreClone, bool) {
	proof, ok := ctx.Value(queryPublicationRestoreCloneKey{}).(QueryPublicationRestoreClone)
	account, err := GetAccountId(ctx)
	return proof, ok && err == nil && account == proof.Account && database == proof.Database && table == proof.Table
}

// NewQueryPublicationRestoreGenerationError aborts the whole restore. Retrying
// its nested DROP alone would keep checking the same stale source proof.
func NewQueryPublicationRestoreGenerationError(ctx context.Context) error {
	return moerr.NewInvalidInput(ctx, "query publication source table changed during restore. Retry the entire restore")
}
