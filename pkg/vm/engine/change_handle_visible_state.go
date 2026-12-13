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

package engine

import (
	"context"
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

type visibleStateKeysKey struct{}

type VisibleStateRowSelector func(*vector.Vector) ([]int64, error)

// VisibleStateKeyScope limits the keys recovered from both boundary snapshots.
type VisibleStateKeyScope struct {
	// LoadKeys can materialize a bounded set for block pruning. The caller
	// owns its result. A nil vector leaves row selection to LoadSelector.
	LoadKeys func(context.Context, *mpool.MPool) (*vector.Vector, error)
	// LoadSelector returns candidate positions in snapshot order. It must
	// retain all required keys. Callers using an approximate selector must
	// compare the keys exactly before applying changes. A nil selector
	// leaves the range unrestricted.
	LoadSelector func(context.Context) (VisibleStateRowSelector, error)
	// ProbeType is the physical primary-key type accepted by the selector.
	ProbeType types.Type
}

func WithVisibleStateKeyScope(ctx context.Context, scope VisibleStateKeyScope) context.Context {
	return context.WithValue(ctx, visibleStateKeysKey{}, scope)
}

func VisibleStateKeyScopeFromContext(ctx context.Context) VisibleStateKeyScope {
	scope, _ := ctx.Value(visibleStateKeysKey{}).(VisibleStateKeyScope)
	return scope
}

// VisibleStateEntry describes one snapshot row without copying its payload.
// Key is borrowed until PutBatch returns. SourceRow identifies the row to
// encode, and ValueSize is its exact encoded size.
type VisibleStateEntry struct {
	Key       []byte
	SourceRow int
	ValueSize int
}

// VisibleStateStore is the bounded, spillable key/value store required by
// exact visible-state recovery.
type VisibleStateStore interface {
	// PutBatch calls writeValue synchronously after choosing memory or disk
	// for the rows. writeValue writes exactly ValueSize bytes for SourceRow.
	PutBatch(ctx context.Context, entries []VisibleStateEntry, writeValue func(row int, dst io.Writer) error) error
	// PopBatch reports each found value once with its index in keys. The
	// value is borrowed for the callback. Only successful visits remove a row.
	// Callbacks may run in any order.
	PopBatch(ctx context.Context, keys [][]byte, found func(index int, value []byte) error) error
	// Drain visits up to maxEntries of the remaining rows. Key and value
	// are borrowed for the callback. Returning false or an error leaves the
	// current row in the store and stops the drain.
	Drain(ctx context.Context, maxEntries int, visit func(key, value []byte) (consume bool, err error)) (int, error)
	// Spilled reports whether batch probes can share reads of the same spill files.
	Spilled() bool
	Len() int64
	Close() error
}

// VisibleStateRecoveryResources owns spill storage for the snapshot boundaries and
// admission for batches buffered while replay is still recoverable. Data
// Branch supplies one implementation backed by its shared memory throttler.
type VisibleStateRecoveryResources interface {
	NewVisibleStateStore() (VisibleStateStore, error)
	ReserveBuffer(bytes int64) error
	ReleaseBuffer(bytes int64)
}

type visibleStateStartRelationKey struct{}

// WithVisibleStateStartRelation supplies the protected lineage boundary that
// precedes a CollectChanges range. Data Branch uses the parent relation at a
// clone or ALTER edge so recovery does not depend on the child table's
// unprotected materialization objects.
func WithVisibleStateStartRelation(ctx context.Context, relation Relation) context.Context {
	if ctx == nil || relation == nil {
		return ctx
	}
	return context.WithValue(ctx, visibleStateStartRelationKey{}, relation)
}

func VisibleStateStartRelationFromContext(ctx context.Context) Relation {
	if ctx == nil {
		return nil
	}
	relation, _ := ctx.Value(visibleStateStartRelationKey{}).(Relation)
	return relation
}

type visibleStateRecoveryResourcesKey struct{}

// WithVisibleStateRecoveryResources attaches the bounded resources required
// by SnapshotReadPolicyVisibleState. Nil resources leave the context unchanged.
func WithVisibleStateRecoveryResources(
	ctx context.Context,
	resources VisibleStateRecoveryResources,
) context.Context {
	if ctx == nil || resources == nil {
		return ctx
	}
	return context.WithValue(ctx, visibleStateRecoveryResourcesKey{}, resources)
}

// VisibleStateRecoveryResourcesFromContext returns the resources selected by
// the visible-state caller.
func VisibleStateRecoveryResourcesFromContext(
	ctx context.Context,
) VisibleStateRecoveryResources {
	if ctx == nil {
		return nil
	}
	resources, _ := ctx.Value(visibleStateRecoveryResourcesKey{}).(VisibleStateRecoveryResources)
	return resources
}
