//go:build integration

// Copyright 2021 Matrix Origin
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

package compile

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

type denseSourceProbeKey struct{}

type QueryPublicationDenseSourceProbe struct {
	executor.SQLExecutor
	databaseFilter string
	active         atomic.Pointer[QueryPublicationDenseSourceSample]
}

type QueryPublicationDenseSourceSample struct {
	SourceReads, DefinitionReads, DefinitionWrites     atomic.Uint64
	LockCalls, ConflictingLockCalls, ConflictingLockNS atomic.Uint64
}

func NewQueryPublicationDenseSourceProbe(b *testing.B, backend executor.SQLExecutor, databaseID, publicationTableID uint64) *QueryPublicationDenseSourceProbe {
	b.Helper()
	original, ok := backend.(*sqlExecutor)
	require.True(b, ok, "expected the live CN SQL executor")
	copy := *original
	copy.ls = &denseSourceLockProbe{LockService: original.ls, publicationTableID: publicationTableID}
	return &QueryPublicationDenseSourceProbe{
		SQLExecutor:    &copy,
		databaseFilter: fmt.Sprintf("database_id=%d and ", databaseID),
	}
}

func (p *QueryPublicationDenseSourceProbe) Start() *QueryPublicationDenseSourceSample {
	sample := &QueryPublicationDenseSourceSample{}
	p.active.Store(sample)
	return sample
}

func (p *QueryPublicationDenseSourceProbe) Stop() {
	p.active.Store(nil)
}

func (p *QueryPublicationDenseSourceProbe) Exec(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
	sample := p.active.Load()
	if sample != nil && defines.ExactCatalogRows(ctx) && strings.Contains(sql, p.databaseFilter) {
		switch {
		case strings.HasPrefix(sql, "select pub_name from mo_task.mo_query_publication_sources "):
			sample.SourceReads.Add(1)
		case strings.HasPrefix(sql, "select query_definition from mo_catalog.mo_pubs "):
			sample.DefinitionReads.Add(1)
			ctx = context.WithValue(ctx, denseSourceProbeKey{}, sample)
		case strings.HasPrefix(sql, "update mo_catalog.mo_pubs set query_definition="):
			sample.DefinitionWrites.Add(1)
			ctx = context.WithValue(ctx, denseSourceProbeKey{}, sample)
		}
	}
	return p.SQLExecutor.Exec(ctx, sql, opts)
}

type denseSourceLockProbe struct {
	lockservice.LockService
	publicationTableID uint64
}

func (p *denseSourceLockProbe) Lock(ctx context.Context, tableID uint64, rows [][]byte, txnID []byte, opts lock.LockOptions) (lock.Result, error) {
	sample, _ := ctx.Value(denseSourceProbeKey{}).(*QueryPublicationDenseSourceSample)
	if sample == nil || tableID != p.publicationTableID {
		return p.LockService.Lock(ctx, tableID, rows, txnID, opts)
	}
	start := time.Now()
	result, err := p.LockService.Lock(ctx, tableID, rows, txnID, opts)
	elapsed := time.Since(start)
	sample.LockCalls.Add(1)
	if err == nil && result.HasConflict {
		sample.ConflictingLockCalls.Add(1)
		sample.ConflictingLockNS.Add(uint64(elapsed.Nanoseconds()))
	}
	return result, err
}
