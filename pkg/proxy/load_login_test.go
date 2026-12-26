// Copyright 2021 - 2023 Matrix Origin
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

package proxy

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadAwareReservations(t *testing.T) {
	m := newConnManager()
	cns := []*CNServer{{uuid: "a"}, {uuid: "b"}}
	require.Equal(t, "a", m.selectWithResources("first", cns, nil).uuid)
	require.Equal(t, "a", m.selectWithResources("second", cns, nil).uuid)
	m = newConnManager()
	m.pending = make(map[string]int)
	const n = 100
	var wg sync.WaitGroup
	got := make([]*CNServer, n)
	for i := range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hash := LabelHash(fmt.Sprint(i))
			got[i] = m.selectWithResources(hash, []*CNServer{{uuid: "a", hash: hash}, {uuid: "b", hash: hash}}, nil)
		}()
	}
	wg.Wait()
	require.Equal(t, map[string]int{"a": 50, "b": 50}, m.pending)
	for _, cn := range got {
		if cn.uuid == "b" {
			m.cancelSelection(cn)
			continue
		}
		m.connect(cn, &tunnel{ctx: context.Background()})
	}
	require.Empty(t, m.pending)
	cns = []*CNServer{{uuid: "a", hash: "fresh"}, {uuid: "b", hash: "fresh"}}
	// Ordinary transfers keep the original per-label choice even with load awareness on.
	transfer := m.selectOne("fresh", cns)
	require.Equal(t, "a", transfer.uuid)
	m.cancelSelection(transfer)
	first := m.selectWithResources("fresh", cns, nil)
	require.Equal(t, "b", first.uuid)
	// A second connection for this group must still prefer a.
	second := m.selectWithResources("fresh", cns, nil)
	require.Equal(t, "a", second.uuid)
	m.cancelSelection(first)
	m.cancelSelection(second)
	require.Empty(t, m.pending)
}

func TestLoadAwareNoBorrowedReservation(t *testing.T) {
	m := newConnManager()
	m.pending = make(map[string]int)
	cn := m.selectWithResources("g", []*CNServer{{uuid: "a", hash: "g"}}, nil)
	other := &CNServer{uuid: "a", hash: "g"}
	m.cancelSelection(other)
	m.connect(other, &tunnel{ctx: t.Context()})
	require.Equal(t, 1, m.pending["a"])
	require.Len(t, m.conns["g"].cnTunnels["a"], 2)
	m.cancelSelection(cn)
	m.cancelSelection(cn)
	require.Empty(t, m.pending)
}

func TestLoadAwareLoginError(t *testing.T) {
	m := newConnManager()
	m.pending = make(map[string]int)
	r := &router{rebalancer: &rebalancer{connManager: m}}
	book := func() *CNServer {
		return m.selectWithResources("g", []*CNServer{{uuid: "a", hash: "g", addr: "127.0.0.1:3306"}}, nil)
	}
	other, failed := book(), book()
	require.Equal(t, 2, m.pending["a"])

	// Cancel before dialing so the real router fails without a live backend.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := r.ConnectRouteSelectedContext(ctx, failed, nil, nil)
	require.Error(t, err)
	require.True(t, isTimeoutErr(err))
	require.Nil(t, failed.reservation)
	require.Equal(t, 1, m.pending["a"])

	// A second cleanup of the failed attempt cannot consume the other login.
	m.cancelSelection(failed)
	require.Equal(t, 1, m.pending["a"])
	require.Len(t, m.conns["g"].cnTunnels["a"], 1)
	m.connect(other, &tunnel{ctx: t.Context()})
	require.Empty(t, m.pending)
	require.Len(t, m.conns["g"].cnTunnels["a"], 1)
}
