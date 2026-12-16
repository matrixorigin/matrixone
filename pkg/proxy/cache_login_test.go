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

package proxy

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/stretchr/testify/require"
)

type loginTestBackend struct {
	*mockServerConn
	checkoutCalls int
}

func (backend *loginTestBackend) cacheProfile() cacheProfile {
	return cacheProfile{login: backend.GetCNServer().login, negotiated: true}
}

func (backend *loginTestBackend) cacheClosed() bool { return false }

func (backend *loginTestBackend) checkout(ctx context.Context, id uint32) ([]byte, error) {
	backend.checkoutCalls++
	return backend.mockServerConn.checkout(ctx, id)
}

func TestConnCacheMatchesLoginWithinTenantLimit(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	resetCalls := 0
	cache := newConnCache(t.Context(), "", rt.Logger(),
		withMaxNumTotal(10), withMaxNumPerTenant(4), withAuthConstructor(nil),
		withResetSessionFunc(func(context.Context, ServerConn) ([]byte, error) {
			resetCalls++
			return nil, nil
		}),
	)
	t.Cleanup(func() { require.NoError(t, cache.Close()) })

	const tenantBucket = "shared-tenant-label"
	base := cacheLoginIdentity{
		principal:   "tenant:workflow:role_one",
		originIP:    "127.0.0.1",
		capability:  frontend.CLIENT_PROTOCOL_41,
		collationID: 45,
	}
	enabled := base
	enabled.capability |= frontend.CLIENT_MULTI_STATEMENTS
	otherCollation := base
	otherCollation.collationID = 46
	otherRole := base
	otherRole.principal = "tenant:workflow:role_two"
	otherOrigin := base
	otherOrigin.originIP = "127.0.0.2"
	modernEOF := base
	modernEOF.capability |= frontend.CLIENT_DEPRECATE_EOF

	newBackend := func(login cacheLoginIdentity) *loginTestBackend {
		backend := &loginTestBackend{mockServerConn: newMockServerConn(nil)}
		backend.setCN(&CNServer{login: login})
		return backend
	}
	firstEnabled := newBackend(enabled)
	firstBase := newBackend(base)
	secondEnabled := newBackend(enabled)
	collationBackend := newBackend(otherCollation)
	for _, backend := range []*loginTestBackend{firstEnabled, firstBase, secondEnabled, collationBackend} {
		require.True(t, cache.Push(t.Context(), tenantBucket, backend, false))
	}
	// A return to a full profile cannot displace the other profiles.
	require.False(t, cache.Push(t.Context(), tenantBucket, newBackend(enabled), false))
	require.Equal(t, 4, cache.Count())
	require.Equal(t, 4, resetCalls)

	// Snapshot the handshake at publication, so later changes to source state
	// cannot alter what checkout considers compatible.
	firstEnabled.GetCNServer().login = base
	for _, login := range []cacheLoginIdentity{otherRole, otherOrigin, modernEOF} {
		require.Nil(t, cache.Pop(tenantBucket, 1, nil, nil, clientInfo{login: login}))
		require.Equal(t, 4, cache.Count())
	}
	for _, backend := range []*loginTestBackend{firstEnabled, firstBase, secondEnabled, collationBackend} {
		require.Zero(t, backend.checkoutCalls)
	}

	for _, test := range []struct {
		login cacheLoginIdentity
		want  *loginTestBackend
	}{
		{base, firstBase},
		{enabled, firstEnabled},
		{enabled, secondEnabled},
		{otherCollation, collationBackend},
	} {
		got := cache.Pop(tenantBucket, 1, nil, nil, clientInfo{login: test.login})
		require.Same(t, test.want, got)
		require.Equal(t, 1, test.want.checkoutCalls)
		require.NoError(t, got.Close())
	}
	require.Zero(t, cache.Count())
}
