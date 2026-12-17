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
	return cacheProfile{shape: frontend.CLIENT_PROTOCOL_41, negotiated: true}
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
		withMaxNumTotal(10), withMaxNumPerTenant(4), withRefreshSessionAuthFunc(allowCacheAuth),
		withResetSessionFunc(func(context.Context, ServerConn) error {
			resetCalls++
			return nil
		}),
	)
	t.Cleanup(func() { require.NoError(t, cache.Close()) })

	const tenantBucket = "shared-tenant-label"
	base := cacheTestClient()
	base.username = "workflow"
	base.Tenant = "tenant"
	base.role = "role_one"
	base.collationID = 45
	base.capability = frontend.CLIENT_PROTOCOL_41
	enabled := base
	enabled.capability |= frontend.CLIENT_MULTI_STATEMENTS
	otherCollation := base
	otherCollation.collationID = 46
	otherRole := base
	otherRole.role = "role_two"
	otherOrigin := base
	otherOrigin.originAddr = "127.0.0.2"
	modernEOF := base
	modernEOF.capability |= frontend.CLIENT_DEPRECATE_EOF

	newBackend := func() *loginTestBackend {
		return &loginTestBackend{mockServerConn: newMockServerConn(nil)}
	}
	firstEnabled, firstBase := newBackend(), newBackend()
	secondEnabled, collationBackend := newBackend(), newBackend()
	require.True(t, cache.Push(t.Context(), tenantBucket, firstEnabled, false, enabled))
	require.True(t, cache.Push(t.Context(), tenantBucket, firstBase, false, base))
	require.True(t, cache.Push(t.Context(), tenantBucket, secondEnabled, false, enabled))
	require.True(t, cache.Push(t.Context(), tenantBucket, collationBackend, false, otherCollation))
	// A return to a full profile cannot displace the other profiles.
	require.False(t, cache.Push(t.Context(), tenantBucket, newBackend(), false, enabled))
	require.Equal(t, 4, cache.Count())
	require.Equal(t, 4, resetCalls)

	for _, login := range []clientInfo{otherRole, otherOrigin, modernEOF} {
		require.Nil(t, cache.Pop(t.Context(), tenantBucket, 1, nil, nil, login))
		require.Equal(t, 4, cache.Count())
	}
	for _, backend := range []*loginTestBackend{firstEnabled, firstBase, secondEnabled, collationBackend} {
		require.Zero(t, backend.checkoutCalls)
	}

	// A database is selected during reauthentication and can change on reuse.
	base.database = "another_db"
	base.capability |= frontend.CLIENT_CONNECT_WITH_DB
	for _, test := range []struct {
		login clientInfo
		want  *loginTestBackend
	}{
		{base, firstBase},
		{enabled, firstEnabled},
		{enabled, secondEnabled},
		{otherCollation, collationBackend},
	} {
		got := cache.Pop(t.Context(), tenantBucket, 1, nil, nil, test.login)
		require.Same(t, test.want, got)
		require.Equal(t, 1, test.want.checkoutCalls)
		require.NoError(t, got.Close())
	}
	require.Zero(t, cache.Count())
}
