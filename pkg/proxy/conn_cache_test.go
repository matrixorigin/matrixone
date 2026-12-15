// Copyright 2021 - 2024 Matrix Origin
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
	"crypto/sha1"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockGoodAuthenticator struct{}

func newMockGoodAuthenticator() Authenticator {
	return &mockGoodAuthenticator{}
}

func (a *mockGoodAuthenticator) Authenticate(_, _ []byte) bool {
	return true
}

func TestEntryOperation(t *testing.T) {
	var nilStore *cacheStore
	profile := cacheProfile{negotiated: true}
	require.Zero(t, nilStore.count())
	require.Nil(t, nilStore.checkout(profile))

	store := &cacheStore{queues: make(map[cacheProfile][]*serverConnAuth)}
	require.Nil(t, store.checkout(profile))
	first := newServerConnAuth(newMockServerConn(nil), newMockGoodAuthenticator())
	second := newServerConnAuth(newMockServerConn(nil), newMockGoodAuthenticator())
	first.queuedAt, second.queuedAt = 1, 2
	store.push(cacheProfile{}, first)
	store.push(profile, second)
	require.Equal(t, 2, store.count())
	require.Same(t, first, store.checkout(profile))
	require.Equal(t, 1, store.count())
	require.Same(t, second, store.checkout(profile))
	require.Zero(t, store.count())
	require.Empty(t, store.queues)
}

func TestAuthentication(t *testing.T) {
	pw := "mypassword"
	// the saved password
	authString, _ := frontend.GetPassWord(frontend.HashPassWord(pw))
	au := newPwdAuthenticator(authString)

	// begin to authenticate
	salt := mockGenSalt(20)

	authResp := simulateScramble(pw, salt)
	assert.True(t, au.Authenticate(salt, authResp))

	authRespWrong := simulateScramble(pw+"wrong", salt)
	assert.False(t, au.Authenticate(salt, authRespWrong))
}

func mockGenSalt(n int) []byte {
	buf := make([]byte, n)
	r := rand.New(rand.NewSource(time.Now().UTC().UnixNano()))
	r.Read(buf)
	for i := 0; i < n; i++ {
		buf[i] &= 0x7f
		if buf[i] == 0 || buf[i] == '$' {
			buf[i]++
		}
	}
	return buf
}

func simulateScramble(password string, salt []byte) []byte {
	stage1 := frontend.HashSha1([]byte(password))
	stage2 := frontend.HashSha1(stage1)
	h := sha1.New()
	h.Write(salt)
	h.Write(stage2)
	hash1 := h.Sum(nil)
	scrambled := make([]byte, len(stage1))
	for i := 0; i < len(stage1); i++ {
		scrambled[i] = stage1[i] ^ hash1[i]
	}
	return scrambled
}

type blockingContextServerConn struct {
	*mockServerConn
	enteredOnce sync.Once
	closeOnce   sync.Once
	entered     chan struct{}
	closed      chan struct{}
}

type cacheReuseBarrierServerConn struct {
	*mockServerConn
	waitEntered chan struct{}
	ready       chan struct{}
	closed      chan struct{}
	enteredOnce sync.Once
	readyOnce   sync.Once
	closeOnce   sync.Once
}

func newCacheReuseBarrierServerConn() *cacheReuseBarrierServerConn {
	return &cacheReuseBarrierServerConn{
		mockServerConn: newMockServerConn(nil),
		waitEntered:    make(chan struct{}),
		ready:          make(chan struct{}),
		closed:         make(chan struct{}),
	}
}

func (s *cacheReuseBarrierServerConn) waitCacheReuseReady(ctx context.Context) error {
	s.enteredOnce.Do(func() { close(s.waitEntered) })
	select {
	case <-s.ready:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (s *cacheReuseBarrierServerConn) rebindTunnel(*tunnel) bool {
	return true
}

func (s *cacheReuseBarrierServerConn) releaseOrigin() {
	s.readyOnce.Do(func() { close(s.ready) })
}

func (s *cacheReuseBarrierServerConn) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return s.mockServerConn.Close()
}

func newBlockingContextServerConn(conn net.Conn) *blockingContextServerConn {
	return &blockingContextServerConn{
		mockServerConn: newMockServerConn(conn),
		entered:        make(chan struct{}),
		closed:         make(chan struct{}),
	}
}

func (s *blockingContextServerConn) ExecStmt(internalStmt, chan<- []byte) (bool, error) {
	s.enteredOnce.Do(func() { close(s.entered) })
	<-s.closed
	return false, net.ErrClosed
}

func (s *blockingContextServerConn) ExecStmtContext(
	ctx context.Context,
	_ internalStmt,
	_ chan<- []byte,
) (bool, error) {
	s.enteredOnce.Do(func() { close(s.entered) })
	select {
	case <-ctx.Done():
		return false, context.Cause(ctx)
	case <-s.closed:
		return false, net.ErrClosed
	}
}

func (s *blockingContextServerConn) checkout(ctx context.Context, _ uint32) ([]byte, error) {
	_, err := s.ExecStmtContext(ctx, internalStmt{}, nil)
	return nil, err
}

func (s *blockingContextServerConn) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
		_ = s.mockServerConn.Close()
	})
	return nil
}

func successfulCacheReset(context.Context, ServerConn) ([]byte, error) {
	return nil, nil
}

func runTestWithNewConnCache(
	t *testing.T,
	maxNumTotal int,
	maxNumPerTenant int,
	connTimeout time.Duration,
	ac authenticatorConstructor,
	fn func(cc ConnCache),
) {
	ctx := context.Background()
	rt := runtime.ServiceRuntime("")
	if rt == nil {
		rt = runtime.DefaultRuntime()
	}
	logger := rt.Logger()

	cc := newConnCache(ctx, "", logger,
		withResetSessionFunc(successfulCacheReset),
		withMaxNumTotal(maxNumTotal),
		withMaxNumPerTenant(maxNumPerTenant),
		withAuthConstructor(ac),
		withConnTimeout(connTimeout),
	)
	assert.NotNil(t, cc)
	defer cc.Close()

	fn(cc)
}
func runTestWithNewConnCacheWithMaxNum(t *testing.T, maxNumTotal int, maxNumPerTenant int, fn func(cc ConnCache)) {
	runTestWithNewConnCache(t, maxNumTotal, maxNumPerTenant, defaultConnTimeout, nil, fn)
}

func runTestWithNewConnCacheWithAuthConstructor(t *testing.T, ac authenticatorConstructor, fn func(cc ConnCache)) {
	runTestWithNewConnCache(t, 100, 50, defaultConnTimeout, ac, fn)
}

func runTestWithNewConnCacheWithConnTimeout(t *testing.T, timeout time.Duration, fn func(cc ConnCache)) {
	runTestWithNewConnCache(t, 100, 50, timeout, nil, fn)
}

func TestConnCache(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("push", func(t *testing.T) {
		runTestWithNewConnCacheWithMaxNum(t, 10, 3, func(cc ConnCache) {
			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			assert.True(t, cc.Push(t.Context(), "k100", mockConn1, false))
			assert.False(t, cc.Push(t.Context(), "k100", mockConn1, false))
		})
	})

	t.Run("push - max num total", func(t *testing.T) {
		runTestWithNewConnCacheWithMaxNum(t, 10, 3, func(cc ConnCache) {
			for i := 0; i < 15; i++ {
				tempC, _ := net.Pipe()
				tempMockConn := newMockServerConn(tempC)
				if i < 10 {
					assert.True(t, cc.Push(t.Context(), cacheKey(fmt.Sprintf("k%d", i)), tempMockConn, false))
				} else {
					assert.False(t, cc.Push(t.Context(), cacheKey(fmt.Sprintf("k%d", i)), tempMockConn, false))
				}
			}
		})
	})

	t.Run("push - max num per tenant", func(t *testing.T) {
		runTestWithNewConnCacheWithMaxNum(t, 10, 3, func(cc ConnCache) {
			for i := 0; i < 15; i++ {
				tempC, _ := net.Pipe()
				tempMockConn := newMockServerConn(tempC)
				if i < 3 {
					assert.True(t, cc.Push(t.Context(), "k1", tempMockConn, false))
				} else {
					assert.False(t, cc.Push(t.Context(), "k1", tempMockConn, false))
				}
			}
		})
	})

	t.Run("pop - nil auth", func(t *testing.T) {
		runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cc ConnCache) {
			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			assert.True(t, cc.Push(t.Context(), "k100", mockConn1, false))
			assert.Equal(t, 1, cc.Count())

			sc := cc.Pop("k100", 1, nil, nil, clientInfo{})
			assert.NotNil(t, sc)
			assert.Equal(t, 0, cc.Count())
		})
	})

	t.Run("pop - skip route-ineligible cn before reuse", func(t *testing.T) {
		runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cc ConnCache) {
			ccc := cc.(*connCache)
			// Keep discovery from rejecting the CN before the route check.
			ccc.moCluster = &cacheTestDiscovery{states: []metadata.CNService{
				{ServiceID: "bad-cn", WorkState: metadata.WorkState_Working},
			}}
			var checkedClient clientInfo
			ccc.canReuseCN = func(cn *CNServer, client clientInfo) bool {
				checkedClient = client
				return cn == nil || cn.uuid != "bad-cn" || client.username == "root"
			}

			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			mockConn1.setCN(&CNServer{uuid: "bad-cn"})
			assert.True(t, cc.Push(t.Context(), "k100", mockConn1, false))
			assert.Equal(t, 1, cc.Count())

			login := clientInfo{username: "ordinary"}
			sc := cc.Pop("k100", 1, nil, nil, login)
			assert.Nil(t, sc)
			assert.Equal(t, 0, cc.Count())
			assert.Equal(t, login.username, checkedClient.username)
		})
	})

	t.Run("pop - nil auth, return err", func(t *testing.T) {
		runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cc ConnCache) {
			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			// mock server error
			mockConn1.setReturnErr(context.DeadlineExceeded)
			assert.True(t, cc.Push(t.Context(), "k100", mockConn1, false))
			assert.Equal(t, 1, cc.Count())

			sc := cc.Pop("k100", 1, nil, nil, clientInfo{})
			assert.Nil(t, sc)
			assert.Equal(t, 0, cc.Count())
		})
	})

	t.Run("pop - pwd auth", func(t *testing.T) {
		runTestWithNewConnCacheWithAuthConstructor(t, newPwdAuthenticator, func(cc ConnCache) {
			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			assert.True(t, cc.Push(t.Context(), "k100", mockConn1, false))
			assert.Equal(t, 1, cc.Count())

			sc := cc.Pop("k100", 1, nil, nil, clientInfo{})
			assert.Nil(t, sc)
			assert.Equal(t, 1, cc.Count())
		})
	})

	t.Run("pop - timeout", func(t *testing.T) {
		runTestWithNewConnCacheWithConnTimeout(t, 0, func(cc ConnCache) {
			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			assert.True(t, cc.Push(t.Context(), "k100", mockConn1, false))
			assert.Equal(t, 1, cc.Count())

			sc := cc.Pop("k100", 1, nil, nil, clientInfo{})
			// cannot get conn as timeout.
			assert.Nil(t, sc)
			// count is 0 because the connection has been removed.
			assert.Equal(t, 0, cc.Count())
		})
	})

	t.Run("close - disables push and pop", func(t *testing.T) {
		runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cc ConnCache) {
			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			assert.True(t, cc.Push(t.Context(), "k100", mockConn1, false))
			assert.Equal(t, 1, cc.Count())

			assert.NoError(t, cc.Close())
			assert.Equal(t, 0, cc.Count())

			sc := cc.Pop("k100", 1, nil, nil, clientInfo{})
			assert.Nil(t, sc)

			c2, _ := net.Pipe()
			mockConn2 := newMockServerConn(c2)
			assert.False(t, cc.Push(t.Context(), "k100", mockConn2, false))
		})
	})
}

func TestConnCachePopClearsReadDeadlineAfterConnectionID(t *testing.T) {
	runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cc ConnCache) {
		local, remote := net.Pipe()
		defer remote.Close()
		raw := &phaseDeadlineConn{Conn: local}
		sc := &deadlineRearmingServerConn{
			ServerConn: newMockServerConn(raw),
			raw:        raw,
		}
		assert.True(t, cc.Push(t.Context(), "tenant-a", sc, false))

		popped := cc.Pop("tenant-a", 1, nil, nil, clientInfo{})
		require.Same(t, sc, popped)
		require.True(t, raw.readDeadline().IsZero(),
			"cache Pop must clear the deadline armed by SET CONNECTION ID")
		assert.NoError(t, popped.Close())
	})
}

func TestConnCachePopDiscardsReadDeadlineClearFailure(t *testing.T) {
	runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cc ConnCache) {
		local, remote := net.Pipe()
		defer remote.Close()
		raw := &phaseDeadlineConn{Conn: local, failClear: true}
		sc := &deadlineRearmingServerConn{
			ServerConn: newMockServerConn(raw),
			raw:        raw,
		}
		assert.True(t, cc.Push(t.Context(), "tenant-a", sc, false))

		assert.Nil(t, cc.Pop("tenant-a", 1, nil, nil, clientInfo{}))
		assert.Zero(t, cc.Count(),
			"a backend whose handoff deadline cannot be cleared must be discarded")
		assert.False(t, raw.readDeadline().IsZero())
	})
}

func TestConnCacheBlockedPopDoesNotBlockOtherTenantsOrClose(t *testing.T) {
	ctx := context.Background()
	logger := runtime.DefaultRuntime().Logger()
	cache := newConnCache(ctx, "", logger,
		withResetSessionFunc(successfulCacheReset),
		withAuthConstructor(nil),
	)

	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	blocked := newBlockingContextServerConn(serverSide)
	require.True(t, cache.Push(t.Context(), "tenant-a", blocked, false))

	popDone := make(chan ServerConn, 1)
	go func() {
		popDone <- cache.Pop("tenant-a", 1, nil, nil, clientInfo{})
	}()
	select {
	case <-blocked.entered:
	case <-time.After(time.Second):
		require.FailNow(t, "Pop did not enter backend I/O")
	}

	otherClient, otherServer := net.Pipe()
	defer otherClient.Close()
	other := newMockServerConn(otherServer)
	pushDone := make(chan bool, 1)
	go func() {
		pushDone <- cache.Push(t.Context(), "tenant-b", other, false)
	}()
	select {
	case pushed := <-pushDone:
		require.True(t, pushed)
	case <-time.After(time.Second):
		require.FailNow(t, "blocked Pop held the global cache mutex")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- cache.Close()
	}()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		require.FailNow(t, "cache Close waited for blocked backend I/O")
	}
	select {
	case sc := <-popDone:
		require.Nil(t, sc)
	case <-time.After(time.Second):
		require.FailNow(t, "cache Close did not terminate in-flight Pop")
	}
}

func TestConnCachePopContextCancelsBackendValidation(t *testing.T) {
	cache := newConnCache(context.Background(), "", runtime.DefaultRuntime().Logger(),
		withResetSessionFunc(successfulCacheReset),
		withAuthConstructor(nil),
	)
	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	blocked := newBlockingContextServerConn(serverSide)
	require.True(t, cache.Push(t.Context(), "tenant-a", &protocolMemoryServerConn{ServerConn: blocked}, false))

	ctx, cancel := context.WithCancel(context.Background())
	popDone := make(chan ServerConn, 1)
	go func() {
		popDone <- cache.PopContext(ctx, "tenant-a", 1, nil, nil, clientInfo{})
	}()
	select {
	case <-blocked.entered:
	case <-time.After(time.Second):
		t.Fatal("PopContext did not enter backend validation")
	}
	cancel()
	select {
	case sc := <-popDone:
		require.Nil(t, sc)
	case <-time.After(time.Second):
		t.Fatal("PopContext ignored lifecycle cancellation")
	}
	require.Zero(t, cache.Count())
	require.NoError(t, cache.Close())
}

func TestConnCacheCloseDoesNotWaitForPushReset(t *testing.T) {
	ctx := context.Background()
	logger := runtime.DefaultRuntime().Logger()
	resetEntered := make(chan struct{})
	releaseReset := make(chan struct{})
	cache := newConnCache(ctx, "", logger,
		withResetSessionFunc(func(context.Context, ServerConn) ([]byte, error) {
			close(resetEntered)
			<-releaseReset
			return nil, nil
		}),
		withAuthConstructor(nil),
	)

	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	conn := newMockServerConn(serverSide)
	pushDone := make(chan bool, 1)
	go func() {
		pushDone <- cache.Push(t.Context(), "tenant-a", conn, false)
	}()
	select {
	case <-resetEntered:
	case <-time.After(time.Second):
		require.FailNow(t, "Push did not enter reset-session I/O")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- cache.Close()
	}()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		require.FailNow(t, "cache Close waited for reset-session I/O")
	}

	close(releaseReset)
	select {
	case pushed := <-pushDone:
		require.False(t, pushed)
	case <-time.After(time.Second):
		require.FailNow(t, "Push did not recheck the closed cache after reset")
	}
	require.NoError(t, conn.Close())
}

func TestConnCachePopWaitsForOriginGenerationCleanup(t *testing.T) {
	cache := newConnCache(
		context.Background(),
		"",
		runtime.DefaultRuntime().Logger(),
		withResetSessionFunc(successfulCacheReset),
		withAuthConstructor(nil),
	)
	defer cache.Close()

	backend := newCacheReuseBarrierServerConn()
	t.Cleanup(backend.releaseOrigin)
	require.True(t, cache.Push(t.Context(), "tenant-a", backend, false))

	result := make(chan ServerConn, 1)
	go func() {
		result <- cache.PopContext(
			context.Background(), "tenant-a", 1, nil, nil, clientInfo{},
		)
	}()
	select {
	case <-backend.waitEntered:
	case <-time.After(time.Second):
		require.FailNow(t, "PopContext did not wait for the originating tunnel")
	}
	select {
	case <-result:
		require.FailNow(t, "cached backend was reused before origin cleanup")
	default:
	}

	backend.releaseOrigin()
	select {
	case popped := <-result:
		require.Same(t, backend, popped)
		require.NoError(t, popped.Close())
	case <-time.After(time.Second):
		require.FailNow(t, "cached backend did not become reusable after cleanup")
	}

	blocked := newCacheReuseBarrierServerConn()
	t.Cleanup(blocked.releaseOrigin)
	require.True(t, cache.Push(t.Context(), "tenant-b", blocked, false))
	cancelCtx, cancel := context.WithCancel(context.Background())
	canceledResult := make(chan ServerConn, 1)
	go func() {
		canceledResult <- cache.PopContext(
			cancelCtx, "tenant-b", 2, nil, nil, clientInfo{},
		)
	}()
	select {
	case <-blocked.waitEntered:
	case <-time.After(time.Second):
		require.FailNow(t, "PopContext did not enter the cancelable origin wait")
	}
	cancel()
	select {
	case popped := <-canceledResult:
		require.Nil(t, popped)
	case <-time.After(time.Second):
		require.FailNow(t, "cancellation did not terminate cache reuse wait")
	}
	select {
	case <-blocked.closed:
	case <-time.After(time.Second):
		require.FailNow(t, "canceled cache reuse did not close the backend")
	}
	require.Zero(t, cache.Count())
}

func TestResetSession(t *testing.T) {
	sc, _ := newCacheWireBackend(t, frontend.CLIENT_PROTOCOL_41)
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: sc.RawConn().RemoteAddr().String()}
	runTestWithQueryService(t, cn, func(cc *clientConn, _ string) {
		cache := newConnCache(t.Context(), "", runtime.ServiceRuntime("").Logger(), withQueryClient(cc.queryClient))
		defer cache.Close()
		require.True(t, cache.Push(t.Context(), "tenant", sc, false))
	})
}

func newCacheWireBackend(t *testing.T, capability uint32) (*serverConn, net.Conn) {
	t.Helper()
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = peer.Close() })
	require.NoError(t, peer.SetDeadline(time.Now().Add(5*time.Second)))
	sc := newCacheWireServerConn(t, local)
	sc.capability = capability
	return sc, peer
}

func newCacheWireServerConn(t *testing.T, local net.Conn) *serverConn {
	t.Helper()
	t.Cleanup(func() { _ = local.Close() })
	const service = "cache-wire-test"
	frontend.InitServerLevelVars(service)
	params := &config.FrontendParameters{}
	params.SetDefaultValues()
	allocator := frontend.NewLeakCheckAllocator()
	ios, err := frontend.NewIOSessionWithOptions(
		local,
		config.NewParameterUnit(params, nil, nil, nil),
		service,
		frontend.WithIOSessionBufferSize(proxyIOSessionBufferSize),
		frontend.WithIOSessionAllocator(allocator),
	)
	require.NoError(t, err)
	sc := &serverConn{
		conn:       local,
		mysqlProto: frontend.NewMysqlClientProtocol(service, 1, ios, 0, params),
		createTime: time.Now(),
	}
	t.Cleanup(func() {
		require.NoError(t, sc.Close())
		require.True(t, allocator.CheckBalance())
	})
	return sc
}

func cacheWireOK(status uint16) []byte {
	response := makeOKPacket(8)
	binary.LittleEndian.PutUint16(response[7:9], status)
	return response
}

func TestCacheQuitAfterSilentCommand(t *testing.T) {
	wrongSequence := makeOKPacket(8)
	wrongSequence[3] = 2
	for _, tc := range []struct {
		name    string
		command frontend.CommandType
		reply   []byte
		cache   bool
	}{
		{"close", frontend.COM_STMT_CLOSE, makeOKPacket(8), true},
		{"close in transaction", frontend.COM_STMT_CLOSE, cacheWireOK(frontend.SERVER_STATUS_IN_TRANS), true},
		{"long data", frontend.COM_STMT_SEND_LONG_DATA, makeOKPacket(8), true},
		{"error", frontend.COM_STMT_CLOSE, makeErrPacket(8), false},
		{"wrong sequence", frontend.COM_STMT_CLOSE, wrongSequence, false},
		{"extra response", frontend.COM_STMT_CLOSE, append(makeOKPacket(8), makeOKPacket(8)...), false},
		{"interrupted", frontend.COM_STMT_CLOSE, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc, peer := newCacheWireBackend(t, frontend.CLIENT_PROTOCOL_41)
			tun := &tunnel{}
			tun.trackClientRequest([]byte{5, 0, 0, 0, byte(tc.command), 1, 0, 0, 0})
			// A local command cannot acknowledge a previous backend write.
			tun.trackClientRequest(makeSimplePacket("select 1"))
			tun.discardConsumedRequest()
			reset := false
			cache := newConnCache(t.Context(), "", runtime.DefaultRuntime().Logger(),
				withResetSessionFunc(func(context.Context, ServerConn) ([]byte, error) {
					reset = true
					return nil, nil
				}), withAuthConstructor(nil))
			defer cache.Close()
			c := &clientConn{tun: tun, sc: sc, connCache: cache}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- c.handleQuitCommand(ctx) }()

			var packet [5]byte
			_, err := io.ReadFull(peer, packet[:])
			require.NoError(t, err)
			require.Equal(t, [5]byte{1, 0, 0, 0, byte(frontend.COM_PING)}, packet)
			if tc.reply == nil {
				cancel()
			} else {
				_, err = peer.Write(tc.reply)
				require.NoError(t, err)
			}
			require.NoError(t, <-done)
			require.Equal(t, tc.cache, reset)
			require.Equal(t, tc.cache, c.isConnCached())
		})
	}
}

func TestCacheReturnSharesResetBudget(t *testing.T) {
	for _, limit := range []time.Duration{time.Second, 2 * defaultCacheResetTimeout} {
		synctest.Test(t, func(t *testing.T) {
			sc, peer := newCacheWireBackend(t, frontend.CLIENT_PROTOCOL_41)
			cache := newConnCache(t.Context(), "", runtime.DefaultRuntime().Logger(),
				withResetSessionFunc(func(ctx context.Context, _ ServerConn) ([]byte, error) {
					// A late successful reply must not put the backend into the cache.
					<-ctx.Done()
					return nil, nil
				}))
			defer cache.Close()
			ctx, cancel := context.WithTimeout(t.Context(), limit)
			defer cancel()
			budget := min(limit, defaultCacheResetTimeout)
			start := time.Now()
			done := make(chan bool, 1)
			go func() { done <- cache.Push(ctx, "tenant", sc, true) }()
			var ping [5]byte
			_, err := io.ReadFull(peer, ping[:])
			require.NoError(t, err)
			time.Sleep(budget / 2)
			_, err = peer.Write(makeOKPacket(8))
			require.NoError(t, err)
			require.False(t, <-done)
			require.Equal(t, budget, time.Since(start))
			require.Zero(t, cache.Count())
		})
	}
}

func TestCacheQuitSkipsUnnecessaryPing(t *testing.T) {
	runTestWithNewConnCacheWithMaxNum(t, 1, 1, func(cache ConnCache) {
		for _, full := range []bool{false, true} {
			local, peer := net.Pipe()
			defer peer.Close()
			writer := &writeCountingConn{Conn: local}
			sc := newCacheWireServerConn(t, writer)
			tun := &tunnel{}
			if full {
				tun.trackClientRequest([]byte{5, 0, 0, 0, byte(frontend.COM_STMT_CLOSE), 1, 0, 0, 0})
			}
			c := &clientConn{tun: tun, sc: sc, connCache: cache}
			require.NoError(t, c.handleQuitCommand(t.Context()))
			require.Zero(t, writer.writeCount)
			require.Equal(t, !full, c.isConnCached())
			require.Equal(t, 1, cache.Count())
		}
	})
}

func readCacheCheckout(conn net.Conn, connID uint32) error {
	want := makeSimplePacket(fmt.Sprintf(setConnectionIDSQL, connID))
	got := make([]byte, len(want))
	if _, err := io.ReadFull(conn, got); err != nil {
		return err
	}
	if string(want) != string(got) {
		return fmt.Errorf("expected control request %x, got %x", want, got)
	}
	return nil
}

func sendCacheCheckoutReply(conn net.Conn, connID uint32, reply []byte) <-chan error {
	done := make(chan error, 1)
	go func() {
		if err := readCacheCheckout(conn, connID); err != nil {
			done <- err
			return
		}
		if reply == nil {
			done <- conn.Close()
			return
		}
		done <- writeAll(conn, reply)
	}()
	return done
}

func TestConnCacheCheckoutTriesNextBackend(t *testing.T) {
	runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cache ConnCache) {
		const capability = frontend.CLIENT_PROTOCOL_41
		const connID = 42
		first, firstPeer := newCacheWireBackend(t, capability)
		second, secondPeer := newCacheWireBackend(t, capability)
		wrapped := &protocolMemoryServerConn{ServerConn: second}
		require.True(t, cache.Push(t.Context(), "tenant-a", first, false))
		require.True(t, cache.Push(t.Context(), "tenant-a", wrapped, false))
		firstDone := sendCacheCheckoutReply(firstPeer, connID, makeErrPacket(8))
		secondOK := cacheWireOK(0x0812)
		secondDone := sendCacheCheckoutReply(secondPeer, connID, secondOK)

		borrowed := cache.Pop("tenant-a", connID, nil, nil, clientInfo{capability: capability})
		require.Same(t, wrapped, borrowed)
		require.Same(t, second.conn, borrowed.RawConn())
		require.Equal(t, secondOK[4:], borrowed.GetConnResponse())
		require.NoError(t, <-firstDone)
		require.NoError(t, <-secondDone)
		require.Zero(t, cache.Count())
		_, err := firstPeer.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestConnCacheReclaimsUnusableBackendsOnMatchingPop(t *testing.T) {
	runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cache ConnCache) {
		const capability = frontend.CLIENT_PROTOCOL_41 | frontend.CLIENT_DEPRECATE_EOF
		expired, expiredPeer := newCacheWireBackend(t, capability)
		expired.createTime = time.Now().Add(-2 * defaultConnTimeout)
		closed, _ := newCacheWireBackend(t, capability)
		require.True(t, cache.Push(t.Context(), "tenant-a", expired, false))
		require.True(t, cache.Push(t.Context(), "tenant-a", closed, false))
		require.NoError(t, closed.Close())

		require.Nil(t, cache.Pop("tenant-a", 42, nil, nil, clientInfo{capability: frontend.CLIENT_PROTOCOL_41}))
		require.Equal(t, 2, cache.Count())
		require.Nil(t, cache.Pop("tenant-a", 42, nil, nil, clientInfo{capability: capability}))
		require.Zero(t, cache.Count())
		_, err := expiredPeer.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF)
	})
}

type cacheTestDiscovery struct {
	clusterservice.MOCluster
	states   []metadata.CNService
	selected []string
}

func (d *cacheTestDiscovery) GetCNServiceWithoutWorkingState(
	selector clusterservice.Selector, apply func(metadata.CNService) bool,
) {
	for _, cn := range d.states {
		if selector.MatchCN(cn) {
			d.selected = append(d.selected, cn.ServiceID)
			if !apply(cn) {
				return
			}
		}
	}
}

type cacheScanProbe struct {
	*serverConn
	visits int
}

func (c *cacheScanProbe) CreateTime() time.Time {
	c.visits++
	return c.serverConn.CreateTime()
}

func (c *cacheScanProbe) GetCNServer() *CNServer {
	c.visits++
	return c.serverConn.GetCNServer()
}

func TestConnCacheEvictsDrainingBackendWithoutOriginReady(t *testing.T) {
	const (
		key    = "tenant-a"
		connID = 42
		plain  = frontend.CLIENT_PROTOCOL_41
		eof    = plain | frontend.CLIENT_DEPRECATE_EOF
	)
	for _, reclaim := range []string{"matching-pop", "maintenance", "saturated-push"} {
		t.Run(reclaim, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runTestWithNewConnCacheWithMaxNum(t, 2, 2, func(cache ConnCache) {
					draining, drainingPeer := newCacheWireBackend(t, eof)
					draining.cnServer = &CNServer{uuid: "draining-cn"}
					probe := &cacheScanProbe{serverConn: draining}
					healthy, healthyPeer := newCacheWireBackend(t, plain)
					healthy.cnServer = &CNServer{uuid: "healthy-cn"}

					cc := cache.(*connCache)
					origin := newTunnel(t.Context(), cc.logger, nil, withConnCacheEnabled(true), withCacheReuseBarrier())
					t.Cleanup(func() {
						_ = origin.Close()
						origin.markCacheReuseReady()
					})
					require.True(t, draining.rebindTunnel(origin))
					discovery := &cacheTestDiscovery{states: []metadata.CNService{
						{ServiceID: draining.cnServer.uuid, WorkState: metadata.WorkState_Working},
						{ServiceID: healthy.cnServer.uuid, WorkState: metadata.WorkState_Working},
					}}
					cc.moCluster = discovery
					var checked []string
					cc.canReuseCN = func(cn *CNServer, _ clientInfo) bool {
						checked = append(checked, cn.uuid)
						return true
					}
					require.True(t, cache.Push(t.Context(), key, probe, false))
					discovery.states[0].WorkState = metadata.WorkState_Draining

					login := clientInfo{capability: plain}
					start := time.Now()
					require.Nil(t, cache.Pop(key, connID, nil, nil, login))
					require.Empty(t, discovery.selected)
					require.Empty(t, checked)

					require.True(t, cache.Push(t.Context(), key, healthy, false))
					reply := sendCacheCheckoutReply(healthyPeer, connID, cacheWireOK(0x0812))
					require.Same(t, healthy, cache.Pop(key, connID, nil, nil, login))
					require.NoError(t, <-reply)
					require.Equal(t, start, time.Now(), "incompatible origin delayed checkout")
					require.Zero(t, probe.visits, "incompatible FIFO was scanned")
					require.Equal(t, []string{healthy.cnServer.uuid}, discovery.selected)
					require.Equal(t, []string{healthy.cnServer.uuid}, checked)
					require.Equal(t, 1, cache.Count())

					switch reclaim {
					case "matching-pop":
						require.Nil(t, cache.Pop(key, connID, nil, nil, clientInfo{capability: eof}))
						require.Equal(t, start, time.Now(), "draining origin delayed checkout")
						require.Zero(t, cache.Count())
					case "maintenance":
						ctx, cancel := context.WithCancel(t.Context())
						defer cancel()
						go cc.runMaintenance(ctx)
						synctest.Wait()
						time.Sleep(cacheMaintenanceInterval) // Advance the virtual clock to the maintenance tick.
						synctest.Wait()
						require.Zero(t, cache.Count())
					case "saturated-push":
						bystander, _ := newCacheWireBackend(t, eof)
						fresh, _ := newCacheWireBackend(t, plain)
						require.True(t, cache.Push(t.Context(), "tenant-b", bystander, false))
						require.True(t, cache.Push(t.Context(), "tenant-c", fresh, false))
						require.Equal(t, start, time.Now(), "draining origin delayed return")
						require.Equal(t, 2, cache.Count())
					}
					require.Equal(t, []string{healthy.cnServer.uuid}, checked)
					require.True(t, draining.cacheClosed())
					_, err := drainingPeer.Read(make([]byte, 1))
					require.ErrorIs(t, err, io.EOF)
				})
			})
		})
	}
}

func TestConnCacheMaintenancePreservesFIFO(t *testing.T) {
	runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cache ConnCache) {
		const key, connID = "tenant-a", 42
		const capability = frontend.CLIENT_PROTOCOL_41 | frontend.CLIENT_DEPRECATE_EOF
		first, firstPeer := newCacheWireBackend(t, capability)
		draining, drainingPeer := newCacheWireBackend(t, capability)
		second, secondPeer := newCacheWireBackend(t, capability)
		first.cnServer = &CNServer{uuid: "healthy-cn"}
		draining.cnServer = &CNServer{uuid: "draining-cn"}
		second.cnServer = first.cnServer

		cc := cache.(*connCache)
		cc.moCluster = &cacheTestDiscovery{states: []metadata.CNService{
			{ServiceID: first.cnServer.uuid, WorkState: metadata.WorkState_Working},
			{ServiceID: draining.cnServer.uuid, WorkState: metadata.WorkState_Draining},
		}}
		require.True(t, cache.Push(t.Context(), key, first, false))
		require.True(t, cache.Push(t.Context(), key, draining, false))
		require.True(t, cache.Push(t.Context(), key, second, false))
		cc.reclaimExpired(t.Context())
		require.Equal(t, 2, cache.Count())
		_, err := drainingPeer.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF)

		login := clientInfo{capability: capability}
		firstDone := sendCacheCheckoutReply(firstPeer, connID, cacheWireOK(0x0812))
		require.Same(t, first, cache.Pop(key, connID, nil, nil, login))
		require.NoError(t, <-firstDone)
		secondDone := sendCacheCheckoutReply(secondPeer, connID, cacheWireOK(0x0812))
		require.Same(t, second, cache.Pop(key, connID, nil, nil, login))
		require.NoError(t, <-secondDone)
		require.Zero(t, cache.Count())
	})
}

func TestConnCacheMixedProfilesAtCapacity(t *testing.T) {
	const (
		key   = "tenant-a"
		plain = frontend.CLIENT_PROTOCOL_41
		eof   = plain | frontend.CLIENT_DEPRECATE_EOF
	)
	for _, tc := range []struct {
		name                              string
		perKey, total, fill, replacements int
		bystander, expiredDonor           bool
	}{
		{name: "bucket", perKey: 4, total: 10, fill: 4, replacements: 2},
		{name: "global", perKey: 10, total: 5, fill: 4, replacements: 2, bystander: true},
		{name: "single-slot", perKey: 1, total: 1, fill: 1, replacements: 1},
		{name: "odd-capacity", perKey: 3, total: 10, fill: 3, replacements: 1},
		{name: "prefer-expired", perKey: 2, total: 2, fill: 2, replacements: 1, expiredDonor: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runTestWithNewConnCacheWithMaxNum(t, tc.total, tc.perKey, func(cache ConnCache) {
				assertCounts := func() {
					t.Helper()
					cc := cache.(*connCache)
					cc.mu.Lock()
					bucket := cc.mu.cache[key].count()
					other := cc.mu.cache["tenant-b"].count()
					cc.mu.Unlock()
					require.Equal(t, tc.fill, bucket)
					require.Equal(t, tc.fill+other, cache.Count())
					require.LessOrEqual(t, bucket, tc.perKey)
					require.LessOrEqual(t, cache.Count(), tc.total)
				}
				donorPeers := make([]net.Conn, 0, tc.fill)
				for i := 0; i < tc.fill; i++ {
					donor, peer := newCacheWireBackend(t, eof)
					if tc.expiredDonor && i == 1 {
						donor.createTime = time.Now().Add(-2 * defaultConnTimeout)
					}
					require.True(t, cache.Push(t.Context(), key, donor, false))
					donorPeers = append(donorPeers, peer)
				}
				if tc.bystander {
					other, _ := newCacheWireBackend(t, eof)
					require.True(t, cache.Push(t.Context(), "tenant-b", other, false))
				}
				assertCounts()

				for i := 0; i < tc.replacements; i++ {
					fresh, _ := newCacheWireBackend(t, plain)
					require.True(t, cache.Push(t.Context(), key, fresh, false))
					assertCounts()
					victim := i
					if tc.expiredDonor {
						victim = 1
					}
					_, err := donorPeers[victim].Read(make([]byte, 1))
					require.ErrorIs(t, err, io.EOF)
				}

				if tc.fill == 1 {
					fresh, _ := newCacheWireBackend(t, eof)
					require.True(t, cache.Push(t.Context(), key, fresh, false))
					assertCounts()
					return
				}

				for _, capability := range []uint32{plain, eof} {
					fresh, _ := newCacheWireBackend(t, capability)
					require.False(t, cache.Push(t.Context(), key, fresh, false), "balanced bucket should retain its entries")
					assertCounts()
				}
			})
		})
	}
}

func TestConnCacheReclaimsGloballySaturatedBuckets(t *testing.T) {
	const (
		plain = frontend.CLIENT_PROTOCOL_41
		eof   = plain | frontend.CLIENT_DEPRECATE_EOF
	)
	synctest.Test(t, func(t *testing.T) {
		const ttl = time.Minute
		runTestWithNewConnCache(t, 3, 3, ttl, nil, func(cache ConnCache) {
			expired, expiredPeer := newCacheWireBackend(t, eof)
			closed, closedPeer := newCacheWireBackend(t, eof)
			require.True(t, cache.Push(t.Context(), "tenant-a", expired, false))
			time.Sleep(ttl) // Age only the first backend on the virtual clock.
			require.True(t, cache.Push(t.Context(), "tenant-a", closed, false))
			live, livePeer := newCacheWireBackend(t, eof)
			require.True(t, cache.Push(t.Context(), "tenant-a", live, false))
			require.NoError(t, closed.Close())
			require.Equal(t, 3, cache.Count())
			fresh, freshPeer := newCacheWireBackend(t, plain)
			require.True(t, cache.Push(t.Context(), "tenant-b", fresh, false))
			require.Equal(t, 2, cache.Count())
			for _, peer := range []net.Conn{expiredPeer, closedPeer} {
				_, err := peer.Read(make([]byte, 1))
				require.ErrorIs(t, err, io.EOF)
			}

			const connID = 42
			freshDone := sendCacheCheckoutReply(freshPeer, connID, cacheWireOK(0x0812))
			require.Same(t, fresh, cache.Pop("tenant-b", connID, nil, nil, clientInfo{capability: plain}))
			require.NoError(t, <-freshDone)
			liveDone := sendCacheCheckoutReply(livePeer, connID, cacheWireOK(0x0812))
			require.Same(t, live, cache.Pop("tenant-a", connID, nil, nil, clientInfo{capability: eof}))
			require.NoError(t, <-liveDone)
		})
	})
}

func TestConnCacheBalancesGloballySaturatedBuckets(t *testing.T) {
	const (
		plain = frontend.CLIENT_PROTOCOL_41
		eof   = plain | frontend.CLIENT_DEPRECATE_EOF
	)
	for _, tc := range []struct {
		name       string
		fill       []cacheKey
		incoming   cacheKey
		wantVictim int
	}{
		{name: "largest-donor", fill: []cacheKey{"tenant-c", "tenant-a", "tenant-a"}, incoming: "tenant-b", wantVictim: 1},
		{name: "oldest-tie", fill: []cacheKey{"tenant-c", "tenant-a", "tenant-a", "tenant-c"}, incoming: "tenant-b", wantVictim: 0},
		{name: "same-bucket-first", fill: []cacheKey{"tenant-c", "tenant-c", "tenant-c", "tenant-a", "tenant-a"}, incoming: "tenant-a", wantVictim: 3},
		{name: "single-slot", fill: []cacheKey{"tenant-a"}, incoming: "tenant-b", wantVictim: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit := len(tc.fill)
			runTestWithNewConnCacheWithMaxNum(t, limit, limit, func(cache ConnCache) {
				entries := make([]*serverConn, limit)
				peers := make([]net.Conn, limit)
				for i, key := range tc.fill {
					entries[i], peers[i] = newCacheWireBackend(t, eof)
					require.True(t, cache.Push(t.Context(), key, entries[i], false))
				}
				fresh, freshPeer := newCacheWireBackend(t, plain)
				require.True(t, cache.Push(t.Context(), tc.incoming, fresh, false))
				require.Equal(t, limit, cache.Count())
				_, err := peers[tc.wantVictim].Read(make([]byte, 1))
				require.ErrorIs(t, err, io.EOF)
				for i, sc := range entries {
					require.Equal(t, i == tc.wantVictim, sc.cacheClosed())
				}

				if tc.name == "largest-donor" {
					for _, key := range []cacheKey{"tenant-a", "tenant-b", "tenant-c", "tenant-d"} {
						extra, _ := newCacheWireBackend(t, plain)
						require.False(t, cache.Push(t.Context(), key, extra, false), "one-off returns must not displace idle connections")
					}
					require.False(t, entries[0].cacheClosed())
					returning, peer := newCacheWireBackend(t, plain)
					require.True(t, cache.Push(t.Context(), "tenant-a", returning, false))
					require.Equal(t, limit, cache.Count())
					_, err := peers[0].Read(make([]byte, 1))
					require.ErrorIs(t, err, io.EOF)
					const connID = 43
					reply := sendCacheCheckoutReply(peer, connID, cacheWireOK(0x0812))
					require.Same(t, returning, cache.Pop("tenant-a", connID, nil, nil, clientInfo{capability: plain}))
					require.NoError(t, <-reply)
				}
				const connID = 42
				reply := sendCacheCheckoutReply(freshPeer, connID, cacheWireOK(0x0812))
				require.Same(t, fresh, cache.Pop(tc.incoming, connID, nil, nil, clientInfo{capability: plain}))
				require.NoError(t, <-reply)
			})
		})
	}
}

func TestConnCacheTurnsOverBalancedCapacity(t *testing.T) {
	const (
		plain   = frontend.CLIENT_PROTOCOL_41
		eof     = plain | frontend.CLIENT_DEPRECATE_EOF
		other   = plain | frontend.CLIENT_SESSION_TRACK
		a, b, c = "tenant-a", "tenant-b", "tenant-c"
	)
	type idle struct {
		key        cacheKey
		capability uint32
	}
	for _, tc := range []struct {
		name            string
		fill            []idle
		incoming        idle
		perKey, victim  int
		fillDuringReset bool
	}{
		{name: "cold-profile", fill: []idle{{a, plain}, {b, plain}}, incoming: idle{a, eof}, perKey: 2},
		{name: "cold-bucket", fill: []idle{{a, plain}, {b, plain}}, incoming: idle{c, eof}, perKey: 2},
		{name: "profile-warm-in-another-bucket", fill: []idle{{b, eof}, {a, plain}}, incoming: idle{a, eof}, perKey: 2},
		{name: "oldest-in-full-bucket", fill: []idle{{b, plain}, {a, plain}, {a, eof}}, incoming: idle{a, other}, perKey: 2, victim: 1},
		{name: "one-slot-per-bucket", fill: []idle{{a, plain}, {b, plain}}, incoming: idle{c, eof}, perKey: 1},
		{name: "fills-during-reset", fill: []idle{{a, plain}, {b, plain}}, incoming: idle{c, eof}, perKey: 2, fillDuringReset: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			total := len(tc.fill)
			runTestWithNewConnCacheWithMaxNum(t, total, tc.perKey, func(cache ConnCache) {
				cc := cache.(*connCache)
				probe, _ := newCacheWireBackend(t, tc.incoming.capability)
				entries := make([]*serverConn, total)
				peers := make([]net.Conn, total)
				for i, item := range tc.fill {
					entries[i], peers[i] = newCacheWireBackend(t, item.capability)
					if !tc.fillDuringReset || i != total-1 {
						require.True(t, cache.Push(t.Context(), item.key, entries[i], false))
					}
				}
				if tc.fillDuringReset {
					cc.resetSessionFunc = func(_ context.Context, sc ServerConn) ([]byte, error) {
						if sc == probe {
							require.True(t, cache.Push(t.Context(), tc.fill[total-1].key, entries[total-1], false))
						}
						return nil, nil
					}
				}
				assertCounts := func() {
					t.Helper()
					require.Equal(t, total, cache.Count())
					for _, store := range cc.mu.cache {
						require.LessOrEqual(t, store.count(), tc.perKey)
					}
				}
				require.False(t, cache.Push(t.Context(), tc.incoming.key, probe, false))
				assertCounts()
				for _, entry := range entries {
					require.False(t, entry.cacheClosed())
				}
				login := clientInfo{capability: tc.incoming.capability}
				const connID = 42
				require.Nil(t, cache.Pop(tc.incoming.key, connID, nil, nil, login))

				returning, peer := newCacheWireBackend(t, tc.incoming.capability)
				require.True(t, cache.Push(t.Context(), tc.incoming.key, returning, false))
				assertCounts()
				require.Empty(t, cc.mu.coldReturns)
				for i, entry := range entries {
					require.Equal(t, i == tc.victim, entry.cacheClosed())
				}
				_, err := peers[tc.victim].Read(make([]byte, 1))
				require.ErrorIs(t, err, io.EOF)
				packet := cacheWireOK(0x0812)
				if tc.incoming.capability&frontend.CLIENT_SESSION_TRACK != 0 {
					// The control OK omits the empty info field with session tracking.
					packet[0]--
					packet = packet[:len(packet)-1]
				}
				reply := sendCacheCheckoutReply(peer, connID, packet)
				require.Same(t, returning, cache.Pop(tc.incoming.key, connID, nil, nil, login))
				require.NoError(t, <-reply)
			})
		})
	}
}

func TestConnCacheRetainsInterleavedDemandAtHistoryLimit(t *testing.T) {
	const plain = frontend.CLIENT_PROTOCOL_41
	runTestWithNewConnCacheWithMaxNum(t, 2, 2, func(cache ConnCache) {
		cc := cache.(*connCache)
		for _, key := range []cacheKey{"tenant-a", "tenant-b"} {
			entry, _ := newCacheWireBackend(t, plain)
			require.True(t, cache.Push(t.Context(), key, entry, false))
		}

		first := cacheKey("first-probe")
		probe, probePeer := newCacheWireBackend(t, plain)
		require.False(t, cache.Push(t.Context(), first, probe, false))
		for i := range 2 * minColdReturnHistory {
			require.False(t, cache.Push(t.Context(), cacheKey(fmt.Sprintf("probe-%d", i)), probe, false))
		}
		historyLimit := minColdReturnHistory + minColdReturnHistory/2
		require.Len(t, cc.mu.coldReturns, historyLimit)
		require.Equal(t, minColdReturnHistory, cc.mu.recentColdReturns.Len())
		require.True(t, cache.Push(t.Context(), first, probe, false), "interleaved demand must not erase the first return")
		require.Equal(t, 2, cache.Count())
		require.Len(t, cc.mu.coldReturns, historyLimit-1)

		const connID = 42
		login := clientInfo{capability: plain}
		probeReply := sendCacheCheckoutReply(probePeer, connID, cacheWireOK(0x0812))
		require.Same(t, probe, cache.Pop(first, connID, nil, nil, login))
		require.NoError(t, <-probeReply)
	})
}

func TestConnCacheLearnsRecentDemandAtHistoryLimit(t *testing.T) {
	const plain = frontend.CLIENT_PROTOCOL_41
	runTestWithNewConnCacheWithMaxNum(t, 2, 2, func(cache ConnCache) {
		cc := cache.(*connCache)
		oldest, _ := newCacheWireBackend(t, plain)
		retained, _ := newCacheWireBackend(t, plain)
		require.True(t, cache.Push(t.Context(), "tenant-a", oldest, false))
		require.True(t, cache.Push(t.Context(), "tenant-b", retained, false))

		active, peer := newCacheWireBackend(t, plain)
		for i := range minColdReturnHistory {
			require.False(t, cache.Push(t.Context(), cacheKey(fmt.Sprintf("probe-%d", i)), active, false))
		}
		require.False(t, cache.Push(t.Context(), "tenant-c", active, false))
		for i := range minColdReturnHistory - 1 {
			require.False(t, cache.Push(t.Context(), cacheKey(fmt.Sprintf("intervening-%d", i)), active, false))
		}
		require.Equal(t, minColdReturnHistory, cc.mu.recentColdReturns.Len())
		require.Len(t, cc.mu.coldReturns, minColdReturnHistory+minColdReturnHistory/2)
		require.False(t, oldest.cacheClosed())
		require.False(t, retained.cacheClosed())

		require.True(t, cache.Push(t.Context(), "tenant-c", active, false))
		require.True(t, oldest.cacheClosed())
		require.False(t, retained.cacheClosed())
		require.Equal(t, 2, cache.Count())

		const connID = 42
		reply := sendCacheCheckoutReply(peer, connID, cacheWireOK(0x0812))
		require.Same(t, active, cache.Pop("tenant-c", connID, nil, nil, clientInfo{capability: plain}))
		require.NoError(t, <-reply)
	})
}

func TestConnCacheRecurringDemandAcrossMaintenance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runTestWithNewConnCacheWithMaxNum(t, 2, 2, func(cache ConnCache) {
			const plain = frontend.CLIENT_PROTOCOL_41
			oldest, _ := newCacheWireBackend(t, plain)
			retained, _ := newCacheWireBackend(t, plain)
			require.True(t, cache.Push(t.Context(), "tenant-a", oldest, false))
			require.True(t, cache.Push(t.Context(), "tenant-b", retained, false))

			go cache.(*connCache).runMaintenance(t.Context())
			synctest.Wait()
			first, _ := newCacheWireBackend(t, plain)
			require.False(t, cache.Push(t.Context(), "recurring", first, false))
			for range 5 {
				time.Sleep(cacheMaintenanceInterval)
				synctest.Wait()
			}

			oneOff, _ := newCacheWireBackend(t, plain)
			require.False(t, cache.Push(t.Context(), "one-off", oneOff, false))
			require.False(t, oldest.cacheClosed())
			require.False(t, retained.cacheClosed())
			second, peer := newCacheWireBackend(t, plain)
			require.True(t, cache.Push(t.Context(), "recurring", second, false))
			require.True(t, oldest.cacheClosed())
			require.False(t, retained.cacheClosed())
			require.Equal(t, 2, cache.Count())

			const connID = 42
			reply := sendCacheCheckoutReply(peer, connID, cacheWireOK(0x0812))
			require.Same(t, second, cache.Pop("recurring", connID, nil, nil, clientInfo{capability: plain}))
			require.NoError(t, <-reply)
		})
	})
}

func TestConnCacheMaintenanceExpiresColdDemand(t *testing.T) {
	const plain = frontend.CLIENT_PROTOCOL_41
	runTestWithNewConnCacheWithMaxNum(t, 2, 2, func(cache ConnCache) {
		cc := cache.(*connCache)
		oldest, _ := newCacheWireBackend(t, plain)
		retained, retainedPeer := newCacheWireBackend(t, plain)
		require.True(t, cache.Push(t.Context(), "tenant-a", oldest, false))
		require.True(t, cache.Push(t.Context(), "tenant-b", retained, false))

		cc.mu.coldReturnEpoch = 254 // Exercise expiry across the counter wrap.
		newcomer, newcomerPeer := newCacheWireBackend(t, plain)
		for i := range minColdReturnHistory {
			require.False(t, cache.Push(t.Context(), cacheKey(fmt.Sprintf("probe-%d", i)), newcomer, false))
		}
		for range coldReturnWindow {
			cc.reclaimExpired(t.Context())
		}
		require.Len(t, cc.mu.coldReturns, minColdReturnHistory)
		require.False(t, cache.Push(t.Context(), "recent-probe", newcomer, false))

		cc.reclaimExpired(t.Context())
		require.Len(t, cc.mu.coldReturns, 1)
		require.False(t, cache.Push(t.Context(), "tenant-c", newcomer, false), "one-off pressure must not evict a hot backend")
		require.False(t, oldest.cacheClosed())
		require.False(t, retained.cacheClosed())
		require.True(t, cache.Push(t.Context(), "tenant-c", newcomer, false))
		require.True(t, oldest.cacheClosed())
		require.Equal(t, 2, cache.Count())

		const connID = 42
		login := clientInfo{capability: plain}
		retainedReply := sendCacheCheckoutReply(retainedPeer, connID, cacheWireOK(0x0812))
		require.Same(t, retained, cache.Pop("tenant-b", connID, nil, nil, login))
		require.NoError(t, <-retainedReply)
		newcomerReply := sendCacheCheckoutReply(newcomerPeer, connID, cacheWireOK(0x0812))
		require.Same(t, newcomer, cache.Pop("tenant-c", connID, nil, nil, login))
		require.NoError(t, <-newcomerReply)
	})
}

func TestConnCacheWarmsColdBucketFromSplitProfiles(t *testing.T) {
	const (
		donorKey = "tenant-a"
		coldKey  = "tenant-b"
		plain    = frontend.CLIENT_PROTOCOL_41
		eof      = plain | frontend.CLIENT_DEPRECATE_EOF
	)
	runTestWithNewConnCacheWithMaxNum(t, 2, 2, func(cache ConnCache) {
		oldest, oldestPeer := newCacheWireBackend(t, plain)
		retained, retainedPeer := newCacheWireBackend(t, eof)
		require.True(t, cache.Push(t.Context(), donorKey, oldest, false))
		require.True(t, cache.Push(t.Context(), donorKey, retained, false))

		fresh, freshPeer := newCacheWireBackend(t, plain)
		require.True(t, cache.Push(t.Context(), coldKey, fresh, false))
		_, err := oldestPeer.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 2, cache.Count())

		// Returns in either direction must preserve the 1/1 split, even
		// when the returning connection uses a different protocol profile.
		extraPlain, _ := newCacheWireBackend(t, plain)
		require.False(t, cache.Push(t.Context(), donorKey, extraPlain, false))
		extraEOF, _ := newCacheWireBackend(t, eof)
		require.False(t, cache.Push(t.Context(), coldKey, extraEOF, false))
		require.False(t, cache.Push(t.Context(), "tenant-c", extraPlain, false))
		require.Equal(t, 2, cache.Count())

		const connID = 42
		retainedReply := sendCacheCheckoutReply(retainedPeer, connID, cacheWireOK(0x0812))
		require.Same(t, retained, cache.Pop(donorKey, connID, nil, nil, clientInfo{capability: eof}))
		require.NoError(t, <-retainedReply)
		freshReply := sendCacheCheckoutReply(freshPeer, connID, cacheWireOK(0x0812))
		require.Same(t, fresh, cache.Pop(coldKey, connID, nil, nil, clientInfo{capability: plain}))
		require.NoError(t, <-freshReply)
	})
}

type cacheSlowCloseConn struct {
	*serverConn
	started chan struct{}
	release chan struct{}
}

func (c *cacheSlowCloseConn) Close() error {
	close(c.started)
	<-c.release
	return c.serverConn.Close()
}

func TestConnCacheCloseWaitsForRetiringDonor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runTestWithNewConnCacheWithMaxNum(t, 2, 2, func(cache ConnCache) {
			const plain = frontend.CLIENT_PROTOCOL_41
			donor, donorPeer := newCacheWireBackend(t, plain|frontend.CLIENT_DEPRECATE_EOF)
			slow := &cacheSlowCloseConn{serverConn: donor, started: make(chan struct{}), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(slow.release) })
			defer release()
			require.True(t, cache.Push(t.Context(), "tenant-a", slow, false))
			bystander, _ := newCacheWireBackend(t, plain)
			require.True(t, cache.Push(t.Context(), "tenant-b", bystander, false))
			probe, _ := newCacheWireBackend(t, plain)
			require.False(t, cache.Push(t.Context(), "tenant-c", probe, false))

			failed, _ := newCacheWireBackend(t, plain)
			cache.(*connCache).resetSessionFunc = func(_ context.Context, sc ServerConn) ([]byte, error) {
				if sc == failed {
					return nil, io.ErrUnexpectedEOF
				}
				return nil, nil
			}
			require.False(t, cache.Push(t.Context(), "tenant-c", failed, false))
			select {
			case <-slow.started:
				t.Fatal("failed reset tried to retire the donor")
			default:
			}
			require.Equal(t, 2, cache.Count())
			fresh, freshPeer := newCacheWireBackend(t, plain)

			pushed := make(chan bool, 1)
			go func() { pushed <- cache.Push(t.Context(), "tenant-c", fresh, false) }()
			synctest.Wait()
			select {
			case <-slow.started:
			default:
				t.Fatal("replacing Push did not start closing its donor")
			}
			require.Equal(t, 2, cache.Count())

			closed, alsoClosed := make(chan error, 1), make(chan error, 1)
			go func() { closed <- cache.Close() }()
			synctest.Wait()
			go func() { alsoClosed <- cache.Close() }()
			synctest.Wait()
			require.True(t, fresh.cacheClosed())
			require.False(t, donor.cacheClosed())
			require.Empty(t, closed)
			require.Empty(t, alsoClosed)

			release()
			synctest.Wait()
			require.Len(t, closed, 1)
			require.Len(t, alsoClosed, 1)
			require.NoError(t, <-closed)
			require.NoError(t, <-alsoClosed)
			require.True(t, <-pushed)
			require.Zero(t, cache.Count())
			for _, peer := range []net.Conn{donorPeer, freshPeer} {
				_, err := peer.Read(make([]byte, 1))
				require.ErrorIs(t, err, io.EOF)
			}
		})
	})
}

func TestConnCacheRechecksReplacementAfterReset(t *testing.T) {
	const key = "tenant-a"
	synctest.Test(t, func(t *testing.T) {
		runTestWithNewConnCacheWithMaxNum(t, 2, 2, func(cache ConnCache) {
			const plain = frontend.CLIENT_PROTOCOL_41
			first, firstPeer := newCacheWireBackend(t, plain|frontend.CLIENT_DEPRECATE_EOF)
			second, _ := newCacheWireBackend(t, plain|frontend.CLIENT_DEPRECATE_EOF)
			require.True(t, cache.Push(t.Context(), key, first, false))
			require.True(t, cache.Push(t.Context(), key, second, false))

			accept, _ := newCacheWireBackend(t, plain)
			reject, _ := newCacheWireBackend(t, plain)
			releaseAccept := make(chan struct{})
			releaseReject := make(chan struct{})
			cache.(*connCache).resetSessionFunc = func(_ context.Context, sc ServerConn) ([]byte, error) {
				if sc == accept {
					<-releaseAccept
				} else {
					<-releaseReject
				}
				return nil, nil
			}
			accepted, rejected := make(chan bool, 1), make(chan bool, 1)
			go func() { accepted <- cache.Push(t.Context(), key, accept, false) }()
			go func() { rejected <- cache.Push(t.Context(), key, reject, false) }()
			synctest.Wait()
			close(releaseAccept)
			gotAccept := <-accepted
			close(releaseReject)
			gotReject := <-rejected

			require.True(t, gotAccept)
			require.False(t, gotReject)
			require.Equal(t, 2, cache.Count())
			_, err := firstPeer.Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF)
		})
	})
}

type checkoutReadConn struct {
	net.Conn
	readStarted chan<- struct{}
	readOnce    sync.Once
}

func (c *checkoutReadConn) Read(p []byte) (int, error) {
	c.readOnce.Do(func() { close(c.readStarted) })
	return c.Conn.Read(p)
}

func TestConnCacheCheckoutCloseInterruptsRealBackend(t *testing.T) {
	runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cache ConnCache) {
		const connID = 42
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer listener.Close()
		peer, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
		require.NoError(t, err)
		defer peer.Close()
		require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
		local, err := listener.Accept()
		require.NoError(t, err)
		readStarted := make(chan struct{})
		sc := newCacheWireServerConn(t, &checkoutReadConn{Conn: local, readStarted: readStarted})
		sc.capability = frontend.CLIENT_PROTOCOL_41
		require.True(t, cache.Push(t.Context(), "tenant-a", sc, false))

		result := make(chan ServerConn, 1)
		popExited := make(chan struct{})
		go func() {
			defer close(popExited)
			result <- cache.(contextConnCache).PopContext(context.Background(), "tenant-a", connID,
				nil, nil, clientInfo{capability: frontend.CLIENT_PROTOCOL_41})
		}()
		defer func() {
			_ = peer.Close()
			<-popExited
		}()
		require.NoError(t, readCacheCheckout(peer, connID))
		select {
		case <-readStarted:
		case <-time.After(time.Second):
			t.Fatal("checkout did not enter the backend transport read")
		}

		closed := make(chan error, 1)
		closeExited := make(chan struct{})
		go func() {
			defer close(closeExited)
			closed <- cache.Close()
		}()
		defer func() {
			_ = peer.Close()
			<-closeExited
		}()
		select {
		case err := <-closed:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("cache Close did not interrupt the backend read within one second")
		}
		require.Nil(t, <-result)
		require.Zero(t, cache.Count())
	})
}
