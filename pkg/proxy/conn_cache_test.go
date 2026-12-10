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
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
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
	assert.Equal(t, 0, nilStore.count())

	store := newCacheStore()
	assert.NotNil(t, store)

	for _, co := range connOperator {
		sc1 := newMockServerConn(nil)
		co.push(nilStore, newServerConnAuth(sc1, newMockGoodAuthenticator()), func() {})
		assert.Nil(t, co.peek(nilStore))
		assert.Nil(t, co.pop(nilStore, nil, func() {}))

		assert.Nil(t, co.peek(store))
		assert.Nil(t, co.pop(store, nil, func() {}))

		total := 10
		for i := 0; i < total; i++ {
			sc := newMockServerConn(nil)
			co.push(store, newServerConnAuth(sc, newMockGoodAuthenticator()), func() {})
		}
		assert.Equal(t, 10, store.count())

		for i := 0; i < total; i++ {
			assert.NotNil(t, co.peek(store))
			assert.Equal(t, total, store.count())
		}

		for i := 0; i < total; i++ {
			assert.NotNil(t, co.pop(store, nil, func() {}))
			assert.Equal(t, total-1-i, store.count())
		}
	}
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

func runTestWithNewConnCache(
	t *testing.T,
	maxNumTotal int,
	maxNumPerTenant int,
	connTimeout time.Duration,
	ac authenticatorConstructor,
	qt qclient.QueryClient,
	fn func(cc ConnCache),
) {
	ctx := context.Background()
	rt := runtime.ServiceRuntime("")
	if rt == nil {
		rt = runtime.DefaultRuntime()
	}
	logger := rt.Logger()

	cc := newConnCache(ctx, "", logger,
		withQueryClient(qt),
		withResetSessionFunc(func(conn ServerConn) ([]byte, error) {
			return nil, nil
		}),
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
	runTestWithNewConnCache(t, maxNumTotal, maxNumPerTenant, defaultConnTimeout, nil, nil, fn)
}

func runTestWithNewConnCacheWithAuthConstructor(t *testing.T, ac authenticatorConstructor, fn func(cc ConnCache)) {
	runTestWithNewConnCache(t, 100, 50, defaultConnTimeout, ac, nil, fn)
}

func runTestWithNewConnCacheWithConnTimeout(t *testing.T, timeout time.Duration, fn func(cc ConnCache)) {
	runTestWithNewConnCache(t, 100, 50, timeout, nil, nil, fn)
}

func runTestWithNewConnCacheWithQueryClient(t *testing.T, qt qclient.QueryClient, fn func(cc ConnCache)) {
	runTestWithNewConnCache(t, 100, 50, defaultConnTimeout, nil, qt, fn)
}

func TestConnCache(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("push", func(t *testing.T) {
		runTestWithNewConnCacheWithMaxNum(t, 10, 3, func(cc ConnCache) {
			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			assert.True(t, cc.Push("k100", mockConn1))
			assert.False(t, cc.Push("k100", mockConn1))
		})
	})

	t.Run("push - max num total", func(t *testing.T) {
		runTestWithNewConnCacheWithMaxNum(t, 10, 3, func(cc ConnCache) {
			for i := 0; i < 15; i++ {
				tempC, _ := net.Pipe()
				tempMockConn := newMockServerConn(tempC)
				if i < 10 {
					assert.True(t, cc.Push(cacheKey(fmt.Sprintf("k%d", i)), tempMockConn))
				} else {
					assert.False(t, cc.Push(cacheKey(fmt.Sprintf("k%d", i)), tempMockConn))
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
					assert.True(t, cc.Push("k1", tempMockConn))
				} else {
					assert.False(t, cc.Push("k1", tempMockConn))
				}
			}
		})
	})

	t.Run("pop - nil auth", func(t *testing.T) {
		runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cc ConnCache) {
			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			assert.True(t, cc.Push("k100", mockConn1))
			assert.Equal(t, 1, cc.Count())

			sc := cc.Pop("k100", 1, nil, nil, clientInfo{})
			assert.NotNil(t, sc)
			assert.Equal(t, 0, cc.Count())
		})
	})

	t.Run("pop - skip route-ineligible cn before reuse", func(t *testing.T) {
		runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cc ConnCache) {
			ccc := cc.(*connCache)
			var checkedClient clientInfo
			ccc.canReuseCN = func(cn *CNServer, client clientInfo) bool {
				checkedClient = client
				return cn == nil || cn.uuid != "bad-cn" || client.username == "root"
			}

			c1, _ := net.Pipe()
			mockConn1 := newMockServerConn(c1)
			mockConn1.setCN(&CNServer{uuid: "bad-cn"})
			assert.True(t, cc.Push("k100", mockConn1))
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
			assert.True(t, cc.Push("k100", mockConn1))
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
			assert.True(t, cc.Push("k100", mockConn1))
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
			assert.True(t, cc.Push("k100", mockConn1))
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
			assert.True(t, cc.Push("k100", mockConn1))
			assert.Equal(t, 1, cc.Count())

			assert.NoError(t, cc.Close())
			assert.Equal(t, 0, cc.Count())

			sc := cc.Pop("k100", 1, nil, nil, clientInfo{})
			assert.Nil(t, sc)

			c2, _ := net.Pipe()
			mockConn2 := newMockServerConn(c2)
			assert.False(t, cc.Push("k100", mockConn2))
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
		assert.True(t, cc.Push("tenant-a", sc))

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
		assert.True(t, cc.Push("tenant-a", sc))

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
		withResetSessionFunc(func(ServerConn) ([]byte, error) { return nil, nil }),
		withAuthConstructor(nil),
	)

	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	blocked := newBlockingContextServerConn(serverSide)
	require.True(t, cache.Push("tenant-a", blocked))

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
		pushDone <- cache.Push("tenant-b", other)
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
		withResetSessionFunc(func(ServerConn) ([]byte, error) { return nil, nil }),
		withAuthConstructor(nil),
	)
	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	blocked := newBlockingContextServerConn(serverSide)
	require.True(t, cache.Push("tenant-a", &protocolMemoryServerConn{ServerConn: blocked}))

	ctx, cancel := context.WithCancel(context.Background())
	popDone := make(chan ServerConn, 1)
	go func() {
		popDone <- cache.(*connCache).PopContext(ctx, "tenant-a", 1, nil, nil, clientInfo{})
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
		withResetSessionFunc(func(ServerConn) ([]byte, error) {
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
		pushDone <- cache.Push("tenant-a", conn)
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
		withResetSessionFunc(func(ServerConn) ([]byte, error) { return nil, nil }),
		withAuthConstructor(nil),
	)
	defer cache.Close()

	backend := newCacheReuseBarrierServerConn()
	t.Cleanup(backend.releaseOrigin)
	require.True(t, cache.Push("tenant-a", backend))

	result := make(chan ServerConn, 1)
	go func() {
		result <- cache.(*connCache).PopContext(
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
	require.True(t, cache.Push("tenant-b", blocked))
	cancelCtx, cancel := context.WithCancel(context.Background())
	canceledResult := make(chan ServerConn, 1)
	go func() {
		canceledResult <- cache.(*connCache).PopContext(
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
	c1, _ := net.Pipe()
	cn := metadata.CNService{ServiceID: "s1", SQLAddress: c1.RemoteAddr().String()}
	runTestWithQueryService(t, cn, func(cc *clientConn, addr string) {
		runTestWithNewConnCacheWithQueryClient(t, cc.queryClient, func(cc ConnCache) {
			mockConn1 := newMockServerConn(c1)
			_, err := cc.(*connCache).resetSession(mockConn1)
			assert.NoError(t, err)
		})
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
		require.True(t, cache.Push("tenant-a", first))
		require.True(t, cache.Push("tenant-a", wrapped))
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

func TestConnCacheEvictsUnusableIncompatibleBackends(t *testing.T) {
	runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cache ConnCache) {
		const capability = frontend.CLIENT_PROTOCOL_41 | frontend.CLIENT_DEPRECATE_EOF
		expired, expiredPeer := newCacheWireBackend(t, capability)
		expired.createTime = time.Now().Add(-2 * defaultConnTimeout)
		closed, _ := newCacheWireBackend(t, capability)
		require.True(t, cache.Push("tenant-a", expired))
		require.True(t, cache.Push("tenant-a", closed))
		require.NoError(t, closed.Close())

		require.Nil(t, cache.Pop("tenant-a", 42, nil, nil, clientInfo{capability: frontend.CLIENT_PROTOCOL_41}))
		require.Zero(t, cache.Count())
		_, err := expiredPeer.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestConnCacheEvictsIneligibleIncompatibleBackend(t *testing.T) {
	runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cache ConnCache) {
		const (
			key        = "tenant-a"
			connID     = 42
			plain      = frontend.CLIENT_PROTOCOL_41
			capability = plain | frontend.CLIENT_DEPRECATE_EOF
		)
		first, firstPeer := newCacheWireBackend(t, capability)
		draining, drainingPeer := newCacheWireBackend(t, capability)
		second, secondPeer := newCacheWireBackend(t, capability)
		first.cnServer = &CNServer{uuid: "healthy-cn"}
		draining.cnServer = &CNServer{uuid: "draining-cn"}
		second.cnServer = first.cnServer

		cc := cache.(*connCache)
		drainingCN := false
		cc.canReuseCN = func(cn *CNServer, _ clientInfo) bool {
			return cn != draining.cnServer || !drainingCN
		}
		require.True(t, cache.Push(key, first))
		require.True(t, cache.Push(key, draining))
		require.True(t, cache.Push(key, second))
		drainingCN = true

		require.Nil(t, cache.Pop(key, connID, nil, nil, clientInfo{capability: plain}))
		require.Equal(t, 2, cache.Count())
		cc.mu.Lock()
		bucketCount := cc.mu.cache[key].count()
		cc.mu.Unlock()
		require.Equal(t, 2, bucketCount)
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

func TestConnCacheEvictsIneligibleBackendBeforeOriginReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runTestWithNewConnCacheWithAuthConstructor(t, nil, func(cache ConnCache) {
			const (
				key        = "tenant-a"
				connID     = 42
				capability = frontend.CLIENT_PROTOCOL_41
			)
			draining, drainingPeer := newCacheWireBackend(t, capability|frontend.CLIENT_DEPRECATE_EOF)
			draining.cnServer = &CNServer{uuid: "draining-cn"}
			healthy, healthyPeer := newCacheWireBackend(t, capability)
			healthy.cnServer = &CNServer{uuid: "healthy-cn"}

			cc := cache.(*connCache)
			origin := newTunnel(context.Background(), cc.logger, nil, withConnCacheEnabled(true), withCacheReuseBarrier())
			t.Cleanup(func() {
				_ = origin.Close()
				origin.markCacheReuseReady()
			})
			require.True(t, draining.rebindTunnel(origin))
			cc.canReuseCN = func(cn *CNServer, _ clientInfo) bool {
				return cn != draining.cnServer
			}
			require.True(t, cache.Push(key, draining))
			require.True(t, cache.Push(key, healthy))
			require.Equal(t, 2, cache.Count())
			reply := sendCacheCheckoutReply(healthyPeer, connID, cacheWireOK(0x0812))

			start := time.Now()
			borrowed := cache.Pop(key, connID, nil, nil, clientInfo{capability: capability})
			require.Less(t, time.Since(start), 500*time.Millisecond, "Pop stalled on the rejected backend's origin")
			require.Same(t, healthy, borrowed)
			require.NoError(t, <-reply)
			require.Zero(t, cache.Count())
			cc.mu.Lock()
			bucketCount := cc.mu.cache[key].count()
			cc.mu.Unlock()
			require.Zero(t, bucketCount)
			_, err := drainingPeer.Read(make([]byte, 1))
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
		require.True(t, cache.Push("tenant-a", sc))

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
