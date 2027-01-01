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

package queryservice

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
)

// TestRequestMultipleCn_Bug1_NodeConnectionFailed verifies that when one CN node
// fails to connect, RequestMultipleCn correctly returns an error instead of
// silently ignoring it.
//
// This test ensures the fix for Bug #1 works correctly:
// - When any CN node fails, the function should return an error
// - Error should indicate which node failed
// - Error summary is logged with success/failure counts
// - Prevents silent data loss in distributed queries
//
// Note: This test may take up to 2 seconds due to retry logic when connecting
// to the non-existent node. In slow CI environments, use -timeout=5s or higher.
func TestRequestMultipleCn_Bug1_NodeConnectionFailed(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_multi_cn_bug1"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Pre-create backend for node1 to eliminate timing dependency
		// This ensures the test focuses on error handling, not backend creation timing
		warmupReq := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
		warmupReq.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
		_, _ = cli.SendMessage(ctx, addr, warmupReq)

		// Use short timeout for the actual test to fail fast on connection errors
		testCtx, testCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer testCancel()

		// Simulate 2 CN nodes
		node1 := addr                                                                    // First node (backend already created)
		node2 := fmt.Sprintf("unix:///tmp/nonexistent-%d.sock", time.Now().Nanosecond()) // Second node (does not exist)

		var successCount int
		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			if rsp != nil && rsp.GetCacheInfoResponse != nil {
				successCount++
			}
		}

		// Execute: node1 succeeds (backend pre-created), node2 fails to connect
		err := RequestMultipleCn(testCtx, []string{node1, node2}, cli, genRequest, handleValidResponse, nil)

		// Verify correct behavior after fix
		assert.Error(t, err, "Should return error when node2 connection fails")
		// Error should indicate failure - either connection error or timeout
		assert.True(t,
			strings.Contains(err.Error(), "nonexistent") || strings.Contains(err.Error(), "deadline exceeded"),
			"Error message should indicate node failure or timeout, got: %s", err.Error())
		assert.Equal(t, 1, successCount, "Only node1 response should be processed")
	})
}

func TestRequestMultipleCn_ContextTimeout(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_multi_cn_timeout"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		// Use a long timeout to avoid timing issues on slow systems.
		// The actual cancellation is controlled precisely via events.
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Hour)
		defer cancel()

		// Simulate 2 CN nodes - both will timeout
		node1 := addr
		node2 := fmt.Sprintf("unix:///tmp/slow-cn-%d.sock", time.Now().Nanosecond())

		var successCount int
		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			if rsp != nil && rsp.GetCacheInfoResponse != nil {
				successCount++
			}
		}

		// Start RequestMultipleCn in a goroutine
		var err error
		done := make(chan struct{})
		go func() {
			err = RequestMultipleCn(ctx, []string{node1, node2}, cli, genRequest, handleValidResponse, nil)
			close(done)
		}()

		// Cancel context immediately to trigger timeout (event-driven, no sleep)
		cancel()

		// Wait for RequestMultipleCn to complete with 10s protection
		select {
		case <-done:
			// Test completed
		case <-time.After(10 * time.Second):
			t.Fatal("Test hung - 10s protection triggered")
		}

		// Verify context timeout is correctly handled
		assert.Error(t, err, "Should return error when context times out")
		// Accept both "context canceled" (from cancel()) and "context deadline exceeded" (from timeout)
		errStr := err.Error()
		assert.True(t,
			strings.Contains(errStr, "context canceled") || strings.Contains(errStr, "context deadline exceeded"),
			"Error should indicate context termination, got: %s", errStr)
	})
}

// TestRequestMultipleCn_HandlerPanic verifies that handler panic is properly caught
// and treated as failure, and handleInvalidResponse is called
func TestRequestMultipleCn_HandlerPanic(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_handler_panic"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var validCallCount int
		var invalidCallCount int
		var invalidNodes []string

		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			validCallCount++
			// Simulate panic
			panic("intentional panic for testing")
		}

		handleInvalidResponse := func(nodeAddr string, _ error) {
			invalidCallCount++
			invalidNodes = append(invalidNodes, nodeAddr)
		}

		// Execute: handler will panic
		err := RequestMultipleCn(ctx, []string{addr}, cli, genRequest, handleValidResponse, handleInvalidResponse)

		// Verify panic is caught and treated as error
		assert.Error(t, err, "Should return error when handler panics")
		assert.Contains(t, err.Error(), "handleValidResponse panicked", "Error should indicate handler panic")
		assert.Equal(t, 1, validCallCount, "handleValidResponse should be called once before panic")
		assert.Equal(t, 1, invalidCallCount, "handleInvalidResponse should be called for panic")
		assert.Equal(t, []string{addr}, invalidNodes, "Invalid nodes should contain the failed node")
	})
}

// TestRequestMultipleCn_MixedFailures verifies correct behavior with multiple
// failure types across different nodes, and that handleInvalidResponse is called
// for all failed nodes
func TestRequestMultipleCn_MixedFailures(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_mixed_failures"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Pre-create backend
		warmupReq := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
		warmupReq.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
		_, _ = cli.SendMessage(ctx, addr, warmupReq)

		testCtx, testCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer testCancel()

		// 3 nodes: success, connection fail, handler panic
		node1 := addr
		node2 := fmt.Sprintf("unix:///tmp/nonexistent-%d.sock", time.Now().Nanosecond())
		node3 := addr // Will panic in handler

		var validCallOrder []string
		var invalidNodes []string

		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			validCallOrder = append(validCallOrder, nodeAddr)
			if nodeAddr == node3 && len(validCallOrder) == 2 {
				// Second call to node3 panics
				panic("intentional panic")
			}
		}

		handleInvalidResponse := func(nodeAddr string, _ error) {
			invalidNodes = append(invalidNodes, nodeAddr)
		}

		// Execute: mixed failures
		err := RequestMultipleCn(testCtx, []string{node1, node2, node3}, cli, genRequest, handleValidResponse, handleInvalidResponse)

		// Verify error is returned
		assert.Error(t, err, "Should return error when any node fails")
		assert.GreaterOrEqual(t, len(validCallOrder), 1, "At least one handler should be called")
		assert.Equal(t, 2, len(invalidNodes), "Should have 2 invalid nodes (connection fail + panic)")
		// Verify invalidNodes contains real addresses, not strings like "context timeout"
		for _, node := range invalidNodes {
			assert.Contains(t, []string{node2, node3}, node, "Invalid nodes should be real addresses")
		}
	})
}

// TestRequestMultipleCn_AllNodesFail verifies behavior when all nodes fail
func TestRequestMultipleCn_AllNodesFail(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_all_fail"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		// Use short timeout since all nodes will fail
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		// All nodes are unreachable
		node1 := fmt.Sprintf("unix:///tmp/fail1-%d.sock", time.Now().Nanosecond())
		node2 := fmt.Sprintf("unix:///tmp/fail2-%d.sock", time.Now().Nanosecond()+1)
		node3 := fmt.Sprintf("unix:///tmp/fail3-%d.sock", time.Now().Nanosecond()+2)

		var successCount int
		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			successCount++
		}

		// Execute: all nodes fail
		err := RequestMultipleCn(ctx, []string{node1, node2, node3}, cli, genRequest, handleValidResponse, nil)

		// Verify error is returned with zero successes
		assert.Error(t, err, "Should return error when all nodes fail")
		assert.Equal(t, 0, successCount, "No nodes should succeed")
	})
}

// TestRequestMultipleCn_EmptyNodeAddress verifies handling of empty node addresses
func TestRequestMultipleCn_EmptyNodeAddress(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_empty_node"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Mix of valid and empty addresses
		nodes := []string{addr, "", addr}

		var successCount int
		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			if rsp != nil && rsp.GetCacheInfoResponse != nil {
				successCount++
			}
		}

		// Execute: should skip empty address
		err := RequestMultipleCn(ctx, nodes, cli, genRequest, handleValidResponse, nil)

		// Verify empty address is skipped
		assert.NoError(t, err, "Should succeed when valid nodes succeed")
		assert.Equal(t, 2, successCount, "Should process 2 valid nodes")
	})
}

// TestRequestMultipleCn_ConcurrentSafety verifies that concurrent requests can
// create and share the client's backend for the target CN without races.
func TestRequestMultipleCn_ConcurrentSafety(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_concurrent"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Keep the backend cold so these requests exercise concurrent backend
		// creation and waiter wakeup as well as concurrent Send calls.
		nodes := []string{addr, addr, addr}

		var successCount int
		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			if rsp != nil && rsp.GetCacheInfoResponse != nil {
				successCount++
			}
		}

		// Execute concurrent sends.
		err := RequestMultipleCn(ctx, nodes, cli, genRequest, handleValidResponse, nil)

		assert.NoError(t, err)
		assert.Equal(t, 3, successCount, "All nodes should succeed")
	})
}

// TestRequestMultipleCn_NoGoroutineLeak verifies goroutines are cleaned up
func TestRequestMultipleCn_NoGoroutineLeak(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_no_leak"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		// Use a long timeout to avoid timing issues on slow systems.
		// The actual cancellation is controlled precisely via events.
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Hour)
		defer cancel()

		// Mix of valid and invalid nodes
		node1 := addr
		node2 := fmt.Sprintf("unix:///tmp/slow-%d.sock", time.Now().Nanosecond())

		// Channel to block node1's response processing
		node1ResponseBlocked := make(chan struct{})

		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			if nodeAddr == node1 {
				// Block node1's response processing, but check context to avoid deadlock
				// If context is canceled, return early to allow RequestMultipleCn to complete
				select {
				case <-node1ResponseBlocked:
					// Unblocked, continue processing
				case <-ctx.Done():
					// Context canceled, return early to avoid deadlock
					return
				}
			}
		}

		// Start RequestMultipleCn in a goroutine
		done := make(chan struct{})
		go func() {
			_ = RequestMultipleCn(ctx, []string{node1, node2}, cli, genRequest, handleValidResponse, nil)
			close(done)
		}()

		// Cancel context immediately to trigger timeout (event-driven, no sleep)
		cancel()

		// Wait for RequestMultipleCn to complete with 10s protection
		select {
		case <-done:
			// RequestMultipleCn completed successfully
		case <-time.After(10 * time.Second):
			t.Fatal("Test hung - 10s protection triggered")
		}

		// Unblock node1's response processing (cleanup) in case it's still waiting
		// Close the channel so any waiting handler goroutines can proceed
		close(node1ResponseBlocked)
	})
}

// TestRequestMultipleCn_InvalidResponseCallback verifies that handleInvalidResponse
// is called for all types of failures (network error, handler panic, type error)
func TestRequestMultipleCn_InvalidResponseCallback(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_invalid_callback"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Pre-create backend for node1
		warmupReq := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
		warmupReq.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
		_, _ = cli.SendMessage(ctx, addr, warmupReq)

		// Use short timeout for the actual test
		testCtx, testCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer testCancel()

		// 2 nodes: one success, one network fail
		node1 := addr
		node2 := fmt.Sprintf("unix:///tmp/fail-%d.sock", time.Now().Nanosecond())

		var invalidNodes []string
		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			// Normal processing
		}

		handleInvalidResponse := func(nodeAddr string, _ error) {
			invalidNodes = append(invalidNodes, nodeAddr)
		}

		// Execute
		err := RequestMultipleCn(testCtx, []string{node1, node2}, cli, genRequest, handleValidResponse, handleInvalidResponse)

		// Verify handleInvalidResponse is called for network failure
		assert.Error(t, err, "Should return error")
		assert.Equal(t, 1, len(invalidNodes), "Should call handleInvalidResponse for failed node")
		assert.Equal(t, node2, invalidNodes[0], "Invalid node should be the network failed node")
	})
}

// TestRequestMultipleCn_FailedNodesOnlyRealAddresses verifies that failedNodes
// contains only real node addresses, not synthetic strings like "context timeout"
func TestRequestMultipleCn_FailedNodesOnlyRealAddresses(t *testing.T) {
	defer leaktest.AfterTest(t)()

	cn := metadata.CNService{ServiceID: "test_failed_nodes"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		// Use a long timeout to avoid timing issues on slow systems.
		// The actual cancellation is controlled precisely via events.
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Hour)
		defer cancel()

		node1 := fmt.Sprintf("unix:///tmp/node1-%d.sock", time.Now().Nanosecond())
		node2 := fmt.Sprintf("unix:///tmp/node2-%d.sock", time.Now().Nanosecond()+1)

		var capturedFailedNodes []string
		genRequest := func() *pb.Request {
			req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
			req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
			return req
		}

		handleValidResponse := func(nodeAddr string, rsp *pb.Response) {
			// Won't be called due to timeout
		}

		handleInvalidResponse := func(nodeAddr string, _ error) {
			capturedFailedNodes = append(capturedFailedNodes, nodeAddr)
		}

		// Start RequestMultipleCn in a goroutine
		var err error
		done := make(chan struct{})
		go func() {
			err = RequestMultipleCn(ctx, []string{node1, node2}, cli, genRequest, handleValidResponse, handleInvalidResponse)
			close(done)
		}()

		// Cancel context immediately to trigger timeout (event-driven, no sleep)
		cancel()

		// Wait for RequestMultipleCn to complete with 10s protection
		select {
		case <-done:
			// Test completed
		case <-time.After(10 * time.Second):
			t.Fatal("Test hung - 10s protection triggered")
		}

		// Verify error
		assert.Error(t, err, "Should return error on timeout")
		// Accept both "context canceled" (from cancel()) and "context deadline exceeded" (from timeout)
		errStr := err.Error()
		assert.True(t,
			strings.Contains(errStr, "context canceled") || strings.Contains(errStr, "context deadline exceeded"),
			"Error should indicate context termination, got: %s", errStr)

		// Key verification: failedNodes should only contain real addresses
		// NOT synthetic strings like "context timeout"
		for _, failedNode := range capturedFailedNodes {
			// Each failedNode should be a real node address (unix://...)
			assert.True(t, failedNode == node1 || failedNode == node2,
				"failedNodes should only contain real node addresses, got: %s", failedNode)
			assert.NotContains(t, failedNode, "timeout", "failedNodes should not contain 'timeout' string")
			assert.NotContains(t, failedNode, "context", "failedNodes should not contain 'context' string")
		}
	})
}

type stubQueryClient struct {
	beforeReply func()
	err         error
	response    *pb.Response
	released    []*pb.Response
}

func (*stubQueryClient) ServiceID() string { return "query-test" }

func (c *stubQueryClient) SendMessage(context.Context, string, *pb.Request) (*pb.Response, error) {
	if c.beforeReply != nil {
		c.beforeReply()
	}
	return c.response, c.err
}

func (*stubQueryClient) NewRequest(method pb.CmdMethod) *pb.Request {
	return &pb.Request{CmdMethod: method}
}

func (c *stubQueryClient) Release(r *pb.Response) { c.released = append(c.released, r) }
func (*stubQueryClient) Close() error             { return nil }

func TestRequestMultipleCn_Cancellation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"before successful reply", nil},
		{"after failure", moerr.NewBackendCannotConnectNoCtx()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			// RefreshSessionAuth can return both a response and an error.
			qc := &stubQueryClient{err: tc.cause, response: &pb.Response{}}
			if tc.cause == nil {
				// A ready RPC reply can win the race with ctx.Done().
				qc.beforeReply = cancel
			}
			var received *pb.Response
			var failedAddr string
			var cause error
			done := make(chan error, 1)
			go func() {
				done <- RequestMultipleCn(ctx, []string{"cn"}, qc,
					func() *pb.Request { return qc.NewRequest(pb.CmdMethod_RefreshSessionAuth) },
					func(_ string, rsp *pb.Response) { received = rsp },
					func(addr string, err error) {
						failedAddr, cause = addr, err
						cancel()
					})
			}()
			select {
			case err := <-done:
				assert.EqualError(t, err, "internal error: RequestMultipleCn : context canceled")
			case <-time.After(10 * time.Second):
				t.Fatal("RequestMultipleCn did not finish after cancellation")
			}
			if tc.cause == nil {
				assert.Same(t, qc.response, received)
				assert.Empty(t, failedAddr)
				assert.NoError(t, cause)
			} else {
				assert.Nil(t, received)
				assert.Equal(t, "cn", failedAddr)
				assert.Same(t, tc.cause, cause)
			}
			if assert.Len(t, qc.released, 1) {
				assert.Same(t, qc.response, qc.released[0])
			}
		})
	}
}

// TestRequestMultipleCn_ResponseErrorWithDeadlineExceeded verifies that a
// deadline error returned by QueryClient is promoted to the distributed
// request's deadline error, even when the caller context is still active.
func TestRequestMultipleCn_ResponseErrorWithDeadlineExceeded(t *testing.T) {
	qt := &stubQueryClient{err: context.DeadlineExceeded}
	var successCount int

	err := RequestMultipleCn(
		context.Background(),
		[]string{"deadline-cn"},
		qt,
		func() *pb.Request {
			return qt.NewRequest(pb.CmdMethod_GetCacheInfo)
		},
		func(string, *pb.Response) {
			successCount++
		},
		nil,
	)

	assert.EqualError(t, err, "internal error: RequestMultipleCn : context deadline exceeded")
	assert.Zero(t, successCount, "deadline responses must not invoke the valid response handler")
}
