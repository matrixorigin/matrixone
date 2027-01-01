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
	"sync"

	"github.com/lni/dragonboat/v4/logger"
	"github.com/pkg/errors"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	pb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
)

// QueryService is used to send query request to another CN service.
type QueryService interface {
	// ServiceID return the uuid of current CN service
	ServiceID() string
	// Start starts the service.
	Start() error
	// Close closes the service.
	Close() error
	// AddHandleFunc add message handler.
	AddHandleFunc(method pb.CmdMethod, h func(context.Context, *pb.Request, *pb.Response, *morpc.Buffer) error, async bool)
	// SetReleaseFunc sets the release handler.
	SetReleaseFunc(resp *pb.Response, f func())
}

// queryService is a query service started in CN service.
type queryService struct {
	// serviceID is the UUID of CN service.
	serviceID string
	handler   morpc.MethodBasedServer[*pb.Request, *pb.Response]

	mu struct {
		sync.Mutex
		releaser map[*pb.Response]func()
	}
}

// NewQueryService creates a new queryService instance.
func NewQueryService(serviceID string, address string, cfg morpc.Config) (QueryService, error) {
	serviceName := "query-service"
	qs := &queryService{
		serviceID: serviceID,
	}

	qs.mu.releaser = make(map[*pb.Response]func())

	pool := morpc.NewMessagePool(
		func() *pb.Request { return &pb.Request{} },
		func() *pb.Response { return &pb.Response{} })

	h, err := morpc.NewMessageHandler(serviceID, serviceName, address, cfg, pool,
		morpc.WithHandlerRespReleaseFunc[*pb.Request, *pb.Response](func(m morpc.Message) {
			resp := m.(*pb.Response)
			if resp.CmdMethod == pb.CmdMethod_GetCacheData {
				qs.mu.Lock()
				release := qs.mu.releaser[resp]
				delete(qs.mu.releaser, resp)
				qs.mu.Unlock()
				if release != nil {
					release()
				}
			}
			pool.ReleaseResponse(resp)
		}),
	)
	if err != nil {
		return nil, err
	}
	qs.handler = h
	qs.initHandleFunc()
	return qs, nil
}

// AddHandleFunc implements the QueryService interface.
func (s *queryService) AddHandleFunc(method pb.CmdMethod, h func(context.Context, *pb.Request, *pb.Response, *morpc.Buffer) error, async bool) {
	s.handler.RegisterMethod(uint32(method), h, async)
}

// SetReleaseFunc implements the QueryService interface.
func (s *queryService) SetReleaseFunc(resp *pb.Response, f func()) {
	if f == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mu.releaser[resp] = f
}

func (s *queryService) initHandleFunc() {
	s.AddHandleFunc(pb.CmdMethod_GetProtocolVersion, s.handleGetProtocolVersion(), false)
	s.AddHandleFunc(pb.CmdMethod_SetProtocolVersion, s.handleSetProtocolVersion(), false)
	s.AddHandleFunc(pb.CmdMethod_SetVectorIndexFreshnessInterval, s.handleSetVectorIndexFreshnessInterval(), false)
	s.AddHandleFunc(pb.CmdMethod_CoreDumpConfig, handleCoreDumpConfig, false)
}

// Start implements the QueryService interface.
func (s *queryService) Start() error {
	return s.handler.Start()
}

// Close implements the QueryService interface.
func (s *queryService) Close() error {
	return s.handler.Close()
}

func (s *queryService) ServiceID() string {
	return s.serviceID
}

type nodeResponse struct {
	nodeAddr string
	response *pb.Response
	err      error
}

// RequestMultipleCn dispatches in parallel and delivers responses serially.
// The failure callback receives each cause before wrapping, even when another
// node has already failed. Any failure still makes the request return an error.
func RequestMultipleCn(ctx context.Context,
	nodes []string,
	qc client.QueryClient,
	genRequest func() *pb.Request,
	handleValidResponse func(string, *pb.Response),
	handleInvalidResponse func(string, error),
) error {
	if genRequest == nil {
		return moerr.NewInternalError(ctx, "invalid request generate function")
	}
	if handleValidResponse == nil {
		return moerr.NewInternalError(ctx, "invalid response handle function")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	results := make(chan nodeResponse, len(nodes))
	pending := 0
	for _, addr := range nodes {
		if addr == "" {
			continue
		}
		pending++
		go func() {
			req := genRequest()
			logger.GetLogger("RequestMultipleCn").Infof("[send request]%s send request %s to %s", qc.ServiceID(), req.CmdMethod.String(), addr)
			resp, err := qc.SendMessage(ctx, addr, req)
			results <- nodeResponse{nodeAddr: addr, response: resp, err: err}
		}()
	}

	deliver := func(r nodeResponse) (err error) {
		if r.response != nil {
			defer qc.Release(r.response)
		}
		if r.err != nil {
			return r.err
		}
		if r.response == nil {
			return moerr.NewInternalErrorf(ctx, "empty response from %s", r.nodeAddr)
		}
		defer func() {
			if cause := recover(); cause != nil {
				logger.GetLogger("RequestMultipleCn").Errorf("[handler panic] %s handleValidResponse panicked for %s: %v", qc.ServiceID(), r.nodeAddr, cause)
				err = moerr.NewInternalErrorf(ctx, "handleValidResponse panicked for %s", r.nodeAddr)
			}
		}()
		handleValidResponse(r.nodeAddr, r.response)
		return nil
	}
	var failedNodes []string
	recordFailure := func(addr string, err error) {
		failedNodes = append(failedNodes, addr)
		if handleInvalidResponse == nil {
			return
		}
		defer func() {
			if cause := recover(); cause != nil {
				logger.GetLogger("RequestMultipleCn").Errorf("[handler panic] %s handleInvalidResponse panicked for %s: %v", qc.ServiceID(), addr, cause)
			}
		}()
		handleInvalidResponse(addr, err)
	}

	// Each sender emits exactly once. Drain even after cancellation so every
	// response is returned to the pool, including responses carrying errors.
	var retErr error
	for range pending {
		res := <-results
		err := deliver(res)
		if err == nil {
			continue
		}
		switch {
		case errors.Is(err, context.Canceled):
			retErr = moerr.NewInternalError(ctx, "RequestMultipleCn : context canceled")
		case errors.Is(err, context.DeadlineExceeded):
			retErr = moerr.NewInternalError(ctx, "RequestMultipleCn : context deadline exceeded")
		case retErr == nil:
			retErr = errors.Wrapf(err, "failed to get result from %s", res.nodeAddr)
		}
		recordFailure(res.nodeAddr, err)
	}
	// A ready response can win the race with cancellation in the RPC client.
	if err := ctx.Err(); err != nil {
		retErr = moerr.NewInternalErrorf(ctx, "RequestMultipleCn : %s", err)
	}
	if retErr != nil {
		logger.GetLogger("RequestMultipleCn").Errorf(
			"[request failed] %s distributed request to %d nodes: %d succeeded, %d failed, failed nodes: %v, error: %v",
			qc.ServiceID(), pending, pending-len(failedNodes), len(failedNodes), failedNodes, retErr,
		)
	}
	return retErr
}
