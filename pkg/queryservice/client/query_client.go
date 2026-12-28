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

package client

import (
	"context"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/query"
)

var methodVersions = map[pb.CmdMethod]int64{
	// Optional cache hint; old peers may reject the command.
	pb.CmdMethod_CountCachedObjectFiles:   defines.MORPCMinVersion,
	pb.CmdMethod_ShowProcessList:          defines.MORPCVersion1,
	pb.CmdMethod_AlterAccount:             defines.MORPCVersion1,
	pb.CmdMethod_KillConn:                 defines.MORPCVersion1,
	pb.CmdMethod_TraceSpan:                defines.MORPCVersion1,
	pb.CmdMethod_GetLockInfo:              defines.MORPCVersion1,
	pb.CmdMethod_GetTxnInfo:               defines.MORPCVersion1,
	pb.CmdMethod_GetCacheInfo:             defines.MORPCVersion1,
	pb.CmdMethod_SyncCommit:               defines.MORPCVersion1,
	pb.CmdMethod_GetCommit:                defines.MORPCVersion1,
	pb.CmdMethod_RunTask:                  defines.MORPCVersion1,
	pb.CmdMethod_RemoveRemoteLockTable:    defines.MORPCVersion1,
	pb.CmdMethod_GetLatestBind:            defines.MORPCVersion1,
	pb.CmdMethod_UnsubscribeTable:         defines.MORPCVersion1,
	pb.CmdMethod_GetCacheData:             defines.MORPCVersion1,
	pb.CmdMethod_GetStatsInfo:             defines.MORPCVersion1,
	pb.CmdMethod_GetPipelineInfo:          defines.MORPCVersion1,
	pb.CmdMethod_GetProtocolVersion:       defines.MORPCMinVersion, // To make sure these methods are compatible with all versions.
	pb.CmdMethod_SetProtocolVersion:       defines.MORPCMinVersion,
	pb.CmdMethod_CoreDumpConfig:           defines.MORPCMinVersion,
	pb.CmdMethod_MigrateConnFrom:          defines.MORPCVersion1,
	pb.CmdMethod_MigrateConnTo:            defines.MORPCVersion1,
	pb.CmdMethod_MigrateConnToSnapshot:    defines.MORPCVersion1,
	pb.CmdMethod_ReloadAutoIncrementCache: defines.MORPCVersion1,
	pb.CmdMethod_CtlReader:                defines.MORPCVersion1,
	pb.CmdMethod_ResetSession:             defines.MORPCVersion1,
	// Cache reuse must revalidate against a CN that understands the refresh
	// request; older protocol versions fail closed and route a fresh backend.
	pb.CmdMethod_RefreshSessionAuth:              defines.MORPCVersion14,
	pb.CmdMethod_SetVectorIndexFreshnessInterval: defines.MORPCMinVersion,
	pb.CmdMethod_GOMAXPROCS:                      defines.MORPCVersion3,
	pb.CmdMethod_GOMEMLIMIT:                      defines.MORPCVersion3,
	pb.CmdMethod_FileServiceCache:                defines.MORPCVersion3,
	pb.CmdMethod_FileServiceCacheEvict:           defines.MORPCVersion3,
	pb.CmdMethod_MetadataCache:                   defines.MORPCVersion4,
	pb.CmdMethod_GOGCPercent:                     defines.MORPCVersion4,
	pb.CmdMethod_FaultInject:                     defines.MORPCVersion4,
	pb.CmdMethod_CtlMoTableStats:                 defines.MORPCVersion4,
	pb.CmdMethod_WorkspaceThreshold:              defines.MORPCVersion4,
	pb.CmdMethod_MinTimestamp:                    defines.MORPCVersion4,
	pb.CmdMethod_CtlPrefetchOnSubscribed:         defines.MORPCVersion4,
	pb.CmdMethod_ISCPDrainConsumer:               defines.MORPCVersion4,
	pb.CmdMethod_IcebergCacheInvalidate:          defines.MORPCVersion4,
	pb.CmdMethod_MongoDBClientRetire:             defines.MORPCVersion5,
}

type queryClient struct {
	serviceID   string
	client      morpc.RPCClient
	pool        morpc.MessagePool[*pb.Request, *pb.Response]
	cacheProbes sync.Map
}

var errCacheProbeBusy = moerr.NewInvalidStateNoCtx("query cache probe already pending for peer")

type QueryClient interface {
	ServiceID() string
	// SendMessage send message to a cache server.
	// For CountCachedObjectFiles and GetProtocolVersion, SendMessage consumes req even on error.
	// For RefreshSessionAuth, the response is returned with any error when it
	// carries a response body; the caller must Release it.
	SendMessage(ctx context.Context, address string, req *pb.Request) (*pb.Response, error)
	// NewRequest creates a new request by cmd method.
	NewRequest(pb.CmdMethod) *pb.Request
	// Release releases the response.
	Release(*pb.Response)
	// Close closes the cache client.
	Close() error
}

func NewQueryClient(sid string, cfg morpc.Config) (QueryClient, error) {
	pool := morpc.NewMessagePool(
		func() *pb.Request { return &pb.Request{} },
		func() *pb.Response { return &pb.Response{} },
	)
	c, err := cfg.NewClient(
		sid,
		"query-client",
		func() morpc.Message {
			return pool.AcquireResponse()
		},
	)
	if err != nil {
		return nil, err
	}
	cc := &queryClient{
		serviceID: sid,
		client:    c,
		pool:      pool,
	}
	return cc, nil
}

func (c *queryClient) ServiceID() string {
	return c.serviceID
}

// SendMessage implements the QueryService interface.
func (c *queryClient) SendMessage(ctx context.Context, address string, req *pb.Request) (*pb.Response, error) {
	// The writer may recycle an owned request before Get returns.
	method := req.CmdMethod
	var release func(morpc.Message)
	if method == pb.CmdMethod_CountCachedObjectFiles || method == pb.CmdMethod_GetProtocolVersion {
		if err := ctx.Err(); err != nil {
			c.pool.ReleaseRequest(req)
			return nil, err
		}
	}
	if method == pb.CmdMethod_CountCachedObjectFiles {
		// Cache placement is optional. Hold at most one unsent probe per peer,
		// even if the SQL that queued it has already stopped waiting.
		if _, pending := c.cacheProbes.LoadOrStore(address, struct{}{}); pending {
			c.pool.ReleaseRequest(req)
			return nil, errCacheProbeBusy
		}
		release = func(message morpc.Message) {
			c.cacheProbes.Delete(address)
			c.pool.ReleaseRequest(message.(*pb.Request))
		}
	} else if method == pb.CmdMethod_GetProtocolVersion {
		release = func(message morpc.Message) {
			c.pool.ReleaseRequest(message.(*pb.Request))
		}
	}
	if release != nil {
		ctx = morpc.WithRequestRelease(ctx, release)
	}

	f, err := c.send(ctx, address, req)
	if err != nil {
		if release != nil {
			release(req)
		}
		return nil, err
	}
	defer f.Close()
	v, err := f.Get()
	if err != nil {
		return nil, err
	}
	resp := v.(*pb.Response)
	if method == pb.CmdMethod_RefreshSessionAuth && resp.RefreshSessionAuthResponse != nil {
		// A mixed-version CN may attach rejection flags to a response that also
		// carries an RPC error. Keep the response so callers can distinguish a
		// deterministic rejection from a transient backend failure.
		return resp, resp.UnwrapError()
	}
	return c.unwrapResponseError(resp)
}

func (c *queryClient) send(ctx context.Context, address string, req *pb.Request) (*morpc.Future, error) {
	if address == "" {
		return nil, moerr.NewInternalErrorf(ctx, "invalid CN query address %s", address)
	}
	if err := checkMethodVersion(ctx, c.serviceID, req); err != nil {
		return nil, err
	}
	return c.client.Send(ctx, address, req)
}

// NewRequest implements the QueryService interface.
func (c *queryClient) NewRequest(method pb.CmdMethod) *pb.Request {
	req := c.pool.AcquireRequest()
	req.CmdMethod = method
	return req
}

// Release implements the QueryService interface.
func (c *queryClient) Release(resp *pb.Response) {
	c.pool.ReleaseResponse(resp)
}

// Close implements the CacheService interface.
func (c *queryClient) Close() error {
	return c.client.Close()
}

func (c *queryClient) unwrapResponseError(resp *pb.Response) (*pb.Response, error) {
	if err := resp.UnwrapError(); err != nil {
		c.pool.ReleaseResponse(resp)
		return nil, err
	}
	return resp, nil
}

func checkMethodVersion(ctx context.Context, service string, req *pb.Request) error {
	return runtime.CheckMethodVersion(ctx, service, methodVersions, req)
}
