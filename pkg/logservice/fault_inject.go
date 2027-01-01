// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logservice

import (
	"context"
	"sync"
	"time"

	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

// InjectFault sends one bounded control request to a LogStore. The server
// accepts it only in a nightly fault-injection build with the runtime flag set.
//
// The request uses the connection options of hakeeper, the HAKeeper client of the
// caller.
func InjectFault(
	ctx context.Context, sid string, hakeeper CNHAKeeperClient, address, command, parameter string,
) (string, error) {
	if c, ok := hakeeper.(*managedHAKeeperClient); ok {
		ctx = addBackendOptions(ctx, c.cfg.BackendOptions)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	respPool := &sync.Pool{}
	respPool.New = func() any { return &RPCResponse{pool: respPool} }
	client, err := getRPCClient(ctx, sid, address, respPool,
		defaultMaxMessageSize, false, 5*time.Second, "fault-inject")
	if err != nil {
		return "", err
	}
	defer client.Close()
	req := &RPCRequest{Request: pb.Request{
		Method: pb.FAULT_INJECT,
		FaultInjectRequest: &pb.FaultInjectRequest{
			Method: command, Parameters: parameter,
		},
	}}
	future, err := client.Send(ctx, address, req)
	if err != nil {
		return "", err
	}
	defer future.Close()
	msg, err := future.Get()
	if err != nil {
		return "", err
	}
	resp := msg.(*RPCResponse)
	defer resp.Release()
	if err := toError(ctx, resp.Response); err != nil {
		return "", err
	}
	return resp.FaultInjectResult, nil
}
