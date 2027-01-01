// Copyright 2021 - 2022 Matrix Origin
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

package cnclient

import (
	"context"

	"github.com/fagongzi/goetty/v2"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
)

func (cfg *PipelineConfig) fill() {
	if cfg.MaxSenderNumber <= 0 {
		cfg.MaxSenderNumber = dfMaxSenderNumber
	}
	if cfg.ReadBufferSize < 0 {
		cfg.ReadBufferSize = dfClientReadBufferSize
	}
	if cfg.WriteBufferSize < 0 {
		cfg.WriteBufferSize = dfClientWriteBufferSize
	}
	if cfg.TimeOutForEachConnect <= 0 {
		cfg.TimeOutForEachConnect = dfConnectTimeout
	}
	if cfg.ConnectAttemptTimeout <= 0 {
		cfg.ConnectAttemptTimeout = dfConnectAttemptTimeout
	}
	if cfg.ConnectAttemptTimeout > cfg.TimeOutForEachConnect {
		cfg.ConnectAttemptTimeout = cfg.TimeOutForEachConnect
	}
}

func GetPipelineClient(
	sid string,
) PipelineClient {
	v, ok := runtime.ServiceRuntime(sid).GetGlobalVariables(runtime.PipelineClient)
	if !ok {
		return nil
	}
	return v.(PipelineClient)
}

type pipelineClient struct {
	client morpc.RPCClient
}

func pipelineBackendCreateOptions(cfg *PipelineConfig) []morpc.ClientOption {
	// A scheduled Pipeline scope is pinned to one remote CN. Bound both global
	// factory admission and all connect/retry attempts for that fixed address so
	// a stale cluster-service route fails the statement instead of inheriting a
	// potentially day-long SQL context. The configured backend-connect budget
	// bounds each of the two wait phases, so the total wait is finite and at most
	// twice that value. It is always positive after cfg.fill().
	return []morpc.ClientOption{
		morpc.WithClientParallelStreamExpansion(),
		morpc.WithClientAutoCreateQueueWaitTimeout(cfg.TimeOutForEachConnect),
		morpc.WithClientAutoCreateWaitTimeout(cfg.TimeOutForEachConnect),
	}
}

func NewPipelineClient(
	sid string,
	localServiceAddress string,
	cfg *PipelineConfig,
) (PipelineClient, error) {
	logger := logutil.GetGlobalLogger().Named("cn-backend")

	cfg.fill()

	c := &pipelineClient{}

	codec := morpc.NewMessageCodec(
		sid,
		func() morpc.Message { return AcquireMessage() },
		morpc.WithCodecMaxBodySize(int(cfg.RPC.MaxMessageSize)),
	)
	factory := morpc.NewGoettyBasedBackendFactory(
		codec,
		morpc.WithBackendGoettyOptions(
			goetty.WithSessionRWBUfferSize(
				cfg.ReadBufferSize,
				cfg.WriteBufferSize,
			),
			goetty.WithSessionReleaseMsgFunc(
				func(v any) {
					m := v.(morpc.RPCMessage)
					if !m.InternalMessage() {
						ReleaseMessage(m.Message.(*pipeline.Message))
					}
				},
			),
		),
		morpc.WithBackendReadTimeout(defaultRPCTimeout),
		morpc.WithBackendConnectTimeout(cfg.TimeOutForEachConnect),
		morpc.WithBackendConnectAttemptTimeout(cfg.ConnectAttemptTimeout),
		// Exclusive streams can already have spent part of their wait budget
		// on earlier backends for this CN. Retry the first timeout promptly.
		morpc.WithBackendInitialDialTimeout(cfg.ConnectAttemptTimeout),
		morpc.WithBackendLogger(logger),
		morpc.WithBackendSecurity(cfg.Security),
	)

	clientOptions := make([]morpc.ClientOption, 0, 2)
	clientOptions = append(clientOptions,
		morpc.WithClientMaxBackendPerHost(cfg.MaxSenderNumber),
		morpc.WithClientLogger(logger),
	)
	clientOptions = append(clientOptions, pipelineBackendCreateOptions(cfg)...)
	cli, err := morpc.NewClient(
		"pipeline-client",
		factory,
		clientOptions...,
	)
	if err != nil {
		return nil, err
	}

	c.client = cli
	return c, nil
}

func (c *pipelineClient) NewStream(ctx context.Context, backend string) (morpc.Stream, error) {
	return c.client.NewStream(ctx, backend, true)
}

func (c *pipelineClient) Raw() morpc.RPCClient {
	return c.client
}

func (c *pipelineClient) Close() error {
	return c.client.Close()
}
