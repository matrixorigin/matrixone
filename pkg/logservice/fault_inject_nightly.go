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

//go:build mo_nightly_fault_injection

package logservice

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"go.uber.org/zap"
)

const logFaultControlCompiled = true

func (s *Service) handleFaultInject(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	if !s.cfg.EnableFaultInjection {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(
			moerr.NewNotSupported(ctx, "logservice fault injection is disabled"))
		return resp
	}
	if req.FaultInjectRequest == nil {
		resp.ErrorCode, resp.ErrorMessage = toErrorCode(
			moerr.NewNotSupported(ctx, "missing fault injection request"))
		return resp
	}
	resp.FaultInjectResult = fault.HandleFaultInject(ctx,
		req.FaultInjectRequest.Method, req.FaultInjectRequest.Parameters)
	return resp
}

func (s *Service) shouldDropLogServiceReply(ctx context.Context, method pb.MethodType, tnWAL bool) bool {
	if !s.cfg.EnableFaultInjection || !fault.Status() {
		return false
	}
	var point string
	switch method {
	case pb.APPEND:
		point = "logservice_append_reply_lost"
		if tnWAL {
			point = "logservice_append_wal_reply_lost"
		}
	case pb.READ:
		point = "logservice_read_reply_lost"
	case pb.GET_TRUNCATE:
		point = "logservice_get_truncate_reply_lost"
	case pb.LOG_HEARTBEAT:
		point = "logservice_log_heartbeat_reply_lost"
	default:
		return false
	}
	_, _, hit := fault.TriggerFaultWithContext(ctx, point)
	if hit {
		logutil.Info("logservice reply loss injected", zap.String("fault_point", point))
	}
	return hit
}

func (s *Service) shouldFailAppendBeforeCommit(ctx context.Context, tnWAL bool) bool {
	if !s.cfg.EnableFaultInjection || !fault.Status() {
		return false
	}
	point := "logservice_append_before_commit"
	if tnWAL {
		point = "logservice_append_wal_before_commit"
	}
	_, _, hit := fault.TriggerFaultWithContext(ctx, point)
	return hit
}
