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

//go:build !mo_nightly_fault_injection

package logservice

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

const logFaultControlCompiled = false

// Production binaries never accept the state-changing LogService control RPC,
// even if a deployment accidentally enables the runtime test flag.
func (s *Service) handleFaultInject(ctx context.Context, req pb.Request) pb.Response {
	resp := getResponse(req)
	resp.ErrorCode, resp.ErrorMessage = toErrorCode(
		moerr.NewNotSupported(ctx, "logservice fault injection is unavailable in this build"))
	return resp
}

func (s *Service) shouldDropLogServiceReply(context.Context, pb.MethodType, bool) bool {
	return false
}

func (s *Service) shouldFailAppendBeforeCommit(context.Context, bool) bool {
	return false
}
