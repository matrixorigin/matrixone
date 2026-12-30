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

package proxy

import (
	"context"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

func (s *Server) heartbeat(ctx context.Context) {
	if s.config.HAKeeper.HeartbeatInterval.Duration == 0 {
		panic("invalid heartbeat interval")
	}
	// Startup admission must not depend on waiting for the first ticker edge.
	s.doHeartbeat(ctx)
	if ctx.Err() != nil {
		return
	}
	ticker := time.NewTicker(s.config.HAKeeper.HeartbeatInterval.Duration)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.viewMetadataHeartbeatWakeup:
		}
		s.doHeartbeat(ctx)
		select {
		case <-ctx.Done():
			return
		default:
		}
	}
}

func (s *Server) doHeartbeat(ctx context.Context) {
	timeout := s.config.HAKeeper.HeartbeatTimeout.Duration
	if timeout <= 0 {
		timeout = defaultHeartbeatTimeout
	}
	heartbeatCtx, heartbeatCancel := context.WithTimeoutCause(ctx, timeout, moerr.CauseDoHeartbeat)
	batch, err := s.haKeeperClient.SendProxyHeartbeat(heartbeatCtx, s.newHeartbeat())
	if err != nil {
		err = moerr.AttachCause(heartbeatCtx, err)
		heartbeatCancel()
		s.runtime.Logger().Error("failed to send heartbeat", zap.Error(err))
	} else {
		heartbeatCancel()
		s.catalogMetadataParticipant.Observe(s.viewMetadataAdmissionGeneration, batch.CatalogMetadataBarrier)
		refreshCtx, refreshCancel := context.WithTimeoutCause(ctx, timeout, moerr.CauseDoHeartbeat)
		err = s.applyViewMetadataAdmission(refreshCtx, batch.ViewMetadataAdmission)
		refreshCancel()
		if err != nil && ctx.Err() == nil {
			s.runtime.Logger().Error("failed to apply view metadata admission response", zap.Error(err))
		}
	}
	s.configData.DecrCount()
}

func (s *Server) newHeartbeat() pb.ProxyHeartbeat {
	return pb.ProxyHeartbeat{
		UUID:                            s.config.UUID,
		ListenAddress:                   s.config.ListenAddress,
		ConfigData:                      s.configData.GetData(),
		ViewMetadataAdmissionSupported:  s.viewMetadataAdmissionGeneration != 0,
		ViewMetadataAdmissionGeneration: s.viewMetadataAdmissionGeneration,
		ViewMetadataObservedEpoch:       s.viewMetadataObservedEpoch.Load(),
		CatalogMetadataCapabilities:     &pb.CatalogMetadataCapabilities{BarrierParticipantProtocol: 1},
		CatalogMetadataAck:              s.catalogMetadataParticipant.Ack(s.viewMetadataAdmissionGeneration),
	}
}

// withdrawViewMetadataAdmission tells HAKeeper that this proxy does not route
// anymore. Otherwise the next proxy with this UUID has to wait until this one
// expires. It is called when all sessions have ended and no other heartbeat can
// follow. A failure only means that the next proxy waits.
func (s *Server) withdrawViewMetadataAdmission() {
	// While the admission is being prepared, HAKeeper waits for the proxies that
	// it knows. Leave this one to its timeout.
	admission := s.viewMetadataAdmission.Load()
	if admission == nil || !admission.Enabled ||
		admission.Generation != s.viewMetadataAdmissionGeneration {
		return
	}
	timeout := s.config.HAKeeper.HeartbeatTimeout.Duration
	if timeout <= 0 {
		timeout = defaultHeartbeatTimeout
	}
	ctx, cancel := context.WithTimeoutCause(context.Background(), timeout, moerr.CauseDoHeartbeat)
	defer cancel()
	hb := s.newHeartbeat()
	hb.ViewMetadataAdmissionSupported = false
	if _, err := s.haKeeperClient.SendProxyHeartbeat(ctx, hb); err != nil {
		s.runtime.Logger().Warn("failed to withdraw the proxy from view metadata admission",
			zap.Error(moerr.AttachCause(ctx, err)))
	}
}
