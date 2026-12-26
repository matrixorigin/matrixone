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

package cnservice

import (
	"context"
	"errors"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

func (s *service) registerGCReader(parent context.Context, reader pb.GCReader) error {
	ctx, cancel := context.WithTimeout(parent, s.cfg.HAKeeper.DiscoveryTimeout.Duration)
	defer cancel()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		details, err := s._hakeeperClient.GetClusterDetails(ctx)
		if err != nil {
			return err
		}
		if details.GCReaders == nil {
			return moerr.NewNotSupported(ctx, "HAKeeper does not support GC reader registration")
		}
		err = s._hakeeperClient.UpdateGCReader(ctx, pb.GCReaderUpdate{
			Action:       pb.RegisterGCReader,
			Reader:       reader,
			Revision:     details.GCReaders.Revision,
			RemoteCutoff: details.GCReaders.RemoteCutoff,
		})
		if errors.Is(err, logservice.ErrGCReaderRegistryChanged) {
			continue
		}
		if err != nil {
			return err
		}
		s.gcReader = reader
		s.initialRemoteCutoff = details.GCReaders.RemoteCutoff
		s.logger.Info("registered GC reader", zap.String("cn", s.gcReader.CNID), zap.String("generation", s.gcReader.Generation))
		return nil
	}
}

// Called only after admission has closed and the frontend, pipelines, engine
// and transaction client have shut down successfully. Never infer a drain
// from a lost heartbeat or an empty routing table.
func (s *service) retireGCReader() error {
	// A startup failure before client construction has never admitted work.
	if (s._txnClient == nil && s.storeEngine != nil) || (s._txnClient != nil && !s._txnClient.MinTimestamp().IsEmpty()) {
		return moerr.NewInternalErrorNoCtxf("cannot confirm GC reader drain for CN %s generation %s", s.gcReader.CNID, s.gcReader.Generation)
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.HAKeeper.HeatbeatTimeout.Duration)
	defer cancel()
	return s._hakeeperClient.UpdateGCReader(ctx, pb.GCReaderUpdate{Action: pb.DrainGCReader, Reader: s.gcReader})
}
