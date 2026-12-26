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
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

type gcReaderKeeper struct {
	logservice.CNHAKeeperClient
	registry *pb.GCReaderRegistry
	updates  []pb.GCReaderUpdate
	err      error
}

func (k *gcReaderKeeper) Close() error { return nil }

func (k *gcReaderKeeper) GetClusterDetails(context.Context) (pb.ClusterDetails, error) {
	return pb.ClusterDetails{GCReaders: k.registry}, nil
}

func (k *gcReaderKeeper) UpdateGCReader(ctx context.Context, u pb.GCReaderUpdate) error {
	k.updates = append(k.updates, u)
	if k.err == logservice.ErrGCReaderRegistryChanged {
		k.registry.Revision++
		k.err = nil
		return logservice.ErrGCReaderRegistryChanged
	}
	return k.err
}

type gcReaderTxns struct {
	client.TxnClient
	min    timestamp.Timestamp
	cutoff timestamp.Timestamp
}

func (*gcReaderTxns) Close() error { return nil }

func (c *gcReaderTxns) MinTimestamp() timestamp.Timestamp { return c.min }

func (c *gcReaderTxns) FenceRemoteSnapshots(ts timestamp.Timestamp) timestamp.Timestamp {
	c.cutoff = ts
	return ts
}

func TestGCReaderAdmissionAndDrain(t *testing.T) {
	hk := &gcReaderKeeper{}
	txns := &gcReaderTxns{}
	r := pb.GCReader{CNID: "cn", Generation: uuid.NewString(), QueryAddress: "query"}
	s := &service{cfg: &Config{}, logger: zap.NewNop(), _hakeeperClient: hk, _txnClient: txns}
	s.cfg.HAKeeper.DiscoveryTimeout.Duration = time.Second
	s.cfg.HAKeeper.HeatbeatTimeout.Duration = time.Second
	require.Error(t, s.registerGCReader(t.Context(), r))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, s.registerGCReader(ctx, r), context.Canceled)
	require.Empty(t, hk.updates)
	require.Empty(t, s.gcReader.Generation)
	hk.registry = &pb.GCReaderRegistry{}
	hk.err = logservice.ErrGCReaderRegistryChanged
	require.NoError(t, s.registerGCReader(t.Context(), r))
	require.Equal(t, []pb.GCReaderUpdate{
		{Action: pb.RegisterGCReader, Reader: r},
		{Action: pb.RegisterGCReader, Reader: r, Revision: 1},
	}, hk.updates)
	txns.min = timestamp.Timestamp{PhysicalTime: 42}
	var resp query.Response
	require.NoError(t, s.handleGetMinTimestamp(t.Context(), nil, &resp, nil))
	require.Equal(t, r.Generation, resp.MinTimestampResponse.GCGeneration)
	require.Equal(t, r.CNID, resp.MinTimestampResponse.CNID)
	require.Equal(t, txns.min, resp.MinTimestampResponse.MinTimestamp)
	req := &query.Request{GCRemoteFence: &query.GCRemoteFence{CNID: r.CNID, Generation: uuid.NewString(), Cutoff: txns.min}}
	require.Error(t, s.handleGetMinTimestamp(t.Context(), req, &resp, nil))
	require.True(t, txns.cutoff.IsEmpty())
	req.GCRemoteFence.Generation = r.Generation
	require.NoError(t, s.handleGetMinTimestamp(t.Context(), req, &resp, nil))
	require.Equal(t, txns.min, txns.cutoff)
	require.Equal(t, txns.min, *resp.MinTimestampResponse.AppliedRemoteCutoff)
	require.Error(t, s.retireGCReader())
	require.Len(t, hk.updates, 2)
	txns.min = timestamp.Timestamp{}
	hk.err = context.DeadlineExceeded
	require.ErrorIs(t, s.retireGCReader(), context.DeadlineExceeded)
	require.Equal(t, pb.GCReaderUpdate{Action: pb.DrainGCReader, Reader: r}, hk.updates[2])
}
