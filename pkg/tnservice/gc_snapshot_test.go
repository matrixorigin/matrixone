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

package tnservice

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/stretchr/testify/require"
)

type snapshotMembership struct {
	logservice.TNHAKeeperClient
	stores []pb.CNStore
	err    error
}

func (m snapshotMembership) GetClusterDetails(ctx context.Context) (pb.ClusterDetails, error) {
	return pb.ClusterDetails{CNStores: m.stores}, m.err
}

type snapshotClient struct {
	client.QueryClient
	t        *testing.T
	released int
}

func (c *snapshotClient) NewRequest(method query.CmdMethod) *query.Request {
	require.Equal(c.t, query.CmdMethod_MinTimestamp, method)
	return &query.Request{}
}
func (c *snapshotClient) Release(*query.Response) { c.released++ }
func (c *snapshotClient) SendMessage(ctx context.Context, address string, _ *query.Request) (*query.Response, error) {
	_, ok := ctx.Deadline()
	require.True(c.t, ok)
	var ts types.TS
	switch address {
	case "reader":
		ts = types.BuildTS(10, 5)
	case "oldest":
		ts = types.BuildTS(10, 2)
	case "idle":
	case "missing":
		return &query.Response{}, nil
	case "invalid":
		ts = types.BuildTS(-1, 0)
	case "failed":
		return nil, context.DeadlineExceeded
	default:
		c.t.Fatalf("unexpected address %q", address)
	}
	return &query.Response{MinTimestampResponse: &query.MinTimestampResponse{MinTimestamp: ts.ToTimestamp()}}, nil
}
func TestGCMinActiveSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name      string
		addresses []string
		want      types.TS
		releases  int
		fail      bool
	}{
		{"draining reader", []string{"reader", "oldest", "idle"}, types.BuildTS(10, 2), 3, false},
		{"all idle", []string{"idle", "idle"}, types.TS{}, 2, false},
		{"empty membership", nil, types.TS{}, 0, true},
		{"missing address", []string{""}, types.TS{}, 0, true},
		{"partial failure", []string{"reader", "failed"}, types.TS{}, 1, true},
		{"missing response", []string{"missing"}, types.TS{}, 1, true},
		{"invalid timestamp", []string{"invalid"}, types.TS{}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			membership := snapshotMembership{}
			for _, addr := range tc.addresses {
				cn := pb.CNStore{QueryAddress: addr}
				if addr == "oldest" {
					cn.WorkState = metadata.WorkState_Draining
				}
				membership.stores = append(membership.stores, cn)
			}
			cli := &snapshotClient{t: t}
			s := store{hakeeperClient: membership, queryClient: cli}
			got, err := s.minActiveSnapshot(t.Context())
			if tc.fail {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.releases, cli.released)
		})
	}
	s := store{hakeeperClient: snapshotMembership{err: context.Canceled}}
	_, err := s.minActiveSnapshot(t.Context())
	require.ErrorIs(t, err, context.Canceled)
}
