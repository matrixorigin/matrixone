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

package ctl

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type readerAdmin struct {
	logservice.CNHAKeeperClient
	reader      pb.GCReader
	replacement pb.GCReader
	updates     []pb.GCReaderUpdate
}

func (a *readerAdmin) GetClusterDetails(context.Context) (pb.ClusterDetails, error) {
	return pb.ClusterDetails{GCReaders: &pb.GCReaderRegistry{Readers: map[string]pb.GCReader{a.reader.Generation: a.reader, a.replacement.Generation: a.replacement}}}, nil
}
func (a *readerAdmin) UpdateGCReader(_ context.Context, u pb.GCReaderUpdate) error {
	a.updates = append(a.updates, u)
	return nil
}

type readerEndpoint struct {
	client.QueryClient
	generation string
}

func (*readerEndpoint) NewRequest(m query.CmdMethod) *query.Request {
	return &query.Request{CmdMethod: m}
}
func (*readerEndpoint) Release(*query.Response) {}
func (e *readerEndpoint) SendMessage(context.Context, string, *query.Request) (*query.Response, error) {
	return &query.Response{MinTimestampResponse: &query.MinTimestampResponse{CNID: "cn", GCGeneration: e.generation}}, nil
}

func TestGCReaderAdmin(t *testing.T) {
	r := pb.GCReader{CNID: "cn", Generation: uuid.NewString(), QueryAddress: "query"}
	replacement := r
	replacement.Generation = uuid.NewString()
	hk := &readerAdmin{reader: r, replacement: replacement}
	qc := &readerEndpoint{generation: r.Generation}
	p := &process.Process{Ctx: t.Context(), Base: &process.BaseProcess{Hakeeper: hk, QueryClient: qc}}
	cmd := func(s string) error { _, err := handleGCReaders(p, cn, s, nil); return err }
	command := "retire-fenced cn " + r.Generation
	arg := command + " query " + gcFenceAttestation
	for _, caller := range []context.Context{t.Context(), defines.AttachAccountId(t.Context(), 0), defines.AttachAccount(t.Context(), 1, 0, 0), defines.AttachAccount(t.Context(), 0, 0, 1)} {
		p.ReplaceTopCtx(caller)
		require.Error(t, cmd("list"))
		require.Error(t, cmd(arg))
	}
	p.ReplaceTopCtx(defines.AttachAccount(t.Context(), 0, 0, 0))
	require.NoError(t, cmd("list"))
	for _, bad := range []string{"", "retire-fenced cn", "retire-fenced cn *", command, command + " wrong " + gcFenceAttestation, command + " query", arg + " extra", arg} {
		require.Error(t, cmd(bad))
	}
	qc.generation = ""
	require.Error(t, cmd(arg))
	require.Empty(t, hk.updates)
	qc.generation = uuid.NewString()
	require.Error(t, cmd(arg))
	qc.generation = replacement.Generation
	require.NoError(t, cmd(arg))
	require.Equal(t, []pb.GCReaderUpdate{{Action: pb.RetireFencedGCReader, Reader: r}}, hk.updates)
}
