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

package remotetest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote"
)

func newClient(t *testing.T, server *Server) *remote.Client {
	client, err := remote.NewClient(remote.Config{
		ServerAddress:  server.Address(),
		MaxBatchRows:   2,
		RequestTimeout: 10 * time.Second,
	}, nil, Language{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}

// testRoutine is a call of op in the test language.
func testRoutine(t *testing.T, op Op) *remote.Routine {
	definition := map[Op]string{
		OpEcho: `{"op":"echo"}`, OpPair: `{"op":"pair"}`, OpFail: `{"op":"fail"}`, OpInvalid: `{"op":"unknown"}`,
	}[op]
	returns := []types.Type{types.T_int64.ToType()}
	if op == OpPair {
		returns = append(returns, types.T_int64.ToType())
	}
	fingerprint := sha256.Sum256([]byte(definition))
	const artifact = "a test routine"
	return &remote.Routine{
		FunctionRef: udf.FunctionRef{
			AccountID: 1, DatabaseID: 2, FunctionID: 3, Revision: 1, NamespaceVersion: 1,
		},
		Language:              LanguageName,
		Args:                  []types.Type{types.T_int64.ToType()},
		Returns:               returns,
		Want:                  []int{0},
		NullPolicy:            "CALLED_ON_NULL_INPUT",
		MayError:              true,
		SecurityMode:          "INVOKER",
		CallsiteID:            "test/conformance",
		DefinitionFingerprint: hex.EncodeToString(fingerprint[:]),
		Definition:            json.RawMessage(definition),
		Artifact:              remote.Artifact{Name: "f", Digest: ArtifactDigest("f", artifact)},
		ArtifactBlob:          artifact,
	}
}

func TestGoServerConformance(t *testing.T) {
	server := NewServer(t, Options{})
	RunConformance(t, Target{Client: newClient(t, server), Language: LanguageName, Routine: testRoutine})
	require.Positive(t, server.Calls())
}

func TestEmptyCallReachesNoServer(t *testing.T) {
	server := NewServer(t, Options{})
	got, err := call(t, Target{Client: newClient(t, server), Language: LanguageName}, testRoutine(t, OpEcho), nil)
	require.NoError(t, err)
	require.Equal(t, [][]string{{}}, got)
	require.Zero(t, server.Calls())
}

func TestVersion1ServerAsksForAnUpgrade(t *testing.T) {
	server := NewServer(t, Options{Version1: true})
	client := newClient(t, server)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := client.Ready(ctx, LanguageName)
	require.ErrorContains(t, err, "speaks protocol version 2")
	require.ErrorContains(t, err, "upgrade the workers before the CNs")
	_, err = call(t, Target{Client: client, Language: LanguageName}, testRoutine(t, OpEcho), int64s(1))
	require.ErrorContains(t, err, "upgrade the workers before the CNs")
	require.Zero(t, server.Calls())
}

func TestClientRefusesALanguageTheServerDoesNotServe(t *testing.T) {
	server := NewServer(t, Options{})
	client, err := remote.NewClient(remote.Config{ServerAddress: server.Address()}, nil, otherLanguage{})
	require.NoError(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.ErrorContains(t, client.Ready(ctx, "other"), `does not serve language "other"`)
}

type otherLanguage struct{ Language }

func (otherLanguage) Name() string { return "other" }

func TestActiveCallsFollowTheServersHandlers(t *testing.T) {
	server := NewServer(t, Options{Handlers: 12})
	client := newClient(t, server)
	require.Equal(t, remote.DefaultMaxActiveInvocations, client.Stats().ActiveLimit)
	_, err := call(t, Target{Client: client, Language: LanguageName}, testRoutine(t, OpEcho), int64s(1))
	require.NoError(t, err)
	require.Equal(t, 12, client.Stats().ActiveLimit)
}

func TestCloseGroupReachesTheServer(t *testing.T) {
	server := NewServer(t, Options{})
	client := newClient(t, server)
	_, err := call(t, Target{Client: client, Language: LanguageName}, testRoutine(t, OpEcho), int64s(1))
	require.NoError(t, err)
	client.CloseGroup(1, "py1/1/closed")
	require.Eventually(t, func() bool {
		return slices.Equal([]string{"py1/1/closed"}, server.ClosedGroups())
	}, 10*time.Second, 5*time.Millisecond)
	status, err := client.ServerStatus(t.Context())
	require.NoError(t, err)
	require.Zero(t, status.ChildrenSpawned)
}

func TestALostCloseGroupNeverDelaysTheCaller(t *testing.T) {
	server := NewServer(t, Options{})
	client := newClient(t, server)
	_, err := call(t, Target{Client: client, Language: LanguageName}, testRoutine(t, OpEcho), int64s(1))
	require.NoError(t, err)
	// The server is gone: every RPC fails, and the queue fills.
	server.server.Shutdown()
	start := time.Now()
	for i := range 5000 {
		client.CloseGroup(1, fmt.Sprintf("py1/1/%d", i))
	}
	require.Less(t, time.Since(start), time.Second)
}
