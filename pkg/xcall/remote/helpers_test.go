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

package remote

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
)

// testLanguage is the language the remote client's unit tests serve: the
// client must work for a language it knows nothing of.
type testLanguage struct{}

const (
	testLanguageName         = "test"
	testLanguageCapabilities = `{"contract":1}`
	testArtifactSource       = "echo"
	testMaxArtifactBytes     = 1 << 20
)

func (testLanguage) Name() string { return testLanguageName }

func (testLanguage) CheckCapabilities(raw json.RawMessage) error {
	if string(raw) != testLanguageCapabilities {
		return udferr.Newf("test udf: server capability set does not match the current contract")
	}
	return nil
}

func (testLanguage) CheckArtifact(a Artifact, blob string) error {
	if blob == "" || len(blob) > testMaxArtifactBytes {
		return udferr.Newf("RESOURCE_EXHAUSTED: test artifact is empty or too large")
	}
	if testArtifactDigest(a.Name, blob) != a.Digest {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: test artifact digest does not match the immutable source")
	}
	return nil
}

func testArtifactDigest(name, blob string) string {
	digest := sha256.Sum256([]byte(name + "\x00" + blob))
	return hex.EncodeToString(digest[:])
}

var testGroupExpiry = time.Now().Add(protocol.GroupIdentityLifetime).UnixMilli()

// testGroupID is a valid, unexpired execution group id derived from label.
func testGroupID(label string) string {
	if strings.HasPrefix(label, "py1/") {
		return label
	}
	return fmt.Sprintf("py1/%d/%s", testGroupExpiry, uuid.NewSHA1(uuid.Nil, []byte(label)))
}

// newTestClient returns a client of cfg's endpoint (127.0.0.1:1, where
// nothing listens, by default) that serves testLanguage.
func newTestClient(t testing.TB, cfg Config, resolver ArtifactResolver) *Client {
	t.Helper()
	if cfg.ServerAddress == "" {
		cfg.ServerAddress = "127.0.0.1:1"
	}
	client, err := NewClient(cfg, resolver, testLanguage{})
	require.NoError(t, err)
	return client
}

// validRoutine is a valid call of a one-argument BIGINT echo routine of
// testLanguage that carries its artifact.
func validRoutine() *Routine {
	fingerprint := sha256.Sum256([]byte("echo definition"))
	return &Routine{
		FunctionRef: udf.FunctionRef{
			AccountID: 1, DatabaseID: 2, FunctionID: 3, Revision: 1, NamespaceVersion: 1,
		},
		Language:              testLanguageName,
		Args:                  []types.Type{types.T_int64.ToType()},
		Returns:               []types.Type{types.T_int64.ToType()},
		Want:                  []int{0},
		NullPolicy:            "CALLED_ON_NULL_INPUT",
		MayError:              true,
		SecurityMode:          "INVOKER",
		CallsiteID:            "test/echo",
		DefinitionFingerprint: hex.EncodeToString(fingerprint[:]),
		Definition:            json.RawMessage(`{"op":"echo"}`),
		Artifact:              Artifact{Name: "echo", Digest: testArtifactDigest("echo", testArtifactSource)},
		ArtifactBlob:          testArtifactSource,
	}
}

func validStatement() *Statement {
	return &Statement{
		ID: "statement",
		StatementContext: &udf.StatementContext{
			ContractVersion:       udf.StatementContextContractVersion,
			StatementTimestampUTC: 1704067200123456,
			TimezoneKind:          "FIXED_OFFSET",
			TimezoneOffsetMinutes: 480,
			SQLMode:               []string{"ANSI", "STRICT_TRANS_TABLES"},
			CurrentDatabase:       "udf",
			CurrentUser:           "root",
			CurrentRole:           "writer",
			ConnectionCollation:   "utf8mb4_bin",
		},
		SecurityFrame: &udf.SecurityFrame{
			ContractVersion: udf.SecurityFrameContractVersion,
			Mode:            "INVOKER",
		},
	}
}

func validTuple() protocol.FencingTuple {
	return protocol.FencingTuple{
		AccountID: 1, StatementID: "statement", GroupID: testGroupID("group"),
		GroupEpoch: 1, InvocationID: "invocation", LeaseEpoch: 1,
	}
}

// currentTestCapabilities is a server's handshake that matches the client's
// contract and serves testLanguage.
func currentTestCapabilities() Capabilities {
	return Capabilities{
		ProtocolVersions:           []int{1, protocol.Version},
		GroupIdentityContract:      protocol.GroupIdentityContract,
		PlanContractVersion:        udf.PythonPlanContractVersion,
		TypeDescriptorContract:     udf.PythonTypeDescriptorContract,
		TimezoneDatabaseVersion:    currentTimezoneDatabaseVersion(),
		WindowBatches:              1,
		MaxExecutionFrameBytes:     1 << 30,
		MaxHandlerProcesses:        DefaultWorkerMaxHandlerProcesses,
		MaxAccountHandlerProcesses: DefaultWorkerMaxAccountHandlers,
		MaxOwnerHandlerProcesses:   DefaultWorkerMaxOwnerHandlers,
		LeaseEpoch:                 42,
		Languages:                  map[string]json.RawMessage{testLanguageName: json.RawMessage(testLanguageCapabilities)},
	}
}
