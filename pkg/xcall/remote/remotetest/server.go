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

// Package remotetest is a second implementation of the remote UDF protocol:
// a Go Arrow Flight server of a small test language, and a conformance
// suite that any server of the protocol must pass. The server is how the
// client is tested without Python, and the proof that the protocol does
// not depend on the Python worker.
package remotetest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
)

// LanguageName is the language the test server serves. A definition of it
// is {"op": "echo" | "pair" | "fail"} over one BIGINT argument:
//
//   - echo returns the argument as every value;
//   - pair returns (x + 1, x * 2);
//   - fail fails every call with a worker error.
//
// A NULL argument gives NULL values. The artifact is free text; its digest
// is ArtifactDigest(name, artifact).
const LanguageName = "test"

const languageCapabilities = `{"contract":1}`

// ackTimeout bounds how long an exchange waits for the client to
// acknowledge a result or the Finish.
const ackTimeout = 10 * time.Second

// Language is the client's hook for the test language.
type Language struct{}

var _ remote.Language = Language{}

func (Language) Name() string { return LanguageName }

func (Language) CheckCapabilities(raw json.RawMessage) error {
	if string(raw) != languageCapabilities {
		return udferr.Newf("test udf: server capability set does not match the current contract")
	}
	return nil
}

func (Language) CheckArtifact(a remote.Artifact, blob string) error {
	if blob == "" {
		return udferr.Newf("test udf: artifact is empty")
	}
	if ArtifactDigest(a.Name, blob) != a.Digest {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: test artifact digest does not match")
	}
	return nil
}

// ArtifactDigest is the digest of a test-language artifact.
func ArtifactDigest(name, blob string) string {
	digest := sha256.Sum256([]byte(name + "\x00" + blob))
	return hex.EncodeToString(digest[:])
}

// Options changes how a Server behaves.
type Options struct {
	// Version1 makes the server answer like a server of protocol version 1:
	// it does not know GetCapabilities.
	Version1 bool
	// Handlers is the H the server advertises; zero is the smallest H.
	Handlers int
}

// Server is a test-language server of the remote UDF protocol.
type Server struct {
	opts       Options
	leaseEpoch uint64
	server     flight.Server

	mu           sync.Mutex
	invocations  map[protocol.FencingTuple]*invocation
	calls        int
	closedGroups []string
}

// invocation is the state an exchange shares with the actions that
// acknowledge it.
type invocation struct {
	results chan uint64
	finish  chan string
}

// NewServer starts a server on a free local port. It stops when the test
// ends.
func NewServer(t interface {
	Cleanup(func())
	Fatalf(string, ...any)
}, opts Options) *Server {
	s := &Server{
		opts:        opts,
		leaseEpoch:  uint64(time.Now().UnixNano()),
		invocations: make(map[protocol.FencingTuple]*invocation),
	}
	s.server = flight.NewServerWithMiddleware(nil)
	if err := s.server.Init("127.0.0.1:0"); err != nil {
		t.Fatalf("start the test UDF server: %v", err)
	}
	s.server.RegisterFlightService(&service{server: s})
	go func() { _ = s.server.Serve() }()
	t.Cleanup(s.server.Shutdown)
	return s
}

// Address is the address the server listens at.
func (s *Server) Address() string { return s.server.Addr().String() }

// Calls is the number of exchanges the server has opened.
func (s *Server) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// ClosedGroups is the groups CloseGroup has named, in order.
func (s *Server) ClosedGroups() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.closedGroups)
}

// Capabilities is the server's GetCapabilities response.
func (s *Server) Capabilities() remote.Capabilities {
	timezone, _ := udf.TimezoneDatabaseVersion()
	handlers, accounts, owners := remote.DefaultWorkerMaxHandlerProcesses, remote.DefaultWorkerMaxAccountHandlers, remote.DefaultWorkerMaxOwnerHandlers
	if s.opts.Handlers > 0 {
		handlers, accounts, owners = s.opts.Handlers, s.opts.Handlers, max(1, s.opts.Handlers/2)
	}
	return remote.Capabilities{
		ProtocolVersions:           []int{protocol.Version},
		GroupIdentityContract:      protocol.GroupIdentityContract,
		PlanContractVersion:        udf.PythonPlanContractVersion,
		TypeDescriptorContract:     udf.PythonTypeDescriptorContract,
		TimezoneDatabaseVersion:    timezone,
		WindowBatches:              1,
		MaxExecutionFrameBytes:     1 << 30,
		MaxHandlerProcesses:        handlers,
		MaxAccountHandlerProcesses: accounts,
		MaxOwnerHandlerProcesses:   owners,
		LeaseEpoch:                 s.leaseEpoch,
		Languages:                  map[string]json.RawMessage{LanguageName: json.RawMessage(languageCapabilities)},
	}
}

type service struct {
	flight.BaseFlightServer
	server *Server
}

func (svc *service) DoAction(action *flight.Action, stream flight.FlightService_DoActionServer) error {
	s := svc.server
	var body []byte
	var err error
	switch action.Type {
	case "GetCapabilities":
		if s.opts.Version1 {
			return status.Errorf(codes.InvalidArgument, "unknown action %q", action.Type)
		}
		var request struct {
			ProtocolVersion int `json:"protocol_version"`
		}
		if err := json.UnmarshalStrict(action.Body, &request); err != nil || request.ProtocolVersion != protocol.Version {
			return status.Errorf(codes.InvalidArgument, "invalid capability request")
		}
		body, err = json.Marshal(s.Capabilities())
	case "ValidateDefinition":
		body, err = s.validateDefinition(action.Body)
	case "AcknowledgeResults", "AcknowledgeFinish":
		body, err = s.acknowledge(action.Type, action.Body)
	case "CloseGroup":
		body, err = s.closeGroup(action.Body)
	case "GetStatus":
		// The test language runs calls in the server: it has no pool.
		body, err = json.Marshal(map[string]any{"version": protocol.Version, "kind": "Status", "status": "OK", "pool": remote.PoolStatus{}})
	default:
		return status.Errorf(codes.InvalidArgument, "unknown action %q", action.Type)
	}
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return stream.Send(&flight.Result{Body: body})
}

// closeGroup answers CloseGroup: the group of a call of this server
// instance has ended.
func (s *Server) closeGroup(raw []byte) ([]byte, error) {
	var request struct {
		Version    int    `json:"version"`
		AccountID  uint64 `json:"account_id"`
		GroupID    string `json:"group_id"`
		LeaseEpoch uint64 `json:"lease_epoch"`
	}
	if err := json.UnmarshalStrict(raw, &request); err != nil {
		return nil, err
	}
	if request.Version != protocol.Version || request.GroupID == "" {
		return nil, udferr.Newf("invalid CloseGroup")
	}
	if request.LeaseEpoch != s.leaseEpoch {
		return nil, udferr.Newf("STALE_LEASE_EPOCH: CloseGroup belongs to a different server instance")
	}
	s.mu.Lock()
	s.closedGroups = append(s.closedGroups, request.GroupID)
	s.mu.Unlock()
	return json.Marshal(map[string]any{"version": protocol.Version, "kind": "CloseGroup", "status": "OK"})
}

// validateDefinition answers ValidateDefinition: OK for a definition the
// server can run, ERROR for one it cannot.
func (s *Server) validateDefinition(raw []byte) ([]byte, error) {
	var request struct {
		ProtocolVersion       int                     `json:"protocol_version"`
		Language              string                  `json:"language"`
		AccountID             uint64                  `json:"account_id"`
		Definition            json.RawMessage         `json:"definition"`
		DefinitionFingerprint string                  `json:"definition_fingerprint"`
		Artifact              string                  `json:"artifact"`
		Args                  []remote.TypeDescriptor `json:"args"`
		Returns               []remote.TypeDescriptor `json:"returns"`
		NullPolicy            string                  `json:"null_policy"`
	}
	if err := json.UnmarshalStrict(raw, &request); err != nil {
		return nil, err
	}
	if request.ProtocolVersion != protocol.Version || request.Language != LanguageName || request.Artifact == "" {
		return nil, udferr.Newf("invalid definition validation request")
	}
	response := map[string]string{"status": "OK", "definition_fingerprint": request.DefinitionFingerprint}
	if _, err := parseRoutine(request.Definition, len(request.Args), len(request.Returns)); err != nil {
		response = map[string]string{"status": "ERROR", "reason": "USER_CODE: " + err.Error()}
	}
	return json.Marshal(response)
}

func (s *Server) acknowledge(kind string, raw []byte) ([]byte, error) {
	control, err := protocol.UnmarshalControl(raw)
	if err != nil {
		return nil, err
	}
	if control.Kind != kind {
		return nil, udferr.Newf("action %s carries a %s control", kind, control.Kind)
	}
	s.mu.Lock()
	inv := s.invocations[control.Tuple]
	s.mu.Unlock()
	if inv == nil {
		return nil, udferr.Newf("unknown invocation")
	}
	ack := protocol.Control{Kind: "Ack", Tuple: control.Tuple, Status: "OK"}
	if kind == "AcknowledgeResults" {
		ack.AckSequence = control.AckSequence
		select {
		case inv.results <- control.AckSequence:
		default:
			return nil, udferr.Newf("unexpected result acknowledgement %d", control.AckSequence)
		}
	} else {
		ack.FinishID = control.FinishID
		// AcknowledgeFinish is idempotent: a retry is acknowledged again.
		select {
		case inv.finish <- control.FinishID:
		default:
		}
	}
	return protocol.MarshalControl(ack)
}

// openPayload is the version 2 OpenInvocation payload, decoded strictly:
// a field the protocol does not define is an error.
type openPayload struct {
	FunctionRef              udf.FunctionRef         `json:"function_ref"`
	Language                 string                  `json:"language"`
	DefinitionFingerprint    string                  `json:"definition_fingerprint"`
	Definition               json.RawMessage         `json:"definition"`
	Artifact                 string                  `json:"artifact"`
	Args                     []remote.TypeDescriptor `json:"args"`
	Returns                  []remote.TypeDescriptor `json:"returns"`
	Want                     []int                   `json:"want"`
	NullPolicy               string                  `json:"null_policy"`
	MayError                 bool                    `json:"may_error"`
	SecurityMode             string                  `json:"security_mode"`
	Leakproof                bool                    `json:"leakproof"`
	CallsiteID               string                  `json:"callsite_id"`
	Context                  map[string]string       `json:"context"`
	StatementContext         *udf.StatementContext   `json:"statement_context"`
	SecurityFrame            *udf.SecurityFrame      `json:"security_frame"`
	MaxBatchBytes            int64                   `json:"max_batch_bytes"`
	MaxBatchRows             int64                   `json:"max_batch_rows"`
	MaxInvocationRows        int64                   `json:"max_invocation_rows"`
	MaxInvocationResultBytes int64                   `json:"max_invocation_result_bytes"`
	HandlerTimeoutSeconds    float64                 `json:"handler_timeout_seconds"`
}

// routine is a parsed test-language definition.
type routine struct {
	op string
}

func parseRoutine(raw json.RawMessage, args, returns int) (routine, error) {
	var definition struct {
		Op string `json:"op"`
	}
	if err := json.UnmarshalStrict(raw, &definition); err != nil {
		return routine{}, udferr.Newf("invalid definition: %v", err)
	}
	if args != 1 {
		return routine{}, udferr.Newf("a test routine takes one argument, not %d", args)
	}
	switch definition.Op {
	case "echo", "fail":
	case "pair":
		if returns != 2 {
			return routine{}, udferr.Newf("pair returns 2 values, not %d", returns)
		}
	default:
		return routine{}, udferr.Newf("unknown op %q", definition.Op)
	}
	return routine{op: definition.Op}, nil
}

// values are the values of the routine for one argument column.
func (r routine) values(x *array.Int64) ([]arrow.Array, error) {
	if r.op == "fail" {
		return nil, udferr.Newf("USER_CODE: the routine failed")
	}
	build := func(f func(int64) int64) arrow.Array {
		builder := array.NewInt64Builder(memory.NewGoAllocator())
		defer builder.Release()
		for i := 0; i < x.Len(); i++ {
			if x.IsNull(i) {
				builder.AppendNull()
			} else {
				builder.Append(f(x.Value(i)))
			}
		}
		return builder.NewArray()
	}
	if r.op == "pair" {
		return []arrow.Array{build(func(v int64) int64 { return v + 1 }), build(func(v int64) int64 { return v * 2 })}, nil
	}
	return nil, nil
}

func (svc *service) DoExchange(stream flight.FlightService_DoExchangeServer) error {
	return svc.server.exchange(stream)
}

func (s *Server) exchange(stream flight.FlightService_DoExchangeServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if first.FlightDescriptor == nil {
		return status.Error(codes.InvalidArgument, "the first message carries no OpenInvocation")
	}
	open, err := protocol.UnmarshalControl(first.FlightDescriptor.Cmd)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if open.Kind != "OpenInvocation" {
		return status.Errorf(codes.InvalidArgument, "the exchange opens with %s", open.Kind)
	}
	tuple := open.Tuple
	if tuple.LeaseEpoch != s.leaseEpoch {
		return status.Error(codes.FailedPrecondition, "STALE_LEASE_EPOCH")
	}
	var payload openPayload
	if err := json.UnmarshalStrict(open.Payload, &payload); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if payload.Language != LanguageName {
		return status.Errorf(codes.InvalidArgument, "language %q is not served", payload.Language)
	}
	if len(payload.Want) == 0 {
		return status.Error(codes.InvalidArgument, "the call wants no value")
	}
	for i, k := range payload.Want {
		if k < 0 || k >= len(payload.Returns) || slices.Contains(payload.Want[:i], k) {
			return status.Errorf(codes.InvalidArgument, "invalid want %v", payload.Want)
		}
	}
	r, err := parseRoutine(payload.Definition, len(payload.Args), len(payload.Returns))
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	resultFields := make([]arrow.Field, len(payload.Want))
	for i, k := range payload.Want {
		if resultFields[i], err = payload.Returns[k].Field(fmt.Sprintf("out%d", i)); err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
	}
	resultSchema := arrow.NewSchema(resultFields, nil)

	inv := &invocation{results: make(chan uint64, 1), finish: make(chan string, 1)}
	s.mu.Lock()
	if _, ok := s.invocations[tuple]; ok {
		s.mu.Unlock()
		return status.Error(codes.AlreadyExists, "the invocation is already open")
	}
	s.invocations[tuple] = inv
	s.calls++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.invocations, tuple)
		s.mu.Unlock()
	}()

	send := func(control protocol.Control, header, body []byte) error {
		control.Tuple = tuple
		metadata, err := protocol.MarshalControl(control)
		if err != nil {
			return err
		}
		return stream.Send(&flight.FlightData{DataHeader: header, DataBody: body, AppMetadata: metadata})
	}
	ctx := stream.Context()
	await := func(ch <-chan uint64, want uint64) error {
		select {
		case got := <-ch:
			if got != want {
				return status.Errorf(codes.InvalidArgument, "acknowledged %d, expected %d", got, want)
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(ackTimeout):
			return status.Error(codes.DeadlineExceeded, "the result was not acknowledged")
		}
	}

	var inputSchema []byte
	var sequence uint64
	schemaSent := false
	for {
		data, err := stream.Recv()
		if err == io.EOF {
			return status.Error(codes.InvalidArgument, "the input ended before EndInput")
		}
		if err != nil {
			return err
		}
		if len(data.AppMetadata) == 0 {
			if inputSchema != nil || len(data.DataHeader) == 0 || len(data.DataBody) != 0 {
				return status.Error(codes.InvalidArgument, "unexpected input frame")
			}
			inputSchema = bytes.Clone(data.DataHeader)
			continue
		}
		control, err := protocol.UnmarshalControl(data.AppMetadata)
		if err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		if control.Tuple != tuple {
			return status.Error(codes.InvalidArgument, "the input tuple changed")
		}
		switch control.Kind {
		case "InputBatch":
			if inputSchema == nil || control.Sequence != sequence+1 {
				return status.Errorf(codes.InvalidArgument, "unexpected input sequence %d", control.Sequence)
			}
			sequence = control.Sequence
			record, err := remote.DecodeRecordBatch(
				remote.ArrowFrame{Header: inputSchema},
				remote.ArrowFrame{Header: data.DataHeader, Body: data.DataBody},
				payload.MaxBatchBytes,
			)
			if err != nil {
				return status.Error(codes.InvalidArgument, err.Error())
			}
			x, ok := record.Column(0).(*array.Int64)
			if !ok || record.NumCols() != 1 {
				record.Release()
				return status.Error(codes.InvalidArgument, "a test routine takes one BIGINT argument")
			}
			released := int64(len(data.DataHeader) + len(data.DataBody))
			values, err := r.values(x)
			if err != nil {
				record.Release()
				return send(protocol.Control{Kind: "Error", Status: "ERROR", Reason: err.Error()}, nil, nil)
			}
			columns := make([]arrow.Array, len(payload.Want))
			for i, k := range payload.Want {
				if values == nil {
					columns[i] = x
				} else {
					columns[i] = values[k]
				}
			}
			result := array.NewRecordBatch(resultSchema, columns, int64(x.Len()))
			frames, err := remote.EncodeRecordBatch(result, payload.MaxBatchBytes)
			result.Release()
			for _, value := range values {
				value.Release()
			}
			record.Release()
			if err != nil {
				return status.Error(codes.ResourceExhausted, err.Error())
			}
			if !schemaSent {
				if err := send(protocol.Control{Kind: "ResultSchema"}, frames[0].Header, nil); err != nil {
					return err
				}
				schemaSent = true
			}
			if err := send(protocol.Control{
				Kind: "InputConsumed", Sequence: sequence, ReleasedBatches: 1, ReleasedBytes: released,
			}, nil, nil); err != nil {
				return err
			}
			if err := send(protocol.Control{Kind: "ResultBatch", Sequence: sequence}, frames[1].Header, frames[1].Body); err != nil {
				return err
			}
			if err := await(inv.results, sequence); err != nil {
				return err
			}
		case "EndInput":
			if control.LastSequence != sequence || sequence == 0 {
				return status.Errorf(codes.InvalidArgument, "EndInput at %d after %d batches", control.LastSequence, sequence)
			}
			finishID := fmt.Sprintf("finish-%d", sequence)
			if err := send(protocol.Control{
				Kind: "Finish", Status: "OK", FinishID: finishID, LastSequence: sequence, LastResultSequence: sequence,
			}, nil, nil); err != nil {
				return err
			}
			select {
			case got := <-inv.finish:
				if got != finishID {
					return status.Error(codes.InvalidArgument, "acknowledged another Finish")
				}
				return nil
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(ackTimeout):
				return status.Error(codes.DeadlineExceeded, "the Finish was not acknowledged")
			}
		default:
			return status.Errorf(codes.InvalidArgument, "unexpected input control %s", control.Kind)
		}
	}
}
