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
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type gatewayResultStream struct {
	grpc.ClientStream
	results []*flight.FlightData
	index   int
}

type scriptedGatewayResultStream struct {
	grpc.ClientStream
	results []*flight.FlightData
	errors  []error
	index   int
}

func (s *scriptedGatewayResultStream) Recv() (*flight.FlightData, error) {
	index := s.index
	s.index++
	if index < len(s.results) {
		return s.results[index], nil
	}
	if index < len(s.errors) {
		return nil, s.errors[index]
	}
	return nil, io.EOF
}

func (s *scriptedGatewayResultStream) Send(*flight.FlightData) error {
	return nil
}

type gatedGatewayResultStream struct {
	grpc.ClientStream
	results  []*flight.FlightData
	index    int
	release  <-chan struct{}
	waiting  chan<- struct{}
	waitOnce sync.Once
}

type finishAckActionStream struct {
	grpc.ClientStream
	result *flight.Result
	err    error
	read   bool
}

func (s *finishAckActionStream) Recv() (*flight.Result, error) {
	if !s.read {
		s.read = true
		if s.err != nil {
			return nil, s.err
		}
		return s.result, nil
	}
	return nil, io.EOF
}

type finishAckFlightClient struct {
	flight.FlightServiceClient
	calls   int
	actions []*flight.Action
}

type resultAckFlightClient struct {
	flight.FlightServiceClient
	response []byte
	err      error
}

func (c *resultAckFlightClient) DoAction(context.Context, *flight.Action, ...grpc.CallOption) (flight.FlightService_DoActionClient, error) {
	return &finishAckActionStream{result: &flight.Result{Body: c.response}, err: c.err}, nil
}

type capabilityActionClient struct {
	flight.FlightServiceClient
	response []byte
	err      error
}

func (c *capabilityActionClient) DoAction(
	_ context.Context,
	action *flight.Action,
	_ ...grpc.CallOption,
) (flight.FlightService_DoActionClient, error) {
	if c.err != nil {
		return nil, c.err
	}
	if action.Type != "GetCapabilities" {
		return nil, errors.New("unexpected capability action")
	}
	return &finishAckActionStream{result: &flight.Result{Body: c.response}}, nil
}

type scriptedCapabilityActionStream struct {
	grpc.ClientStream
	results []*flight.Result
	errors  []error
	index   int
}

func (s *scriptedCapabilityActionStream) Recv() (*flight.Result, error) {
	index := s.index
	s.index++
	if index < len(s.results) {
		return s.results[index], nil
	}
	if index < len(s.errors) {
		return nil, s.errors[index]
	}
	return nil, io.EOF
}

type scriptedCapabilityFlightClient struct {
	flight.FlightServiceClient
	actionErr error
	stream    *scriptedCapabilityActionStream
	actions   []*flight.Action
}

func (c *scriptedCapabilityFlightClient) DoAction(
	_ context.Context,
	action *flight.Action,
	_ ...grpc.CallOption,
) (flight.FlightService_DoActionClient, error) {
	c.actions = append(c.actions, action)
	if c.actionErr != nil {
		return nil, c.actionErr
	}
	return c.stream, nil
}

type recordingArtifactResolver struct {
	source  string
	calls   int
	account uint64
	handler string
	digest  string
}

type blockingArtifactResolver struct{}

func (blockingArtifactResolver) Resolve(ctx context.Context, _ uint64, _, _ string) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

type closeBlockingArtifactResolver struct {
	started chan struct{}
}

func (r *closeBlockingArtifactResolver) Resolve(ctx context.Context, _ uint64, _, _ string) (string, error) {
	close(r.started)
	<-ctx.Done()
	return "", ctx.Err()
}

func (r *recordingArtifactResolver) Resolve(_ context.Context, accountID uint64, handler, digest string) (string, error) {
	r.calls++
	r.account = accountID
	r.handler = handler
	r.digest = digest
	return r.source, nil
}

func (c *finishAckFlightClient) DoAction(
	ctx context.Context,
	action *flight.Action,
	opts ...grpc.CallOption,
) (flight.FlightService_DoActionClient, error) {
	c.calls++
	c.actions = append(c.actions, action)
	if c.calls == 1 {
		return &finishAckActionStream{err: errors.New("injected ACK response loss")}, nil
	}
	tuple := validTuple()
	ack, err := protocol.MarshalControl(protocol.Control{
		Kind: "Ack", Tuple: tuple, Status: statusOK, FinishID: "finish-1",
	})
	if err != nil {
		return nil, err
	}
	return &finishAckActionStream{result: &flight.Result{Body: ack}}, nil
}

func (s *gatewayResultStream) Recv() (*flight.FlightData, error) {
	if s.index == len(s.results) {
		return nil, io.EOF
	}
	result := s.results[s.index]
	s.index++
	return result, nil
}

func (s *gatewayResultStream) Send(*flight.FlightData) error {
	return nil
}

func (s *gatedGatewayResultStream) Recv() (*flight.FlightData, error) {
	if s.index < len(s.results) {
		result := s.results[s.index]
		s.index++
		return result, nil
	}
	s.waitOnce.Do(func() { close(s.waiting) })
	<-s.release
	return nil, io.EOF
}

func (s *gatedGatewayResultStream) Send(*flight.FlightData) error {
	return nil
}

func gatewayControl(t *testing.T, kind string, tuple protocol.FencingTuple, fields ...func(*protocol.Control)) *flight.FlightData {
	t.Helper()
	control := protocol.Control{Kind: kind, Tuple: tuple}
	for _, field := range fields {
		field(&control)
	}
	encoded, err := protocol.MarshalControl(control)
	require.NoError(t, err)
	return &flight.FlightData{AppMetadata: encoded}
}

func TestReadCapabilitiesRequiresOneStrictCurrentResponse(t *testing.T) {
	validBody, err := json.Marshal(currentTestCapabilities())
	require.NoError(t, err)
	unknownFieldBody := append(append([]byte(nil), validBody[:len(validBody)-1]...), []byte(`,"future_contract":true}`)...)

	for _, tc := range []struct {
		name       string
		actionErr  error
		stream     *scriptedCapabilityActionStream
		wantError  string
		wantResult bool
	}{
		{
			name: "one current response followed by EOF",
			stream: &scriptedCapabilityActionStream{
				results: []*flight.Result{{Body: validBody}},
			},
			wantResult: true,
		},
		{
			name:      "action RPC failure",
			actionErr: errors.New("injected action failure"),
			wantError: "capability handshake",
		},
		{
			name: "first response transport failure",
			stream: &scriptedCapabilityActionStream{
				errors: []error{errors.New("injected response failure")},
			},
			wantError: "capability handshake failed",
		},
		{
			name:      "empty response",
			stream:    &scriptedCapabilityActionStream{results: []*flight.Result{nil}},
			wantError: "empty capability handshake response",
		},
		{
			name: "malformed JSON",
			stream: &scriptedCapabilityActionStream{
				results: []*flight.Result{{Body: []byte("{")}},
			},
			wantError: "decode capability handshake",
		},
		{
			name: "unknown contract field",
			stream: &scriptedCapabilityActionStream{
				results: []*flight.Result{{Body: unknownFieldBody}},
			},
			wantError: "decode capability handshake",
		},
		{
			name: "trailing JSON value",
			stream: &scriptedCapabilityActionStream{
				results: []*flight.Result{{Body: append(append([]byte(nil), validBody...), []byte(" {}")...)}},
			},
			wantError: "trailing JSON",
		},
		{
			name: "unsupported current contract",
			stream: func() *scriptedCapabilityActionStream {
				mismatch := currentTestCapabilities()
				mismatch.GroupIdentityContract = "future"
				body, marshalErr := json.Marshal(mismatch)
				require.NoError(t, marshalErr)
				return &scriptedCapabilityActionStream{results: []*flight.Result{{Body: body}}}
			}(),
			wantError: "contract does not match",
		},
		{
			name: "multiple responses",
			stream: &scriptedCapabilityActionStream{
				results: []*flight.Result{{Body: validBody}, {Body: validBody}},
			},
			wantError: "multiple results",
		},
		{
			name: "stream failure after response",
			stream: &scriptedCapabilityActionStream{
				results: []*flight.Result{{Body: validBody}},
				errors:  []error{nil, errors.New("injected trailing stream failure")},
			},
			wantError: "capability handshake stream",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &scriptedCapabilityFlightClient{actionErr: tc.actionErr, stream: tc.stream}
			got, err := newTestClient(t, Config{}, nil).readCapabilities(context.Background(), client)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Nil(t, got)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.wantResult, got != nil)
				require.Contains(t, got.ProtocolVersions, protocol.Version)
			}
			require.Len(t, client.actions, 1)
			require.Equal(t, "GetCapabilities", client.actions[0].Type)
			var request capabilityRequest
			require.NoError(t, json.Unmarshal(client.actions[0].Body, &request))
			require.Equal(t, protocol.Version, request.ProtocolVersion)
		})
	}
}

func TestValidateActionAckCorrelatesTheRequestedFence(t *testing.T) {
	request := protocol.Control{
		Kind:        "AcknowledgeResults",
		Tuple:       validTuple(),
		AckSequence: 3,
	}
	ack := protocol.Control{Kind: "Ack", Tuple: request.Tuple, Status: statusOK, AckSequence: 3}
	require.NoError(t, validateActionAck(request.Kind, request, ack))
	ack.AckSequence = 2
	require.ErrorContains(t, validateActionAck(request.Kind, request, ack), "ACK sequence")

	finish := protocol.Control{Kind: "AcknowledgeFinish", Tuple: request.Tuple, FinishID: "finish-1"}
	finishAck := protocol.Control{Kind: "Ack", Tuple: request.Tuple, Status: statusOK, FinishID: "finish-1"}
	require.NoError(t, validateActionAck(finish.Kind, finish, finishAck))
	finishAck.FinishID = "finish-2"
	require.ErrorContains(t, validateActionAck(finish.Kind, finish, finishAck), "finish ID")
}

func TestAcknowledgeFinishRetriesTheSameIdempotentRequest(t *testing.T) {
	request := protocol.Control{
		Kind:     "AcknowledgeFinish",
		Tuple:    validTuple(),
		FinishID: "finish-1",
	}
	client := &finishAckFlightClient{}
	gateway := &Client{cfg: Config{RequestTimeout: time.Second}}

	require.NoError(t, gateway.acknowledgeFinish(context.Background(), client, request.Kind, request))
	require.Equal(t, 2, client.calls)
	require.Len(t, client.actions, 2)
	require.Equal(t, client.actions[0].Type, client.actions[1].Type)
	require.Equal(t, client.actions[0].Body, client.actions[1].Body)
}

func TestClientCloseIsTerminal(t *testing.T) {
	gateway := newTestClient(t, Config{}, nil)
	require.NoError(t, gateway.Close())
	require.ErrorIs(t, gateway.connect(), errClientClosed)
	require.NoError(t, gateway.Close())
}

func TestClientFinishRejectsLateHalfStreamControls(t *testing.T) {
	tuple := validTuple()
	for _, kind := range []string{"InputConsumed", "ResultSchema"} {
		t.Run(kind, func(t *testing.T) {
			sequence := protocol.Sequence{}
			require.NoError(t, sequence.AcceptInput(1))
			require.NoError(t, sequence.EndInput(1))
			require.NoError(t, sequence.AcceptResult(1))
			require.NoError(t, sequence.AcknowledgeResults(1))
			stream := &gatewayResultStream{results: []*flight.FlightData{
				gatewayControl(t, kind, tuple, func(control *protocol.Control) {
					if kind == "InputConsumed" {
						control.Sequence = 1
						control.ReleasedBytes = 1
						control.ReleasedBatches = 1
					}
				}),
			}}
			gateway := &Client{cfg: Config{RequestTimeout: time.Second}}
			err := gateway.receiveFinish(context.Background(), nil, stream, testLanguageName, tuple, 1, 1, &sequence)
			require.ErrorContains(t, err, "arrived after result stream was drained")
		})
	}
}

func TestClientFinishWaitsForExchangeEOF(t *testing.T) {
	tuple := validTuple()
	sequence := protocol.Sequence{}
	require.NoError(t, sequence.AcceptInput(1))
	require.NoError(t, sequence.EndInput(1))
	require.NoError(t, sequence.AcceptResult(1))
	require.NoError(t, sequence.AcknowledgeResults(1))
	finish := gatewayControl(t, "Finish", tuple, func(value *protocol.Control) {
		value.Status = statusOK
		value.FinishID = "finish-1"
		value.LastSequence = 1
		value.LastResultSequence = 1
	})
	release := make(chan struct{})
	waiting := make(chan struct{})
	stream := &gatedGatewayResultStream{
		results: []*flight.FlightData{finish},
		release: release,
		waiting: waiting,
	}
	gateway := &Client{cfg: Config{RequestTimeout: time.Second}}
	done := make(chan error, 1)
	go func() {
		done <- gateway.receiveFinish(context.Background(), &finishAckFlightClient{}, stream, testLanguageName, tuple, 1, 1, &sequence)
	}()

	<-waiting
	select {
	case err := <-done:
		require.Failf(t, "Finish returned before the exchange reached EOF", "%v", err)
	default:
	}
	close(release)
	require.NoError(t, <-done)
}

func TestClientRejectsArrowBodyOnControlFrame(t *testing.T) {
	tuple := validTuple()
	sequence := protocol.Sequence{}
	require.NoError(t, sequence.AcceptInput(1))
	require.NoError(t, sequence.EndInput(1))
	require.NoError(t, sequence.AcceptResult(1))
	require.NoError(t, sequence.AcknowledgeResults(1))
	control := gatewayControl(t, "Finish", tuple, func(value *protocol.Control) {
		value.Status = statusOK
		value.FinishID = "finish-1"
		value.LastSequence = 1
		value.LastResultSequence = 1
	})
	control.DataBody = []byte("hidden Arrow payload")
	gateway := &Client{cfg: Config{RequestTimeout: time.Second}}
	err := gateway.receiveFinish(
		context.Background(), nil,
		&gatewayResultStream{results: []*flight.FlightData{control}},
		testLanguageName, tuple, 1, 1, &sequence,
	)
	require.ErrorContains(t, err, "unexpected Arrow data")
}

func TestReceiveResultBatchRejectsMalformedProtocolProgress(t *testing.T) {
	tuple := validTuple()
	resultBatch := func(controlTuple protocol.FencingTuple) *flight.FlightData {
		return &flight.FlightData{
			DataHeader: []byte("record"),
			AppMetadata: func() []byte {
				encoded, err := protocol.MarshalControl(protocol.Control{
					Kind: "ResultBatch", Tuple: controlTuple, Sequence: 1,
				})
				require.NoError(t, err)
				return encoded
			}(),
		}
	}
	inputConsumed := func(sequence uint64, releasedBytes int64, releasedBatches uint64) *flight.FlightData {
		return gatewayControl(t, "InputConsumed", tuple, func(control *protocol.Control) {
			control.Sequence = sequence
			control.ReleasedBytes = releasedBytes
			control.ReleasedBatches = releasedBatches
		})
	}
	for _, tc := range []struct {
		name          string
		results       []*flight.FlightData
		recvErrors    []error
		initialSchema bool
		schemaReady   bool
		want          string
	}{
		{name: "EOF before result", want: "ended before result sequence"},
		{name: "receive failure", recvErrors: []error{errors.New("injected receive failure")}, want: "receive result"},
		{name: "nil FlightData", results: []*flight.FlightData{nil}, want: "empty Flight result"},
		{name: "empty FlightData", results: []*flight.FlightData{{}}, want: "empty Flight result"},
		{
			name: "control frame with Arrow body",
			results: []*flight.FlightData{func() *flight.FlightData {
				data := inputConsumed(1, 1, 1)
				data.DataBody = []byte("unexpected")
				return data
			}()},
			want: "control frame contains an Arrow body",
		},
		{name: "invalid control metadata", results: []*flight.FlightData{{AppMetadata: []byte("not-json")}}, want: "invalid character"},
		{
			name: "changed tuple",
			results: []*flight.FlightData{gatewayControl(t, "InputConsumed", protocol.FencingTuple{
				AccountID: tuple.AccountID + 1, StatementID: tuple.StatementID, GroupID: testGroupID(tuple.GroupID),
				GroupEpoch: tuple.GroupEpoch, InvocationID: tuple.InvocationID, LeaseEpoch: tuple.LeaseEpoch,
			}, func(control *protocol.Control) {
				control.Sequence = 1
				control.ReleasedBytes = 1
				control.ReleasedBatches = 1
			})},
			want: "result tuple changed",
		},
		{name: "result schema control before schema", results: []*flight.FlightData{gatewayControl(t, "ResultSchema", tuple)}, want: "invalid result schema metadata"},
		{
			name:    "input sequence mismatch",
			results: []*flight.FlightData{inputConsumed(2, 1, 1)},
			want:    "was consumed while waiting for result",
		},
		{
			name:    "invalid released credits",
			results: []*flight.FlightData{inputConsumed(1, 2048, 1)},
			want:    "released invalid bytes/batches",
		},
		{name: "worker error control", results: []*flight.FlightData{gatewayControl(t, "Error", tuple, func(control *protocol.Control) {
			control.Status = "ERROR"
			control.Reason = "handler failed"
		})}, want: "worker error: handler failed"},
		{name: "Finish before result", results: []*flight.FlightData{gatewayControl(t, "Finish", tuple, func(control *protocol.Control) {
			control.FinishID = "finish-1"
			control.Status = statusOK
			control.LastSequence = 1
			control.LastResultSequence = 0
		})}, want: "Finish arrived before result"},
		{name: "unknown control", results: []*flight.FlightData{{AppMetadata: []byte(`{"version":2,"kind":"Unknown","tuple":{"statement_id":"stmt","group_id":"group","group_epoch":1,"invocation_id":"invocation","lease_epoch":1}}`)}}, want: "unsupported control kind"},
		{
			name:    "schema frame contains a body",
			results: []*flight.FlightData{{DataHeader: []byte("schema"), DataBody: []byte("body")}},
			want:    "result schema contains a body",
		},
		{
			name: "schema metadata has wrong tuple",
			results: []*flight.FlightData{func() *flight.FlightData {
				data := gatewayControl(t, "ResultSchema", tuple)
				data.DataHeader = []byte("schema")
				otherTuple := tuple
				otherTuple.AccountID++
				data.AppMetadata, _ = protocol.MarshalControl(protocol.Control{Kind: "ResultSchema", Tuple: otherTuple})
				return data
			}()},
			want: "invalid result schema metadata",
		},
		{
			name: "record omitted schema metadata",
			results: []*flight.FlightData{
				{DataHeader: []byte("schema")},
				resultBatch(tuple),
			},
			want: "result schema metadata was not received",
		},
		{
			name:          "result before input consumed",
			initialSchema: true,
			schemaReady:   true,
			results:       []*flight.FlightData{resultBatch(tuple)},
			want:          "arrived before InputConsumed",
		},
		{
			name: "duplicate input consumed",
			results: []*flight.FlightData{
				inputConsumed(1, 1, 1),
				inputConsumed(1, 1, 1),
			},
			want: "was consumed more than once",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			defer mpool.DeleteMPool(mp)
			result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
			defer result.Free()
			returnDescriptor, err := NewTypeDescriptor(types.T_int64.ToType())
			require.NoError(t, err)
			sequence := protocol.Sequence{}
			require.NoError(t, sequence.AcceptInput(1))
			var schemaFrame *ArrowFrame
			if tc.initialSchema {
				schemaFrame = &ArrowFrame{Header: []byte("schema")}
			}
			schemaReady := tc.schemaReady
			gateway := &Client{cfg: Config{MaxBatchBytes: 1024}}
			_, err = gateway.receiveResultBatch(
				context.Background(), nil,
				&scriptedGatewayResultStream{results: tc.results, errors: tc.recvErrors},
				testLanguageName, tuple, 1, 1, &schemaFrame, &schemaReady,
				[]resultColumn{{descriptor: returnDescriptor, output: result}}, mp, &sequence,
			)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestReceiveResultBatchValidatesArrowPayloadAndResultAck(t *testing.T) {
	type encodedResult struct {
		frames     []ArrowFrame
		descriptor TypeDescriptor
	}
	encodeResult := func(t *testing.T, fieldName string) encodedResult {
		t.Helper()
		descriptor, err := NewTypeDescriptor(types.T_int64.ToType())
		require.NoError(t, err)
		field, err := descriptor.Field(fieldName)
		require.NoError(t, err)
		builder := array.NewInt64Builder(memory.NewGoAllocator())
		builder.AppendValues([]int64{17}, nil)
		values := builder.NewInt64Array()
		defer values.Release()
		record := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{field}, nil), []arrow.Array{values}, 1)
		defer record.Release()
		frames, err := EncodeRecordBatch(record, DefaultMaxBatchBytes)
		require.NoError(t, err)
		return encodedResult{frames: frames, descriptor: descriptor}
	}

	tuple := validTuple()
	encoded := encodeResult(t, resultFieldName(0))
	wrongName := encodeResult(t, "other")
	validAck, err := protocol.MarshalControl(protocol.Control{
		Kind: "Ack", Tuple: tuple, AckSequence: 1, Status: statusOK,
	})
	require.NoError(t, err)
	wrongAck, err := protocol.MarshalControl(protocol.Control{
		Kind: "Ack", Tuple: tuple, AckSequence: 2, Status: statusOK,
	})
	require.NoError(t, err)
	resultMetadata, err := protocol.MarshalControl(protocol.Control{
		Kind: "ResultBatch", Tuple: tuple, Sequence: 1,
	})
	require.NoError(t, err)
	schemaMetadata, err := protocol.MarshalControl(protocol.Control{
		Kind: "ResultSchema", Tuple: tuple,
	})
	require.NoError(t, err)
	inputConsumedMetadata, err := protocol.MarshalControl(protocol.Control{
		Kind: "InputConsumed", Tuple: tuple, Sequence: 1, ReleasedBytes: 1, ReleasedBatches: 1,
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name              string
		frames            []ArrowFrame
		descriptor        TypeDescriptor
		expectedRows      int64
		maxBatchBytes     int64
		maxResultBytes    int64
		resultMetadata    []byte
		ackResponse       []byte
		ackError          error
		resultAlreadySeen bool
		wantError         string
	}{
		{name: "valid one-row result is appended and acknowledged", frames: encoded.frames, descriptor: encoded.descriptor, expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: resultMetadata, ackResponse: validAck},
		{name: "malformed result metadata", frames: encoded.frames, descriptor: encoded.descriptor, expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: []byte("not-json"), wantError: "invalid character"},
		{name: "result sequence does not match input", frames: encoded.frames, descriptor: encoded.descriptor, expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: func() []byte {
			metadata, marshalErr := protocol.MarshalControl(protocol.Control{Kind: "ResultBatch", Tuple: tuple, Sequence: 2})
			require.NoError(t, marshalErr)
			return metadata
		}(), wantError: "unexpected result sequence"},
		{name: "duplicate result sequence", frames: encoded.frames, descriptor: encoded.descriptor, expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: resultMetadata, resultAlreadySeen: true, wantError: "sequence violation"},
		{name: "corrupt Arrow record body", frames: func() []ArrowFrame {
			frames := append([]ArrowFrame(nil), encoded.frames...)
			frames[1].Body = []byte("not an Arrow body")
			return frames
		}(), descriptor: encoded.descriptor, expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: resultMetadata, wantError: "decode result"},
		{name: "unexpected row count", frames: encoded.frames, descriptor: encoded.descriptor, expectedRows: 2, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: resultMetadata, wantError: "result batch has"},
		{name: "unexpected field name", frames: wrongName.frames, descriptor: wrongName.descriptor, expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: resultMetadata, wantError: "field has unexpected name"},
		{name: "descriptor mismatch", frames: encoded.frames, descriptor: func() TypeDescriptor {
			descriptor, descriptorErr := NewTypeDescriptor(types.T_int32.ToType())
			require.NoError(t, descriptorErr)
			return descriptor
		}(), expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: resultMetadata, wantError: "Arrow type int64 does not match int32"},
		{name: "complete IPC payload exceeds limit", frames: encoded.frames, descriptor: encoded.descriptor, expectedRows: 1, maxBatchBytes: 1, resultMetadata: resultMetadata, wantError: "exceeds"},
		{name: "materialized result exceeds invocation budget", frames: encoded.frames, descriptor: encoded.descriptor, expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, maxResultBytes: 1, resultMetadata: resultMetadata, wantError: "invocation result exceeds"},
		{name: "result ACK response lost", frames: encoded.frames, descriptor: encoded.descriptor, expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: resultMetadata, ackError: errors.New("injected ACK response loss"), wantError: "injected ACK response loss"},
		{name: "result ACK sequence mismatch", frames: encoded.frames, descriptor: encoded.descriptor, expectedRows: 1, maxBatchBytes: DefaultMaxBatchBytes, resultMetadata: resultMetadata, ackResponse: wrongAck, wantError: "ACK sequence 2, expected 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			defer mpool.DeleteMPool(mp)
			result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(int(tc.expectedRows)))
			sequence := protocol.Sequence{}
			require.NoError(t, sequence.AcceptInput(1))
			require.NoError(t, sequence.EndInput(1))
			if tc.resultAlreadySeen {
				require.NoError(t, sequence.AcceptResult(1))
			}
			schema := &flight.FlightData{DataHeader: tc.frames[0].Header, AppMetadata: schemaMetadata}
			consumed := &flight.FlightData{AppMetadata: inputConsumedMetadata}
			record := &flight.FlightData{
				DataHeader: tc.frames[1].Header, DataBody: tc.frames[1].Body,
				AppMetadata: tc.resultMetadata,
			}
			stream := &gatewayResultStream{results: []*flight.FlightData{schema, consumed, record}}
			client := &resultAckFlightClient{response: tc.ackResponse, err: tc.ackError}
			gateway := &Client{cfg: Config{
				MaxBatchBytes: tc.maxBatchBytes, MaxInvocationResultBytes: tc.maxResultBytes,
			}}
			schemaFrame := (*ArrowFrame)(nil)
			schemaReady := false
			rows, callErr := gateway.receiveResultBatch(
				context.Background(), client, stream, testLanguageName, tuple, 1, tc.expectedRows,
				&schemaFrame, &schemaReady, []resultColumn{{descriptor: tc.descriptor, output: result}}, mp, &sequence,
			)
			if tc.wantError != "" {
				require.ErrorContains(t, callErr, tc.wantError)
				return
			}
			require.NoError(t, callErr)
			require.Equal(t, 1, rows)
			require.Equal(t, []int64{17}, vector.MustFixedColNoTypeCheck[int64](result.GetResultVector()))
			lastInput, lastResult, ackedResult, inputEnded := sequence.State()
			require.Equal(t, uint64(1), lastInput)
			require.Equal(t, uint64(1), lastResult)
			require.Equal(t, uint64(1), ackedResult)
			require.True(t, inputEnded)
		})
	}
}

func TestFreezeResultFramesFreezesBothPartsAndChargesTotal(t *testing.T) {
	header := []byte("record-header")
	body := []byte("record-body")
	headerSnapshot, bodySnapshot, err := freezeResultFrames(header, body, int64(len(header)+len(body)))
	require.NoError(t, err)
	require.NoError(t, headerSnapshot.Validate(len(header), headerSnapshot.Digest()))
	require.NoError(t, bodySnapshot.Validate(len(body), bodySnapshot.Digest()))

	header[0] = 'X'
	body[0] = 'Y'
	require.Equal(t, "record-header", string(headerSnapshot.TrustedBytes()))
	require.Equal(t, "record-body", string(bodySnapshot.TrustedBytes()))

	_, _, err = freezeResultFrames(header, body, int64(len(header)+len(body)-1))
	require.ErrorContains(t, err, "exceeds")
}

func TestChooseInputBatchBoundsEncodingAttemptsAndPropagatesErrors(t *testing.T) {
	frame := ArrowFrame{Header: []byte("schema"), Body: []byte("record")}
	t.Run("full candidate avoids a search when it fits", func(t *testing.T) {
		var attempts []int64
		got, err := chooseInputBatchWithFullCandidate(8, 64, func(rows int64) ([]ArrowFrame, error) {
			attempts = append(attempts, rows)
			return []ArrowFrame{frame}, nil
		}, true)
		require.NoError(t, err)
		require.Equal(t, int64(8), got.Rows)
		require.Equal(t, []ArrowFrame{frame}, got.Frames)
		require.Equal(t, []int64{8}, attempts)
	})

	t.Run("size limit uses bounded exponential and binary search", func(t *testing.T) {
		var attempts []int64
		got, err := chooseInputBatchWithFullCandidate(10, 64, func(rows int64) ([]ArrowFrame, error) {
			attempts = append(attempts, rows)
			if rows > 5 {
				return nil, errArrowBatchTooLarge
			}
			return []ArrowFrame{frame}, nil
		}, true)
		require.NoError(t, err)
		require.Equal(t, int64(5), got.Rows)
		require.Equal(t, []int64{10, 1, 2, 4, 8, 6, 5}, attempts)
	})

	t.Run("non-size errors do not trigger retries", func(t *testing.T) {
		wantErr := errors.New("injected Arrow encoder failure")
		attempts := 0
		_, err := chooseInputBatchWithFullCandidate(4, 64, func(int64) ([]ArrowFrame, error) {
			attempts++
			return nil, wantErr
		}, true)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, 1, attempts)
	})

	t.Run("one row larger than the byte limit is rejected", func(t *testing.T) {
		got, err := chooseInputBatch(4, 1, func(int64) ([]ArrowFrame, error) {
			return nil, errArrowBatchTooLarge
		})
		require.ErrorIs(t, err, errArrowBatchTooLarge)
		require.Zero(t, got.Rows)
	})
}
