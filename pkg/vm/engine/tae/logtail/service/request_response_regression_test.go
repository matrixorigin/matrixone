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

package service

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/stretchr/testify/require"
)

func TestLogtailServerRejectsNilTable(t *testing.T) {
	server := &LogtailServer{}
	for _, test := range []struct {
		name string
		call func() error
	}{
		{
			name: "subscribe",
			call: func() error {
				return server.onSubscription(t.Context(), morpcStream{}, &logtail.SubscribeRequest{})
			},
		},
		{
			name: "unsubscribe",
			call: func() error {
				return server.onUnsubscription(t.Context(), morpcStream{}, &logtail.UnsubscribeRequest{})
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() { err = test.call() })
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), "error: %v", err)
		})
	}
}

func TestLogtailServerAcceptsValidTableRequests(t *testing.T) {
	server := newUnitLogtailServerWithStart(t, &controlledLogtailer{}, false)
	stream := newCaptureStream(newCaptureSession())
	subscribeTable := mockTable(1, 2, 3)
	unsubscribeTable := mockTable(4, 5, 6)
	require.NoError(t, server.onSubscription(
		t.Context(), stream, &logtail.SubscribeRequest{Table: &subscribeTable},
	))
	require.NoError(t, server.onUnsubscription(
		t.Context(), stream, &logtail.UnsubscribeRequest{Table: &unsubscribeTable},
	))
}

func encodeTwoSegmentTestResponse(t *testing.T, batch string) []*LogtailResponseSegment {
	t.Helper()
	payload, err := updateWithBatch(batch).Marshal()
	require.NoError(t, err)
	cut := len(payload) / 2
	require.Positive(t, cut)
	require.Less(t, cut, len(payload))
	return []*LogtailResponseSegment{
		{MessageSegment: logtail.MessageSegment{
			MessageSize: int32(len(payload)), Sequence: 1, MaxSequence: 2, Payload: payload[:cut],
		}},
		{MessageSegment: logtail.MessageSegment{
			MessageSize: int32(len(payload)), Sequence: 2, MaxSequence: 2, Payload: payload[cut:],
		}},
	}
}

func TestLogtailClientReceiveValidatesSegmentFraming(t *testing.T) {
	for _, test := range []struct {
		name     string
		segments func(*testing.T) []*LogtailResponseSegment
		valid    bool
	}{
		{
			name: "valid single segment",
			segments: func(t *testing.T) []*LogtailResponseSegment {
				return encodeSegmentedTestResponse(t, updateWithBatch("ok"), 1024)
			},
			valid: true,
		},
		{
			name: "valid multiple segments",
			segments: func(t *testing.T) []*LogtailResponseSegment {
				return encodeTwoSegmentTestResponse(t, "ok")
			},
			valid: true,
		},
		{
			name: "initial sequence is not one",
			segments: func(t *testing.T) []*LogtailResponseSegment {
				segments := encodeSegmentedTestResponse(t, updateWithBatch("ok"), 1024)
				require.Len(t, segments, 1)
				segments[0].Sequence = 2
				return segments
			},
		},
		{
			name: "non-contiguous sequence",
			segments: func(t *testing.T) []*LogtailResponseSegment {
				segments := encodeTwoSegmentTestResponse(t, "ok")
				segments[0].MaxSequence = 3
				segments[1].Sequence = 3
				segments[1].MaxSequence = 3
				return segments
			},
		},
		{
			name: "inconsistent total",
			segments: func(t *testing.T) []*LogtailResponseSegment {
				segments := encodeTwoSegmentTestResponse(t, "ok")
				segments[1].MaxSequence = 1
				return segments
			},
		},
		{
			name: "zero total",
			segments: func(t *testing.T) []*LogtailResponseSegment {
				segments := encodeSegmentedTestResponse(t, updateWithBatch("ok"), 1024)
				require.Len(t, segments, 1)
				segments[0].MaxSequence = 0
				return segments
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			withTestReceivePool(t)
			client, recvC := newReceiveTestClient(t)
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			for _, segment := range test.segments(t) {
				recvC <- segment
			}

			resp, err := client.Receive(t.Context())
			if !test.valid {
				if resp != nil {
					resp.Release()
				}
				require.Nil(t, resp)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "error: %v", err)
				require.Len(t, client.recvBufs.free, 1, "the rejected response returned its buffer once")
				return
			}
			require.NoError(t, err)
			require.Equal(t, []byte("ok"), receivedBatch(t, resp))
			resp.Release()
			require.Len(t, client.recvBufs.free, 1)
		})
	}
}

func TestLogtailClientReceiveObservesClientCancellation(t *testing.T) {
	for _, betweenSegments := range []bool{false, true} {
		name := "before first segment"
		if betweenSegments {
			name = "between segments"
		}
		t.Run(name, func(t *testing.T) {
			mp := withTestReceivePool(t)
			client, recvC := newReceiveTestClient(t)
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			if betweenSegments {
				segments := encodeSegmentedTestResponse(t, updateWithBatch(strings.Repeat("x", 200)), 32)
				require.Greater(t, len(segments), 2)
				recvC <- segments[0]
			}

			started := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				close(started)
				_, err := client.Receive(context.Background())
				done <- err
			}()
			<-started
			if betweenSegments {
				require.Eventually(t, func() bool { return mp.CurrNB() > 0 },
					10*time.Second, time.Millisecond)
			}
			client.cancel()

			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				client.markStreamBroken()
				<-done
				t.Fatal("Receive ignored client cancellation")
			}
			if betweenSegments {
				require.Len(t, client.recvBufs.free, 1, "the partial response returned its buffer once")
			}
		})
	}
}
