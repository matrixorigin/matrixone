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

package morpc

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2/buf"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type traceCodecIDGenerator struct {
	next byte
}

func (g *traceCodecIDGenerator) NewIDs() (trace.TraceID, trace.SpanID) {
	g.next++
	var traceID trace.TraceID
	traceID[len(traceID)-1] = g.next
	var spanID trace.SpanID
	spanID[len(spanID)-1] = g.next
	return traceID, spanID
}

func (g *traceCodecIDGenerator) NewSpanID() trace.SpanID {
	g.next++
	var spanID trace.SpanID
	spanID[len(spanID)-1] = g.next
	return spanID
}

func TestEncodeContext(t *testing.T) {
	hc := &deadlineContextCodec{}
	out := buf.NewByteBuf(8)

	c, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	n, err := hc.Encode(&RPCMessage{Ctx: c}, out)
	assert.Equal(t, 8, n)
	assert.NoError(t, err)
	assert.Equal(t, 8, out.GetWriteIndex())
}

func TestDecodeContext(t *testing.T) {
	hc := &deadlineContextCodec{}
	v := buf.Int64ToBytes(int64(time.Second))
	msg := &RPCMessage{}
	n, err := hc.Decode(msg, v)
	assert.NoError(t, err)
	assert.Equal(t, 8, n)
	assert.NotNil(t, msg.Ctx)
	ts, ok := msg.Ctx.Deadline()
	assert.True(t, ok)
	assert.True(t, !ts.IsZero())
}

func TestEncodeAndDecodeTrace(t *testing.T) {
	hc := &traceCodec{}
	out := buf.NewByteBuf(8)
	span := trace.SpanContextWithIDs(trace.TraceID{}, trace.SpanID{})
	n, err := hc.Encode(&RPCMessage{Ctx: trace.ContextWithSpanContext(context.Background(), span)}, out)
	assert.Equal(t, 1+span.Size(), n)
	assert.NoError(t, err)

	msg := &RPCMessage{}
	_, data := out.ReadBytes(1 + span.Size())

	n, err = hc.Decode(msg, nil)
	assert.Equal(t, 0, n)
	assert.Error(t, err)

	n, err = hc.Decode(msg, data[:1])
	assert.Equal(t, 0, n)
	assert.Error(t, err)

	n, err = hc.Decode(msg, data)
	assert.Equal(t, 1+span.Size(), n)
	assert.NoError(t, err)

	span.Kind = trace.SpanKindRemote
	assert.Equal(t, span, trace.SpanFromContext(msg.Ctx).SpanContext())
}

func TestTraceDecodeLength(t *testing.T) {
	codec := &traceCodec{}
	span := trace.SpanContextWithIDs(trace.TraceID{1}, trace.SpanID{2})
	span.Kind = trace.SpanKindRemote
	data := make([]byte, 1+255)
	_, err := span.MarshalTo(data[1:])
	require.NoError(t, err)

	// Even with trailing bytes available, a short header cannot borrow them.
	for _, size := range []byte{0, 1, 15, 16, 23} {
		data[0] = size
		msg := &RPCMessage{Ctx: context.Background()}
		n, err := codec.Decode(msg, data)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF, "length %d", size)
		require.Zero(t, n)
		require.Equal(t, context.Background(), msg.Ctx)
	}

	// Extra bytes in an extended header must be skipped, including at 255.
	for _, size := range []byte{24, 25, 254, 255} {
		data[0] = size
		msg := &RPCMessage{}
		n, err := codec.Decode(msg, data)
		require.NoError(t, err, "length %d", size)
		require.Equal(t, 1+int(size), n)
		require.Equal(t, span, trace.SpanFromContext(msg.Ctx).SpanContext())
	}
}

func TestReadCustomHeadersTraceLength(t *testing.T) {
	codec := &baseCodec{headerCodecs: []HeaderCodec{&traceCodec{}, &traceCodec{}}}
	data := append([]byte{flagHasCustomHeader, 255}, make([]byte, 255)...)
	msg := &RPCMessage{}
	n, err := codec.readCustomHeaders(data[0], msg, data[:len(data)-1], 1)
	require.ErrorIs(t, err, io.ErrShortBuffer)
	require.Zero(t, n)
	require.Nil(t, msg.Ctx)

	// A distinct second trace verifies alignment after the maximum length.
	data = append(data, 24, 42)
	data = append(data, make([]byte, 23)...)
	n, err = codec.readCustomHeaders(data[0], msg, data, 1)
	require.NoError(t, err)
	require.Equal(t, len(data)-1, n)
	require.Equal(t, trace.TraceID{42}, trace.SpanFromContext(msg.Ctx).SpanContext().TraceID)

	data[1] = 23
	msg = &RPCMessage{}
	n, err = codec.readCustomHeaders(data[0], msg, data, 1)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Zero(t, n)
	require.Nil(t, msg.Ctx)
}

func TestGeneratedTraceContextSurvivesRPCCodec(t *testing.T) {
	tracer := trace.NewNonRecordingTracer(&traceCodecIDGenerator{})
	ctx, span := tracer.Start(context.Background(), "root", trace.WithNewRoot(true))
	original := span.SpanContext()
	assert.False(t, original.IsEmpty())

	codec := &traceCodec{}
	out := buf.NewByteBuf(1 + original.Size())
	n, err := codec.Encode(&RPCMessage{Ctx: ctx}, out)
	assert.NoError(t, err)
	assert.Equal(t, 1+original.Size(), n)

	_, data := out.ReadBytes(out.Readable())
	msg := &RPCMessage{}
	n, err = codec.Decode(msg, data)
	assert.NoError(t, err)
	assert.Equal(t, 1+original.Size(), n)

	decoded := trace.SpanFromContext(msg.Ctx).SpanContext()
	original.Kind = trace.SpanKindRemote
	assert.Equal(t, original, decoded)
}

func TestEncodeAndDecodeClock(t *testing.T) {
	var n1, n2 int64
	f1 := func() int64 {
		return atomic.LoadInt64(&n1)
	}
	f2 := func() int64 {
		return atomic.LoadInt64(&n2)
	}
	c1 := &hlcCodec{clock: clock.NewHLCClock(f1, 0)}
	c2 := &hlcCodec{clock: clock.NewHLCClock(f2, 0)}

	n1 = 1
	n2 = 2

	out := buf.NewByteBuf(8)
	n, err := c1.Encode(nil, out)
	assert.NoError(t, err)
	assert.Equal(t, 12, n)

	_, data := out.ReadBytes(out.Readable())
	n, err = c2.Decode(nil, data)
	assert.NoError(t, err)
	assert.Equal(t, 12, n)

	now, _ := c2.clock.Now()
	assert.Equal(t, n2, now.PhysicalTime)
}
