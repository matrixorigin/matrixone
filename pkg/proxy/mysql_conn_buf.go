// Copyright 2021 - 2023 Matrix Origin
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

package proxy

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
)

const (
	// the default message buffer size, 8K.
	defaultBufLen = 8192
	// defaultExtraBufLen is the default extra buffer size, 2K.
	defaultExtraBufLen = 2048
	// writeBufLen is the buffer size for batching writes to the destination
	// in the server-to-client direction. 64KB reduces write syscalls by ~100x
	// for typical MySQL result set rows (~200-500 bytes each).
	writeBufLen = 65536
	// proxyTunnelBufferSize is the Go-heap memory retained by an established
	// tunnel: one message buffer in each direction and one batched writer for
	// server-to-client traffic.
	proxyTunnelBufferSize = 2*(defaultBufLen+defaultExtraBufLen) + writeBufLen
	// proxyMigrationTunnelBufferSize is the additional Go-heap overlap while a
	// replacement backend is installed. The new backend message buffer is
	// allocated before the old one becomes unreachable; the writer is moved
	// because its client-side destination is unchanged.
	proxyMigrationTunnelBufferSize = defaultBufLen + defaultExtraBufLen
	// MySQL header length is 4 bytes, with 3 bytes data length
	// and 1 byte sequence number.
	mysqlHeadLen = 4
	// MySQL query cmd is 1 byte.
	cmdLen = 1
	// The header and cmd must be received first.
	preRecvLen = mysqlHeadLen + cmdLen
)

// MySQLCmd is the type indicate the cmd of statement.
type MySQLCmd byte

// cmdQuery is a query cmd.
const (
	cmdQuit   MySQLCmd = 0x01
	cmdQuery  MySQLCmd = 0x03
	cmdInitDB MySQLCmd = 0x02
	// For stmt prepare and execute cmd from JDBC.
	cmdStmtPrepare MySQLCmd = 0x16
	cmdStmtClose   MySQLCmd = 0x19
	// cmdPing is used as a same-backend causal fence for no-response commands.
	cmdPing MySQLCmd = 0x0e
)

// MySQLConn contains a buffer to save data which may be only part
// of a packet.
type MySQLConn struct {
	net.Conn
	*msgBuf
}

// newMySQLConn creates a new MySQLConn. reqC and respC are used for client
// connection to handle events from client.
func newMySQLConn(
	name string,
	c net.Conn,
	sz int,
	reqC chan IEvent,
	respC chan []byte,
	connCacheEnabled bool,
	cid uint32,
) *MySQLConn {
	return &MySQLConn{
		Conn:   c,
		msgBuf: newMsgBuf(name, c, sz, reqC, respC, connCacheEnabled, cid),
	}
}

// msgBuf holds a buffer to save MySQL packets. It is mainly used to
// identify what kind the statement is, and to check whether it is safe
// to transfer a connection.
type msgBuf struct {
	journalIncomplete *atomic.Bool
	cid               uint32
	// for debug
	name string
	src  io.Reader

	// buf keeps message which is read from src. It can contain multiple messages.
	// Normal reads use availLen. A client command may use the entire buffer
	// so that event capture does not depend on TCP read boundaries.
	buf []byte
	// availLen is the available length of the buffer.
	availLen int
	extraLen int
	// begin, end is the range that the data is available in the buf.
	begin, end int
	// writeMu controls the mutex to lock when write a MySQL packet with net.Write().
	writeMu sync.Mutex
	// reqC is the channel of event request.
	reqC chan IEvent
	// respC is the channel of event response.
	respC chan []byte
	// connCacheEnabled is a function returns if the connection cache is enabled.
	connCacheEnabled bool
	// bufDst batches writes to the forwarding destination (client conn in s2c direction).
	// When set, sendTo() writes to this buffer instead of dst directly, flushing only when
	// the source read buffer is drained. This reduces write syscalls dramatically for large
	// result sets. Protected by writeMu during write/flush operations.
	bufDst *bufio.Writer
}

// newMsgBuf creates a new message buffer.
func newMsgBuf(
	name string,
	src io.Reader,
	bufLen int,
	reqC chan IEvent,
	respC chan []byte,
	connCacheEnabled bool,
	cid uint32,
) *msgBuf {
	var availLen, extraLen int
	if bufLen < mysqlHeadLen {
		availLen = defaultBufLen
		extraLen = defaultExtraBufLen
		bufLen = availLen + extraLen
	} else {
		availLen = bufLen
	}
	return &msgBuf{
		cid:      cid,
		src:      src,
		buf:      make([]byte, bufLen),
		availLen: availLen,
		extraLen: extraLen,
		name:     name,
		reqC:     reqC,
		respC:    respC,
		// set the connCache flag.
		connCacheEnabled: connCacheEnabled,
	}
}

// readAvail returns the position that is available to read.
func (b *msgBuf) readAvail() int {
	return b.end - b.begin
}

func (b *msgBuf) readAvailBuf() []byte {
	return b.buf[b.begin:b.end]
}

// writeAvail returns the position that is available to write.
func (b *msgBuf) writeAvail() int {
	return b.availLen - b.end
}

// preRecv tries to receive a MySQL packet from remote. It receives
// a packet header at least, and it blocks when there are nothing to
// receive.
func (b *msgBuf) preRecv() (int, error) {
	// First we try to receive at least preRecvLen data and put it into
	// the buffer.
	if err := b.receiveAtLeast(mysqlHeadLen); err != nil {
		return 0, err
	}

	bodyLen := int(uint32(b.buf[b.begin]) | uint32(b.buf[b.begin+1])<<8 | uint32(b.buf[b.begin+2])<<16)
	if bodyLen == 0 {
		return mysqlHeadLen, nil
	}

	// Max length is 3 bytes. 26MB-1 is the legal max length of a MySQL packet.
	// Reference To : https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_basic_packets.html
	if bodyLen < 1 || bodyLen > 1<<24-1 {
		return 0, moerr.NewInternalErrorNoCtxf("mysql protocol error: body length %d", bodyLen)
	}

	size := bodyLen + mysqlHeadLen
	if b.name == connClientName && b.readAvail() < size {
		// Request tracking needs the command, statement ID and parameter ID.
		// Use that same prefix to decide whether the event needs the whole SQL.
		const requestTrackingPrefixLen = preRecvLen + 4 + 2
		if err := b.receiveAtLeast(min(size, requestTrackingPrefixLen, len(b.buf))); err != nil {
			return 0, err
		}
		if b.readAvail() < size && size <= len(b.buf) && b.buf[b.begin+3] == 0 && needsQueryCapture(b.readAvailBuf()) {
			if err := b.receiveAtLeast(size); err != nil {
				return 0, err
			}
		}
	}
	return size, nil
}

// consumeMsg consumes the MySQL packet in the buffer, handles it by event
// mechanism.
// The first return value is true if the command is handled, means it does not need
// to be sent through tunnel anymore; false otherwise.
func (b *msgBuf) consumeClient(ctx context.Context, msg []byte) (bool, error) {
	if b.reqC == nil {
		return false, nil
	}
	e, r := makeEvent(msg, b)
	if e == nil {
		return false, nil
	}

	// Once delivered, the event handler owns the acknowledgement. Before
	// delivery, cancellation must release a sender whose handler has stopped.
	select {
	case b.reqC <- e:
	case <-ctx.Done():
		return false, ctx.Err()
	}

	// after send, wait the event finished.
	e.wait()

	// We cannot write to b.src directly here. The response has
	// to go to the server conn buf, and lock writeMu then
	// write to client.
	return r, nil
}

func (b *msgBuf) debugLogs(data []byte, dataLeft int) {
	logger := logutil.GetSkip1Logger()
	if logger.Core().Enabled(zap.DebugLevel) {
		if b.name == connClientName {
			logutil.Debugf("proxy debug: client, conn ID: %d, data left: %d, data: %v",
				b.cid, dataLeft, data)
		} else {
			logutil.Debugf("proxy debug: server, conn ID: %d, data left: %d, data: %v",
				b.cid, dataLeft, data)
		}
	}
}

// flushBufDst flushes any buffered write data. Must be called under writeMu
// or when no concurrent sendTo/writeDataDirectly calls are possible.
func (b *msgBuf) flushBufDst() error {
	if b.bufDst == nil {
		return nil
	}
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	return b.bufDst.Flush()
}

// Inspect a bounded, streamed COM_QUERY before forwarding its final
// chunk. The prefix alone cannot exclude a later SET in the same batch.
type queryMirror struct {
	*bytes.Buffer
	size       int
	incomplete *atomic.Bool
}

func (m *queryMirror) Write(p []byte) (int, error) {
	n, err := m.Buffer.Write(p)
	if m.Len() == m.size && m.incomplete != nil && containsSetStatement(getStatement(m.Bytes()), false) {
		m.incomplete.Store(true)
	}
	return n, err
}

// sendTo sends the data in buffer to destination. handled is true when the
// complete client command was consumed by the proxy event path instead.
func (b *msgBuf) sendTo(ctx context.Context, dst io.Writer, singlePacketRequest bool) (handled bool, err error) {
	l, err := b.preRecv()
	if err != nil {
		return false, err
	}
	readPos := b.begin
	writePos := readPos + l
	dataLeft := 0
	if writePos > b.end {
		dataLeft = writePos - b.end
		writePos = b.end
	}
	b.begin = writePos
	if writePos-readPos < mysqlHeadLen {
		panic(fmt.Sprintf("%d bytes have to be read", mysqlHeadLen))
	}

	// Client events were captured before request tracking. Stream all other
	// client packets immediately, including tails smaller than extraLen.
	extraLen := 0
	if b.name != connClientName && dataLeft > 0 && dataLeft < b.extraLen {
		// If the available part can hold the left data, receive it and save
		// the data at the position of writePos.
		extraLen, err = io.ReadFull(b.src, b.buf[writePos:writePos+dataLeft])
		if err != nil {
			return false, err
		}
		if extraLen < dataLeft {
			return false, io.ErrShortWrite
		}
		writePos += extraLen
		dataLeft = 0
	}

	// add debug logs
	b.debugLogs(b.buf[readPos:writePos], dataLeft)

	var streamedQuery *queryMirror
	if singlePacketRequest && b.name == connClientName {
		if dataLeft == 0 {
			handled, err = b.consumeClient(ctx, b.buf[readPos:writePos])
			if err != nil || handled {
				return handled, err
			}
		} else if (b.connCacheEnabled || b.journalIncomplete != nil) && l <= len(b.buf) && isCmdQuery(b.buf[readPos:writePos]) {
			// A later statement may change identity even after a SELECT.
			// Mirror the stream into the drained buffer without delaying the
			// prefix. Check it after unlocking, before the next client command.
			streamedQuery = &queryMirror{Buffer: bytes.NewBuffer(b.buf[:0]), size: l, incomplete: b.journalIncomplete}
			defer func() {
				if err == nil && b.connCacheEnabled {
					_, err = b.consumeClient(ctx, streamedQuery.Bytes())
				}
			}()
		}
	}

	b.writeMu.Lock()
	defer b.writeMu.Unlock()

	// Use buffered writer if available to batch multiple small writes
	// into fewer syscalls.
	w := dst
	if b.bufDst != nil {
		w = b.bufDst
	}

	// Write the data in buffer.
	n, err := w.Write(b.buf[readPos:writePos])
	if err != nil {
		return false, err
	}
	if n < writePos-readPos {
		return false, io.ErrShortWrite
	}

	// The buffer does not hold all packet data, so continue to read the packet.
	if dataLeft > 0 {
		if streamedQuery != nil {
			_, _ = streamedQuery.Write(b.buf[readPos:writePos])
			w = io.MultiWriter(streamedQuery, w)
		}
		m, err := io.CopyN(w, b.src, int64(dataLeft))
		if err != nil {
			return false, err
		}
		if int(m) < dataLeft {
			return false, io.ErrShortWrite
		}
	}

	// Flush when source buffer is drained — no more packets immediately available.
	// During a burst of result set rows, writes accumulate in bufDst.
	// When we've processed the last packet in the read buffer, flush all
	// accumulated writes in a single syscall.
	if b.bufDst != nil && b.readAvail() == 0 {
		if ferr := b.bufDst.Flush(); ferr != nil {
			return false, ferr
		}
	}

	return false, nil
}

// receive receives a MySQL packet. This is used in test only.
func (b *msgBuf) receive() ([]byte, error) {
	// Receive header of the current packet.
	size, err := b.preRecv()
	if err != nil {
		return nil, err
	}

	if size <= b.availLen {
		if err := b.receiveAtLeast(size); err != nil {
			return nil, err
		}
		retBuf := b.buf[b.begin : b.begin+size]
		b.begin += size
		return retBuf, nil
	}

	// Packet cannot fit, so we will have to allocate new space.
	msg := make([]byte, size)
	// Copy bytes which have already been read.
	n := copy(msg, b.buf[b.begin:b.end])
	b.begin += n

	// Read more bytes.
	if _, err := io.ReadFull(b.src, msg[n:]); err != nil {
		return nil, err
	}

	return msg, nil
}

func (b *msgBuf) receiveAtLeast(n int) error {
	if n < 0 || n > len(b.buf) {
		return moerr.NewInternalErrorNoCtxf("invalid receive bytes size %d", n)
	}
	// Buffer already has n bytes.
	if b.readAvail() >= n {
		return nil
	}
	minReadSize := n - b.readAvail()
	if b.begin != 0 && b.writeAvail() < minReadSize {
		b.end = copy(b.buf, b.buf[b.begin:b.end])
		b.begin = 0
	}
	c, err := io.ReadAtLeast(b.src, b.buf[b.end:max(b.availLen, n)], minReadSize)
	b.end += c
	return err
}

// writeDataDirectly writes data to dst directly without put it into buffer.
// This operation happens in server connection, and the dst is client conn.
//
// A call (net.Conn).Write() is go-routine safe, so we need to make sure the
// data we are trying to write is a whole MySQL packet.
//
// NB: The write operation needs a lock to keep safe because in sendTo method,
// the write operation of a whole MySQL packet may be divided in two steps.
// The data must is a whole MySQL packet, otherwise it is not safe to write it.
func (b *msgBuf) writeDataDirectly(dst io.Writer, data []byte) error {
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	// Flush any buffered forwarding data first to maintain packet ordering.
	// Without this, data written directly could arrive before buffered data.
	if b.bufDst != nil {
		if err := b.bufDst.Flush(); err != nil {
			return err
		}
	}
	_, err := dst.Write(data)
	if err != nil {
		return err
	}
	return nil
}
