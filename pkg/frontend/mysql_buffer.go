// Copyright 2021 - 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

const (
	fixBufferSize = 1024 * 1024
)

var _ Allocator = new(BufferAllocator)

type BufferAllocator struct {
	allocator Allocator
}

// IOSessionOption customizes the memory retained by an IOSession. Options are
// intentionally applied only by NewIOSessionWithOptions so existing frontend
// callers keep the historical defaults.
type IOSessionOption func(*ioSessionOptions)

type ioSessionOptions struct {
	bufferSize        int
	allowedPacketSize int
	allocator         Allocator
}

// WithIOSessionBufferSize sets the size of the buffer retained for the whole
// session lifetime. Packets larger than this buffer continue to use the
// existing dynamic read/write paths.
func WithIOSessionBufferSize(size int) IOSessionOption {
	return func(opts *ioSessionOptions) {
		opts.bufferSize = size
	}
}

// WithIOSessionAllowedPacketSize bounds a single logical MySQL packet. This is
// useful for protocol endpoints, such as a Proxy login path, that never need
// the frontend server's general-purpose packet maximum.
func WithIOSessionAllowedPacketSize(size int) IOSessionOption {
	return func(opts *ioSessionOptions) {
		opts.allowedPacketSize = size
	}
}

// WithIOSessionAllocator uses allocator for all buffers owned by the session.
// The allocator must be safe for concurrent use when shared by sessions.
func WithIOSessionAllocator(allocator Allocator) IOSessionOption {
	return func(opts *ioSessionOptions) {
		opts.allocator = allocator
	}
}

func (ba *BufferAllocator) Alloc(size int) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	return ba.allocator.Alloc(size)
}

func (ba *BufferAllocator) Free(buf []byte) {
	if len(buf) == 0 || cap(buf) == 0 {
		return
	}
	ba.allocator.Free(buf)
}

type MemBlock struct {
	data       []byte
	writeIndex int
	readIndex  int
}

func (block *MemBlock) freeBuffUnsafe(alloc Allocator) {
	if block == nil {
		return
	}
	// Free all allocated memory
	alloc.Free(block.data)
	block.data = nil
}

// IncReadIndex increase the read index of read buffer
func (block *MemBlock) IncReadIndex(n int) {
	block.readIndex += n
}

func (block *MemBlock) IncWriteIndex(len int) {
	block.writeIndex += len
}

// ResetIndices set read and write index = 0
func (block *MemBlock) ResetIndices() {
	block.readIndex = 0
	block.writeIndex = 0
}

// IsFull check read buf full or not
func (block *MemBlock) IsFull() bool {
	return block.writeIndex >= len(block.data)
}

func (block *MemBlock) BufferLen() int {
	return len(block.data)
}

// AvailableDataLen get unconsumed byte from the read buf
func (block *MemBlock) AvailableDataLen() int {
	return block.writeIndex - block.readIndex
}

// HasBufferedReadData reports whether unread bytes remain in the read buffer.
func (c *Conn) HasBufferedReadData() bool {
	return c != nil && c.fixBuf.AvailableDataLen() > 0
}

/*
AvailableData return the slice of data[readIndex : writeIndex]
*/
func (block *MemBlock) AvailableData() []byte {
	return block.data[block.readIndex:block.writeIndex]
}

func (block *MemBlock) Head() []byte {
	return block.data[block.readIndex : block.readIndex+HeaderLengthOfTheProtocol]
}

func (block *MemBlock) AvailableDataAfterHead() []byte {
	return block.data[block.readIndex+HeaderLengthOfTheProtocol : block.writeIndex]
}

func (block *MemBlock) AvailableSpace() []byte {
	return block.data[block.writeIndex:]
}

func (block *MemBlock) AvailableSpaceLen() int {
	return len(block.data) - block.writeIndex
}

func (block *MemBlock) ReserveHead() []byte {
	return block.data[block.writeIndex : block.writeIndex+HeaderLengthOfTheProtocol]
}

// CopyDataAfterHeadOutTo copy the data in read buf to output buffer
func (block *MemBlock) CopyDataAfterHeadOutTo(output []byte) {
	copy(output, block.AvailableDataAfterHead())
}

func (block *MemBlock) CopyDataIn(input []byte) {
	copy(block.AvailableSpace(), input)
}

// Adjust clean up the packet that have been consumed and
// move the data forward that has not been consumed
func (block *MemBlock) Adjust() {
	if block.readIndex != 0 {
		copy(block.data, block.AvailableData())
		block.writeIndex -= block.readIndex
		block.readIndex = 0
	}
}

// loadLocalFrameProgress belongs to the single LOCAL upload reader, including
// its drain phase. It outlives a socket interrupt and contains no payload data.
type loadLocalFrameProgress struct {
	headerBytes, payloadBytes, payloadLength int
	decoded, interrupted                     bool
}

type Conn struct {
	id                    uint64
	conn                  net.Conn
	livenessProbe         *socketLivenessProbe
	localAddr, remoteAddr string
	// Set after a valid ExtraInfo frame; remains with the transport across session resets.
	proxyPeer  netip.Addr
	sequenceId uint8
	header     [4]byte
	// static buffer block for read & write in general cases
	fixBuf MemBlock
	// bufferSize is the allocation unit for the fixed and dynamic write
	// buffers. It is configurable for lightweight protocol users such as the
	// Proxy, while regular frontend sessions keep fixBufferSize.
	bufferSize int
	// dynamic write buffer block is organized by a list
	dynamicWrBuf *list.List
	// just for load local read
	loadLocalBuf MemBlock
	// current block pointer being written
	curBuf *MemBlock
	// current packet header pointer
	curHeader []byte
	// current block write pointer
	// buffer data size, used to check maxBytesToFlush
	bufferLength int
	// packet data size, used to count header
	packetLength      int
	maxBytesToFlush   int
	packetInBuf       int
	allowedPacketSize int
	timeout           time.Duration
	readTimeout       time.Duration
	writeTimeout      time.Duration
	outputHeader      [HeaderLengthOfTheProtocol]byte
	outputHeaderBytes int
	outputPayloadLeft int
	// loadLocalReadTimeout is the timeout for reading data from client during LOAD DATA LOCAL operations
	loadLocalReadTimeout time.Duration
	// loadLocalWriteTimeout is the timeout for writing data to client during LOAD DATA LOCAL operations
	loadLocalWriteTimeout time.Duration
	// loadLocalIOInterrupt records a cancellation watcher interrupt so a
	// load-local read started after the interrupt re-arms an already-expired
	// deadline instead of covering it with a fresh long one; only the upload
	// owner clears it, after the watcher is joined, before draining or
	// reusing the socket.
	loadLocalIOInterrupt atomic.Bool
	// Only the upload owner reads/writes frame progress. The watcher changes
	// socket deadlines, never framing. An interrupted read keeps its exact
	// prefix until the owner discards the remainder or retires the connection.
	loadLocalFrame       loadLocalFrameProgress
	loadLocalFrameBroken atomic.Bool
	// loadLocalMu serializes deadline installs with InterruptLoadLocalIO and
	// ClearLoadLocalIOInterrupt: a deadline is chosen and armed atomically
	// w.r.t. the cancellation watcher, so an interrupt landing inside the
	// old check-then-arm window can never be overwritten again (it either is
	// already visible when the deadline is chosen, or it expires the armed
	// deadline right after). The network read itself never runs under it.
	loadLocalMu        sync.Mutex
	allocator          *BufferAllocator
	ses                atomic.Pointer[holder[*Session]]
	closeFunc          sync.Once
	service            string
	outputCounter      atomic.Pointer[perfcounter.CounterSet]
	responseOutputWait atomic.Pointer[responseOutputWaitTracker]
}

type responseOutputWaitTracker struct {
	// totalNS covers every physical write in the statement response. operatorNS
	// is the subset already published by an operator analyzer, so finalization
	// can add only the delayed flush/terminal-response remainder.
	totalNS    atomic.Int64
	operatorNS atomic.Int64
}

func (c *Conn) withOutputCounter(counter *perfcounter.CounterSet, fn func() error) error {
	// MysqlProtocolImpl serializes these scopes with its protocol mutex. The
	// request tracker remains installed independently across buffered flushes.
	previous := c.outputCounter.Swap(counter)
	defer c.outputCounter.Store(previous)
	return fn()
}

func (c *Conn) setResponseOutputWaitTracker(tracker *responseOutputWaitTracker) {
	c.responseOutputWait.Store(tracker)
}

// SetTimeout updates the read timeout used by ReadFromConn.
func (c *Conn) SetTimeout(d time.Duration) {
	c.timeout = d
}

// NewIOSession create a new io session
func NewIOSession(conn net.Conn, pu *config.ParameterUnit, service string) (_ *Conn, err error) {
	return NewIOSessionWithOptions(conn, pu, service)
}

// NewIOSessionWithOptions creates an IO session with optional buffer and
// allocator overrides. The default behavior is identical to NewIOSession.
func NewIOSessionWithOptions(
	conn net.Conn,
	pu *config.ParameterUnit,
	service string,
	options ...IOSessionOption,
) (_ *Conn, err error) {
	opts := ioSessionOptions{
		bufferSize:        fixBufferSize,
		allowedPacketSize: int(MaxPayloadSize),
	}
	for _, option := range options {
		if option != nil {
			option(&opts)
		}
	}
	if opts.bufferSize < HeaderLengthOfTheProtocol {
		return nil, moerr.NewInternalErrorNoCtxf(
			"invalid IO session buffer size %d, must be at least %d",
			opts.bufferSize,
			HeaderLengthOfTheProtocol,
		)
	}
	if opts.allowedPacketSize < 1 {
		return nil, moerr.NewInternalErrorNoCtxf(
			"invalid IO session allowed packet size %d, must be positive",
			opts.allowedPacketSize,
		)
	}
	if opts.allocator == nil {
		opts.allocator = getSessionAlloc(service)
	}

	c := &Conn{
		conn:                  conn,
		livenessProbe:         newSocketLivenessProbe(conn),
		localAddr:             conn.LocalAddr().String(),
		remoteAddr:            conn.RemoteAddr().String(),
		fixBuf:                MemBlock{},
		bufferSize:            opts.bufferSize,
		dynamicWrBuf:          list.New(),
		allocator:             &BufferAllocator{allocator: opts.allocator},
		timeout:               pu.SV.SessionTimeout.Duration,
		readTimeout:           pu.SV.NetReadTimeout.Duration,
		writeTimeout:          pu.SV.NetWriteTimeout.Duration,
		loadLocalReadTimeout:  pu.SV.LoadLocalReadTimeout.Duration,
		loadLocalWriteTimeout: pu.SV.LoadLocalWriteTimeout.Duration,
		maxBytesToFlush:       int(pu.SV.MaxBytesInOutbufToFlush * 1024),
		allowedPacketSize:     opts.allowedPacketSize,
		service:               service,
	}

	defer func() {
		if err != nil {
			c.freeBuffUnsafe()
		}
	}()

	c.fixBuf.data, err = c.allocator.Alloc(c.bufferSize)
	if err != nil {
		return nil, err
	}

	c.curHeader = c.fixBuf.data[:HeaderLengthOfTheProtocol]
	c.curBuf = &c.fixBuf
	return c, err
}

func (c *Conn) ID() uint64 {
	return c.id
}

func (c *Conn) RawConn() net.Conn {
	return c.conn
}

// connForTLS returns a connection that preserves bytes read ahead of the
// MySQL packet being processed. During the SSLRequest transition, Conn.Read
// can read the SSLRequest and the first TLS record in one read. Those TLS
// bytes live in fixBuf rather than the underlying net.Conn, so tls.Server must
// consume them before reading from the underlying connection.
func (c *Conn) connForTLS() net.Conn {
	pending := c.fixBuf.AvailableData()
	if len(pending) == 0 {
		return c.conn
	}

	prefix := make([]byte, len(pending))
	copy(prefix, pending)
	c.fixBuf.ResetIndices()
	return &bufferedNetConn{
		Conn:   c.conn,
		prefix: prefix,
	}
}

// bufferedNetConn exposes prefix bytes before delegating reads to Conn. It is
// used only while upgrading a MySQL connection to TLS; embedding net.Conn
// keeps deadlines, writes, addresses and close behavior unchanged.
type bufferedNetConn struct {
	net.Conn
	prefix []byte
}

func (c *bufferedNetConn) Read(p []byte) (int, error) {
	if len(c.prefix) == 0 {
		return c.Conn.Read(p)
	}

	n := copy(p, c.prefix)
	c.prefix = c.prefix[n:]
	return n, nil
}

// SyscallConn forwards access to the underlying socket so the routine
// manager can continue probing client disconnects after TLS takes ownership
// of this buffered connection.
func (c *bufferedNetConn) SyscallConn() (syscall.RawConn, error) {
	syscallConn, ok := c.Conn.(syscall.Conn)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx(
			"buffered connection does not expose syscall connection")
	}
	return syscallConn.SyscallConn()
}

// GetSequenceID returns the sequence expected for the next MySQL packet.
func (c *Conn) GetSequenceID() uint8 {
	return c.sequenceId
}

func (c *Conn) UseConn(conn net.Conn) {
	c.conn = conn
	c.livenessProbe = newSocketLivenessProbe(conn)
}

func (c *Conn) freeDynamicBuffUnsafe() {
	if c != nil && c.dynamicWrBuf != nil {
		for e := c.dynamicWrBuf.Front(); e != nil; e = e.Next() {
			if block, ok := e.Value.(*MemBlock); ok && block != nil {
				block.freeBuffUnsafe(c.allocator)
				block.data = nil
			}
		}
		c.dynamicWrBuf.Init()
	}
}

func (c *Conn) freeBuffUnsafe() {
	if c == nil {
		return
	}
	c.fixBuf.freeBuffUnsafe(c.allocator)
	c.loadLocalBuf.freeBuffUnsafe(c.allocator)
	c.freeDynamicBuffUnsafe()
}

func (c *Conn) freeNoFixBuffUnsafe() {
	if c == nil {
		return
	}
	c.loadLocalBuf.freeBuffUnsafe(c.allocator)
	c.freeDynamicBuffUnsafe()
}

func (c *Conn) Close() error {
	var err error
	c.closeFunc.Do(func() {
		defer func() {
			c.freeBuffUnsafe()
		}()

		err = c.closeConn()
		if err != nil {
			logutil.LogConnectionCloseEvent(frontendConnectionCloseEvents, err)
		}
		c.ses.Store(&holder[*Session]{})
		rm := getRtMgr(c.service)
		if rm != nil {
			rm.Closed(c)
		}
	})
	return err
}

func (c *Conn) CheckAllowedPacketSize(totalLength int) error {
	var err error
	if totalLength > c.allowedPacketSize {
		errMsg := moerr.MysqlErrorMsgRefer[moerr.ER_SERVER_NET_PACKET_TOO_LARGE]
		err = c.respErr(errMsg.ErrorCode, strings.Join(errMsg.SqlStates, ","), errMsg.ErrorMsgOrFormat)
		if err != nil {
			return err
		}
		return moerr.NewInternalError(context.Background(), errMsg.ErrorMsgOrFormat)
	}
	return nil
}

// ReadLoadLocalPacket just for processLoadLocal, reuse memory, and not merge 16MB packets.
// Reads under the session timeout only: a pending cancellation interrupt still
// caps the actual network reads, and no absolute deadline applies.
func (c *Conn) ReadLoadLocalPacket() ([]byte, error) {
	return c.ReadLoadLocalPacketWithTimeout(c.loadLocalReadTimeout, time.Time{})
}

// ReadLoadLocalPacketWithTimeout reads one client upload packet with an
// explicit per-read timeout. processLoadLocal's post-cancellation drain uses
// it to bound each silent read independently of the session setting; a nonzero
// deadline additionally caps every single network read of this packet at that
// absolute point, so one stalling header or payload cannot outlive the drain.
func (c *Conn) ReadLoadLocalPacketWithTimeout(timeout time.Duration, deadline time.Time) (_ []byte, err error) {
	if c.loadLocalFrameBroken.Load() {
		return nil, moerr.NewInvalidInputNoCtx("unfinished LOCAL frame requires discard or disconnect")
	}
	f := &c.loadLocalFrame
	defer func() {
		if rErr := recover(); rErr != nil {
			err = errors.Join(err, moerr.ConvertPanicError(context.Background(), rErr))
		}
		if err != nil {
			// Counts include n>0 together with an error. Only our own deadline
			// interrupt is resumable; EOF, ordinary timeout and invalid framing
			// remain terminal even if some bytes were delivered.
			var netErr net.Error
			f.interrupted = c.loadLocalIOInterrupt.Load() && errors.As(err, &netErr) && netErr.Timeout()
			if f.headerBytes+f.payloadBytes > 0 {
				c.loadLocalFrameBroken.Store(true)
			}
			c.FreeLoadLocal()
		}
	}()
	f.headerBytes, err = c.ReadNBytesIntoBufWithTimeout(c.header[:], HeaderLengthOfTheProtocol, timeout, deadline)
	if err != nil {
		return nil, err
	}
	f.payloadLength = int(uint32(c.header[0]) | uint32(c.header[1])<<8 | uint32(c.header[2])<<16)
	c.sequenceId = c.header[3] + 1
	f.decoded = true
	if err = c.CheckAllowedPacketSize(f.payloadLength); err != nil {
		return nil, err
	}
	if len(c.loadLocalBuf.data) < f.payloadLength {
		c.loadLocalBuf.freeBuffUnsafe(c.allocator)
		c.loadLocalBuf.data, err = c.allocator.Alloc(f.payloadLength)
		if err != nil {
			return nil, err
		}
	}
	// Test barrier: the upload owns a complete header but no payload yet.
	_, _, _ = fault.TriggerFault("load-local-packet-header")
	f.payloadBytes, err = c.ReadNBytesIntoBufWithTimeout(c.loadLocalBuf.data, f.payloadLength, timeout, deadline)
	if err != nil {
		return nil, err
	}
	payload := c.loadLocalBuf.data[:f.payloadLength]
	*f = loadLocalFrameProgress{}
	return payload, nil
}

// DiscardLoadLocalPacket completes an interrupted frame before reading another
// header. It never exposes payload to SQL and allocates at most 32 KiB of
// reusable scratch, irrespective of a client's declared packet size. The byte
// budget and absolute deadline include the interrupted frame's remainder.
func (c *Conn) DiscardLoadLocalPacket(timeout time.Duration, deadline time.Time, budget int64) (discarded int64, eof bool, err error) {
	f := &c.loadLocalFrame
	if c.loadLocalFrameBroken.Load() && !f.interrupted {
		return 0, false, moerr.NewInvalidInputNoCtx("LOCAL packet framing is broken")
	}
	// Keep packet I/O and allocation panics inside the existing frontend
	// recovery boundary, then invalidate framing just as for returned errors.
	err, _ = ExecuteFuncWithRecover(func() error {
		if f.headerBytes < HeaderLengthOfTheProtocol {
			var n int
			n, err = c.ReadNBytesIntoBufWithTimeout(c.header[f.headerBytes:], HeaderLengthOfTheProtocol-f.headerBytes, timeout, deadline)
			f.headerBytes += n
			if err != nil {
				return err
			}
		}
		if !f.decoded {
			f.payloadLength = int(uint32(c.header[0]) | uint32(c.header[1])<<8 | uint32(c.header[2])<<16)
			c.sequenceId = c.header[3] + 1
			f.decoded = true
			if err = c.CheckAllowedPacketSize(f.payloadLength); err != nil {
				return err
			}
		}
		remaining := f.payloadLength - f.payloadBytes
		if int64(remaining) > budget {
			return moerr.NewInvalidInputNoCtx("LOCAL upload exceeds drain byte budget")
		}
		if remaining > 0 && len(c.loadLocalBuf.data) == 0 {
			c.loadLocalBuf.data, err = c.allocator.Alloc(min(remaining, 32*1024))
			if err != nil {
				return err
			}
		}
		for remaining > 0 {
			var n int
			n, err = c.ReadNBytesIntoBufWithTimeout(c.loadLocalBuf.data, min(remaining, len(c.loadLocalBuf.data)), timeout, deadline)
			f.payloadBytes += n
			discarded += int64(n)
			remaining -= n
			if err != nil {
				return err
			}
		}
		eof = f.payloadLength == 0
		*f = loadLocalFrameProgress{}
		c.loadLocalFrameBroken.Store(false) // a complete frame, not an interrupt clear, proves this boundary
		return nil
	})
	if err != nil {
		c.loadLocalFrameBroken.Store(true)
		f.interrupted = false
	}
	return
}

// ReadNBytesIntoBufWithTimeout reads n bytes from the network into buf with a
// timeout. This is used for LOAD DATA LOCAL packet framing, so it also reports
// how many bytes were consumed before a failure: a caller that loses bytes
// mid-frame no longer sits on a packet boundary. Bytes and error can arrive in
// the SAME underlying read (the io.Reader/net.Conn contract allows n > 0 with
// err != nil — e.g. bytes copied out before a deadline fires), so the count is
// credited before the error is checked; dropping those bytes would pretend the
// frame was never entered.
func (c *Conn) ReadNBytesIntoBufWithTimeout(buf []byte, n int, timeout time.Duration, deadline time.Time) (int, error) {
	var err error
	var read int
	var readLength int
	for readLength < n {
		read, err = c.ReadFromConnWithTimeout(buf[readLength:n], timeout, deadline)
		readLength += read
		if err != nil {
			return readLength, err
		}
	}
	return readLength, nil
}

// LoadLocalFramingBroken reports an unfinished or invalid LOCAL frame. Only
// a successful discard from recorded progress can restore its packet boundary;
// clearing I/O deadlines alone cannot do so.
func (c *Conn) LoadLocalFramingBroken() bool {
	return c.loadLocalFrameBroken.Load()
}

func (c *Conn) FreeLoadLocal() {
	c.loadLocalBuf.freeBuffUnsafe(c.allocator)
}

// Read reads the complete packet including process the > 16MB packet. return the payload
// packet format:
//
// |------packet------------------------------------------------------------------|
// |---3-bytes-payload length---+---1 byte sequence_id---+----------payload-------|
// if the length pf packet is more that 16MB. there are multiple packets for the same packet.
func (c *Conn) Read() (_ []byte, err error) {
	// Requests > 16MB
	payloads := make([][]byte, 0)
	var firstPayload []byte
	var finalPayload []byte
	var payload []byte
	var payloadLength, totalLength int
	var headerPrepared bool
	defer func() {
		if rErr := recover(); rErr != nil {
			_, ok := rErr.(*moerr.Error)
			if !ok {
				err = errors.Join(err, moerr.ConvertPanicError(context.Background(), rErr))
			} else {
				err = errors.Join(err, rErr.(error))
			}
		}
		for i := range payloads {
			c.allocator.Free(payloads[i])
		}
		payloads = nil
		//release related buffer if there is an error
		if err != nil {
			firstPayload = nil
			finalPayload = nil
			payload = nil
			c.fixBuf.ResetIndices()
		}
	}()
	payloadLength, headerPrepared = c.GetPayloadLength()

	if c.fixBuf.AvailableDataLen() < HeaderLengthOfTheProtocol+payloadLength {
		c.fixBuf.Adjust()
	}

	// Read at least 1 packet or until there is no space in the read buffer
	for c.fixBuf.AvailableDataLen() < HeaderLengthOfTheProtocol+payloadLength && !c.fixBuf.IsFull() {
		err = c.ReadIntoReadBuf()
		if err != nil {
			return nil, err
		}
		// Check if the packet header has been read into buffer
		if !headerPrepared {
			payloadLength, headerPrepared = c.GetPayloadLength()
		}
	}

	totalLength += payloadLength
	err = c.CheckAllowedPacketSize(totalLength)
	if err != nil {
		return nil, err
	}

	firstPayload = make([]byte, payloadLength)
	c.fixBuf.CopyDataAfterHeadOutTo(firstPayload)

	if payloadLength+HeaderLengthOfTheProtocol < c.fixBuf.AvailableDataLen() {
		// CASE 1: packet length < 1MB, fixBuf have more than 1 packet, c.fixBuf.writeIndex > HeaderLengthOfTheProtocol + payloadLength
		// So we keep next packet data
		c.fixBuf.IncReadIndex(payloadLength + HeaderLengthOfTheProtocol)
	} else if payloadLength+HeaderLengthOfTheProtocol == c.fixBuf.AvailableDataLen() {
		// CASE 2: packet length < 1MB, fixBuf just have 1 packet, c.fixBuf.writeIndex > HeaderLengthOfTheProtocol = payloadLength
		// indicates that fixBuf have no data, clean it
		c.fixBuf.ResetIndices()
	} else {
		// CASE 3: packet length > 1MB, c.fixBuf.writeIndex < HeaderLengthOfTheProtocol + payloadLength
		// NOTE: only read the remaining bytes of the current packet, do not read the next packet
		hasPayloadLen := c.fixBuf.AvailableDataLen() - HeaderLengthOfTheProtocol
		err = ReadNBytesIntoBuf(c, firstPayload[hasPayloadLen:], payloadLength-hasPayloadLen)
		if err != nil {
			return nil, err
		}
		c.fixBuf.ResetIndices()
	}

	if payloadLength != int(MaxPayloadSize) {
		return firstPayload, nil
	}

	// ======================== Packet > 16MB ========================
	for {
		// If total package length > 16MB, only one package will be read each iter
		err = ReadNBytesIntoBuf(c, c.header[:], HeaderLengthOfTheProtocol)
		if err != nil {
			return nil, err
		}
		payloadLength = int(uint32(c.header[0]) | uint32(c.header[1])<<8 | uint32(c.header[2])<<16)
		c.sequenceId = c.header[3] + 1

		if payloadLength == 0 {
			break
		}
		totalLength += payloadLength
		err = c.CheckAllowedPacketSize(totalLength)
		if err != nil {
			return nil, err
		}

		payload, err = ReadOnePayload(c, payloadLength)
		if err != nil {
			return nil, err
		}

		payloads = append(payloads, payload)

		if uint32(payloadLength) != MaxPayloadSize {
			break
		}
	}

	if totalLength > 0 {
		finalPayload = make([]byte, totalLength)
	}

	copyIndex := 0
	copy(finalPayload[copyIndex:], firstPayload)
	copyIndex += len(firstPayload)
	for _, eachPayload := range payloads {
		copy(finalPayload[copyIndex:], eachPayload)
		copyIndex += len(eachPayload)
	}
	return finalPayload, nil
}

// GetPayloadLength try to get packet header from read buf
// return:
//
//	the packet length
//	the header is ready or not
func (c *Conn) GetPayloadLength() (int, bool) {
	if c.fixBuf.AvailableDataLen() < HeaderLengthOfTheProtocol {
		return int(MaxPayloadSize), false
	}
	header := c.fixBuf.Head()
	payloadLength := int(uint32(header[0]) | uint32(header[1])<<8 | uint32(header[2])<<16)
	c.sequenceId = header[3] + 1
	return payloadLength, true
}

var ReadOnePayload = func(c *Conn, payloadLength int) ([]byte, error) {
	return c.ReadOnePayload(payloadLength)
}

// ReadOnePayload allocates memory for a payload and reads it
func (c *Conn) ReadOnePayload(payloadLength int) (payload []byte, err error) {
	defer func() {
		if rErr := recover(); rErr != nil {
			_, ok := rErr.(*moerr.Error)
			if !ok {
				err = errors.Join(err, moerr.ConvertPanicError(context.Background(), rErr))
			} else {
				err = errors.Join(err, rErr.(error))
			}
		}
		if err != nil {
			c.allocator.Free(payload)
			payload = nil
		}
	}()

	if payloadLength == 0 {
		return
	}

	payload, err = c.allocator.Alloc(payloadLength)
	if err != nil {
		return
	}

	err = ReadNBytesIntoBuf(c, payload, payloadLength)
	if err != nil {
		return
	}

	return
}

var ReadNBytesIntoBuf = func(c *Conn, buf []byte, n int) error {
	return c.ReadNBytesIntoBuf(buf, n)
}

// ReadNBytesIntoBuf reads specified bytes from the network
func (c *Conn) ReadNBytesIntoBuf(buf []byte, n int) error {
	var err error
	var read int
	var readLength int
	for readLength < n {
		read, err = c.ReadFromConn(buf[readLength:n])
		if err != nil {
			return err
		}
		readLength += read

	}
	return err
}

func (c *Conn) ReadIntoReadBuf() error {
	n, err := c.ReadFromConn(c.fixBuf.AvailableSpace())
	if err != nil {
		return err
	}
	c.fixBuf.IncWriteIndex(n)
	return nil
}

// ReadFromConn is the base method for receiving from network, calling net.Conn.Read().
// The maximum read length is len(buf)
func (c *Conn) ReadFromConn(buf []byte) (int, error) {
	var err error
	if c.timeout > 0 {
		err = c.conn.SetReadDeadline(time.Now().Add(c.timeout))
		if err != nil {
			return 0, err
		}
	}
	return c.conn.Read(buf)
}

// ReadFromConnWithTimeout reads from the network with a specific timeout.
// This is used for LOAD DATA LOCAL operations where we need timeout detection.
// A nonzero deadline additionally caps this network read at that absolute
// point (including a partial header or payload read), so one stalling packet
// cannot outlive a bounded drain; a pending cancellation interrupt wins over
// both and unblocks the read right away instead of being covered again.
func (c *Conn) ReadFromConnWithTimeout(buf []byte, timeout time.Duration, deadline time.Time) (int, error) {
	var err error
	if timeout > 0 {
		// The flag check and the deadline install are one critical section
		// with the cancellation watcher (and the owner clear): an interrupt
		// landing between them can no longer be overwritten by this install —
		// either the flag is already visible when the deadline is chosen, or
		// the watcher expires the armed deadline right after the lock, and
		// this read unblocks instead of hanging to the session timeout.
		c.loadLocalMu.Lock()
		readDeadline := time.Now().Add(timeout)
		if !deadline.IsZero() && deadline.Before(readDeadline) {
			readDeadline = deadline
		}
		if c.loadLocalIOInterrupt.Load() {
			// The watcher expired this connection before the read installed its
			// own deadline; re-arm an already-expired deadline so the read
			// still fails fast, then the upload owner decides between drain
			// and connection retirement.
			readDeadline = time.Now()
		}
		err = c.conn.SetReadDeadline(readDeadline)
		c.loadLocalMu.Unlock()
		if err != nil {
			return 0, err
		}
		// Clear the deadline after reading
		defer func() {
			c.loadLocalMu.Lock()
			_ = c.conn.SetReadDeadline(time.Time{})
			c.loadLocalMu.Unlock()
		}()
	}
	return c.conn.Read(buf)
}

// Append Add bytes to buffer
func (c *Conn) Append(elems ...byte) (err error) {
	defer func() {
		if err != nil {
			c.Reset()
		}
	}()
	cutIndex := 0
	for cutIndex < len(elems) {
		// if bufferLength > 16MB, split packet
		remainPacketSpace := int(MaxPayloadSize) - c.packetLength
		writeLength := min(remainPacketSpace, len(elems[cutIndex:]))
		err = AppendPart(c, elems[cutIndex:cutIndex+writeLength])
		if err != nil {
			return err
		}
		if c.packetLength == int(MaxPayloadSize) {
			err = FinishedPacket(c)
			if err != nil {
				return err
			}

			err = BeginPacket(c)
			if err != nil {
				return err
			}
		}

		cutIndex += writeLength
	}

	return err
}

var AppendPart = func(c *Conn, elems []byte) error {
	return c.AppendPart(elems)
}

// AppendPart is the base method of adding bytes to buffer
func (c *Conn) AppendPart(elems []byte) error {

	var err error
	curBufRemainSpace := len(c.curBuf.data) - c.curBuf.writeIndex
	if len(elems) > curBufRemainSpace {
		if curBufRemainSpace > 0 {
			c.curBuf.CopyDataIn(elems[:curBufRemainSpace])
			c.curBuf.IncWriteIndex(curBufRemainSpace)
		}
		curElemsRemainSpace := len(elems) - curBufRemainSpace

		allocLength := Max(c.bufferSize, curElemsRemainSpace)
		if allocLength%c.bufferSize != 0 {
			allocLength += c.bufferSize - allocLength%c.bufferSize
		}

		err = AllocNewBlock(c, allocLength)
		if err != nil {
			return err
		}
		c.curBuf.CopyDataIn(elems[curBufRemainSpace:])
		c.curBuf.IncWriteIndex(len(elems[curBufRemainSpace:]))
	} else {
		c.curBuf.CopyDataIn(elems)
		c.curBuf.IncWriteIndex(len(elems))
	}
	c.bufferLength += len(elems)
	c.packetLength += len(elems)
	return err
}

var AllocNewBlock = func(c *Conn, allocLength int) error {
	return c.AllocNewBlock(allocLength)
}

// AllocNewBlock allocates memory and push it into the dynamic buffer
func (c *Conn) AllocNewBlock(allocLength int) (err error) {
	var buf []byte

	defer func() {
		if rErr := recover(); rErr != nil {
			_, ok := rErr.(*moerr.Error)
			if !ok {
				err = errors.Join(err, moerr.ConvertPanicError(context.Background(), rErr))
			} else {
				err = errors.Join(err, rErr.(error))
			}
		}

		if err != nil {
			c.allocator.Free(buf)
		}
	}()

	buf, err = c.allocator.Alloc(allocLength)
	if err != nil {
		return
	}
	newBlock := &MemBlock{}
	newBlock.data = buf
	c.dynamicWrBuf.PushBack(newBlock)
	c.curBuf = newBlock
	return
}

var BeginPacket = func(c *Conn) error {
	return c.BeginPacket()
}

// BeginPacket Reserve Header in the buffer
func (c *Conn) BeginPacket() error {
	if c.curBuf.AvailableSpaceLen() < HeaderLengthOfTheProtocol {
		err := AllocNewBlock(c, c.bufferSize)
		if err != nil {
			return err
		}
	}
	c.curHeader = c.curBuf.ReserveHead()
	c.curBuf.IncWriteIndex(HeaderLengthOfTheProtocol)
	c.bufferLength += HeaderLengthOfTheProtocol
	return nil
}

var FinishedPacket = func(c *Conn) error {
	return c.FinishedPacket()
}

// FinishedPacket Fill in the header and flush if buffer full
func (c *Conn) FinishedPacket() error {
	if c.bufferLength < 0 {
		return moerr.NewInternalError(moerr.Context(), "buffer length must >= 0")
	}
	binary.LittleEndian.PutUint32(c.curHeader, uint32(c.packetLength))
	c.curHeader[3] = c.sequenceId
	c.sequenceId += 1
	c.packetInBuf += 1
	c.packetLength = 0
	err := c.FlushIfFull()
	if err != nil {
		return err
	}

	return nil
}

func (c *Conn) FlushIfFull() error {
	var err error
	if c.bufferLength >= c.maxBytesToFlush {
		err = c.Flush()
		if err != nil {
			return err
		}
	}
	return err
}

// Flush Send buffer to the network
func (c *Conn) Flush() error {
	if c.bufferLength == 0 {
		return nil
	}
	var err error
	defer c.Reset()
	err = c.WriteToConn(c.fixBuf.AvailableData())
	if err != nil {
		return err
	}

	for node := c.dynamicWrBuf.Front(); node != nil; node = node.Next() {
		block := node.Value.(*MemBlock)
		err = c.WriteToConn(block.AvailableData())
		if err != nil {
			return err
		}
	}
	c.packetInBuf = 0
	return err
}

// Write Only OK, EOF, ERROR needs to be sent immediately
func (c *Conn) Write(payload []byte) error {
	defer c.Reset()

	var err error
	var header [4]byte
	length := len(payload)
	binary.LittleEndian.PutUint32(header[:], uint32(length))
	if payload[0] == defines.ErrHeader {
		if c.packetInBuf != 0 && c.fixBuf.BufferLen() >= HeaderLengthOfTheProtocol {
			c.sequenceId = c.fixBuf.data[3]
		}
		header[3] = c.sequenceId
		c.sequenceId += 1
		return c.WriteToConn(append(header[:], payload...))
	}
	header[3] = c.sequenceId
	c.sequenceId += 1
	err = c.Append(append(header[:], payload...)...)
	if err != nil {
		return err
	}
	c.packetInBuf++
	err = c.Flush()
	if err != nil {
		return err
	}
	return nil
}

// WriteToConn is the base method for write data to network, calling net.Conn.Write().
func (c *Conn) WriteToConn(buf []byte) error {
	sendLength := 0
	for sendLength < len(buf) {
		tracker := c.responseOutputWait.Load()
		operatorCounter := c.outputCounter.Load()
		start := time.Now()
		n, err := c.conn.Write(buf[sendLength:])
		elapsedNS := time.Since(start).Nanoseconds()
		if tracker != nil {
			tracker.totalNS.Add(elapsedNS)
		}
		if operatorCounter != nil {
			operatorCounter.ProtocolOutputWaitNS.Add(elapsedNS)
			if tracker != nil {
				tracker.operatorNS.Add(elapsedNS)
			}
		}
		if n > 0 {
			sendLength += n
			c.CountOutputBytes(n)
			c.countCompletedOutputPackets(buf[sendLength-n : sendLength])
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	return nil
}

func (c *Conn) countCompletedOutputPackets(written []byte) {
	for len(written) > 0 {
		if c.outputPayloadLeft > 0 {
			n := min(c.outputPayloadLeft, len(written))
			c.outputPayloadLeft -= n
			written = written[n:]
			if c.outputPayloadLeft == 0 {
				c.CountFlushPackage(1)
			}
			continue
		}
		n := min(HeaderLengthOfTheProtocol-c.outputHeaderBytes, len(written))
		copy(c.outputHeader[c.outputHeaderBytes:], written[:n])
		c.outputHeaderBytes += n
		written = written[n:]
		if c.outputHeaderBytes == HeaderLengthOfTheProtocol {
			c.outputPayloadLeft = int(c.outputHeader[0]) |
				int(c.outputHeader[1])<<8 |
				int(c.outputHeader[2])<<16
			c.outputHeaderBytes = 0
			if c.outputPayloadLeft == 0 {
				c.CountFlushPackage(1)
			}
		}
	}
}

func (c *Conn) RemoteAddress() string {
	return c.remoteAddr
}

func (c *Conn) closeConn() error {
	var err error
	if c.conn != nil {
		if err = c.conn.Close(); err != nil {
			return err
		}
	}
	return err
}

// Disconnect closes the underlying network connection without full cleanup.
// This is used to forcefully disconnect the client (e.g., on timeout during LOAD DATA).
func (c *Conn) Disconnect() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// InterruptLoadLocalIO unblocks any in-flight LOAD LOCAL network read or write
// by expiring both deadlines, without closing the connection. The interrupt
// flag outlives the expired deadline: a load-local read started after the
// interrupt re-arms an already-expired deadline instead of installing a fresh
// long one, so a cancellation that lands between two reads is not lost. The
// upload owner checks cancellation afterwards and decides between draining the
// finite remainder and disconnecting.
func (c *Conn) InterruptLoadLocalIO() {
	c.loadLocalMu.Lock()
	defer c.loadLocalMu.Unlock()
	c.loadLocalIOInterrupt.Store(true)
	if c.conn == nil {
		return
	}
	now := time.Now()
	_ = c.conn.SetReadDeadline(now)
	_ = c.conn.SetWriteDeadline(now)
}

// ClearLoadLocalIOInterrupt lifts the interrupt flag so the connection can be
// drained (or later reused for the next command), and removes any deadlines
// left by InterruptLoadLocalIO. Every timed load-local read already reinstalls
// its own deadline. Only the upload owner may call this, after the
// cancellation watcher has been joined.
func (c *Conn) ClearLoadLocalIOInterrupt() {
	c.loadLocalMu.Lock()
	defer c.loadLocalMu.Unlock()
	c.loadLocalIOInterrupt.Store(false)
	if c.conn == nil {
		return
	}
	_ = c.conn.SetReadDeadline(time.Time{})
	_ = c.conn.SetWriteDeadline(time.Time{})
}

// Reset does not release fix buffer but release dynamical buffer
// and load data local buffer
func (c *Conn) Reset() {
	c.bufferLength = 0
	c.packetLength = 0
	c.curBuf = &c.fixBuf
	c.fixBuf.ResetIndices()
	c.freeDynamicBuffUnsafe()
	c.packetInBuf = 0
	c.loadLocalBuf.freeBuffUnsafe(c.allocator)
}

func (c *Conn) CountFlushPackage(n int64) {
	hld := c.ses.Load()
	if hld != nil {
		val := hld.value
		if val != nil {
			val.CountFlushPackage(n)
		}
	}
}

func (c *Conn) CountOutputBytes(n int) {
	hld := c.ses.Load()
	if hld != nil {
		val := hld.value
		if val != nil {
			val.CountOutputBytes(n)
		}
	}
}

func (c *Conn) respErr(code uint16, state, msg string) error {
	hld := c.ses.Load()
	if hld != nil {
		val := hld.value
		if val != nil {
			return val.GetResponser().MysqlRrWr().WriteERR(code, state, msg)
		}
	}
	return nil
}

func (c *Conn) SetSession(ses *Session) {
	c.ses.Store(&holder[*Session]{value: ses})
}

// ExecuteFuncWithRecover executes the function and recover the panic
func ExecuteFuncWithRecover(fun func() error) (err error, hasRecovered bool) {
	defer func() {
		if rErr := recover(); rErr != nil {
			hasRecovered = true
			_, ok := rErr.(*moerr.Error)
			if !ok {
				err = errors.Join(err, moerr.ConvertPanicError(context.Background(), rErr))
			} else {
				err = errors.Join(err, rErr.(error))
			}
		}
	}()
	if err = fun(); err != nil {
		return
	}
	return
}
