// Copyright 2026 Matrix Origin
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

package process

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/pSpool"
)

type pipelineCapacityNotification struct {
	ready chan struct{}
}

// PipelineEdge is an explicit pipeline edge abstraction with typed lifecycle events.
// It owns both the signal channel and the idempotent terminal state.
//
// Invariants:
//  1. Terminal state (End/Error/Abort) is a protocol event, not an implicit nil batch.
//  2. End is counted per expected sender; Error and Abort are fatal first-wins
//     terminals that consume the edge's remaining sender count.
//  3. Done() provides an observable whole-edge terminal signal.
//  4. Every send/receive is cancelable via context, or bounded by the edge
//     timeout configuration.
//  5. A full data channel wakes blocked producers from bounded receive-side
//     notifications; Ch2 state remains the authority for actual capacity.
type PipelineEdge struct {
	// Ch2 is the underlying data+terminal signal channel.
	// Exposed for direct select compatibility with PipelineSignalReceiver.
	Ch2 chan PipelineSignal

	// NilBatchCnt is the number of legacy nil-batches or typed End signals this
	// channel must receive before it is considered done. 0 defaults to 1.
	NilBatchCnt int

	// OrderedStream marks an edge whose single producer must preserve total
	// ordering across batch boundaries. It is compile/runtime topology metadata,
	// not a data signal property.
	OrderedStream bool

	// --- terminal state ---
	done chan struct{}
	abrt chan struct{}

	initOnce sync.Once

	// Only sends that could not publish immediately need to rendezvous
	// with the final terminal. Registration is protected by terminalMu.
	pendingData sync.WaitGroup
	terminalMu  sync.Mutex
	terminalErr error

	fatalSignal    PipelineSignal
	fatalTerminal  bool
	fatalDelivered int
	fatalRemaining int
	endRecorded    int
	doneClosed     bool
	abortClosed    bool

	// capacityReady is a receive-side notification used by producers that wait
	// before pulling another upstream batch. It is deliberately separate from
	// Ch2: Ch2 remains the data protocol, while this channel only replaces
	// timer-based polling when a receive creates buffer capacity.
	capacityReady atomic.Pointer[pipelineCapacityNotification]
}

// NewPipelineEdge creates a new PipelineEdge.
// channelBufferSize is the buffer size for Ch2.
// nilBatchCnt is the NilBatchCnt value (0 defaults to 1, same as WaitRegister).
func NewPipelineEdge(channelBufferSize int, nilBatchCnt int) *PipelineEdge {
	if channelBufferSize <= 0 {
		channelBufferSize = 1
	}
	return &PipelineEdge{
		Ch2:         make(chan PipelineSignal, channelBufferSize),
		NilBatchCnt: nilBatchCnt,
		done:        make(chan struct{}),
		abrt:        make(chan struct{}),
	}
}

// ResetForReuse reinitializes the edge before it is wired into a newly compiled
// pipeline. It must not be called while senders or receivers can still access
// the edge.
func (e *PipelineEdge) ResetForReuse(channelBufferSize int, nilBatchCnt int) {
	if e == nil {
		return
	}
	if channelBufferSize <= 0 {
		channelBufferSize = 1
	}

	e.terminalMu.Lock()
	defer e.terminalMu.Unlock()

	// Drain the old channel so buffered signals' resources (mpool batches,
	// spool references) are released before we replace it. Without this,
	// the abandoned channel would be GC'd but mpool memory would leak.
	for {
		select {
		case sig := <-e.Ch2:
			sig.release()
		default:
			goto done
		}
	}
done:
	e.Ch2 = make(chan PipelineSignal, channelBufferSize)
	e.NilBatchCnt = nilBatchCnt
	e.OrderedStream = false
	e.resetCapacityNotification()
	e.resetTerminalStateLocked()
}

// SetNilBatchCntForReuse updates the legacy nil-batch count while preserving
// the channel buffer. It also drains buffered stale signals and resets terminal
// state. It is compile/reuse-time only and must not race with live senders or
// receivers.
func (e *PipelineEdge) SetNilBatchCntForReuse(nilBatchCnt int) {
	if e == nil {
		return
	}

	e.terminalMu.Lock()
	defer e.terminalMu.Unlock()

	e.NilBatchCnt = nilBatchCnt
	e.drainChannelLocked()
	e.resetCapacityNotification()
	e.resetTerminalStateLocked()
}

func (e *PipelineEdge) capacityNotification() <-chan struct{} {
	for {
		if notification := e.capacityReady.Load(); notification != nil {
			return notification.ready
		}
		size := cap(e.Ch2)
		if size < 1 {
			size = 1
		}
		created := &pipelineCapacityNotification{ready: make(chan struct{}, size)}
		if e.capacityReady.CompareAndSwap(nil, created) {
			return created.ready
		}
	}
}

// notifyCapacityAvailable publishes one receive-side progress event. The
// notification is only a wake-up hint: waiters always recheck Ch2, so a stale
// or coalesced event cannot admit data into a full channel.
func (e *PipelineEdge) notifyCapacityAvailable() {
	notification := e.capacityReady.Load()
	if notification == nil {
		return
	}
	select {
	case notification.ready <- struct{}{}:
	default:
	}
}

// resetCapacityNotification is only called while an edge is being prepared
// for reuse, when no live sender or receiver may still access it.
func (e *PipelineEdge) resetCapacityNotification() {
	e.capacityReady.Store(nil)
}

// ResetTerminalStateForReuse drains buffered stale signals and clears the
// edge's terminal state (endRecorded/doneClosed/fatalTerminal) so a cached
// pipeline (e.g. a prepared statement's compile) can deliver data and End
// signals through the edge again on its next execution. The channel buffer
// and NilBatchCnt are preserved. It is reuse-time only and must not race
// with live senders or receivers.
func (e *PipelineEdge) ResetTerminalStateForReuse() {
	if e == nil {
		return
	}
	e.SetNilBatchCntForReuse(e.NilBatchCnt)
}

func (e *PipelineEdge) drainChannelLocked() {
	for {
		select {
		case sig := <-e.Ch2:
			sig.release()
		default:
			return
		}
	}
}

// release frees the resources held by a data signal (direct batch or spool
// reference) so drainChannelLocked does not leak mpool/spool memory. Terminal
// signals (End/Error/Abort) carry no data and are no-ops.
func (signal *PipelineSignal) release() {
	if signal.EventType.IsTerminal() {
		return
	}
	if signal.typ == GetFromIndex && signal.source != nil {
		signal.source.ReleaseCurrent(signal.index)
	} else if signal.typ == GetDirectly && signal.directly != nil {
		signal.directly.Clean(signal.mp)
	}
}

func (e *PipelineEdge) resetTerminalStateLocked() {
	e.done = make(chan struct{})
	e.abrt = make(chan struct{})
	e.initOnce = sync.Once{}
	e.terminalErr = nil
	e.fatalSignal = PipelineSignal{}
	e.fatalTerminal = false
	e.fatalDelivered = 0
	e.fatalRemaining = 0
	e.endRecorded = 0
	e.doneClosed = false
	e.abortClosed = false
}

// NewPipelineEdgeFromReg returns the same edge object behind a WaitRegister name.
// If reg is nil, a new edge with buffer size 1 is created.
func NewPipelineEdgeFromReg(reg *WaitRegister) *PipelineEdge {
	if reg == nil {
		return NewPipelineEdge(1, 0)
	}
	return reg
}

// AsWaitRegister returns the same edge object under the historical type name.
func (e *PipelineEdge) AsWaitRegister() *WaitRegister {
	if e == nil {
		return nil
	}
	return e
}

// Done returns a channel that is closed once the whole edge is terminal:
// all expected End signals have been recorded, or the edge receives Error/Abort.
// It never blocks.
func (e *PipelineEdge) Done() <-chan struct{} {
	if e == nil {
		c := make(chan struct{})
		close(c)
		return c
	}
	e.initTerminalState()
	return e.done
}

// Aborted returns a channel that is closed when the edge is aborted (cancellation,
// remote failure, etc.). Unlike Done, this does NOT close on normal End.
func (e *PipelineEdge) Aborted() <-chan struct{} {
	if e == nil {
		c := make(chan struct{})
		return c
	}
	e.initTerminalState()
	return e.abrt
}

// Err returns the terminal error, or nil if the edge ended without error.
func (e *PipelineEdge) Err() error {
	if e == nil {
		return nil
	}
	e.terminalMu.Lock()
	defer e.terminalMu.Unlock()
	return e.terminalErr
}

// terminalSignalSnapshot returns the edge's terminal state after synchronizing
// with any in-flight terminal sender. It is used by PipelineSignalReceiver when
// Done has closed but the terminal signal itself could not enter a full Ch2.
func (e *PipelineEdge) terminalSignalSnapshot() PipelineSignal {
	if e == nil {
		return NewEndSignal()
	}
	e.terminalMu.Lock()
	defer e.terminalMu.Unlock()
	if e.fatalTerminal {
		return e.fatalSignal
	}
	return NewEndSignal()
}

// SendData sends a data batch via the edge. It returns true if the signal was
// successfully sent, false if the context was cancelled.
func (e *PipelineEdge) SendData(ctx context.Context, spool *pSpool.PipelineSpool, idx int) bool {
	if e == nil || e.Ch2 == nil {
		return false
	}
	return e.sendSignal(ctx, NewPipelineSignalToGetFromSpool(spool, idx))
}

// SendDataDirect sends a batch directly (not via spool) through the edge.
func (e *PipelineEdge) SendDataDirect(ctx context.Context, bat *batch.Batch, mp *mpool.MPool) bool {
	if e == nil || e.Ch2 == nil {
		return false
	}
	return e.sendSignal(ctx, NewPipelineSignalToDirectly(bat, nil, mp))
}

// SendEnd records one sender's End signal. It also enqueues the signal when
// capacity is available. Done closes after the expected number is recorded.
func (e *PipelineEdge) SendEnd() bool {
	return e.trySendTerminal(NewEndSignal())
}

// SendError marks the edge failed and tries to enqueue an Error signal.
func (e *PipelineEdge) SendError(err error) bool {
	return e.trySendTerminal(NewErrorSignal(err))
}

// Abort marks the edge aborted and tries to enqueue an Abort signal.
func (e *PipelineEdge) Abort(err error) bool {
	return e.trySendTerminal(NewAbortSignal(err))
}

// TrySendEnd records one sender's End without blocking. It returns false only
// when this edge is already terminal or has recorded every expected End.
func (e *PipelineEdge) TrySendEnd() bool {
	return e.trySendTerminal(NewEndSignal())
}

// TrySendError attempts a non-blocking Error send. Returns true if delivered.
func (e *PipelineEdge) TrySendError(err error) bool {
	return e.trySendTerminal(NewErrorSignal(err))
}

// TryAbort attempts a non-blocking Abort. Returns true if delivered.
func (e *PipelineEdge) TryAbort(err error) bool {
	return e.trySendTerminal(NewAbortSignal(err))
}

// --- internal ---

func (e *PipelineEdge) initTerminalState() {
	e.initOnce.Do(func() {
		if e.done == nil {
			e.done = make(chan struct{})
		}
		if e.abrt == nil {
			e.abrt = make(chan struct{})
		}
	})
}

func (e *PipelineEdge) expectedEndCountLocked() int {
	if e.NilBatchCnt <= 0 {
		return 1
	}
	return e.NilBatchCnt
}

func (e *PipelineEdge) closeDoneLocked() {
	if !e.doneClosed {
		close(e.done)
		e.doneClosed = true
		// Blocked senders now have a ready cancellation case. Let any
		// accepted data reach Ch2 before the terminal can be observed.
		e.pendingData.Wait()
	}
}

func (e *PipelineEdge) closeAbortLocked() {
	if !e.abortClosed {
		close(e.abrt)
		e.abortClosed = true
	}
}

func (e *PipelineEdge) canDeliverEndLocked() bool {
	return !e.fatalTerminal && e.endRecorded < e.expectedEndCountLocked()
}

func (e *PipelineEdge) recordEndLocked() {
	if e.fatalTerminal || e.doneClosed {
		return
	}
	e.endRecorded++
	if e.endRecorded >= e.expectedEndCountLocked() {
		e.closeDoneLocked()
	}
}

func (e *PipelineEdge) recordFatalTerminalLocked(signal PipelineSignal) PipelineSignal {
	if !e.fatalTerminal {
		e.fatalTerminal = true
		e.fatalSignal = signal
		e.terminalErr = signal.TerminalErr()
		e.fatalRemaining = e.expectedEndCountLocked() - e.endRecorded
		if e.fatalRemaining <= 0 {
			e.fatalRemaining = 1
		}
		e.closeDoneLocked()
		if signal.EventType == EventAbort {
			e.closeAbortLocked()
		}
	}
	return e.fatalSignal
}

func (e *PipelineEdge) trySendTerminal(signal PipelineSignal) bool {
	if !signal.EventType.IsTerminal() {
		return e.trySend(signal)
	}
	_, _, delivered := e.publishTerminal(signal)
	return delivered
}

// PublishTerminal records cleanup without depending on data-channel capacity.
// The effective signal is the first fatal cause, or End after graceful
// completion. ok reports durable publication, not whether a message fitted in
// Ch2; receivers recover missing messages from this same terminal state.
func (e *PipelineEdge) PublishTerminal(signal PipelineSignal) (effective PipelineSignal, ok bool) {
	effective, ok, _ = e.publishTerminal(signal)
	return
}

func (e *PipelineEdge) publishTerminal(signal PipelineSignal) (PipelineSignal, bool, bool) {
	if e == nil || e.Ch2 == nil {
		return PipelineSignal{}, false, false
	}
	if !signal.EventType.IsTerminal() {
		return PipelineSignal{}, false, false
	}
	e.initTerminalState()

	e.terminalMu.Lock()
	defer e.terminalMu.Unlock()

	if signal.EventType == EventEnd {
		if !e.canDeliverEndLocked() {
			if e.fatalTerminal {
				return e.fatalSignal, true, false
			}
			return NewEndSignal(), true, false
		}
		// End is a durable edge state, not merely a best-effort channel
		// message.  Record it even when buffered data occupies Ch2.  Once all
		// expected senders have ended, Done wakes the receiver; the receiver
		// drains Ch2 first and then synthesizes any End that did not fit.
		e.recordEndLocked()
		select {
		case e.Ch2 <- signal:
		default:
		}
		return signal, true, true
	}

	if e.doneClosed && !e.fatalTerminal {
		return NewEndSignal(), true, false
	}
	signal = e.recordFatalTerminalLocked(signal)
	if e.fatalDelivered >= e.fatalRemaining {
		return signal, true, false
	}
	for e.fatalDelivered < e.fatalRemaining {
		select {
		case e.Ch2 <- signal:
			e.fatalDelivered++
		default:
			return signal, true, false
		}
	}
	return signal, true, true
}

func (e *PipelineEdge) sendTerminalWithContext(ctx context.Context, signal PipelineSignal) bool {
	if e == nil || e.Ch2 == nil {
		return false
	}
	if ctx == nil {
		ctx = context.TODO()
	}
	if !signal.EventType.IsTerminal() {
		return e.sendSignal(ctx, signal)
	}
	return e.trySendTerminal(signal)
}

func (e *PipelineEdge) sendSignal(ctx context.Context, signal PipelineSignal) bool {
	if e == nil || e.Ch2 == nil {
		return false
	}
	if signal.EventType.IsTerminal() {
		return e.sendTerminalWithContext(ctx, signal)
	}
	if ctx == nil {
		ctx = context.TODO()
	}
	if ctx.Err() != nil {
		return false
	}
	return e.publishData(signal, ctx)
}

func (e *PipelineEdge) trySend(signal PipelineSignal) bool {
	if e == nil || e.Ch2 == nil {
		return false
	}
	if signal.EventType.IsTerminal() {
		return e.trySendTerminal(signal)
	}
	return e.publishData(signal, nil)
}

// A nil context selects a nonblocking attempt. Never wait for channel
// capacity while holding the terminal lock.
func (e *PipelineEdge) publishData(signal PipelineSignal, ctx context.Context) bool {
	e.initTerminalState()
	e.terminalMu.Lock()
	if e.doneClosed {
		e.terminalMu.Unlock()
		return false
	}
	select {
	case e.Ch2 <- signal:
		e.terminalMu.Unlock()
		return true
	default:
	}
	if ctx == nil {
		e.terminalMu.Unlock()
		return false
	}
	e.pendingData.Add(1)
	e.terminalMu.Unlock()
	defer e.pendingData.Done()
	select {
	case e.Ch2 <- signal:
		return true
	case <-ctx.Done():
	case <-e.done:
	}
	return false
}

// SendSignalWithTimeout sends data with an optional timeout. Terminal state is
// published without blocking; in particular, End does not wait for Ch2 space.
func (e *PipelineEdge) SendSignalWithTimeout(signal PipelineSignal, timeout time.Duration) bool {
	if e == nil || e.Ch2 == nil {
		return false
	}
	return SendPipelineSignalWithTimeout(e.AsWaitRegister(), signal, timeout)
}

// SendSignalWithContext sends data with context. Terminal publication is
// non-blocking, and End is recorded even when ctx has already been canceled.
func (e *PipelineEdge) SendSignalWithContext(ctx context.Context, signal PipelineSignal) bool {
	if e == nil || e.Ch2 == nil {
		return false
	}
	return SendPipelineSignalWithContext(ctx, e.AsWaitRegister(), signal)
}

// TrySendSignal tries a non-blocking send to the edge's channel.
func (e *PipelineEdge) TrySendSignal(signal PipelineSignal) bool {
	if e == nil || e.Ch2 == nil {
		return false
	}
	return TrySendPipelineSignal(e.AsWaitRegister(), signal)
}

// ChannelState returns (len, cap) for the underlying channel.
func (e *PipelineEdge) ChannelState() (int, int) {
	if e == nil || e.Ch2 == nil {
		return 0, 0
	}
	return len(e.Ch2), cap(e.Ch2)
}
