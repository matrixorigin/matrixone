// Copyright 2021 Matrix Origin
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

package dispatch

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/pSpool"

	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"

	"github.com/matrixorigin/matrixone/pkg/cnservice/cnclient"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

// receiverFailureMode defines how to handle receiver failures
type receiverFailureMode int

const (
	// FailureModeStrict: receiver failure MUST be reported as error
	// Used for SendToAll and Shuffle scenarios where data completeness is critical
	FailureModeStrict receiverFailureMode = iota

	// FailureModeTolerant: receiver failure can be tolerated
	// Used for SendToAny scenarios where we can failover to other receivers
	FailureModeTolerant
)

// sendBatchOutcome separates a receiver being removed from the reason it was
// removed. A certified StopSending is a consumer-owned retirement and must not
// be reported as transport/data loss; an uncertified ReceiverDone remains a
// failure in strict mode (or a failover opportunity in tolerant mode).
type sendBatchOutcome struct {
	receiverDone      bool
	explicitlyStopped bool
	observation       remoteSendObservation
}

// These are producer-local diagnostics. Submitted payload bytes exclude the
// RPC envelope, and only successful writes count (even on partial failures).
// Write time includes the transport's work; it is not a wire-only timer.
type remoteSendObservation struct {
	bytes, messages, batches        int64
	lockTime, creditTime, writeTime time.Duration
}

type exchangeObservation struct {
	encodedBytes                                    int64
	encodeTime, localEnqueueTime, receiverReadyTime time.Duration
	remote                                          remoteSendObservation
}

func (o *exchangeObservation) publish(stats *process.OperatorStats) {
	stats.AddExtraStat("ExchangeSerializedBytes", o.encodedBytes)
	stats.AddExtraStat("ExchangeSerializeNanos", o.encodeTime.Nanoseconds())
	stats.AddExtraStat("ExchangeLocalEnqueueNanos", o.localEnqueueTime.Nanoseconds())
	stats.AddExtraStat("ExchangeReceiverReadyWaitNanos", o.receiverReadyTime.Nanoseconds())
	stats.AddExtraStat("ExchangeRemotePayloadBytes", o.remote.bytes)
	stats.AddExtraStat("ExchangeRemoteMessages", o.remote.messages)
	stats.AddExtraStat("ExchangeRemoteBatches", o.remote.batches)
	stats.AddExtraStat("ExchangeRemoteLockWaitNanos", o.remote.lockTime.Nanoseconds())
	stats.AddExtraStat("ExchangeRemoteCreditWaitNanos", o.remote.creditTime.Nanoseconds())
	stats.AddExtraStat("ExchangeRemoteWriteNanos", o.remote.writeTime.Nanoseconds())
}

func (dispatch *Dispatch) encodeRemoteBatch(proc *process.Process, bat *batch.Batch) ([]byte, error) {
	started := time.Now()
	data, err := marshalRemoteBatch(proc, bat, &dispatch.sendBuf)
	dispatch.ctr.observation.encodeTime += time.Since(started)
	if err == nil {
		dispatch.ctr.observation.encodedBytes += int64(len(data))
	}
	return data, err
}

func (dispatch *Dispatch) sendRemoteBatch(ctx context.Context, data []byte, receiver *process.WrapCs,
	mode receiverFailureMode, receiverID string) (sendBatchOutcome, error) {
	outcome, err := sendBatchToClientSessionOutcome(ctx, data, receiver, mode, receiverID)
	o, r := &dispatch.ctr.observation.remote, outcome.observation
	o.bytes += r.bytes
	o.messages += r.messages
	o.batches += r.batches
	o.lockTime += r.lockTime
	o.creditTime += r.creditTime
	o.writeTime += r.writeTime
	return outcome, err
}

func (ctr *container) recordLocalEnqueue(started time.Time) {
	ctr.observation.localEnqueueTime += time.Since(started)
}

var (
	sendToAnyLocal  = sendToAnyLocalFunc
	sendToAnyRemote = sendToAnyRemoteWithFallback
)

// dispatchSendPool holds the dispatch operators' send buffers.
var dispatchSendPool = mpool.MustNew("dispatch_send")

// maxRetainedSendBuffer bounds the send buffer an operator keeps between
// batches; a larger batch's buffer is freed when the next batch is sent.
const maxRetainedSendBuffer = 64 << 20

// marshalRemoteBatch encodes a batch in the Batch wire format into buf, off
// heap, and returns the encoding. The messages sent from it point into buf;
// that is safe because a server session's ClientSession.Write returns only
// after the transport has encoded the message or dropped it, so the next
// batch can reuse the bytes.
func marshalRemoteBatch(proc *process.Process, bat *batch.Batch, buf *mpool.MessageBuffer) ([]byte, error) {
	if bat == nil {
		return nil, moerr.NewInvalidInputNoCtx("cannot marshal a nil remote batch")
	}
	if buf.Pool() == nil {
		*buf = mpool.NewMessageBuffer(dispatchSendPool, maxRetainedSendBuffer)
	}
	buf.Reset()
	if err := bat.MarshalBinaryTo(buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (ctr *container) removeIdxReceiver(idx int) {
	ctr.remoteReceivers = append(ctr.remoteReceivers[:idx], ctr.remoteReceivers[idx+1:]...)
	ctr.remoteRegsCnt--
	ctr.aliveRegCnt--
}

// common sender: send to all LocalReceiver
func sendToAllLocalFunc(bat *batch.Batch, ap *Dispatch, proc *process.Process) (bool, error) {
	defer ap.ctr.recordLocalEnqueue(time.Now())
	queryDone, err := ap.ctr.sp.SendBatch(proc.Ctx, pSpool.SendToAllLocal, bat, nil)
	if err != nil {
		return queryDone, err
	}
	if queryDone {
		return true, process.ResolvePipelineSendError(proc, ap.LocalRegs...)
	}
	for i := range ap.LocalRegs {
		if !ap.LocalRegs[i].SendData(proc.Ctx, ap.ctr.sp, i) {
			return true, process.ResolvePipelineSendError(proc, ap.LocalRegs[i:]...)
		}
	}
	return false, nil
}

// common sender: send to all RemoteReceiver
func sendToAllRemoteFunc(bat *batch.Batch, ap *Dispatch, proc *process.Process) (bool, error) {
	if !ap.ctr.prepared {
		end, err := ap.waitRemoteRegsReady(proc)
		if err != nil {
			return false, err
		}
		if end {
			return true, nil
		}
	}

	{ // send to remote regs
		encodeData, errEncode := ap.encodeRemoteBatch(proc, bat)
		if errEncode != nil {
			return false, errEncode
		}

		for i := 0; i < len(ap.ctr.remoteReceivers); i++ {
			receiver := ap.ctr.remoteReceivers[i]
			receiverID := fmt.Sprintf("%s(MsgId=%d)", receiver.Uid.String(), receiver.MsgId)

			// SendToAll requires strict failure checking
			// If any receiver fails, we must report error to prevent data loss
			outcome, err := ap.sendRemoteBatch(proc.Ctx, encodeData, receiver, FailureModeStrict, receiverID)
			if err != nil {
				return false, err
			}

			if outcome.receiverDone {
				ap.ctr.removeIdxReceiver(i)
				if ap.ctr.remoteRegsCnt == 0 {
					return ap.ctr.localRegsCnt == 0, nil
				}
				i--
			}
		}
	}

	return false, nil
}

func sendBatToIndex(ap *Dispatch, proc *process.Process, bat *batch.Batch, shuffleIndex uint32) error {
	_, err := sendBatToIndexOutcome(ap, proc, bat, shuffleIndex)
	return err
}

func sendBatToIndexOutcome(ap *Dispatch, proc *process.Process, bat *batch.Batch, shuffleIndex uint32) (bool, error) {
	for i := range ap.LocalRegs {
		batIndex := uint32(ap.ShuffleRegIdxLocal[i])
		if shuffleIndex == batIndex {
			queryDone, err := sendStrictLocalShuffle(ap, proc, bat, i)
			if err != nil || queryDone {
				return queryDone, err
			}
			break
		}
	}

	for i := 0; i < len(ap.ctr.remoteReceivers); i++ {
		r := ap.ctr.remoteReceivers[i]

		batIndex := uint32(ap.ctr.remoteToIdx[r.Uid])
		if shuffleIndex == batIndex {
			if bat != nil && (!bat.IsEmpty() || bat.IsListHasRowMark()) { // the mark has no rows and is sent
				receiverID := fmt.Sprintf("%s(ShuffleIdx=%d)", r.Uid.String(), shuffleIndex)
				encodeData, errEncode := ap.encodeRemoteBatch(proc, bat)
				if errEncode != nil {
					return false, errEncode
				}

				// Shuffle requires strict failure checking. A certified consumer
				// retirement is handled as a removal; an unqualified failure must
				// still fail closed because this key has no alternate target.
				outcome, errSend := ap.sendRemoteBatch(proc.Ctx, encodeData, r, FailureModeStrict, receiverID)
				if errSend != nil {
					return false, errSend
				}

				if outcome.receiverDone {
					ap.ctr.removeIdxReceiver(i)
					if ap.ctr.remoteRegsCnt == 0 && ap.ctr.localRegsCnt == 0 {
						return true, nil
					}
					// An explicitly stopped receiver no longer owns this shuffle
					// partition. Continue producing data for remaining consumers;
					// dropping this partition is intentional consumer retirement.
					if outcome.explicitlyStopped {
						return false, nil
					}
				}
			}
			// Found the target receiver, exit loop
			break
		}
	}

	return false, nil
}

func sendBatToLocalMatchedReg(ap *Dispatch, proc *process.Process, bat *batch.Batch, regIndex uint32) (bool, error) {
	localRegsCnt := uint32(ap.ctr.localRegsCnt)
	for i := range ap.LocalRegs {
		batIndex := uint32(ap.ShuffleRegIdxLocal[i])
		if regIndex%localRegsCnt == batIndex%localRegsCnt {
			return sendStrictLocalShuffle(ap, proc, bat, i)
		}
	}
	return false, nil
}

func sendBatToMultiMatchedReg(ap *Dispatch, proc *process.Process, bat *batch.Batch, shuffleIndex uint32) error {
	_, err := sendBatToMultiMatchedRegOutcome(ap, proc, bat, shuffleIndex)
	return err
}

func sendBatToMultiMatchedRegOutcome(ap *Dispatch, proc *process.Process, bat *batch.Batch, shuffleIndex uint32) (bool, error) {
	localRegsCnt := uint32(ap.ctr.localRegsCnt)

	// send to remote first because send to spool will modify the bat.Agg.
	for i := 0; i < len(ap.ctr.remoteReceivers); i++ {
		r := ap.ctr.remoteReceivers[i]

		batIndex := uint32(ap.ctr.remoteToIdx[r.Uid])
		if shuffleIndex%localRegsCnt == batIndex%localRegsCnt {
			if bat != nil && (!bat.IsEmpty() || bat.IsListHasRowMark()) { // the mark has no rows and is sent
				receiverID := fmt.Sprintf("%s(ShuffleIdx=%d)", r.Uid.String(), shuffleIndex)
				encodeData, errEncode := ap.encodeRemoteBatch(proc, bat)
				if errEncode != nil {
					return false, errEncode
				}

				// Shuffle requires strict failure checking. Certified retirement is
				// removed and the remaining matched targets continue receiving data.
				outcome, err := ap.sendRemoteBatch(proc.Ctx, encodeData, r, FailureModeStrict, receiverID)
				if err != nil {
					return false, err
				}

				if outcome.receiverDone {
					ap.ctr.removeIdxReceiver(i)
					if outcome.explicitlyStopped {
						// Continue with other receivers mapped to this hash
						// group. The stopped consumer owns this retirement.
						if ap.ctr.remoteRegsCnt == 0 && ap.ctr.localRegsCnt == 0 {
							return true, nil
						}
						i--
						continue
					}
					return false, moerr.NewInternalError(proc.Ctx, fmt.Sprintf(
						"shuffle target receiver %s was removed, data loss may occur", receiverID))
				}
			}
		}
	}

	// send to matched local.
	for i := range ap.LocalRegs {
		batIndex := uint32(ap.ShuffleRegIdxLocal[i])
		if shuffleIndex%localRegsCnt == batIndex%localRegsCnt {
			return sendStrictLocalShuffle(ap, proc, bat, i)
		}
	}

	return false, nil
}

func sendStrictLocalShuffle(ap *Dispatch, proc *process.Process, bat *batch.Batch, i int) (bool, error) {
	defer ap.ctr.recordLocalEnqueue(time.Now())
	queryDone, err := ap.ctr.sp.SendBatch(proc.Ctx, i, bat, nil)
	if err != nil {
		return queryDone, err
	}
	reg := ap.LocalRegs[i]
	if queryDone {
		return true, process.ResolvePipelineSendError(proc, reg)
	}
	if !ap.LocalRegs[i].SendData(proc.Ctx, ap.ctr.sp, i) {
		if err = process.ResolvePipelineSendError(proc, reg); err == nil {
			err = context.Canceled
		}
		return false, err
	}
	return false, nil
}

// shuffle to all receiver (include LocalReceiver and RemoteReceiver)
func shuffleToAllFunc(bat *batch.Batch, ap *Dispatch, proc *process.Process) (bool, error) {
	if !ap.ctr.prepared {
		end, err := ap.waitRemoteRegsReady(proc)
		if err != nil {
			return false, err
		}
		if end {
			return true, nil
		}
	}

	ap.ctr.batchCnt[bat.ShuffleIDX]++
	ap.ctr.rowCnt[bat.ShuffleIDX] += bat.RowCount()
	if ap.ShuffleType == plan2.ShuffleToRegIndex {
		return sendBatToIndexOutcome(ap, proc, bat, uint32(bat.ShuffleIDX))
	} else if ap.ShuffleType == plan2.ShuffleToLocalMatchedReg {
		return sendBatToLocalMatchedReg(ap, proc, bat, uint32(bat.ShuffleIDX))
	} else {
		return sendBatToMultiMatchedRegOutcome(ap, proc, bat, uint32(bat.ShuffleIDX))
	}
}

// send to all receiver (include LocalReceiver and RemoteReceiver)
func sendToAllFunc(bat *batch.Batch, ap *Dispatch, proc *process.Process) (bool, error) {
	end, remoteErr := sendToAllRemoteFunc(bat, ap, proc)
	if remoteErr != nil || end {
		return end, remoteErr
	}

	return sendToAllLocalFunc(bat, ap, proc)
}

// A local End retires just that receiver. Keep spool indexes stable and
// try at most one rotation, including when End races with notification.
func sendToAnyLocalFunc(bat *batch.Batch, ap *Dispatch, proc *process.Process) (bool, error) {
	defer ap.ctr.recordLocalEnqueue(time.Now())
	ctr := ap.ctr
	for range ctr.localRegsCnt {
		idx := ctr.sendCnt % ctr.localRegsCnt
		reg := ap.LocalRegs[idx]
		select {
		case <-reg.Done():
		default:
			done, err := ctr.sp.SendBatch(proc.Ctx, idx, bat, nil)
			if err != nil {
				return true, err
			}
			if done {
				return true, process.ResolvePipelineSendError(proc, reg)
			}
			if reg.SendData(proc.Ctx, ctr.sp, idx) {
				ctr.sendCnt++
				return false, nil
			}
			if err := ctr.sp.CancelUnsent(idx, bat); err != nil {
				return true, err
			}
		}
		if err := process.ResolvePipelineSendError(proc, reg); err != nil {
			return true, err
		}
		if proc.Ctx.Err() != nil {
			return true, nil
		}
		ctr.sendCnt++
	}
	return true, nil
}

// common sender: send to any RemoteReceiver
// if the reg which you want to send to is closed
// send it to next one.
func sendToAnyRemoteFunc(bat *batch.Batch, ap *Dispatch, proc *process.Process) (bool, error) {
	return sendToAnyRemote(bat, ap, proc, false)
}

func sendToAnyRemoteWithFallback(bat *batch.Batch, ap *Dispatch, proc *process.Process, allowLocalFallback bool) (bool, error) {
	if !ap.ctr.prepared {
		end, err := ap.waitRemoteRegsReady(proc)
		if err != nil {
			return false, err
		}
		// update the cnt
		ap.ctr.remoteRegsCnt = len(ap.ctr.remoteReceivers)
		ap.ctr.aliveRegCnt = ap.ctr.remoteRegsCnt + ap.ctr.localRegsCnt
		if end || ap.ctr.remoteRegsCnt == 0 {
			return true, nil
		}
	}
	select {
	case <-proc.Ctx.Done():
		return true, nil

	default:
	}

	encodeData, errEncode := ap.encodeRemoteBatch(proc, bat)
	if errEncode != nil {
		return false, errEncode
	}

	// SendToAny can tolerate individual receiver failures
	// We can try other receivers if one fails
	maxRetries := len(ap.ctr.remoteReceivers)
	retriesLeft := maxRetries

	for retriesLeft > 0 {
		if ap.ctr.remoteRegsCnt == 0 {
			return false, moerr.NewInternalError(proc.Ctx,
				"sendToAny failed: all remote receivers are unavailable")
		}

		regIdx := ap.ctr.sendCnt % ap.ctr.remoteRegsCnt
		reg := ap.ctr.remoteReceivers[regIdx]
		receiverID := fmt.Sprintf("%s(Idx=%d)", reg.Uid.String(), regIdx)

		// SendToAny uses tolerant mode - can failover to other receivers
		outcome, err := ap.sendRemoteBatch(proc.Ctx, encodeData, reg, FailureModeTolerant, receiverID)
		if err != nil {
			// Network error or other critical error
			return false, err
		}

		if outcome.receiverDone {
			ap.ctr.removeIdxReceiver(regIdx)
			ap.ctr.sendCnt++
			retriesLeft--
			// Only an explicit stop of the last remote permits retrying this batch locally.
			if allowLocalFallback && ap.ctr.remoteRegsCnt == 0 && outcome.explicitlyStopped {
				return true, nil
			}
			continue
		}

		// Send succeeded
		ap.ctr.sendCnt++
		return false, nil
	}

	// All receivers failed
	return false, moerr.NewInternalError(proc.Ctx,
		fmt.Sprintf("sendToAny failed: tried %d receivers, all unavailable", maxRetries))
}

// Make sure enter this function LocalReceiver and RemoteReceiver are both not equal 0
func sendToAnyFunc(bat *batch.Batch, ap *Dispatch, proc *process.Process) (bool, error) {
	toLocal := (ap.ctr.sendCnt % ap.ctr.aliveRegCnt) < ap.ctr.localRegsCnt
	if toLocal {
		allclosed, err := sendToAnyLocal(bat, ap, proc)
		if err != nil {
			return false, err
		}
		if allclosed { // all local reg closed, change sendFunc to send remote only
			ap.ctr.sendFunc = sendToAnyRemoteFunc
			return sendToAnyRemoteFunc(bat, ap, proc)
		}
	} else {
		allclosed, err := sendToAnyRemote(bat, ap, proc, true)
		if err != nil {
			return false, err
		}
		if allclosed { // all remote reg closed, change sendFunc to send local only
			ap.ctr.sendFunc = sendToAnyLocalFunc
			return sendToAnyLocal(bat, ap, proc)
		}
	}
	return false, nil

}

func sendBatchToClientSessionOutcome(
	ctx context.Context,
	encodeBatData []byte,
	wcs *process.WrapCs,
	failureMode receiverFailureMode,
	receiverID string,
) (outcome sendBatchOutcome, err error) {
	var observed remoteSendObservation
	defer func() { outcome.observation = observed }()
	started := time.Now()
	wcs.Lock()
	observed.lockTime += time.Since(started)
	defer wcs.Unlock()

	if wcs.ReceiverDone {
		if retireStoppedReceiver(ctx, wcs) {
			return sendBatchOutcome{
				receiverDone:      true,
				explicitlyStopped: true,
			}, nil
		}
		// Critical fix: distinguish between strict and tolerant modes
		if failureMode == FailureModeStrict {
			// Strict mode: receiver done indicates data loss
			// This happens when remote CN crashes or cancels
			logutil.Debug("sendBatchToClientSession: ReceiverDone=true in strict mode",
				zap.String("receiverID", receiverID),
				zap.Uint64("msgId", wcs.MsgId),
				zap.String("uid", wcs.Uid.String()))
			return sendBatchOutcome{receiverDone: true}, moerr.NewInternalError(ctx, fmt.Sprintf(
				"remote receiver %s is already done, data loss may occur. "+
					"This usually indicates the remote CN has failed or been canceled",
				receiverID))
		} else {
			// Tolerant mode: acceptable for SendToAny scenarios
			// We can try other receivers
			return sendBatchOutcome{receiverDone: true}, nil
		}
	}

	var batchSequence uint64
	batchSent := false
	if wcs.ReserveBatch != nil {
		started = time.Now()
		batchSequence, err = wcs.ReserveBatch(ctx, uint64(len(encodeBatData)))
		observed.creditTime += time.Since(started)
		if err != nil {
			if (errors.Is(err, context.Canceled) || errors.Is(err, process.ErrPipelineStopped)) &&
				retireStoppedReceiver(ctx, wcs) {
				return sendBatchOutcome{
					receiverDone:      true,
					explicitlyStopped: true,
				}, nil
			}
			return sendBatchOutcome{}, err
		}
		defer func() {
			if !batchSent && wcs.RollbackBatch != nil {
				wcs.RollbackBatch(batchSequence)
			}
		}()
	}
	write := func(msg *pipeline.Message, payloadLen int) error {
		started := time.Now()
		writeErr := wcs.Cs.Write(ctx, msg)
		observed.writeTime += time.Since(started)
		if writeErr == nil {
			// Do not access msg after the transport takes ownership.
			observed.bytes += int64(payloadLen)
			observed.messages++
		}
		return writeErr
	}

	// A logical batch uses one sequence number even when morpc fragmentation is
	// required. The receiver acknowledges it only after all fragments have been
	// reconstructed and handed to the local pipeline.
	if len(encodeBatData) <= maxMessageSizeToMoRpc {
		msg := cnclient.AcquireMessage()
		{
			msg.Id = wcs.MsgId
			msg.Data = encodeBatData
			msg.Cmd = pipeline.Method_BatchMessage
			msg.Sid = pipeline.Status_Last
			msg.BatchSequence = batchSequence
			msg.AcceptedBatchCreditCount = wcs.BatchCredits
			msg.AcceptedBatchCreditBytes = wcs.ByteCredits
		}
		if err = write(msg, len(encodeBatData)); err != nil {
			return sendBatchOutcome{}, err
		}
		batchSent = true
		observed.batches++
		return sendBatchOutcome{}, nil
	}

	// A full-sized final fragment also terminates the logical batch.
	start := 0
	for start < len(encodeBatData) {
		end := start + maxMessageSizeToMoRpc
		sid := pipeline.Status_WaitingNext
		if end >= len(encodeBatData) {
			end = len(encodeBatData)
			sid = pipeline.Status_Last
		}
		msg := cnclient.AcquireMessage()
		{
			msg.Id = wcs.MsgId
			msg.Data = encodeBatData[start:end]
			msg.Cmd = pipeline.Method_BatchMessage
			msg.Sid = sid
			msg.BatchSequence = batchSequence
			msg.AcceptedBatchCreditCount = wcs.BatchCredits
			msg.AcceptedBatchCreditBytes = wcs.ByteCredits
		}

		if err = write(msg, end-start); err != nil {
			return sendBatchOutcome{}, err
		}
		start = end
	}
	batchSent = true
	observed.batches++
	return sendBatchOutcome{}, nil
}

// Called with wcs locked, only on receiver retirement/error paths. StopSending
// retires this subscription; the remote main pipeline still owns query errors.
func retireStoppedReceiver(ctx context.Context, wcs *process.WrapCs) bool {
	if ctx.Err() != nil || wcs.ReceiverStopped == nil || !wcs.ReceiverStopped() {
		return false
	}
	return true
}
