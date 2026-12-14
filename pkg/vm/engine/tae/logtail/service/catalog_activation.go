// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"container/list"
	"context"
	"sync/atomic"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

type activationResult struct {
	history *catalogActivationHistory
	window  *activationWindow
	err     error
}

// Refresh from storage instead of retaining an unlimited chain of source
// batches when the same tenant loses successive staging windows.
const maxActivationGapRounds = 8

type activationWindows map[uint32]*activationWindow

// A window is sender-owned. nil buffer means the suffix must be re-pulled;
// a non-nil empty buffer means there were no relevant events.
type activationWindow struct {
	buffer *catalogDeltaBuffer
	seq    uint64
	queued *list.Element // non-nil only while waiting for another round
}

type activationRetry struct {
	act    catalogActivation
	prefix *catalogActivationHistory
}

func (s *LogtailServer) takeActivationRetry(e *list.Element) *catalogActivationHistory {
	r := s.activationRetries.Remove(e).(activationRetry)
	s.activationWindows[r.act.session][r.act.accountID].queued = nil
	if r.prefix != nil {
		return r.prefix
	}
	return &catalogActivationHistory{activation: r.act}
}

func (w *activationWindow) discard() {
	if w != nil && w.buffer != nil {
		w.buffer.release()
		w.buffer = nil
	}
}

type catalogBufferBudget struct {
	limit int64
	used  atomic.Int64
}

// One entry may carry the sender over the soft watermark. Do not start a
// second copy above it, or admit a single entry larger than the whole budget.
func (b *catalogBufferBudget) allows(bytes int64) bool {
	return bytes <= b.limit && b.used.Load() < b.limit
}

type catalogDeltaBuffer struct {
	tails   []logtail.TableLogtail
	budget  *catalogBufferBudget
	charged int64
}

func (b *catalogDeltaBuffer) release() {
	b.budget.used.Add(-b.charged)
	b.tails = nil
	b.charged = 0
}

// Reserve before even collecting the entry in a per-account slice. Charge
// the payload once, plus conservative space for wire/decoded metadata and
// the slices used to group and deliver entries. Only the sender reserves.
func (w *activationWindow) reserve(entry api.Entry, headerBytes int) bool {
	b := w.buffer
	payload := int64(entry.Bat.Len())
	charge := payload + 2*(int64(entry.ProtoSize()+headerBytes)-payload) +
		1024 + int64(len(entry.Attrs))*32
	if !b.budget.allows(charge) {
		w.discard()
		return false
	}
	b.budget.used.Add(charge)
	b.charged += charge
	return true
}

// Marshal materializes even a borrowed batch encoder. Unmarshal keeps its batch
// bytes as a view of our private wire buffer, never of a publisher-owned batch.
func (b *catalogDeltaBuffer) appendCopy(tail logtail.TableLogtail) error {
	data, err := tail.Marshal()
	if err != nil {
		return err
	}
	var copied logtail.TableLogtail
	if err = copied.Unmarshal(data); err != nil {
		return err
	}
	if b.tails == nil {
		// Reserve space for the three history tails, so handing off a large
		// suffix never requires copying it in the sender.
		b.tails = make([]logtail.TableLogtail, lazyCatalogTableCount)
	}
	b.tails = append(b.tails, copied)
	return nil
}

func (ss *Session) currentActivation(act catalogActivation) bool {
	ss.mu.RLock()
	defer ss.mu.RUnlock()
	seq, ok := ss.lazyCatalog.activatingSeqByAccount[act.accountID]
	return ok && seq == act.seq
}

func (s *LogtailServer) beginActivationRound(ctx context.Context, h *catalogActivationHistory) bool {
	act := h.activation
	windows := s.activationWindows[act.session]
	if !act.session.currentActivation(act) || act.session.sessionCtx.Err() != nil {
		if w := windows[act.accountID]; w != nil && w.seq == act.seq {
			s.removeActivationWindow(act, windows)
		}
		h.closeAll()
		return false
	}
	if windows == nil {
		windows = make(activationWindows)
		s.activationWindows[act.session] = windows
	}
	if old := windows[act.accountID]; old != nil {
		// A new generation supersedes even a parked (not in-flight) round.
		if old.queued != nil {
			s.takeActivationRetry(old.queued).closeAll()
		}
		old.discard()
	}
	w := &activationWindow{seq: act.seq}
	windows[act.accountID] = w
	cut := s.waterline.Waterline()
	w.buffer = &catalogDeltaBuffer{budget: &s.activationBudget}
	if limit, _, ok := fault.TriggerFault("catalog_activation_window_bytes"); ok {
		w.buffer.budget = &catalogBufferBudget{limit: limit}
	}
	s.pullWorkers.Add(1)
	go func() {
		defer s.pullWorkers.Done()
		err := s.prepareActivation(ctx, h, cut)
		r := &activationResult{history: h, window: w, err: err}
		if s.event.enqueueControl(ctx, event{activation: r}) != nil {
			h.abort()
		}
	}()
	return true
}

func (s *LogtailServer) prepareActivation(ctx context.Context, h *catalogActivationHistory, cut timestamp.Timestamp) error {
	act := h.activation
	pullCtx, cancel := context.WithTimeoutCause(act.session.sessionCtx, act.timeout, moerr.CauseSendSubscription)
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	fault.TriggerFaultWithContext(pullCtx, "catalog_activation_gap_pull")
	allowed := newLazyCatalogAllowedAccounts(act.accountID)
	checkpoint := false
	for i, table := range lazyCatalogTableIDs {
		if err := pullCtx.Err(); err != nil {
			return err
		}
		// Phase-1 history has not been fenced. Retried prefixes already have.
		checkpoint = checkpoint || (h.retries == 0 && h.tails[i].CkpLocation != "")
		from := timestamp.Timestamp{}
		if h.tails[i].Ts != nil {
			from = *h.tails[i].Ts
			if from.Equal(cut) {
				continue
			}
			from = from.Next() // TableLogtail includes both endpoints.
		}
		tail, release, err := s.pullTableLogtail(pullCtx, table, from, cut, allowed, false)
		if err != nil {
			closeCallbacks(release)
			return err
		}
		checkpoint = checkpoint || tail.CkpLocation != ""
		if h.tails[i].Ts == nil {
			h.tails[i], h.closeCBs[i] = tail, release
			continue
		}
		h.tails[i], h.closeCBs[i] = mergeActivationPhases(
			LogtailPhase{tail: h.tails[i], closeCB: h.takeCloseCB(i)},
			LogtailPhase{tail: tail, closeCB: release},
		)
	}
	if checkpoint {
		// A checkpoint can cover T using a flush committed later than T.
		// Order completion behind those flush events in the publisher FIFO;
		// the CN's normal apply wait then covers their object metadata.
		if _, err := s.logtailer.ReadBarrier(pullCtx); err != nil {
			return err
		}
	}
	return pullCtx.Err()
}

// A failed cold pull never advanced this account's subscription. Report it
// on the same stream. A replacement window may have withheld live rows for
// an already subscribed account; only reconnect can close that gap.
func (s *LogtailServer) rejectActivation(ctx context.Context, act catalogActivation, cause error) {
	ss := act.session
	if !ss.abortLazyCatalogActivation(act.accountID, act.seq) || cause == nil {
		return
	}
	active, _ := ss.snapshotLazyCatalogActiveAccountsForFilter()
	if active.contains(act.accountID) || ss.sessionCtx.Err() != nil {
		s.NotifySessionError(ss, cause)
		return
	}
	code, ok := moerr.GetMoErrCode(cause)
	if !ok {
		code = moerr.ErrInternal
	}
	resp := logtail.ActivateAccountForCatalogResponse{
		AccountId: act.accountID, Seq: act.seq,
		Failure: &logtail.Status{Code: uint32(code), Message: cause.Error()},
	}
	if err := ss.SendActivateAccountForCatalogResponse(ctx, resp, nil); err != nil {
		s.NotifySessionError(ss, err)
	}
}

// Only the sender promotes accounts. An overflow always gives the worker back.
func (s *LogtailServer) finishActivationRound(ctx context.Context, r activationResult) {
	h, w := r.history, r.window
	act := h.activation
	windows := s.activationWindows[act.session]
	if windows[act.accountID] != w {
		h.closeAll()
		return
	}
	current := act.session.currentActivation(act)
	if current && r.err == nil {
		r.err = act.session.sessionCtx.Err()
	}
	if current && r.err != nil {
		s.removeActivationWindow(act, windows)
		h.closeAll()
		s.rejectActivation(ctx, act, r.err)
		return
	}
	retry := current && r.err == nil && ctx.Err() == nil && w.buffer == nil
	if !retry && current && r.err == nil && ctx.Err() == nil {
		r.err = s.publishActivation(ctx, h, w, s.waterline.Waterline())
	}
	if retry {
		h.retries++
		// Only one ticket per session/account. Beyond a worker cohort, keep
		// the intent but release the prefix: the next round pulls from zero.
		ticket := activationRetry{act: act}
		if s.activationRetries.Len() < activationWorkerCount(s.cfg) && h.retries < maxActivationGapRounds {
			ticket.prefix = h
		} else {
			h.closeAll()
		}
		w.queued = s.activationRetries.PushBack(ticket)
		return
	}
	s.removeActivationWindow(act, windows)
	h.closeAll()
	if r.err != nil && act.session.abortLazyCatalogActivation(act.accountID, act.seq) {
		s.logger.Error("catalog activation failed", zap.Uint32("account-id", act.accountID), zap.Uint64("seq", act.seq), zap.Error(r.err))
		s.NotifySessionError(act.session, r.err)
	}
}

func (s *LogtailServer) removeActivationWindow(act catalogActivation, windows activationWindows) {
	w := windows[act.accountID]
	if w.queued != nil {
		s.takeActivationRetry(w.queued).closeAll()
	}
	w.discard()
	delete(windows, act.accountID)
	if len(windows) == 0 {
		delete(s.activationWindows, act.session)
	}
}

func (s *LogtailServer) publishActivation(ctx context.Context, h *catalogActivationHistory, w *activationWindow, target timestamp.Timestamp) error {
	act := h.activation
	sendCtx, cancel := context.WithTimeoutCause(ctx, act.timeout, moerr.CauseSendSubscription)
	defer cancel()
	if err := act.session.TrySendProgressResponse(sendCtx, target); err != nil {
		return err
	}
	b := w.buffer
	tails := b.tails
	if tails == nil {
		tails = make([]logtail.TableLogtail, lazyCatalogTableCount)
	}
	first := lazyCatalogTableCount
	for i := len(h.tails) - 1; i >= 0; i-- {
		if !isEmptyLogtail(h.tails[i]) {
			first--
			tails[first] = h.tails[i]
		}
	}
	w.buffer = nil
	release := composeCloseCallback(b.release, h.takeCloseCB(0), h.takeCloseCB(1), h.takeCloseCB(2))
	resp := logtail.ActivateAccountForCatalogResponse{AccountId: act.accountID, Seq: act.seq, TargetTs: &target, Tails: tails[first:]}
	if err := act.session.SendActivateAccountForCatalogResponse(sendCtx, resp, release); err != nil {
		return err
	}
	if act.session.completeLazyCatalogActivation(act.accountID, act.seq) {
		s.logger.Info("activation complete", zap.Uint32("account-id", act.accountID), zap.Uint64("seq", act.seq), zap.String("target-ts", target.String()))
	}
	return nil
}
