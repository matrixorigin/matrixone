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

package ops

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	iops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/ops/base"
	iw "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/worker/base"
)

// workerSeq numbers the workers that are created without a name.
var workerSeq atomic.Uint64

type Cmd = uint8

const (
	QUIT  Cmd = iota
	stuck     // For tests only. Stop executing Ops.
)

const (
	CREATED int32 = iota
	RUNNING
	StoppingReceiver
	StoppingCMD
	STOPPED
)

const (
	QueueSize = 10000
)

var (
	_ iw.IOpWorker = (*OpWorker)(nil)
)

type OpExecFunc func(op iops.IOp)

type Stats struct {
	Processed atomic.Uint64
	Successed atomic.Uint64
	Failed    atomic.Uint64
	AvgTime   atomic.Int64
}

func (s *Stats) AddProcessed() {
	s.Processed.Add(1)
}

func (s *Stats) AddSuccessed() {
	s.Successed.Add(1)
}

func (s *Stats) AddFailed() {
	s.Failed.Add(1)
}

func (s *Stats) RecordTime(t int64) {
	procced := s.Processed.Load()
	avg := s.AvgTime.Load()
	//TODO: avgTime is wrong
	s.AvgTime.Store((avg*int64(procced-1) + t) / int64(procced))
}

func (s *Stats) String() string {
	r := fmt.Sprintf("Total: %d, Succ: %d, Fail: %d, AvgTime: %dus",
		s.Processed.Load(),
		s.Failed.Load(),
		s.AvgTime.Load(),
		s.AvgTime.Load())
	return r
}

type OpWorker struct {
	Ctx        context.Context
	Name       string
	OpC        chan iops.IOp
	CmdC       chan Cmd
	State      atomic.Int32
	Pending    atomic.Int64
	ClosedCh   chan struct{}
	Stats      Stats
	ExecFunc   OpExecFunc
	CancelFunc OpExecFunc
	drainMu    sync.Mutex
	drainCond  *sync.Cond
}

func NewOpWorker(ctx context.Context, name string, args ...int) *OpWorker {
	var l int
	if len(args) == 0 {
		l = QueueSize
	} else {
		l = args[0]
		if l < 0 {
			logutil.Warnf("Create OpWorker with negtive queue size %d", l)
			l = QueueSize
		}
	}
	if name == "" {
		name = fmt.Sprintf("[worker-%d]", workerSeq.Add(1))
	}
	worker := &OpWorker{
		Ctx:      ctx,
		Name:     name,
		OpC:      make(chan iops.IOp, l),
		CmdC:     make(chan Cmd, l),
		ClosedCh: make(chan struct{}),
	}
	worker.State.Store(CREATED)
	worker.ExecFunc = worker.onOp
	worker.CancelFunc = worker.opCancelOp
	return worker
}

func (w *OpWorker) Start() {
	logutil.Debugf("%s Started", w.Name)
	if !w.State.CompareAndSwap(CREATED, RUNNING) {
		panic(fmt.Sprintf("logic error: %v", w.State.Load()))
	}
	go func() {
		for {
			state := w.State.Load()
			if state == STOPPED {
				break
			}
			select {
			case op := <-w.OpC:
				w.ExecFunc(op)
				// if state == RUNNING {
				// 	w.ExecFunc(op)
				// } else {
				// 	w.CancelFunc(op)
				// }
				w.doneOp()
			case cmd := <-w.CmdC:
				w.onCmd(cmd)
			}
		}
	}()
}

func (w *OpWorker) Stop() {
	w.StopReceiver()
	w.WaitStop()
	logutil.Debugf("%s Stopped", w.Name)
}

func (w *OpWorker) StopReceiver() {
	for {
		state := w.State.Load()
		if state >= StoppingReceiver {
			return
		}
		if state == CREATED {
			if w.State.CompareAndSwap(CREATED, StoppingCMD) {
				w.finishStop()
				return
			}
			continue
		}
		if w.State.CompareAndSwap(state, StoppingReceiver) {
			return
		}
	}
}

func (w *OpWorker) doneOp() {
	if w.Pending.Add(-1) == 0 && w.State.Load() == StoppingCMD {
		w.drainMu.Lock()
		if w.drainCond != nil {
			w.drainCond.Signal()
		}
		w.drainMu.Unlock()
	}
}

func (w *OpWorker) WaitStop() {
	if w.State.Load() <= RUNNING {
		panic("logic error")
	}
	if w.State.CompareAndSwap(StoppingReceiver, StoppingCMD) {
		w.drainMu.Lock()
		if w.drainCond == nil {
			w.drainCond = sync.NewCond(&w.drainMu)
		}
		for w.Pending.Load() != 0 {
			w.drainCond.Wait()
		}
		w.drainMu.Unlock()
		w.CmdC <- QUIT
	}
	<-w.ClosedCh
}

func (w *OpWorker) SendOp(op iops.IOp) bool {
	state := w.State.Load()
	if state != RUNNING {
		return false
	}
	w.Pending.Add(1)
	return w.sendReservedOp(op)
}

// sendReservedOp either transfers the reservation to the worker or rolls it back.
func (w *OpWorker) sendReservedOp(op iops.IOp) bool {
	if w.State.Load() != RUNNING {
		w.doneOp()
		return false
	}
	select {
	case w.OpC <- op:
		return true
	default:
	}
	w.doneOp()
	return false
}

func (w *OpWorker) opCancelOp(op iops.IOp) {
	op.SetError(moerr.NewInternalErrorNoCtx("op cancelled"))
}

func (w *OpWorker) onOp(op iops.IOp) {
	var err error
	defer func() {
		op.SetError(err)
	}()
	err = op.OnExec(w.Ctx)
	w.Stats.AddProcessed()
	if err != nil {
		w.Stats.AddFailed()
	} else {
		w.Stats.AddSuccessed()
	}
	w.Stats.RecordTime(op.GetExecutTime())
}

func (w *OpWorker) onCmd(cmd Cmd) {
	switch cmd {
	case QUIT:
		// log.Infof("Quit OpWorker")
		w.finishStop()
	case stuck: // For test only
		<-w.Ctx.Done()
		return
	default:
		panic(fmt.Sprintf("Unsupported cmd %d", cmd))
	}
}

func (w *OpWorker) finishStop() {
	close(w.CmdC)
	close(w.OpC)
	if !w.State.CompareAndSwap(StoppingCMD, STOPPED) {
		panic("logic error")
	}
	close(w.ClosedCh)
}

func (w *OpWorker) StatsString() string {
	s := fmt.Sprintf("| Stats | %s | w | %s", w.Stats.String(), w.Name)
	return s
}
