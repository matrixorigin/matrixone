// Copyright 2022 Matrix Origin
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

// A very simple fault injection tool.
package fault

import (
	"context"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

const (
	STOP = iota
	LOOKUP
	ADD
	REMOVE
	TRIGGER
	LIST
	TRIGGER_SCOPED
)

const (
	RETURN = iota
	GETCOUNT
	SLEEP
	WAIT
	GETWAITERS
	NOTIFY
	NOTIFYALL
	PANIC
	ECHO
)

const (
	// PANIC with non-moerr
	PanicUseNonMoErr = 0
	// PANIC with moerr.NewXXXErr
	PanicUseMoErr = 1
)

// Domain is the business domain of injection
// !!!It always less than DomainMax
type Domain int

const (
	DomainDefault  Domain = 0
	DomainTest     Domain = 1
	DomainFrontend Domain = 2
	DomainMax      Domain = 4096
)

// faultEntry describes how we shall fail
type faultEntry struct {
	cmd              int          // command
	name             string       // name of the fault
	cnt              atomic.Int64 // map goroutine writes; GETCOUNT callers read
	start, end, skip int          // start, end, skip
	prob             float64      // probability of failure
	action           int
	iarg             int64  // int arg
	sarg             string // string arg
	constant         bool

	nWaiters int
	waiters  []chan struct{}
	removed  bool
	mutex    sync.Mutex
	scope    Domain

	// selectors is the TRIGGER_SCOPED payload: the installed selector points
	// are matched and the target's trigger count is consumed in this one
	// faultMap operation.
	selectors []Selector
}

// Selector restricts one scoped trigger: the target fires only when the named
// selector point currently stores the accepted value. A selector whose point
// is not installed does not restrict the trigger.
type Selector struct {
	name     string
	matchInt bool
	iarg     int64
	sarg     string
}

// IntSelector requires the named point's int argument to equal value.
func IntSelector(name string, value int64) Selector {
	return Selector{name: name, matchInt: true, iarg: value}
}

// StringSelector requires the named point's string argument to equal value.
func StringSelector(name string, value string) Selector {
	return Selector{name: name, sarg: value}
}

type faultMap struct {
	faultPoints map[string]*faultEntry
	chIn        chan *faultEntry
	chOut       chan *faultEntry
	closeCh     chan struct{}
}

var enabled [DomainMax]atomic.Pointer[faultMap]

func (fm *faultMap) run() {
	for {
		e := <-fm.chIn
		switch e.cmd {
		case STOP:
			close(fm.closeCh)
			return
		case ADD:
			if v, ok := fm.faultPoints[e.name]; ok && (v.constant || e.constant) {
				fm.chOut <- nil
			} else {
				fm.faultPoints[e.name] = e
				fm.chOut <- e
			}
		case REMOVE:
			if e.name == "all" {
				for _, v := range fm.faultPoints {
					if v.action == WAIT {
						v.mutex.Lock()
						v.removeAllWaitersLocked()
						v.mutex.Unlock()
					}
				}
				fm.faultPoints = make(map[string]*faultEntry)
				fm.chOut <- e
				continue
			}
			if v, ok := fm.faultPoints[e.name]; ok {
				if v.action == WAIT {
					v.mutex.Lock()
					v.removeAllWaitersLocked()
					v.mutex.Unlock()
				}
				delete(fm.faultPoints, e.name)
				fm.chOut <- v
			} else {
				fm.chOut <- nil
			}
		case TRIGGER:
			var out *faultEntry
			if v, ok := fm.faultPoints[e.name]; ok && v.consume() {
				out = v
			}
			fm.chOut <- out
		case TRIGGER_SCOPED:
			var out *faultEntry
			if v, ok := fm.faultPoints[e.name]; ok && fm.selectorsMatch(e.selectors) && v.consume() {
				out = v
			}
			fm.chOut <- out
		case LOOKUP:
			fm.chOut <- fm.faultPoints[e.sarg]
		case LIST:
			for _, v := range fm.faultPoints {
				fm.chOut <- v
			}
			fm.chOut <- nil
		default:
			fm.chOut <- nil
		}
	}
}

func (e *faultEntry) do() (int64, string) {
	switch e.action {
	case RETURN: // no op
	case SLEEP:
		time.Sleep(time.Duration(e.iarg) * time.Second)
	case GETCOUNT:
		if ee := lookup(e.scope, e.sarg); ee != nil {
			return ee.cnt.Load(), ""
		}
	case WAIT:
		waiter := e.registerWaiter()
		if waiter != nil {
			<-waiter
		}
	case GETWAITERS:
		if ee := lookup(e.scope, e.sarg); ee != nil {
			ee.mutex.Lock()
			nw := ee.nWaiters
			ee.mutex.Unlock()
			return int64(nw), ""
		}
	case NOTIFY:
		if ee := lookup(e.scope, e.sarg); ee != nil {
			ee.mutex.Lock()
			ee.releaseOneWaiterLocked()
			ee.mutex.Unlock()
		}
	case NOTIFYALL:
		if ee := lookup(e.scope, e.sarg); ee != nil {
			ee.mutex.Lock()
			ee.releaseAllWaitersLocked()
			ee.mutex.Unlock()
		}
	case PANIC:
		switch e.iarg {
		case PanicUseMoErr:
			panic(moerr.NewInternalError(context.Background(), e.sarg))
		default:
			panic(e.sarg)
		}
	case ECHO:
		return e.iarg, e.sarg
	}
	return 0, ""
}

// consume takes the entry's next trigger count and reports whether the
// configured frequency window and probability admit it. Call only from the
// faultMap goroutine.
func (e *faultEntry) consume() bool {
	count := e.cnt.Add(1)
	if count < int64(e.start) || count > int64(e.end) || (count-int64(e.start))%int64(e.skip) != 0 {
		return false
	}
	return e.prob == 1 || rand.Float64() < e.prob
}

// selectorsMatch reports whether every installed selector point stores the
// accepted value. An uninstalled selector point does not restrict the
// trigger. Call only from the faultMap goroutine.
func (fm *faultMap) selectorsMatch(selectors []Selector) bool {
	for _, sel := range selectors {
		s, installed := fm.faultPoints[sel.name]
		if !installed {
			continue
		}
		if sel.matchInt {
			if s.iarg != sel.iarg {
				return false
			}
		} else if s.sarg != sel.sarg {
			return false
		}
	}
	return true
}

func (e *faultEntry) registerWaiter() chan struct{} {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	if e.removed {
		return nil
	}
	waiter := make(chan struct{})
	e.waiters = append(e.waiters, waiter)
	e.nWaiters += 1
	return waiter
}

func (e *faultEntry) removeWaiterLocked(waiter chan struct{}) bool {
	for i, candidate := range e.waiters {
		if candidate == waiter {
			copy(e.waiters[i:], e.waiters[i+1:])
			e.waiters[len(e.waiters)-1] = nil
			e.waiters = e.waiters[:len(e.waiters)-1]
			e.nWaiters -= 1
			return true
		}
	}
	return false
}

func (e *faultEntry) releaseOneWaiterLocked() {
	if len(e.waiters) == 0 {
		return
	}
	waiter := e.waiters[0]
	copy(e.waiters[0:], e.waiters[1:])
	e.waiters[len(e.waiters)-1] = nil
	e.waiters = e.waiters[:len(e.waiters)-1]
	e.nWaiters -= 1
	close(waiter)
}

func (e *faultEntry) releaseAllWaitersLocked() {
	for _, waiter := range e.waiters {
		close(waiter)
	}
	e.waiters = nil
	e.nWaiters = 0
}

func (e *faultEntry) removeAllWaitersLocked() {
	e.removed = true
	e.releaseAllWaitersLocked()
}

func (e *faultEntry) doWithContext(ctx context.Context) (int64, string) {
	if e.action == SLEEP {
		timer := time.NewTimer(time.Duration(e.iarg) * time.Second)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
		return 0, ""
	}
	if e.action != WAIT {
		return e.do()
	}
	waiter := e.registerWaiter()
	if waiter == nil {
		return 0, ""
	}
	select {
	case <-waiter:
	case <-ctx.Done():
		e.mutex.Lock()
		e.removeWaiterLocked(waiter)
		e.mutex.Unlock()
	}
	return 0, ""
}

func startFaultMap(domain Domain) bool {
	if enabled[domain].Load() != nil {
		return false
	}
	fm := new(faultMap)
	fm.faultPoints = make(map[string]*faultEntry)
	fm.chIn = make(chan *faultEntry)
	fm.chOut = make(chan *faultEntry)
	fm.closeCh = make(chan struct{})
	go fm.run()
	if !enabled[domain].CompareAndSwap(nil, fm) {
		var msg faultEntry
		msg.cmd = STOP
		fm.chIn <- &msg
		return false
	}
	return true
}

func stopFaultMap(domain Domain) bool {
	fm := enabled[domain].Load()
	if fm == nil {
		return false
	}
	if !enabled[domain].CompareAndSwap(fm, nil) {
		return false
	}

	var msg faultEntry
	msg.cmd = STOP
	fm.chIn <- &msg
	return true
}

// Enable fault injection
func Enable() bool {
	return EnableDomain(DomainDefault)
}

func EnableDomain(domain Domain) bool {
	changeStatus := startFaultMap(domain)
	status := "enabled"
	if changeStatus {
		status = "disabled"
	}
	logutil.Info(
		"FAULT-INJECTION-ENABLED",
		zap.String("previous-status", status),
	)
	return changeStatus
}

// Disable fault injection
func Disable() bool {
	return DisableDomain(DomainDefault)
}

func DisableDomain(domain Domain) bool {
	changeStatus := stopFaultMap(domain)
	status := "enabled"
	if !changeStatus {
		status = "disabled"
	}
	logutil.Info(
		"FAULT-INJECTION-DISABLED",
		zap.String("previous-status", status),
	)
	return changeStatus
}

func Status() bool {
	return StatusOfDomain(DomainDefault)
}

func StatusOfDomain(domain Domain) bool {
	return enabled[domain].Load() != nil
}

// Trigger a fault point.
func TriggerFault(name string) (iret int64, sret string, exist bool) {
	return TriggerFaultInDomain(DomainDefault, name)
}

func TriggerFaultWithContext(ctx context.Context, name string) (iret int64, sret string, exist bool) {
	return TriggerFaultInDomainWithContext(ctx, DomainDefault, name)
}

func TriggerFaultInDomain(domain Domain, name string) (iret int64, sret string, exist bool) {
	return triggerFaultInDomain(context.Background(), domain, name, false)
}

func TriggerFaultInDomainWithContext(ctx context.Context, domain Domain, name string) (iret int64, sret string, exist bool) {
	return triggerFaultInDomain(ctx, domain, name, true)
}

func triggerFaultInDomain(ctx context.Context, domain Domain, name string, useCtx bool) (iret int64, sret string, exist bool) {
	fm := enabled[domain].Load()
	if fm == nil {
		return
	}
	var msg faultEntry
	msg.cmd = TRIGGER
	msg.name = name

	select {
	case fm.chIn <- &msg:
	case <-fm.closeCh:
		return
	}
	out := <-fm.chOut

	if out == nil {
		return
	}
	exist = true
	if useCtx {
		iret, sret = out.doWithContext(ctx)
	} else {
		iret, sret = out.do()
	}
	return
}

// TriggerFaultScoped triggers name atomically with selector matching: the
// installed selector points are matched and the target's trigger count is
// consumed in one faultMap operation. A call already in flight while the
// selectors and the target are installed can therefore neither consume the
// target's trigger count nor run its action unless the final selectors
// match. An uninstalled selector point does not restrict the trigger, so
// without any installed selector this behaves exactly like TriggerFault.
// Selector points are read as configuration only; their own actions never
// run.
func TriggerFaultScoped(name string, selectors ...Selector) (iret int64, sret string, exist bool) {
	fm := enabled[DomainDefault].Load()
	if fm == nil {
		return
	}
	var msg faultEntry
	msg.cmd = TRIGGER_SCOPED
	msg.name = name
	msg.selectors = selectors

	select {
	case fm.chIn <- &msg:
	case <-fm.closeCh:
		return
	}
	out := <-fm.chOut

	if out == nil {
		return
	}
	exist = true
	iret, sret = out.do()
	return
}

func AddFaultPoint(ctx context.Context, name string, freq string, action string, iarg int64, sarg string, constant bool) error {
	return AddFaultPointInDomain(ctx, DomainDefault, name, freq, action, iarg, sarg, constant)
}

func AddFaultPointInDomain(ctx context.Context, domain Domain, name string, freq string, action string, iarg int64, sarg string, constant bool) error {
	fm := enabled[domain].Load()
	if fm == nil {
		return moerr.NewInternalError(ctx, "add fault point not enabled")
	}

	var err error

	// Build msg from input.
	var msg faultEntry
	msg.cmd = ADD
	msg.name = name
	msg.scope = domain

	// freq is start:end:skip:prob
	sesp := strings.Split(freq, ":")
	if len(sesp) != 4 {
		return moerr.NewInvalidArg(ctx, "fault point freq", freq)
	}

	if sesp[0] == "" {
		msg.start = 1
	} else {
		msg.start, err = strconv.Atoi(sesp[0])
		if err != nil {
			return moerr.NewInvalidArg(ctx, "fault point freq", freq)
		}
	}
	if sesp[1] == "" {
		msg.end = math.MaxInt
	} else {
		msg.end, err = strconv.Atoi(sesp[1])
		if err != nil || msg.end < msg.start {
			return moerr.NewInvalidArg(ctx, "fault point freq", freq)
		}
	}
	if sesp[2] == "" {
		msg.skip = 1
	} else {
		msg.skip, err = strconv.Atoi(sesp[2])
		if err != nil || msg.skip <= 0 {
			return moerr.NewInvalidArg(ctx, "fault point freq", freq)
		}
	}
	if sesp[3] == "" {
		msg.prob = 1.0
	} else {
		msg.prob, err = strconv.ParseFloat(sesp[3], 64)
		if err != nil || msg.prob <= 0 || msg.prob >= 1 {
			return moerr.NewInvalidArg(ctx, "fault point freq", freq)
		}
	}

	// Action
	switch strings.ToUpper(action) {
	case "RETURN":
		msg.action = RETURN
	case "SLEEP":
		msg.action = SLEEP
	case "GETCOUNT":
		msg.action = GETCOUNT
	case "WAIT":
		msg.action = WAIT
	case "GETWAITERS":
		msg.action = GETWAITERS
	case "NOTIFY":
		msg.action = NOTIFY
	case "NOTIFYALL":
		msg.action = NOTIFYALL
	case "PANIC":
		msg.action = PANIC
	case "ECHO":
		msg.action = ECHO
	default:
		return moerr.NewInvalidArg(ctx, "fault action", action)
	}

	msg.iarg = iarg
	msg.sarg = sarg
	msg.constant = constant

	fm.chIn <- &msg
	out := <-fm.chOut
	if out == nil {
		return moerr.NewInternalError(
			ctx,
			"failed to add fault point; it may already exist and be constant.",
		)
	}
	return nil
}

func RemoveFaultPoint(ctx context.Context, name string) (bool, error) {
	return RemoveFaultPointFromDomain(ctx, DomainDefault, name)
}

func RemoveFaultPointFromDomain(ctx context.Context, domain Domain, name string) (bool, error) {
	fm := enabled[domain].Load()
	if fm == nil {
		return false, moerr.NewInternalError(ctx, "fault injection not enabled.")
	}

	var msg faultEntry
	msg.cmd = REMOVE
	msg.name = name
	fm.chIn <- &msg
	out := <-fm.chOut
	if out == nil {
		return false, nil
	}
	return true, nil
}

func lookup(domain Domain, name string) *faultEntry {
	fm := enabled[domain].Load()
	if fm == nil {
		return nil
	}

	var msg faultEntry
	msg.cmd = LOOKUP
	msg.sarg = name
	fm.chIn <- &msg
	out := <-fm.chOut
	return out
}

type Point struct {
	Name string `json:"name"`
	Iarg int64  `json:"iarg"`
	Sarg string `json:"sarg"`
	// Count is the number of attempted triggers, including attempts outside
	// the configured frequency window.
	Count int64 `json:"count"`

	Constant bool `json:"constant"`
}

func ListAllFaultPoints() string {
	return ListAllFaultPointsInDomain(DomainDefault)
}

func ListAllFaultPointsInDomain(domain Domain) string {
	fm := enabled[domain].Load()
	if fm == nil {
		return "list fault points not enabled"
	}

	points := make([]Point, 0)

	var msg faultEntry
	msg.cmd = LIST
	fm.chIn <- &msg
	for {
		out := <-fm.chOut
		if out == nil {
			break
		}
		points = append(points, Point{
			Name:     out.name,
			Iarg:     out.iarg,
			Sarg:     out.sarg,
			Count:    out.cnt.Load(),
			Constant: out.constant,
		})
	}

	data, _ := json.Marshal(points)

	return string(data)
}
