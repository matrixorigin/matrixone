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

package merge

import (
	"bytes"
	"container/heap"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/docker/go-units"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/mergesort"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"go.uber.org/zap"
)

const (
	bigDataTaskCntThreshold   = 4
	objectOpsTriggerThreshold = 5
	manualMergeRetryWindow    = time.Minute
	maxVacuumBatchCandidates  = 10
	vacuumDenialBackoff       = time.Minute
	mergePauseHeadroom        = 500 * mpool.MB
	minChecksPerLoop          = 100
	maxIdleMergeInterval      = 24 * time.Hour
	// The deadline timer can fire a little late. Allow one final attempt, then
	// expire retained candidates at the end of this bounded grace period.
	manualMergeRetryGrace = 5 * time.Second
)

var ErrMergeSchedulerStopped = moerr.NewInternalErrorNoCtx("merge scheduler stopped")

type mergeTask struct {
	objs                []*objectio.ObjectStats
	resolveNamedObjects bool
	isTombstone         bool
	level               int8
	note                string
	oSize               int
	eSize               int
	doneCB              *taskObserver
}

type mergeSchedulerGeneration struct {
	stopCh              chan struct{}
	ioChan              chan *MMsg
	reservationReleased chan struct{}
}

func newMergeSchedulerGeneration() *mergeSchedulerGeneration {
	return &mergeSchedulerGeneration{
		stopCh:              make(chan struct{}),
		ioChan:              make(chan *MMsg, 256),
		reservationReleased: make(chan struct{}, 1),
	}
}

func (r *mergeTask) String() string {
	return fmt.Sprintf(
		"mergeTask{isTombstone: %v, level: %d, note: %s, objs: %v, oSize: %s}",
		r.isTombstone, r.level, r.note, len(r.objs), units.BytesSize(float64(r.oSize)),
	)
}

type pendingObjectOps struct {
	table catalog.MergeTable
	count int
}

type MergeScheduler struct {
	// determine the checking order of tables
	pq todoPQ
	// record the status of tables, facilitate the control of table pq
	supps map[uint64]*todoSupporter
	// configs has the last message about the settings of each table that had one.
	// A table that is opened again gets its settings from here.
	// They have no reference to a table, so that its entry can be freed.
	configs map[uint64]MMsgConfig

	// control flow
	allPaused   bool
	generation  atomic.Pointer[mergeSchedulerGeneration]
	lifecycleMu sync.Mutex // Start must not rearm the queue before Stop joins the old loop
	stopRecv    chan struct{}
	stopped     atomic.Bool
	// Only tables with queued one-shot work need release notifications or retry timers.
	pendingOneShots map[*todoSupporter]struct{}

	// One scan (including its unread result) across scheduler generations.
	vacuumInFlight atomic.Pointer[vacuumScan]

	msgChan      chan *MMsg
	bootstrapMsg *MMsg

	// Object-change notifications are coalesced by table. Producers never wait
	// for the scheduler while holding catalog locks. Pending state intentionally
	// survives Stop/Start, matching messages left in msgChan across generations.
	objectOpsMu      sync.Mutex
	pendingObjectOps map[uint64]pendingObjectOps
	// pendingChecks and pendingUnloads are requests of the catalog, also under
	// objectOpsMu.
	pendingChecks  map[uint64]catalog.MergeTable
	pendingUnloads map[uint64]catalog.MergeTable
	// pendingTables were opened or changed and are not registered yet.
	pendingTables map[uint64]catalog.MergeTable
	objectWake    chan struct{}

	pad            *launchPad
	defaultTrigger *MMsgTaskTrigger

	baseInterval time.Duration
	rc           rscthrottler.RSCThrottler
	executor     MergeTaskExecutor

	clock Clock
}

func NewMergeScheduler(
	baseInterval time.Duration,
	cata catalog.CatalogEventSource,
	executor MergeTaskExecutor,
	clock Clock,
) *MergeScheduler {
	sched := &MergeScheduler{
		baseInterval: baseInterval,
		executor:     executor,

		supps:           make(map[uint64]*todoSupporter),
		configs:         make(map[uint64]MMsgConfig),
		pendingOneShots: make(map[*todoSupporter]struct{}),

		stopRecv:         make(chan struct{}, 1),
		msgChan:          make(chan *MMsg, 4096),
		pendingObjectOps: make(map[uint64]pendingObjectOps),
		objectWake:       make(chan struct{}, 1),

		pad:            newLaunchPad(clock),
		defaultTrigger: DefaultTrigger.Clone(),

		clock: clock,
	}

	sched.rc = rscthrottler.NewMemThrottler(
		"Merge",
		3.0/4.0,
		rscthrottler.WithSpecializedForMerge(),
	)

	sched.stopped.Store(true)
	sched.generation.Store(newMergeSchedulerGeneration())

	// init priority queue
	for table := range cata.InitSource() {
		sched.handleAddTable(table)
	}
	if fn := cata.GetMergeSettingsBatchFn(); fn != nil {
		sched.bootstrapMsg = &MMsg{
			Kind: MMsgKindConfigBootstrap,
			Value: MMsgConfigBootstrap{
				ReadSettingsBatch: fn,
			},
		}
	}
	return sched

}

func (a *MergeScheduler) PatchTestRscController(rc rscthrottler.RSCThrottler) {
	a.rc = rc
}

func (a *MergeScheduler) Stop() {
	a.lifecycleMu.Lock()
	defer a.lifecycleMu.Unlock()
	if a.stopped.CompareAndSwap(false, true) {
		generation := a.generation.Load()
		if generation != nil {
			close(generation.stopCh)
			a.cancelVacuum(generation)
		}
		<-a.stopRecv
	}
}

func (a *MergeScheduler) Start() {
	a.lifecycleMu.Lock()
	defer a.lifecycleMu.Unlock()
	if a.stopped.CompareAndSwap(true, false) {
		generation := a.generation.Load()
		select {
		case <-generation.stopCh:
			generation = newMergeSchedulerGeneration()
			a.generation.Store(generation)
		default:
		}
		// A task from the previous generation may have completed while stopped.
		// Recheck retained one-shot work before publishing the new loop.
		a.handleReservationReleased()
		if a.bootstrapMsg != nil {
			generation.ioChan <- &MMsg{
				Kind:       a.bootstrapMsg.Kind,
				Value:      a.bootstrapMsg.Value,
				generation: generation,
			}
		}
		go a.handleMainLoop(generation)
		go a.handleIOLoop(generation)
	}
}

// region: on events

func (a *MergeScheduler) OnCreateTableCommit(table catalog.MergeTable) {
	generation := a.generation.Load()
	if generation == nil {
		return
	}
	select {
	case <-generation.stopCh:
		return
	default:
	}
	// This must not wait for the main loop. Commits and loads of tables call it,
	// and the main loop itself waits for a load when it checks an index table.
	a.objectOpsMu.Lock()
	if a.pendingTables == nil {
		a.pendingTables = make(map[uint64]catalog.MergeTable)
	}
	a.pendingTables[table.ID()] = table
	a.objectOpsMu.Unlock()
	a.wake()
}

// drainNewTables registers the tables of OnCreateTableCommit.
func (a *MergeScheduler) drainNewTables() {
	a.objectOpsMu.Lock()
	tables := a.pendingTables
	a.pendingTables = nil
	a.objectOpsMu.Unlock()
	for _, table := range tables {
		a.handleAddTable(table)
	}
}

func (a *MergeScheduler) OnCreateNonAppendObject(table catalog.MergeTable) {
	if table.IsCreateRolledBack() {
		return
	}
	a.objectOpsMu.Lock()
	if a.pendingObjectOps == nil {
		a.pendingObjectOps = make(map[uint64]pendingObjectOps)
	}
	pending := a.pendingObjectOps[table.ID()]
	pending.table = table
	pending.count++
	a.pendingObjectOps[table.ID()] = pending
	a.objectOpsMu.Unlock()
	// After the map, see doSched.
	table.SetMergeIdle(false)

	// Coalesced notifications need a wake-up, not one queue slot per object.
	a.wake()
}

// wake makes the main loop look at pending notifications. A nil channel
// (manually constructed scheduler) is deliberately a no-op.
func (a *MergeScheduler) wake() {
	select {
	case a.objectWake <- struct{}{}:
	default:
	}
}

// OnTableNeedsCheck makes the next check of the table due now.
func (a *MergeScheduler) OnTableNeedsCheck(table catalog.MergeTable) {
	a.objectOpsMu.Lock()
	if a.pendingChecks == nil {
		a.pendingChecks = make(map[uint64]catalog.MergeTable)
	}
	a.pendingChecks[table.ID()] = table
	a.objectOpsMu.Unlock()
	a.wake()
}

// OnUnloadTable releases the state of a table that is no longer open.
func (a *MergeScheduler) OnUnloadTable(table catalog.MergeTable) {
	a.objectOpsMu.Lock()
	if a.pendingUnloads == nil {
		a.pendingUnloads = make(map[uint64]catalog.MergeTable)
	}
	a.pendingUnloads[table.ID()] = table
	if a.pendingTables[table.ID()] == table {
		delete(a.pendingTables, table.ID())
	}
	delete(a.pendingChecks, table.ID())
	a.objectOpsMu.Unlock()
	a.wake()
}

// drainCatalogRequests handles unloaded tables, and tables to check now.
func (a *MergeScheduler) drainCatalogRequests() {
	// The map of unloaded tables is taken first. So an unloaded table is not
	// registered after its removal.
	a.objectOpsMu.Lock()
	checks, unloads := a.pendingChecks, a.pendingUnloads
	a.pendingChecks, a.pendingUnloads = nil, nil
	a.objectOpsMu.Unlock()
	a.drainNewTables()
	for id, table := range unloads {
		// The table can be open again, as another entry.
		if supp := a.supps[id]; supp != nil && supp.todo.table == table {
			a.removeTable(supp.todo)
		}
	}
	if len(checks) == 0 {
		return
	}
	now := a.clock.Now()
	for id := range checks {
		if supp := a.supps[id]; supp != nil && !supp.paused && supp.todo.readyAt.After(now) {
			a.pq.Update(supp.todo, now)
		}
	}
}

// removeTable forgets a table that was dropped or unloaded.
func (a *MergeScheduler) removeTable(todo *todoItem) {
	id := todo.table.ID()
	if supp := a.supps[id]; supp != nil {
		if scan := a.vacuumInFlight.Load(); scan != nil && scan.supp == supp {
			scan.cancel()
		}
		delete(a.pendingOneShots, supp)
		delete(a.supps, id)
	}
	if todo.index >= 0 && todo.index < a.pq.Len() {
		heap.Remove(&a.pq, todo.index)
	}
}

// hasWork tells if state of the table would be lost by unloading it.
func (a *MergeScheduler) hasWork(supp *todoSupporter) bool {
	if supp.paused || supp.foundTasks || len(supp.triggers) > 0 || supp.mergingTaskCnt.Load() > 0 {
		return true
	}
	if scan := a.vacuumInFlight.Load(); scan != nil && scan.supp == supp {
		return true
	}
	a.objectOpsMu.Lock()
	defer a.objectOpsMu.Unlock()
	_, pending := a.pendingObjectOps[supp.todo.table.ID()]
	return pending
}

// OnCreateTableRollback drops pending operations for a table creation that
// will never register. The wake also makes an in-flight drain re-check the
// terminal state instead of re-queueing a stale snapshot.
func (a *MergeScheduler) OnCreateTableRollback(table catalog.MergeTable) {
	a.objectOpsMu.Lock()
	delete(a.pendingObjectOps, table.ID())
	a.objectOpsMu.Unlock()
	select {
	case a.objectWake <- struct{}{}:
	default:
	}
}

func (a *MergeScheduler) OnMergeDone(table catalog.MergeTable, esize int) {
	a.sendMsgForGeneration(a.generation.Load(), &MMsg{
		Kind: MMsgKindTableChange,
		Value: MMsgTableChange{
			Table:    table,
			DoneTask: true,
			EstSize:  esize,
		},
	})
}

func (a *MergeScheduler) taskObserverFactory(
	supp *todoSupporter,
	size int,
	rc rscthrottler.RSCThrottler,
) *taskObserver {
	return &taskObserver{f: func() {
		supp.DoneTask()
		rc.Release(int64(size))
		a.notifyReservationReleased()
	}}
}

func (a *MergeScheduler) notifyReservationReleased() {
	if a.stopped.Load() {
		return
	}
	generation := a.generation.Load()
	if generation == nil {
		return
	}
	// A single wake rechecks all waiters. Completion may run inline while
	// the scheduler is submitting work, even with a full command queue.
	select {
	case generation.reservationReleased <- struct{}{}:
	default:
	}
}

type taskObserver struct {
	mu        sync.Mutex
	admitted  bool
	completed bool
	f         func()
}

func (o *taskObserver) OnExecDone(_ any) {
	o.mu.Lock()
	if o.completed {
		o.mu.Unlock()
		return
	}
	o.completed = true
	run := o.admitted
	o.mu.Unlock()
	if run {
		o.f()
	}
}

func (o *taskObserver) Admit() {
	o.mu.Lock()
	if o.admitted {
		o.mu.Unlock()
		return
	}
	o.admitted = true
	run := o.completed
	o.mu.Unlock()
	if run {
		o.f()
	}
}

// region: msg def & sender

type MMsgKind int

const (
	MMsgKindSwitch MMsgKind = iota
	MMsgKindQuery
	MMsgKindTableChange
	MMsgKindTrigger
	MMsgKindConfig
	MMsgKindVacuumCheck
	MMsgKindConfigBootstrap
)

type MMsgSwitch struct {
	Table catalog.MergeTable
	On    bool
}

type QueryAnswer struct {
	// global status
	GlobalAutoMergeOn bool
	MsgQueueLen       int

	// table status
	AutoMergeOn       bool
	NextCheckDue      time.Duration
	DataMergeCnt      int
	TombstoneMergeCnt int
	PendingMergeCnt   int
	VaccumTrigCount   int
	LastVaccumCheck   time.Duration
	Triggers          string
	BaseTrigger       string

	NotExists bool
}

type MMsgQuery struct {
	Table  catalog.MergeTable
	Answer chan *QueryAnswer
}

type MMsgTableChange struct {
	Table     catalog.MergeTable
	ObjChange bool
	DoneTask  bool
	EstSize   int
}

type MMsgConfigBootstrap struct {
	ReadSettingsBatch func() (*batch.Batch, func())
}

type MMsgConfig struct {
	ID       uint64
	Trigger  *MMsgTaskTrigger
	CommitTS types.TS
}

var DefaultTrigger = &MMsgTaskTrigger{
	l0:      DefaultLayerZeroOpts,
	startlv: 1,
	endlv:   MAX_LV,
	ln:      DefaultOverlapOpts,
	tomb:    DefaultTombstoneOpts,
	vacuum:  DefaultVacuumOpts,
}

type MMsgTaskTrigger struct {
	expire      time.Time
	retryUntil  time.Time // deadline for deferred one-shot tasks or vacuum requests
	vacuumAfter time.Time // scan cooldown, independent of the table merge schedule
	byUser      bool

	table catalog.MergeTable

	// l0
	l0           *LayerZeroOpts
	handleBigOld bool

	// ln
	startlv int
	endlv   int
	ln      *OverlapOpts

	// tombstone
	tomb *TombstoneOpts

	// vacuum
	vacuum *VacuumOpts

	// assigned tasks
	assigns []mergeTask
}

func (b *MMsgTaskTrigger) Clone() *MMsgTaskTrigger {
	return &MMsgTaskTrigger{
		expire:       b.expire,
		retryUntil:   b.retryUntil,
		vacuumAfter:  b.vacuumAfter,
		byUser:       b.byUser,
		table:        b.table,
		l0:           b.l0.Clone(),
		handleBigOld: b.handleBigOld,
		startlv:      b.startlv,
		endlv:        b.endlv,
		ln:           b.ln.Clone(),
		tomb:         b.tomb.Clone(),
		vacuum:       b.vacuum.Clone(),
		assigns:      slices.Clone(b.assigns),
	}
}

// withTable returns a copy for another table, or for none. It shares the options.
func (b *MMsgTaskTrigger) withTable(table catalog.MergeTable) *MMsgTaskTrigger {
	trigger := *b
	trigger.table = table
	return &trigger
}

// settings returns a copy without a table. It can be nil.
func (b *MMsgTaskTrigger) settings() *MMsgTaskTrigger {
	if b == nil {
		return nil
	}
	return b.withTable(nil)
}

func (b *MMsgTaskTrigger) IsEmptyTrigger() bool {
	return b.l0 == nil &&
		b.ln == nil &&
		b.tomb == nil &&
		b.vacuum == nil &&
		len(b.assigns) == 0
}

func (b *MMsgTaskTrigger) String() string {
	var buf bytes.Buffer
	if !b.expire.IsZero() {
		buf.WriteString(fmt.Sprintf("expire{%s}", time.Until(b.expire).Round(time.Second)))
	} else if !b.retryUntil.IsZero() {
		buf.WriteString(fmt.Sprintf("retry-until{%s}", b.retryUntil.Format(time.RFC3339)))
	}
	if b.l0 != nil {
		if buf.Len() > 0 {
			buf.WriteString(" || ")
		}
		buf.WriteString(b.l0.String())
	}
	if b.ln != nil {
		if buf.Len() > 0 {
			buf.WriteString(" || ")
		}
		buf.WriteString(b.ln.String())
		buf.WriteString(fmt.Sprintf("(%d->%d)", b.startlv, b.endlv))
	}
	if b.tomb != nil {
		if buf.Len() > 0 {
			buf.WriteString(" || ")
		}
		buf.WriteString(b.tomb.String())
	}
	if b.vacuum != nil {
		if buf.Len() > 0 {
			buf.WriteString(" || ")
		}
		buf.WriteString(b.vacuum.String())
	}
	if len(b.assigns) > 0 {
		if buf.Len() > 0 {
			buf.WriteString(" || ")
		}
		buf.WriteString(fmt.Sprintf("assigns: %v", len(b.assigns)))
	}
	return buf.String()
}

func (b *MMsgTaskTrigger) WithByUser(byUser bool) *MMsgTaskTrigger {
	b.byUser = byUser
	return b
}

func (b *MMsgTaskTrigger) WithExpire(expire time.Time) *MMsgTaskTrigger {
	b.expire = expire
	return b
}

func NewMMsgTaskTrigger(table catalog.MergeTable) *MMsgTaskTrigger {
	return &MMsgTaskTrigger{table: table, startlv: -1, endlv: -1}
}

func (b *MMsgTaskTrigger) WithL0(opts *LayerZeroOpts) *MMsgTaskTrigger {
	b.l0 = opts
	return b
}

func (b *MMsgTaskTrigger) WithHandleBigOld(handleBigOld bool) *MMsgTaskTrigger {
	b.handleBigOld = handleBigOld
	return b
}

func (b *MMsgTaskTrigger) WithLn(
	startlv int,
	endlv int,
	opts *OverlapOpts,
) *MMsgTaskTrigger {
	if startlv < 1 {
		startlv = 1
	}
	if endlv > MAX_LV {
		endlv = MAX_LV
	}
	b.ln = opts
	b.startlv = startlv
	b.endlv = endlv
	return b
}

func (b *MMsgTaskTrigger) WithTombstone(opts *TombstoneOpts) *MMsgTaskTrigger {
	b.tomb = opts
	return b
}

func (b *MMsgTaskTrigger) WithVacuumCheck(opts *VacuumOpts) *MMsgTaskTrigger {
	b.vacuum = opts
	return b
}

func (b *MMsgTaskTrigger) WithAssignedTasks(tasks []mergeTask) *MMsgTaskTrigger {
	b.assigns = tasks
	return b
}

// NewMergeTaskFromSpecObjects creates a merge task from a list of object stats
// This is a helper function for external packages to create merge tasks
func NewMergeTaskFromSpecObjects(objs []*objectio.ObjectStats, lv int8) []mergeTask {
	task := mergeTask{
		objs:                objs,
		resolveNamedObjects: true,
		isTombstone:         false,
		level:               lv,
		note:                "user specified objects",
	}
	return []mergeTask{task}
}

func (b *MMsgTaskTrigger) Merge(o *MMsgTaskTrigger) *MMsgTaskTrigger {
	if !o.expire.IsZero() {
		b.expire = o.expire
	}
	if o.l0 != nil {
		b.l0 = o.l0
	}
	if o.ln != nil {
		b.startlv = o.startlv
		b.endlv = o.endlv
		b.ln = o.ln
	}
	if o.tomb != nil {
		b.tomb = o.tomb
	}
	if o.vacuum != nil {
		b.vacuum = o.vacuum
	}
	return b
}

type MMsg struct {
	Kind       MMsgKind
	Value      any
	generation *mergeSchedulerGeneration
}

type todoItem struct {
	index   int
	readyAt time.Time
	table   catalog.MergeTable
}

func (a *MergeScheduler) Query(
	ctx context.Context,
	table catalog.MergeTable,
) (*QueryAnswer, error) {
	generation := a.generation.Load()
	if a.stopped.Load() || generation == nil {
		return nil, ErrMergeSchedulerStopped
	}
	answer := make(chan *QueryAnswer, 1)
	msg := &MMsg{
		Kind:       MMsgKindQuery,
		Value:      MMsgQuery{Table: table, Answer: answer},
		generation: generation,
	}
	select {
	case a.msgChan <- msg:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-generation.stopCh:
		return nil, ErrMergeSchedulerStopped
	}
	select {
	case answer := <-answer:
		return answer, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-generation.stopCh:
		return nil, ErrMergeSchedulerStopped
	}
}

func (a *MergeScheduler) sendIOForGeneration(
	generation *mergeSchedulerGeneration,
	msg *MMsg,
) bool {
	if generation == nil {
		return false
	}
	msg.generation = generation
	select {
	case <-generation.stopCh:
		return false
	default:
	}
	select {
	case generation.ioChan <- msg:
		return true
	case <-generation.stopCh:
		return false
	default:
		return false
	}
}

func (a *MergeScheduler) sendMsgForGeneration(
	generation *mergeSchedulerGeneration,
	msg *MMsg,
) bool {
	if generation == nil {
		return false
	}
	msg.generation = generation
	select {
	case <-generation.stopCh:
		return false
	default:
	}
	select {
	case a.msgChan <- msg:
		return true
	case <-generation.stopCh:
		return false
	}
}

func (a *MergeScheduler) PauseAll() {
	a.msgChan <- &MMsg{
		Kind: MMsgKindSwitch,
		Value: MMsgSwitch{
			On:    false,
			Table: nil,
		},
	}
}

func (a *MergeScheduler) ResumeAll() {
	a.msgChan <- &MMsg{
		Kind: MMsgKindSwitch,
		Value: MMsgSwitch{
			On:    true,
			Table: nil,
		},
	}
}

func (a *MergeScheduler) PauseTable(table catalog.MergeTable) {
	table.SetMergeIdle(false)
	a.msgChan <- &MMsg{
		Kind: MMsgKindSwitch,
		Value: MMsgSwitch{
			On:    false,
			Table: table,
		},
	}
}

func (a *MergeScheduler) ResumeTable(table catalog.MergeTable) {
	a.msgChan <- &MMsg{
		Kind: MMsgKindSwitch,
		Value: MMsgSwitch{
			On:    true,
			Table: table,
		},
	}
}

func (a *MergeScheduler) SendTrigger(trigger *MMsgTaskTrigger) error {
	if trigger.table != nil {
		trigger.table.SetMergeIdle(false)
	}
	a.msgChan <- &MMsg{
		Kind:  MMsgKindTrigger,
		Value: trigger,
	}
	return nil
}

func (a *MergeScheduler) SendConfig(id uint64, setting *MergeSettings, commitTS types.TS) error {
	var trigger *MMsgTaskTrigger
	var err error
	if setting != nil {
		trigger, err = setting.ToMMsgTaskTrigger()
	}
	if !a.sendMsgForGeneration(a.generation.Load(), &MMsg{
		Kind:  MMsgKindConfig,
		Value: MMsgConfig{ID: id, Trigger: trigger, CommitTS: commitTS},
	}) {
		return ErrMergeSchedulerStopped
	}
	return err
}

// region: priority queue
type todoPQ []*todoItem

func (pq todoPQ) Len() int { return len(pq) }

func (pq todoPQ) Less(i, j int) bool {
	return pq[i].readyAt.Before(pq[j].readyAt)
}

func (pq todoPQ) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}

func (pq *todoPQ) Push(x any) {
	n := len(*pq)
	item := x.(*todoItem)
	item.index = n
	*pq = append(*pq, item)
}

func (pq *todoPQ) Pop() any {
	n := len(*pq)
	item := (*pq)[n-1]
	item.index = -1
	(*pq)[n-1] = nil
	*pq = (*pq)[0 : n-1]
	return item
}

func (pq *todoPQ) Peek() *todoItem {
	return (*pq)[0]
}

func (pq *todoPQ) Update(item *todoItem, ready time.Time) {
	item.readyAt = ready
	heap.Fix(pq, item.index)
}

type todoSupporter struct {
	mergingTaskCnt         atomic.Int64
	vaccumTrigCount        int
	objectOperations       int
	totalDataMergeCnt      int
	totalTombstoneMergeCnt int
	paused                 bool
	foundTasks             bool // the last check found something to merge
	nextDue                time.Duration
	lastMergeTime          time.Time
	lastVacuumCheckTime    time.Time
	todo                   *todoItem
	// runtime triggers
	triggers []*MMsgTaskTrigger
	// this maybe loaded from config
	baseTrigger  *MMsgTaskTrigger
	lastConfigTS types.TS
}

func (m *todoSupporter) DoneTask() {
	for {
		count := m.mergingTaskCnt.Load()
		if count <= 0 {
			logutil.Error("MergeExecutorEvent",
				zap.String("event", "mergingTaskCnt <= 0"),
				zap.String("table", m.todo.table.GetNameDesc()),
			)
			return
		}
		if m.mergingTaskCnt.CompareAndSwap(count, count-1) {
			return
		}
	}
}

func (m *todoSupporter) AddTask() {
	m.mergingTaskCnt.Add(1)
}

// region: vacuum scans

// vacuumScan is the scheduler-wide slot, from dispatch through consumption of
// the result. The main loop owns the intent in supp.triggers; the I/O loop
// reads only the captured table and options. No second scan can be queued while
// the slot contains a result, even across Stop/Start.
type vacuumScan struct {
	generation  *mergeSchedulerGeneration
	supp        *todoSupporter
	trigger     *MMsgTaskTrigger
	table       catalog.MergeTable
	opts        VacuumOpts
	ctx         context.Context
	cancel      context.CancelFunc
	result      chan vacuumResult
	ordinaryDue bool // main-loop owned: an ordinary table check was postponed by this scan
}

type vacuumResult struct {
	scan           *vacuumScan
	tasks          []mergeTask
	mergeTombstone bool
	err            error
}

func (b *MMsgTaskTrigger) isVacuumRequest() bool {
	return b.expire.IsZero() && b.vacuum != nil &&
		b.l0 == nil && b.ln == nil && b.tomb == nil && len(b.assigns) == 0
}

// Coalesce recurring requests separately from explicit policy requests.
// Their lifetimes differ: an expired patch must not consume an automatic
// request. Manual commands are independent one-shots.
func (a *MergeScheduler) queueVacuumRequest(supp *todoSupporter, request *MMsgTaskTrigger) {
	if !request.byUser {
		for _, pending := range supp.triggers {
			if pending.byUser || !pending.isVacuumRequest() ||
				pending.retryUntil.IsZero() != request.retryUntil.IsZero() {
				continue
			}
			if !request.retryUntil.IsZero() {
				// Update a pending patch check, without restarting a scan
				// just because its deadline changed.
				if *pending.vacuum != *request.vacuum {
					pending.vacuum = request.vacuum
					pending.vacuumAfter = request.vacuumAfter
					if scan := a.vacuumInFlight.Load(); scan != nil && scan.trigger == pending {
						scan.cancel()
					}
				}
				pending.retryUntil = request.retryUntil
			}
			if request.vacuumAfter.After(pending.vacuumAfter) {
				pending.vacuumAfter = request.vacuumAfter
			}
			return
		}
	}
	if request.vacuumAfter.IsZero() {
		request.vacuumAfter = a.clock.Now()
	}
	if request.byUser || !request.retryUntil.IsZero() {
		supp.triggers = append(supp.triggers, request)
	} else {
		supp.requeueManualRetry(request)
	}
	a.pendingOneShots[supp] = struct{}{}
}

func (a *MergeScheduler) vacuumRetryDelay() time.Duration {
	return min(max(a.baseInterval, time.Second), 10*time.Second)
}

func (m *todoSupporter) hasOrdinaryOneShot() bool {
	for _, trigger := range m.triggers {
		if trigger.expire.IsZero() && !trigger.isVacuumRequest() {
			return true
		}
	}
	return false
}

// Background scans must not consume a manual request's retry window.
func (m *todoSupporter) hasManualOneShot() bool {
	return slices.ContainsFunc(m.triggers, func(t *MMsgTaskTrigger) bool {
		return t.byUser && t.expire.IsZero()
	})
}

// An already-started manual scan can finish beyond the retry deadline.
// Policy patches still expire strictly while an in-flight scan is running.
func (a *MergeScheduler) oneShotExpiry(trigger *MMsgTaskTrigger) time.Time {
	if trigger.retryUntil.IsZero() {
		return time.Time{}
	}
	if trigger.isVacuumRequest() {
		if scan := a.vacuumInFlight.Load(); trigger.byUser && scan != nil &&
			scan.trigger == trigger && scan.ctx.Err() == nil {
			return time.Time{}
		}
		return trigger.retryUntil.Add(time.Nanosecond)
	}
	return trigger.retryUntil.Add(manualMergeRetryGrace)
}

// Pick one pending scan only when the slot is free. Vacuum cooldowns use
// the existing loop timer, not a table's ordinary merge deadline.
func (a *MergeScheduler) schedulePendingVacuum(generation *mergeSchedulerGeneration, now time.Time) time.Time {
	if a.vacuumInFlight.Load() != nil {
		// Check memory while I/O is running, without waking table work.
		return now.Add(a.vacuumRetryDelay())
	}
	if len(a.pendingOneShots) == 0 || a.rc.Available() < mergePauseHeadroom {
		return time.Time{}
	}
	selected, selectedSupp, next := a.pickPendingVacuum(now)
	if selected != nil {
		a.scheduleVacuum(generation, selectedSupp, selected, false)
		// If the I/O mailbox is full, retry only the scan, not policy gathering.
		return now.Add(a.vacuumRetryDelay())
	}
	return next
}

// Give ready manual scans the slot before background scans. Among manual
// requests, serve the oldest ready request, including its final retry.
func (a *MergeScheduler) pickPendingVacuum(now time.Time) (*MMsgTaskTrigger, *todoSupporter, time.Time) {
	var next time.Time
	var selected *MMsgTaskTrigger
	var selectedSupp *todoSupporter
	for supp := range a.pendingOneShots {
		if supp.mergingTaskCnt.Load() > 0 || supp.todo.table.HasDropCommitted() {
			continue
		}
		manualPending := supp.hasManualOneShot()
		for i := len(supp.triggers) - 1; i >= 0; i-- {
			request := supp.triggers[i]
			if !request.isVacuumRequest() || !request.byUser && (supp.paused || manualPending) ||
				!request.byUser && !request.retryUntil.IsZero() && now.After(request.retryUntil) {
				continue
			}
			if now.Before(request.vacuumAfter) {
				if next.IsZero() || request.vacuumAfter.Before(next) {
					next = request.vacuumAfter
				}
				continue
			}
			if selected == nil || request.byUser && !selected.byUser ||
				request.byUser == selected.byUser && request.vacuumAfter.Before(selected.vacuumAfter) {
				selected, selectedSupp = request, supp
			}
			if !request.byUser {
				break // preserve the table's background one-shot priority
			}
		}
	}
	return selected, selectedSupp, next
}

func (a *MergeScheduler) scheduleVacuum(generation *mergeSchedulerGeneration, supp *todoSupporter, request *MMsgTaskTrigger, ordinaryDue bool) bool {
	if generation == nil || a.allPaused || !request.byUser && (supp.paused || supp.hasManualOneShot()) || a.rc.Available() < mergePauseHeadroom ||
		a.clock.Now().Before(request.vacuumAfter) || a.vacuumInFlight.Load() != nil {
		return false
	}

	// A due ordinary table must not take the slot ahead of a ready manual
	// Vacuum. Start the selected scan instead, leaving the original table
	// free to do ordinary work if it is a different table.
	callerSupp := supp
	if ordinaryDue {
		if selected, selectedSupp, _ := a.pickPendingVacuum(a.clock.Now()); selected != nil && selected.byUser {
			ordinaryDue = supp == selectedSupp
			request, supp = selected, selectedSupp
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	scan := &vacuumScan{
		generation:  generation,
		supp:        supp,
		trigger:     request,
		table:       supp.todo.table,
		opts:        *request.vacuum,
		ctx:         ctx,
		cancel:      cancel,
		result:      make(chan vacuumResult, 1),
		ordinaryDue: ordinaryDue,
	}
	if !request.byUser {
		scan.opts.HollowTopK = min(scan.opts.HollowTopK, maxVacuumBatchCandidates)
	}
	if !a.vacuumInFlight.CompareAndSwap(nil, scan) {
		cancel()
		return false
	}
	if !a.sendIOForGeneration(generation, &MMsg{Kind: MMsgKindVacuumCheck, Value: scan}) {
		a.finishVacuum(scan)
		return false
	}
	supp.lastVacuumCheckTime = a.clock.Now()
	if ordinaryDue {
		a.pq.Update(supp.todo, a.clock.Now().Add(a.vacuumRetryDelay()))
	}
	return supp == callerSupp
}

func (a *MergeScheduler) cancelVacuum(generation *mergeSchedulerGeneration) {
	if scan := a.vacuumInFlight.Load(); scan != nil && scan.generation == generation {
		scan.cancel()
	}
}

func (a *MergeScheduler) finishVacuum(scan *vacuumScan) {
	scan.cancel()
	a.vacuumInFlight.CompareAndSwap(scan, nil)
}

func (a *MergeScheduler) ioVacuumCheck(scan *vacuumScan) {
	result := vacuumResult{scan: scan}
	// One producer, one buffered result: never block the I/O loop waiting for
	// the main loop, including when it is stopping or the message queue is full.
	defer func() { scan.result <- result }()
	stats, err := CalculateVacuumStats(scan.ctx, scan.table, &scan.opts, a.clock.Now())
	if err != nil {
		result.err = err
		if scan.ctx.Err() == nil {
			logutil.Warn("MergeExecutorEvent",
				zap.String("warn", "calculate vacuum stats"),
				zap.String("table", scan.table.GetNameDesc()), zap.Error(err))
		}
		return
	}

	result.tasks = GatherCompactTasks(scan.ctx, stats)
	result.mergeTombstone = stats.DelVacuumPercent > 0.5
	logutil.Info("MergeExecutorEvent-VacuumCheck",
		zap.String("table", scan.table.GetNameDesc()),
		zap.String("tombstone", fmt.Sprintf("%.2g", stats.DelVacuumPercent)),
		zap.String("data", fmt.Sprintf("%.2g", stats.DataVacuumPercent)),
		zap.Duration("max-age", stats.MaxCreateAgo.Round(time.Second)),
		zap.Int("compact-threshold", stats.DataVacuumScoreToCompact),
		zap.Int("compact-tasks", len(result.tasks)))
}

func (a *MergeScheduler) handleVacuumResult(generation *mergeSchedulerGeneration, result vacuumResult) {
	scan := result.scan
	if scan.generation != generation || a.vacuumInFlight.Load() != scan {
		return
	}
	defer a.finishVacuum(scan)
	supp, request := scan.supp, scan.trigger
	if a.supps[scan.table.ID()] != supp || supp.todo.table.HasDropCommitted() {
		return
	}
	// Do not advance the ordinary deadline solely because a scan ended.
	defer func() {
		if !supp.hasPendingOneShot() {
			delete(a.pendingOneShots, supp)
		}
		if scan.ordinaryDue {
			a.pq.Update(supp.todo, a.clock.Now())
		}
	}()
	i := slices.Index(supp.triggers, request)
	if i < 0 {
		return
	}

	now := a.clock.Now()
	expired := !request.retryUntil.IsZero() && now.After(request.retryUntil)
	blocked := scan.ctx.Err() != nil || a.allPaused || supp.paused && !request.byUser ||
		supp.mergingTaskCnt.Load() > 0 || a.rc.Available() < mergePauseHeadroom
	if expired && (!request.byUser || blocked) {
		supp.triggers = slices.Delete(supp.triggers, i, i+1)
		return
	}
	if blocked {
		return // The lightweight intent is already queued.
	}
	supp.triggers = slices.Delete(supp.triggers, i, i+1)
	if result.err != nil {
		return
	}

	trigger := NewMMsgTaskTrigger(supp.todo.table).WithAssignedTasks(result.tasks)
	if result.mergeTombstone {
		trigger.WithTombstone(DefaultTombstoneOpts.Clone().WithOneShot(true))
	}
	tasks := a.pad.gatherByTrigger(context.Background(), trigger, supp.lastMergeTime, a.rc)
	defer a.pad.Reset()
	now = a.clock.Now()
	expired = !request.retryUntil.IsZero() && now.After(request.retryUntil)
	if expired && !request.byUser {
		return
	}
	admitted, denied := a.admitTasks(supp, tasks, now, nil)
	if admitted {
		supp.nextDue = a.baseInterval
	}
	more := scan.opts.HollowTopK > 0 && len(result.tasks) >= scan.opts.HollowTopK
	if !denied && !more {
		return
	}
	if request.byUser {
		if denied && !expired {
			if request.retryUntil.IsZero() {
				request.retryUntil = now.Add(manualMergeRetryWindow)
			}
		} else if more && (admitted || !denied) {
			// Full batches continue as ordinary background work.
			request = NewMMsgTaskTrigger(supp.todo.table).WithVacuumCheck(request.vacuum)
		} else {
			return
		}
	}

	// Keep only the intent. A denied batch with no progress backs off,
	// independently of ordinary merge wakeups.
	delay := a.vacuumRetryDelay()
	if !admitted && !request.byUser {
		delay = vacuumDenialBackoff
	}
	request.vacuumAfter = now.Add(delay)
	a.queueVacuumRequest(supp, request)
}

// endregion: vacuum scans

func (a *MergeScheduler) ioConfigBootstrap(
	generation *mergeSchedulerGeneration,
	msg MMsgConfigBootstrap,
) {
	bat, release := msg.ReadSettingsBatch()
	if bat == nil {
		logutil.Error(
			"MergeExecutorEvent-NilBootstrapConfig",
		)
		return
	}
	defer release()
	count := 0
	DecodeMergeSettingsBatchAnd(bat, func(tid uint64, setting *MergeSettings) {
		var trigger *MMsgTaskTrigger
		var err error
		if setting != nil {
			trigger, err = setting.ToMMsgTaskTrigger()
			if err != nil {
				return
			}
		}
		if !a.sendMsgForGeneration(generation, &MMsg{
			Kind:  MMsgKindConfig,
			Value: MMsgConfig{ID: tid, Trigger: trigger},
		}) {
			return
		}
		count++
	})

	logutil.Info(
		"MergeExecutorEvent-BootstrapConfig",
		zap.Int("bat-rows", bat.RowCount()),
		zap.Int("count", count),
	)
}

func (a *MergeScheduler) handleIOLoop(generation *mergeSchedulerGeneration) {
	// If stopped before the main loop consumes the result, the old I/O
	// loop owns releasing the slot. A new generation cannot overlap its scan.
	defer func() {
		if scan := a.vacuumInFlight.Load(); scan != nil && scan.generation == generation {
			a.finishVacuum(scan)
			a.notifyReservationReleased()
		}
	}()
	for {
		select {
		case <-generation.stopCh:
			return
		default:
		}
		select {
		case <-generation.stopCh:
			return
		case msg := <-generation.ioChan:
			select {
			case <-generation.stopCh:
				return
			default:
			}
			if msg.generation != generation {
				continue
			}
			switch msg.Kind {
			case MMsgKindVacuumCheck:
				a.ioVacuumCheck(msg.Value.(*vacuumScan))
			case MMsgKindConfigBootstrap:
				a.ioConfigBootstrap(generation, msg.Value.(MMsgConfigBootstrap))
			}
		}
	}
}

func (a *MergeScheduler) fallbackSchedVacuumCheck(
	generation *mergeSchedulerGeneration,
) {
	for _, supp := range a.supps {
		size := 0
		for stat := range supp.todo.table.IterTombstoneItem() {
			size += int(stat.GetObjectStats().OriginSize())
		}
		if size > 2*options.DefaultMaxOsizeObjBytes {
			table := supp.todo.table
			a.clock.AfterFunc(time.Duration(rand.Intn(10))*time.Minute, func() {
				a.sendMsgForGeneration(generation, &MMsg{
					Kind:  MMsgKindTrigger,
					Value: NewMMsgTaskTrigger(table).WithVacuumCheck(DefaultVacuumOpts),
				})
			})
		}
	}
}

func (a *MergeScheduler) handleMainLoop(
	generation *mergeSchedulerGeneration,
) {
	var nextReadyAtTimer = a.clock.NewTimer(time.Hour * 24)
	never := make(<-chan time.Time)

	// fallback to check the status of the priority queue
	heartbeat := a.clock.NewTicker(time.Second * 60)

	vacuumCheckTicker := a.clock.NewTicker(time.Hour * 1)
	defer func() { a.stopRecv <- struct{}{} }()
	defer nextReadyAtTimer.Stop()
	defer heartbeat.Stop()
	defer vacuumCheckTicker.Stop()

	a.fallbackSchedVacuumCheck(generation)

	for {
		a.drainCatalogRequests()
		a.drainPendingObjectOps()

		now := a.clock.Now()
		nextReadyAt := never

		// Low memory does not stop the checks: they find out which tables have
		// nothing to merge, and only those can be unloaded to free memory. Each
		// merge has to acquire its own memory.
		available := a.rc.Available()
		v2.TaskMergeAvailableMemoryGauge.Set(float64(available))
		if available < mergePauseHeadroom {
			a.cancelVacuum(generation)
		}

		if !a.allPaused {
			// handle tasks in the priority queue
			for checked := 0; a.pq.Len() > 0; checked++ {
				// Messages and new tables change the queue, so they come first. But
				// a steady flow of them must not stop the checks.
				if checked >= minChecksPerLoop && (len(a.msgChan) > 50 || len(a.objectWake) > 0) {
					break
				}
				todo := a.pq.Peek()
				if todo.readyAt.After(now) {
					break
				}
				// DO NOT pop the task from the priority queue,
				// because the task may be updated
				a.doSched(generation, todo)
			}
		}
		if a.allPaused {
			a.cancelVacuum(generation)
		}
		// A retry owns object metadata until it is admitted or expires. Release it
		// even when PauseAll prevents scheduling.
		now = a.clock.Now()
		nextRetryExpiry := a.pruneExpiredManualRetries(now)
		next := nextRetryExpiry
		if !a.allPaused {
			if a.pq.Len() > 0 {
				ordinary := a.pq.Peek().readyAt
				if ordinary.After(now) && (next.IsZero() || ordinary.Before(next)) {
					next = ordinary
				}
			}
			if len(a.msgChan) <= 50 {
				if due := a.schedulePendingVacuum(generation, now); !due.IsZero() && (next.IsZero() || due.Before(next)) {
					next = due
				}
			}
		}
		nextReadyAtTimer.Stop()
		if next.After(now) {
			nextReadyAtTimer.Reset(next.Sub(now))
			nextReadyAt = nextReadyAtTimer.Chan()
		}

		var vacuumResults <-chan vacuumResult
		if scan := a.vacuumInFlight.Load(); scan != nil && scan.generation == generation {
			vacuumResults = scan.result
		}
		select {
		case <-generation.stopCh:
			return
		case result := <-vacuumResults:
			a.handleVacuumResult(generation, result)
		case <-generation.reservationReleased:
			a.handleReservationReleased()
		case <-nextReadyAt:
			// continue the loop
		case <-heartbeat.Chan():
			a.rc.Refresh()
		// continue the loop
		case <-vacuumCheckTicker.Chan():
			a.fallbackSchedVacuumCheck(generation)
		case <-a.objectWake:
			// Drain at the top of the next iteration, before scheduling table work.
			continue
		case msg := <-a.msgChan:
			a.dispatchMsg(generation, msg)
			drained := false
			for !drained {
				select {
				case msg := <-a.msgChan:
					a.dispatchMsg(generation, msg)
				default:
					drained = true
				}
			}
		}
	}
}

// region: handle msg

func (a *MergeScheduler) dispatchMsg(
	generation *mergeSchedulerGeneration,
	msg *MMsg,
) {
	if msg.generation != nil && msg.generation != generation {
		return
	}
	// The message can be about a table that was opened before it was sent.
	a.drainNewTables()
	switch msg.Kind {
	case MMsgKindSwitch:
		a.handleSwitch(msg.Value.(MMsgSwitch))
	case MMsgKindQuery:
		a.handleQuery(msg.Value.(MMsgQuery))
	case MMsgKindTrigger:
		a.handleTaskTrigger(msg.Value.(*MMsgTaskTrigger))
	case MMsgKindConfig:
		a.handleConfig(msg.Value.(MMsgConfig))
	case MMsgKindTableChange:
		tableChange := msg.Value.(MMsgTableChange)
		if tableChange.ObjChange {
			a.handleObjectOps(tableChange.Table)
		} else if tableChange.DoneTask {
			a.handleMergeDone(tableChange.Table, tableChange.EstSize)
		}
	}
}

func (a *MergeScheduler) handleReservationReleased() {
	now := a.clock.Now()
	for supp := range a.pendingOneShots {
		if supp.mergingTaskCnt.Load() == 0 && supp.hasOrdinaryOneShot() {
			a.pq.Update(supp.todo, now)
		}
	}
}

func (a *MergeScheduler) nextManualRetryDue(supp *todoSupporter, now time.Time) (time.Time, bool) {
	delay := min(max(a.baseInterval, time.Second), manualMergeRetryWindow/4)
	var due time.Time
	for _, trigger := range supp.triggers {
		if trigger.isVacuumRequest() {
			continue
		}
		expiry := a.oneShotExpiry(trigger)
		if expiry.IsZero() || !now.Before(expiry) {
			continue
		}
		candidate := expiry
		if now.Before(trigger.retryUntil) && (!supp.paused || trigger.byUser) {
			// Leave a check before expiry for recovery without completion notifications.
			candidate = now.Add(delay)
			lastCheck := trigger.retryUntil.Add(-time.Second)
			if !lastCheck.After(now) {
				lastCheck = trigger.retryUntil
			}
			if lastCheck.Before(candidate) {
				candidate = lastCheck
			}
			if trigger.vacuumAfter.After(candidate) {
				candidate = trigger.vacuumAfter
				if expiry.Before(candidate) {
					candidate = expiry
				}
			}
			if scan := a.vacuumInFlight.Load(); scan != nil && scan.trigger == trigger {
				candidate = expiry
			}
		}
		if due.IsZero() || candidate.Before(due) {
			due = candidate
		}
	}
	return due, !due.IsZero()
}

func (m *todoSupporter) hasPendingOneShot() bool {
	// A durable policy patch, when present, is always first.
	return len(m.triggers) > 0 && m.triggers[len(m.triggers)-1].expire.IsZero()
}

// pruneExpiredManualRetries runs on the scheduler loop, independently of
// resource admission. It also returns the next expiry for PauseAll's timer.
func (a *MergeScheduler) pruneExpiredManualRetries(now time.Time) time.Time {
	var nextExpiry time.Time
	for supp := range a.pendingOneShots {
		kept := supp.triggers[:0]
		for _, trigger := range supp.triggers {
			if expiry := a.oneShotExpiry(trigger); !expiry.IsZero() {
				if !now.Before(expiry) {
					// A manual Vacuum waiting for the global slot deserves one final
					// scan even past its deadline, provided other admission gates are
					// open. Do not extend retryUntil: denial or cancellation of that
					// final scan is terminal. No candidates are retained while waiting.
					if trigger.byUser && trigger.isVacuumRequest() && !a.allPaused &&
						supp.mergingTaskCnt.Load() == 0 && !supp.todo.table.HasDropCommitted() &&
						a.rc.Available() >= mergePauseHeadroom {
						if scan := a.vacuumInFlight.Load(); scan == nil || scan.trigger != trigger {
							kept = append(kept, trigger)
							continue
						}
					}
					logutil.Warn("MergeExecutorEvent-DeferredRetryExpired",
						zap.String("table", supp.todo.table.GetNameDesc()),
						zap.Int("tasks", len(trigger.assigns)))
					if scan := a.vacuumInFlight.Load(); scan != nil && scan.trigger == trigger {
						scan.cancel()
					}
					clear(trigger.assigns)
					trigger.assigns = nil
					continue
				}
				if nextExpiry.IsZero() || expiry.Before(nextExpiry) {
					nextExpiry = expiry
				}
			}
			kept = append(kept, trigger)
		}
		clear(supp.triggers[len(kept):])
		supp.triggers = kept
		if !supp.hasPendingOneShot() {
			delete(a.pendingOneShots, supp)
		}
	}
	return nextExpiry
}

func (m *todoSupporter) requeueManualRetry(retry *MMsgTaskTrigger) {
	// One-shot triggers are taken from the end. Put this denied retry before
	// the other one-shots so each live request gets an admission attempt.
	index := 0
	if len(m.triggers) > 0 && !m.triggers[0].expire.IsZero() {
		index = 1 // keep the policy patch at the front
	}
	m.triggers = append(m.triggers, nil)
	copy(m.triggers[index+1:], m.triggers[index:])
	m.triggers[index] = retry
}

func (a *MergeScheduler) handleTaskTrigger(msg *MMsgTaskTrigger) {
	supp := a.supps[msg.table.ID()]
	if supp == nil {
		// this table has been dropped and removed from the priority queue
		return
	}
	// The entry may be another one since the message was made.
	msg.table = supp.todo.table
	msg.table.SetMergeIdle(false)

	if msg.isVacuumRequest() {
		a.queueVacuumRequest(supp, msg)
		return
	}
	if msg.vacuum != nil && msg.expire.IsZero() {
		// Split combined disposable commands into their scan and merge work.
		request := NewMMsgTaskTrigger(msg.table).WithVacuumCheck(msg.vacuum).WithByUser(msg.byUser)
		a.queueVacuumRequest(supp, request)
	}

	if msg.IsEmptyTrigger() {
		// just go ahead with all default actions
		a.pq.Update(supp.todo, a.clock.Now())
		return
	}

	if !msg.expire.IsZero() {
		now := a.clock.Now()
		if now.After(msg.expire) {
			return // expired before the scheduler received the patch
		}
		hadLivePatch := len(supp.triggers) > 0 && !supp.triggers[0].expire.IsZero() && !now.After(supp.triggers[0].expire)
		defaultTrigger := a.defaultTrigger
		if supp.baseTrigger != nil {
			defaultTrigger = supp.baseTrigger
		}
		// this is a policy patch
		if len(supp.triggers) == 0 {
			base := defaultTrigger.Clone().Merge(msg)
			base.table = msg.table
			supp.triggers = append(supp.triggers, base)
		} else if supp.triggers[0].expire.IsZero() {
			// have a disposable trigger to do, put the new trigger in front of it
			base := defaultTrigger.Clone().Merge(msg)
			base.table = msg.table
			supp.triggers = append([]*MMsgTaskTrigger{base}, supp.triggers...)
		} else if !hadLivePatch {
			base := defaultTrigger.Clone().Merge(msg)
			base.table = msg.table
			supp.triggers[0] = base
		} else {
			// there is patch already, merge it in place
			supp.triggers[0] = supp.triggers[0].Merge(msg)
		}
		// Renew an existing patch check, or enqueue a new explicit one.
		if msg.vacuum != nil || hadLivePatch && slices.ContainsFunc(supp.triggers, func(t *MMsgTaskTrigger) bool {
			return t.isVacuumRequest() && !t.byUser && !t.retryUntil.IsZero()
		}) {
			patch := supp.triggers[0]
			request := NewMMsgTaskTrigger(supp.todo.table).WithVacuumCheck(patch.vacuum)
			request.retryUntil = patch.expire
			a.queueVacuumRequest(supp, request)
		}
		logutil.Info(
			"MergeExecutorEvent-PatchTrigger",
			zap.String("table", msg.table.GetNameDesc()),
			zap.Any("trigger", supp.triggers[0]),
		)
	} else {
		supp.triggers = append(supp.triggers, msg)
		a.pendingOneShots[supp] = struct{}{}
	}

	// exec the task immediately
	a.pq.Update(supp.todo, a.clock.Now())
}

func (a *MergeScheduler) handleSwitch(msg MMsgSwitch) {
	if msg.Table == nil {
		if msg.On {
			logutil.Info("MergeExecutorEvent-ResumeAll")
			a.allPaused = false
		} else {
			logutil.Info("MergeExecutorEvent-PauseAll")
			a.allPaused = true
		}
	} else {
		supp := a.supps[msg.Table.ID()]
		if supp == nil {
			return
		}
		if msg.On && supp.paused {
			logutil.Info(
				"MergeExecutorEvent-ResumeTable",
				zap.String("table", msg.Table.GetNameDesc()),
			)
			supp.paused = false
			a.pq.Update(supp.todo, a.clock.Now().Add(time.Second*1))
		} else if !msg.On && !supp.paused {
			logutil.Info(
				"MergeExecutorEvent-PauseTable",
				zap.String("table", msg.Table.GetNameDesc()),
			)
			supp.paused = true
			supp.todo.table.SetMergeIdle(false)
			if scan := a.vacuumInFlight.Load(); scan != nil && scan.supp == supp && !scan.trigger.byUser {
				scan.cancel()
			}
			now := a.clock.Now()
			due := now.Add(time.Hour * 24)
			if retryDue, ok := a.nextManualRetryDue(supp, now); ok {
				due = retryDue
				if supp.todo.readyAt.Before(due) {
					due = supp.todo.readyAt
				}
			}
			// Keep the original deadline for manual ordinary work;
			// vacuum requests are scheduled independently.
			if supp.todo.readyAt.Before(due) && slices.ContainsFunc(supp.triggers, func(t *MMsgTaskTrigger) bool {
				return t.expire.IsZero() && t.byUser && !t.isVacuumRequest()
			}) {
				due = supp.todo.readyAt
			}
			a.pq.Update(supp.todo, due)
		}
	}
}

func (a *MergeScheduler) handleQuery(msg MMsgQuery) {
	// A query is also a scheduling barrier: counts completed before its message
	// was queued must be visible in the answer, not after a later loop iteration.
	a.drainPendingObjectOps()
	answer := &QueryAnswer{
		GlobalAutoMergeOn: !a.allPaused,
		MsgQueueLen:       len(a.msgChan),
	}

	if msg.Table != nil {
		supp := a.supps[msg.Table.ID()]
		if supp != nil {
			answer.AutoMergeOn = !supp.paused
			answer.NextCheckDue = a.clock.Until(supp.todo.readyAt)
			answer.DataMergeCnt = supp.totalDataMergeCnt
			answer.TombstoneMergeCnt = supp.totalTombstoneMergeCnt
			answer.PendingMergeCnt = int(supp.mergingTaskCnt.Load())
			answer.VaccumTrigCount = supp.vaccumTrigCount
			answer.LastVaccumCheck = a.clock.Since(supp.lastVacuumCheckTime)
			if len(supp.triggers) > 0 {
				answer.Triggers = fmt.Sprintf("%v", supp.triggers)
			}
			if supp.baseTrigger != nil {
				answer.BaseTrigger = supp.baseTrigger.String()
			}
		} else {
			answer.NotExists = true
		}
	}
	msg.Answer <- answer
}

func (a *MergeScheduler) handleAddTable(table catalog.MergeTable) {
	if table.IsCreateRolledBack() {
		return
	}
	if supp := a.supps[table.ID()]; supp != nil {
		// ALTER commits publish a new table projection under the same ID.
		// Preserve the queue, in-flight accounting and one-shot retries.
		supp.todo.table = table
		a.applyPendingObjectOps(table)
		return
	}
	todo := &todoItem{
		table:   table,
		readyAt: a.clock.Now().Add(a.baseInterval),
	}

	// avoid busy merge when the system is just started
	ago := 30 * time.Minute * time.Duration(rand.Intn(9)+1) / 10
	a.supps[table.ID()] = &todoSupporter{
		todo:          todo,
		nextDue:       a.baseInterval,
		lastMergeTime: a.clock.Now().Add(-ago),
	}
	heap.Push(&a.pq, todo)
	if config, ok := a.configs[table.ID()]; ok {
		a.handleConfig(config)
	}
	a.applyPendingObjectOps(table)
}

// applyPendingObjectOps joins object notifications that arrived before the
// table registration message. The main loop owns both paths, so taking and
// applying the pending entry cannot duplicate a concurrent drain.
func (a *MergeScheduler) applyPendingObjectOps(table catalog.MergeTable) {
	a.objectOpsMu.Lock()
	pending, ok := a.pendingObjectOps[table.ID()]
	if ok {
		delete(a.pendingObjectOps, table.ID())
	}
	a.objectOpsMu.Unlock()
	if ok {
		a.handleObjectOpsN(table, pending.count)
	}
}

func (a *MergeScheduler) handleConfig(msg MMsgConfig) {
	msg.Trigger = msg.Trigger.settings()
	if old, ok := a.configs[msg.ID]; a.configs != nil && (!ok || msg.CommitTS.GE(&old.CommitTS)) {
		a.configs[msg.ID] = msg
	}
	supp := a.supps[msg.ID]
	if supp == nil {
		return
	}
	if msg.CommitTS.LT(&supp.lastConfigTS) {
		return
	}
	supp.lastConfigTS = msg.CommitTS
	supp.baseTrigger = msg.Trigger
	settings := "nil"
	if msg.Trigger != nil {
		settings = msg.Trigger.String()
	}
	logutil.Info(
		"MergeExecutorEvent-SetBaseConfig",
		zap.String("table", supp.todo.table.GetNameDesc()),
		zap.String("settings", settings),
	)
}

func (a *MergeScheduler) handleObjectOps(table catalog.MergeTable) {
	a.handleObjectOpsN(table, 1)
}

// handleObjectOpsN is equivalent to count calls to handleObjectOps. Multiple
// threshold crossings need only one priority update: the final counter and
// ready time are identical, while the work no longer scales with object count.
func (a *MergeScheduler) handleObjectOpsN(table catalog.MergeTable, count int) {
	if count <= 0 {
		return
	}
	supp := a.supps[table.ID()]
	if supp == nil {
		return
	}
	total := supp.objectOperations + count
	if total <= objectOpsTriggerThreshold {
		supp.objectOperations = total
		return
	}
	supp.objectOperations = total % (objectOpsTriggerThreshold + 1)
	base := a.baseInterval
	nextEvent := a.clock.Now().Add(base)
	if supp.nextDue > base {
		supp.nextDue = base
	}
	// Object pressure may advance scheduling, but must never postpone an
	// earlier manual or policy trigger handled while these counts were pending.
	if supp.todo.readyAt.After(nextEvent) {
		a.pq.Update(supp.todo, nextEvent)
	}
}

// drainPendingObjectOps transfers an atomic snapshot of producer-owned pending
// state to the main loop. Producers can continue adding to the new map while
// this snapshot is applied, so no wake-up or object operation is lost.
func (a *MergeScheduler) drainPendingObjectOps() {
	a.objectOpsMu.Lock()
	if len(a.pendingObjectOps) == 0 {
		a.objectOpsMu.Unlock()
		return
	}
	pending := a.pendingObjectOps
	a.pendingObjectOps = make(map[uint64]pendingObjectOps, len(pending))
	a.objectOpsMu.Unlock()
	deferred := make([]pendingObjectOps, 0)
	for _, change := range pending {
		if a.supps[change.table.ID()] == nil &&
			!change.table.HasDropCommitted() &&
			!change.table.IsCreateRolledBack() {
			// The table registration message may still be queued behind this
			// object notification. Retain the count for handleAddTable instead
			// of losing it through cross-channel reordering.
			deferred = append(deferred, change)
			continue
		}
		a.handleObjectOpsN(change.table, change.count)
	}
	if len(deferred) > 0 {
		a.objectOpsMu.Lock()
		for _, change := range deferred {
			// Rollback publishes its terminal state before taking objectOpsMu.
			// Either this recheck observes it or rollback deletes the requeued entry.
			if change.table.IsCreateRolledBack() {
				continue
			}
			current := a.pendingObjectOps[change.table.ID()]
			current.table = change.table
			current.count += change.count
			a.pendingObjectOps[change.table.ID()] = current
		}
		a.objectOpsMu.Unlock()
	}
}

func (a *MergeScheduler) handleMergeDone(table catalog.MergeTable, esz int) {
	if supp := a.supps[table.ID()]; supp != nil {
		supp.DoneTask()
	}
	a.rc.Release(int64(esz))
	a.handleReservationReleased()
}

// region: schedule

func (a *MergeScheduler) doSched(
	generation *mergeSchedulerGeneration,
	todo *todoItem,
) {
	// this table is dropped
	if todo.table.HasDropCommitted() {
		delete(a.configs, todo.table.ID())
		a.removeTable(todo)
		return
	}
	if !todo.table.Pin() {
		// It was unloaded, and the notification is not handled yet.
		a.removeTable(todo)
		return
	}
	defer todo.table.Unpin()

	supp := a.supps[todo.table.ID()]
	if supp == nil {
		// Table metadata commits such as ALTER can enqueue more than one todo
		// for the same table. If the table is later dropped, another todo may
		// already have removed its supporter from supps; drop this stale todo
		// as well so the queue does not keep peeking it.
		if todo.index >= 0 && todo.index < a.pq.Len() {
			heap.Remove(&a.pq, todo.index)
		}
		return
	}

	// Set it before the check, so that a change after this point clears it. A
	// change before it is seen by the check, or still in pendingObjectOps.
	todo.table.SetMergeIdle(true)
	defer func() {
		if a.hasWork(supp) {
			todo.table.SetMergeIdle(false)
		}
	}()

	now := a.clock.Now()

	// Do not start another merge for the table while its vacuum scan is
	// producing candidates. Other tables remain schedulable.
	scan := a.vacuumInFlight.Load()
	if supp.mergingTaskCnt.Load() > 0 || (scan != nil && scan.supp == supp) {
		due := now.Add(a.baseInterval / 2)
		if scan != nil && scan.supp == supp {
			scan.ordinaryDue = true
			due = now.Add(a.vacuumRetryDelay())
		}
		if retryDue, ok := a.nextManualRetryDue(supp, now); ok {
			if retryDue.Before(due) {
				due = retryDue
			}
		}
		a.pq.Update(todo, due)
		return
	}

	// A denied one-shot is requeued ahead of other one-shots. Try every
	// request that was present at the start of this pass once, so queue depth
	// cannot use up a later request's retry window.
	attempts := 0
	for _, trigger := range supp.triggers {
		if trigger.expire.IsZero() && (trigger.retryUntil.IsZero() || now.Before(trigger.retryUntil.Add(manualMergeRetryGrace))) {
			attempts++
		}
	}
	if attempts == 0 {
		attempts = 1 // default policy or a durable policy patch
	}
	backoffApplied := false
	for range attempts {
		if a.doSchedTrigger(generation, todo, supp, &backoffApplied) {
			break
		}
	}
	if !supp.hasPendingOneShot() {
		delete(a.pendingOneShots, supp)
	}
}

// doSchedTrigger returns true after admitting work or when scheduling stops.
func (a *MergeScheduler) doSchedTrigger(
	generation *mergeSchedulerGeneration,
	todo *todoItem,
	supp *todoSupporter,
	backoffApplied *bool,
) bool {
	now := a.clock.Now()

	trigger := a.defaultTrigger
	if supp.baseTrigger != nil {
		trigger = supp.baseTrigger
	}
	// The settings outlive the entry of the table.
	trigger = trigger.withTable(todo.table)

	// A paused or cooling-down intent is not runnable and must not hide
	// other one-shots or normal merge policy.
	skippedVacuum := false
	selectedOneShot := false
	for i := len(supp.triggers) - 1; i >= 0; i-- {
		last := supp.triggers[i]
		if !last.expire.IsZero() && !last.expire.Before(now) {
			trigger = last
			break
		}
		if last.isVacuumRequest() && (last.byUser || last.retryUntil.IsZero() || !now.After(last.retryUntil)) {
			skippedVacuum = true
			if supp.paused && !last.byUser {
				continue
			}
			if a.scheduleVacuum(generation, supp, last, true) {
				return true
			}
			if a.allPaused || a.rc.Available() < mergePauseHeadroom {
				a.pq.Update(todo, now.Add(a.vacuumRetryDelay()))
				return true
			}
			continue
		}
		supp.triggers = slices.Delete(supp.triggers, i, i+1)
		if !last.expire.IsZero() {
			continue
		}
		if last.isVacuumRequest() || (!last.retryUntil.IsZero() && !now.Before(last.retryUntil.Add(manualMergeRetryGrace))) {
			logutil.Warn("MergeExecutorEvent-DeferredRetryExpired",
				zap.String("table", todo.table.GetNameDesc()),
				zap.Int("tasks", len(last.assigns)))
			last.assigns = nil
			continue
		}
		trigger = last
		selectedOneShot = true
		break
	}

	// this table is paused, postpone tasks if it triggered by inner codes.
	// User triggerd disposal actions is allowed to run even if the table is paused.
	if supp.paused && !trigger.byUser {
		if !trigger.retryUntil.IsZero() {
			supp.requeueManualRetry(trigger)
		}
		due := now.Add(time.Hour * 24)
		if retryDue, ok := a.nextManualRetryDue(supp, now); ok {
			due = retryDue
		}
		a.pq.Update(todo, due)
		return skippedVacuum && !selectedOneShot
	}

	rc := a.rc
	var tasks, denied []mergeTask
	if trigger.retryUntil.IsZero() {
		tasks = a.pad.gatherByTrigger(context.Background(), trigger, supp.lastMergeTime, rc)
		// The reusable pad must release catalog statistics after denied work
		// has been copied into an independently owned retry.
		defer a.pad.Reset()
	} else {
		// Retry the same candidates. Compact further denials in place.
		tasks = trigger.assigns
		denied = tasks[:0]
	}

	afterGather := a.clock.Now()
	retryable := trigger.expire.IsZero() && (trigger.byUser || len(trigger.assigns) > 0)
	admitted, _ := a.admitTasks(supp, tasks, afterGather, func(task mergeTask) {
		if retryable {
			denied = append(denied, task)
		}
	})

	if !trigger.retryUntil.IsZero() {
		clear(tasks[len(denied):])
	}
	if len(denied) > 0 {
		retry := trigger
		if retry.retryUntil.IsZero() {
			retry = NewMMsgTaskTrigger(todo.table).WithByUser(trigger.byUser)
			retry.retryUntil = afterGather.Add(manualMergeRetryWindow)
		}
		if afterGather.Before(retry.retryUntil) {
			// Fresh denials were appended to a separate slice. Subsequent
			// attempts compact that same retry-owned slice in place.
			retry.assigns = denied
			supp.requeueManualRetry(retry)
		} else {
			logutil.Warn("MergeExecutorEvent-DeferredRetryExpired",
				zap.String("table", todo.table.GetNameDesc()),
				zap.Int("tasks", len(denied)))
		}
	}

	// Big data merges request an ordinary check, independent of a temporary policy.
	if supp.vaccumTrigCount >= bigDataTaskCntThreshold {
		supp.vaccumTrigCount %= bigDataTaskCntThreshold
		if a.clock.Since(supp.lastVacuumCheckTime) > 2*time.Minute {
			source := trigger
			if !source.expire.IsZero() {
				source = supp.baseTrigger
			}
			opts := DefaultVacuumOpts
			if source != nil && source.vacuum != nil {
				opts = source.vacuum
			}
			a.queueVacuumRequest(supp, NewMMsgTaskTrigger(todo.table).WithVacuumCheck(opts))
		}
	}

	// Without memory for merges, the table can be unloaded: that frees some, and
	// its next use registers it here again.
	supp.foundTasks = len(tasks) > 0 && rc.Available() >= mergePauseHeadroom
	if len(tasks) == 0 {
		// This table has no task to do, lower the priority of it
		if !trigger.byUser && !*backoffApplied && supp.nextDue < maxIdleMergeInterval {
			supp.nextDue = min(supp.nextDue*2, maxIdleMergeInterval)
			*backoffApplied = true
		}
	} else {
		supp.nextDue = a.baseInterval
	}
	due := afterGather.Add(supp.nextDue)
	if retryDue, ok := a.nextManualRetryDue(supp, afterGather); ok {
		if retryDue.Before(due) {
			due = retryDue
		}
	}
	a.pq.Update(todo, due)
	return admitted || (skippedVacuum && !selectedOneShot)
}

// Admit tasks using the shared reservation lifecycle. The caller decides
// whether a denied task needs an exact manual retry or only a fresh scan.
func (a *MergeScheduler) admitTasks(supp *todoSupporter, tasks []mergeTask, now time.Time, onDenied func(mergeTask)) (admitted, denied bool) {
	rc := a.rc
	for _, task := range tasks {
		if _, granted := rc.Acquire(int64(task.eSize)); !granted {
			v2.TaskMergeOOMPauseCounter.Inc()
			denied = true
			if onDenied != nil {
				onDenied(task)
			}
			continue
		}
		task.doneCB = a.taskObserverFactory(supp, task.eSize, rc)
		if a.executor.ExecuteFor(supp.todo.table, task) {
			admitted = true
			supp.AddTask()
			task.doneCB.Admit()
			if task.isTombstone {
				supp.totalTombstoneMergeCnt++
			} else {
				supp.totalDataMergeCnt++
			}
			if !task.isTombstone && task.oSize > options.DefaultMaxOsizeObjBytes {
				supp.vaccumTrigCount++
			}
			supp.lastMergeTime = now
		} else {
			rc.Release(int64(task.eSize))
			denied = true
			if onDenied != nil {
				onDenied(task)
			}
		}
	}
	return
}

type launchPad struct {
	clock          Clock
	leveledObjects [MAX_LV_COUNT][]*objectio.ObjectStats
	tombstoneStats []*objectio.ObjectStats

	table         catalog.MergeTable
	lastMergeTime time.Duration

	revisedResults []mergeTask
}

func newLaunchPad(clock Clock) *launchPad {
	return &launchPad{clock: clock}
}

func (p *launchPad) Reset() {
	for i := range p.leveledObjects {
		clear(p.leveledObjects[i])
		p.leveledObjects[i] = p.leveledObjects[i][:0]
	}
	clear(p.tombstoneStats)
	p.tombstoneStats = p.tombstoneStats[:0]
	clear(p.revisedResults)
	p.revisedResults = p.revisedResults[:0]
	p.table = nil
}

var ReleaseDate int64 = 1747559040461945825 //  2025-05-18 17:04:00.461945825 +0800 CST

// levelForMerge returns the level of an object, and 1 for a large object of level
// 0. A flush writes such objects. Merges of level 0 take only small objects, so
// it would never be merged, and all reads of its key range would read it too.
func levelForMerge(stat *objectio.ObjectStats) int8 {
	level := stat.GetLevel()
	if level == 0 && stat.OriginSize() > options.DefaultMinOsizeQualifiedBytes {
		return 1
	}
	return level
}

func (p *launchPad) InitWithTrigger(trigger *MMsgTaskTrigger, lastMergeTime time.Time) {
	p.table = trigger.table
	p.lastMergeTime = p.clock.Since(lastMergeTime)
	if p.lastMergeTime > TenYears {
		// avoid busy merge when the system is just started
		p.lastMergeTime = 30 * time.Minute * time.Duration(rand.Intn(9)+1) / 10
	}

	checkCreateTime := trigger.table.IsSpecialBigTable() && !trigger.handleBigOld

	if trigger.l0 != nil || trigger.ln != nil {
		for item := range p.table.IterDataItem() {
			stat := item.GetObjectStats()
			lv := levelForMerge(stat)
			if checkCreateTime &&
				item.GetCreatedAt().Physical() < ReleaseDate &&
				stat.OriginSize() > options.DefaultMinOsizeQualifiedBytes {
				continue
			}
			p.leveledObjects[lv] = append(p.leveledObjects[lv], stat)
		}
	}
	if trigger.tomb != nil {
		for item := range p.table.IterTombstoneItem() {
			stat := item.GetObjectStats()
			p.tombstoneStats = append(p.tombstoneStats, stat)
		}
	}

	// Skip merge for tables created by publication. For an index table this can
	// open its parent, so it comes last: most tables have nothing to merge.
	if (p.canMerge() || len(p.tombstoneStats) > 0) && p.table.IsFromPublication() {
		logutil.Info("MergeScheduler: skipping merge for publication table",
			zap.String("table", p.table.GetNameDesc()),
			zap.Uint64("table_id", p.table.ID()))
		p.Reset()
		p.table = trigger.table
	}
}

func (p *launchPad) gatherTombstoneTasks(ctx context.Context,
	tombstoneOpts *TombstoneOpts,
	rc rscthrottler.RSCThrottler,
) {
	tasks := GatherTombstoneTasks(ctx, IterStats(p.tombstoneStats), tombstoneOpts, p.lastMergeTime)
	p.revisedResults = append(p.revisedResults, controlTaskMemInPlace(tasks, rc, 1, p.table.GetBlockMaxRows())...)
}

func (p *launchPad) gatherLnTasks(ctx context.Context,
	lnOpts *OverlapOpts,
	startlv int,
	endlv int,
	rc rscthrottler.RSCThrottler,
) {
	if startlv < 1 {
		startlv = 1
	}
	if endlv > MAX_LV {
		endlv = MAX_LV
	}
	for i := startlv; i <= endlv; i++ {
		if len(p.leveledObjects[i]) <= 2 {
			continue
		}
		overlapTasks, err := GatherOverlapMergeTasks(ctx, p.leveledObjects[i], lnOpts, int8(i))
		logutil.Info("MergeExecutorEvent-LnGather",
			zap.String("table", p.table.GetNameDesc()),
			zap.Int("level", i),
			zap.Int("objCount", len(p.leveledObjects[i])),
			zap.Int("tasks", len(overlapTasks)),
			zap.Error(err),
		)
		if err == nil {
			p.revisedResults = append(p.revisedResults,
				controlTaskMemInPlace(overlapTasks, rc, 2, p.table.GetBlockMaxRows())...)
		}
	}
}

func (p *launchPad) gatherL0Tasks(ctx context.Context,
	l0Opts *LayerZeroOpts,
	rc rscthrottler.RSCThrottler,
) {
	l0Tasks := GatherLayerZeroMergeTasks(ctx, p.leveledObjects[0], p.lastMergeTime, l0Opts)
	if len(p.leveledObjects[0]) > 1 || len(l0Tasks) > 0 {
		logutil.Info("MergeExecutorEvent-L0Gather",
			zap.String("table", p.table.GetNameDesc()),
			zap.Int("l0count", len(p.leveledObjects[0])),
			zap.Duration("ago", p.lastMergeTime),
			zap.Int("tolerance", l0Opts.CalcTolerance(p.lastMergeTime)),
			zap.Int("tasks", len(l0Tasks)),
		)
	}
	p.revisedResults = append(p.revisedResults,
		controlTaskMemInPlace(l0Tasks, rc, 2, p.table.GetBlockMaxRows())...)
}

// canMerge returns if the table has more than one object. Most tables of a system
// with very many tables do not, and they are checked again and again.
func (p *launchPad) canMerge() bool {
	objects := len(p.tombstoneStats)
	for _, level := range p.leveledObjects {
		objects += len(level)
	}
	return objects > 1
}

func (p *launchPad) gatherByTrigger(ctx context.Context,
	trigger *MMsgTaskTrigger,
	lastMergeTime time.Time,
	rc rscthrottler.RSCThrottler,
) []mergeTask {
	p.Reset()
	p.InitWithTrigger(trigger, lastMergeTime)
	if p.canMerge() {
		fields := []zap.Field{
			zap.String("table", trigger.table.GetNameDesc()),
			zap.Duration("lastMerge", p.lastMergeTime),
			zap.Int("tombstone", len(p.tombstoneStats)),
		}
		for lv := range p.leveledObjects {
			if len(p.leveledObjects[lv]) > 0 {
				fields = append(fields,
					zap.Int(fmt.Sprintf("lv%d", lv), len(p.leveledObjects[lv])),
				)
			}
		}
		logutil.Info("MergeExecutorEvent-GatherStats", fields...)
	}
	if trigger.l0 != nil {
		p.gatherL0Tasks(ctx, trigger.l0, rc)
	}
	if trigger.ln != nil {
		p.gatherLnTasks(ctx, trigger.ln, trigger.startlv, trigger.endlv, rc)
	}
	if trigger.tomb != nil {
		p.gatherTombstoneTasks(ctx, trigger.tomb, rc)
	}
	if len(trigger.assigns) > 0 {
		p.revisedResults = append(p.revisedResults,
			controlTaskMemInPlace(resolveNamedObjectTasks(p.table, trigger.assigns),
				rc, 1, p.table.GetBlockMaxRows())...)
	}
	return p.revisedResults
}

func sumOsize(objs []*objectio.ObjectStats) int {
	sum := 0
	for _, obj := range objs {
		sum += int(obj.OriginSize())
	}
	return sum
}

// The inspect command carries object names without row or size metadata. Use
// the current visible catalog statistics before estimating a named merge.
// An object that disappeared before scheduling cannot be admitted safely.
func resolveNamedObjectTasks(table catalog.MergeTable, tasks []mergeTask) []mergeTask {
	var wanted map[objectio.ObjectId]*objectio.ObjectStats
	hasNil := false
	for _, task := range tasks {
		if !task.resolveNamedObjects {
			continue
		}
		for _, obj := range task.objs {
			if obj == nil {
				hasNil = true
			} else if obj.Rows() == 0 {
				if wanted == nil {
					wanted = make(map[objectio.ObjectId]*objectio.ObjectStats)
				}
				wanted[*obj.ObjectName().ObjectId()] = nil
			}
		}
	}
	if len(wanted) == 0 && !hasNil {
		return tasks
	}
	remaining := len(wanted)
	if remaining > 0 {
		for item := range table.IterDataItem() {
			if stat := item.GetObjectStats(); stat != nil {
				id := *stat.ObjectName().ObjectId()
				if existing, ok := wanted[id]; ok && existing == nil {
					wanted[id] = stat
					remaining--
					if remaining == 0 {
						break
					}
				}
			}
		}
	}
	return slices.DeleteFunc(tasks, func(task mergeTask) bool {
		if !task.resolveNamedObjects {
			return false
		}
		for i, obj := range task.objs {
			if obj == nil {
				return true
			}
			if obj.Rows() != 0 {
				continue
			}
			stat := wanted[*obj.ObjectName().ObjectId()]
			if stat == nil || stat.Rows() == 0 {
				logutil.Warn("MergeExecutorEvent-NamedObjectUnavailable",
					zap.String("table", table.GetNameDesc()),
					zap.String("object", obj.ObjectName().String()))
				return true
			}
			task.objs[i] = stat
		}
		return false
	})
}

func controlTaskMemInPlace(
	tasks []mergeTask,
	rc rscthrottler.RSCThrottler,
	deleteLessThan int,
	blockRows uint32,
) []mergeTask {

	if len(tasks) == 0 {
		return tasks
	}
	for i := range tasks {
		task := &tasks[i]
		original := len(task.objs)
		estSize := mergesort.EstimateMergeSizeWithBlockRows(IterStats(task.objs), blockRows)
		// An inspect request names an exact set of objects. Keep it intact so
		// admission can defer the entire task when headroom is insufficient.
		for ; !task.resolveNamedObjects && !resourceAvailable(int64(estSize), rc) && len(task.objs) > 1; estSize = mergesort.EstimateMergeSizeWithBlockRows(IterStats(task.objs), blockRows) {
			task.objs = task.objs[:len(task.objs)/2]
		}
		if original-len(task.objs) > 0 {
			task.note = task.note + fmt.Sprintf("(reduce %d)", original-len(task.objs))
		}

		task.oSize = sumOsize(task.objs)
		task.eSize = estSize
	}
	tasks = slices.DeleteFunc(tasks, func(task mergeTask) bool {
		return len(task.objs) < deleteLessThan
	})
	return tasks
}
