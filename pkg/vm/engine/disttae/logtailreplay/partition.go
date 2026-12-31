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

package logtailreplay

import (
	"context"
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
)

// a partition corresponds to a dn
type Partition struct {
	//lock is used to protect pointer of PartitionState from concurrent mutation
	lock  chan struct{}
	state atomic.Pointer[PartitionState]

	// assuming checkpoints will be consumed once
	checkpointConsumed atomic.Bool

	TableInfo   TableInfo
	TableInfoOK bool
}

type TableInfo struct {
	ID            uint64
	Name          string
	PrimarySeqnum int
}

// TruncateInfo contains information about a truncate operation
type TruncateInfo struct {
	ID        uint64
	Name      string
	PrevState string
	NewState  string
	Duration  time.Duration
	NewStart  string
}

// MarshalLogArray writes one row in the column order recorded by the GC batch.
func (t *TruncateInfo) MarshalLogArray(enc zapcore.ArrayEncoder) error {
	enc.AppendUint64(t.ID)
	enc.AppendString(t.Name)
	enc.AppendString(t.PrevState)
	enc.AppendString(t.NewState)
	enc.AppendInt64(int64(t.Duration))
	enc.AppendString(t.NewStart)
	return nil
}

func (t *TruncateInfo) String() string {
	return fmt.Sprintf("[id=%d,name=%s,prev-state=%s,new-state=%s,duration=%v,new-start=%s]",
		t.ID, t.Name, t.PrevState, t.NewState, t.Duration, t.NewStart)
}

// TruncateCollector collects truncate information for batch logging
type TruncateCollector struct {
	infos []TruncateInfo
	mu    sync.Mutex
}

// TruncateBatchSize bounds the number of partition records in one GC log entry.
const TruncateBatchSize = 100

// NewTruncateCollector creates a new TruncateCollector.
func NewTruncateCollector() *TruncateCollector {
	return &TruncateCollector{
		infos: make([]TruncateInfo, 0, TruncateBatchSize),
	}
}

// Add adds a truncate info to the collector
func (c *TruncateCollector) Add(info TruncateInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.infos = append(c.infos, info)
}

// GetAll returns all collected truncate infos
func (c *TruncateCollector) GetAll() []TruncateInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.infos
}

func (c *TruncateCollector) MarshalLogArray(enc zapcore.ArrayEncoder) error {
	infos := c.GetAll()
	for i := range infos {
		if err := enc.AppendArray(&infos[i]); err != nil {
			return err
		}
	}
	return nil
}

func NewPartition(
	service string,
	cache *cache.CatalogCache,
	accId uint64,
	dbId uint64,
	tblId uint64,
	prefetchConfig []*regexp.Regexp,
) *Partition {

	lock := make(chan struct{}, 1)
	lock <- struct{}{}
	ret := &Partition{
		lock: lock,
	}

	prefetch := false
	if cache != nil && len(prefetchConfig) > 0 {
		if item := cache.GetTableById(uint32(accId), dbId, tblId); item != nil {
			name := fmt.Sprintf("%v.%v", item.DatabaseName, item.Name)
			for i := range prefetchConfig {
				if prefetchConfig[i].MatchString(name) {
					prefetch = true
					break
				}
			}
		}
	}

	ret.state.Store(NewPartitionState(service, false, tblId, prefetch))
	return ret
}

func (p *Partition) Snapshot() *PartitionState {
	return p.state.Load()
}

func (*Partition) CheckPoint(ctx context.Context, ts timestamp.Timestamp) error {
	panic("unimplemented")
}

func (p *Partition) MutateState() (*PartitionState, func()) {
	curState := p.state.Load()
	state := curState.Copy()
	return state, func() {
		if !p.state.CompareAndSwap(curState, state) {
			panic("concurrent mutation")
		}
	}
}

func (p *Partition) Lock(ctx context.Context) error {
	select {
	case <-p.lock:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Partition) Unlock() {
	p.lock <- struct{}{}
}

func (p *Partition) ConsumeSnapCkps(
	_ context.Context,
	ckps []*checkpoint.CheckpointEntry,
	fn func(ckp *checkpoint.CheckpointEntry, state *PartitionState) error,
) (
	err error,
) {
	if len(ckps) == 0 {
		return nil
	}
	//Notice that checkpoints must contain only one or zero global checkpoint
	//followed by zero or multi continuous incremental checkpoints.
	state := p.state.Load()
	start := types.MaxTs()
	end := types.TS{}
	for i, ckp := range ckps {
		if err = fn(ckp, state); err != nil {
			return
		}
		if ckp.GetType() == checkpoint.ET_Global ||
			(ckp.GetType() == checkpoint.ET_Compacted && i == 0) {
			ckpStart := ckp.GetStart()
			if ckpStart.IsEmpty() && ckp.GetType() == checkpoint.ET_Global {
				start = ckp.GetEnd()
			} else {
				start = ckp.GetStart()
				end = ckp.GetEnd()
			}
		}
		if ckp.GetType() == checkpoint.ET_Incremental ||
			(ckp.GetType() == checkpoint.ET_Compacted && i > 0) {
			ckpstart := ckp.GetStart()
			if ckpstart.LT(&start) {
				start = ckpstart
			}
			ckpend := ckp.GetEnd()
			if ckpend.GT(&end) {
				end = ckpend
			}
		}
	}
	if end.IsEmpty() {
		//only one global checkpoint.
		end = start
	}
	state.UpdateDuration(start, end)
	state.RecordContentChange(end)
	if !state.IsValid() {
		return moerr.NewInternalErrorNoCtx("invalid checkpoints duration")
	}
	return nil
}

// ConsumeCheckpoints load and consumes all checkpoints in the partition, if consumed, it will return immediately.
func (p *Partition) ConsumeCheckpoints(
	ctx context.Context,
	fn func(checkpoint string, state *PartitionState) error,
) (
	err error,
) {

	if p.checkpointConsumed.Load() {
		return nil
	}

	curState := p.state.Load()
	if len(curState.checkpoints) == 0 {
		return nil
	}

	lockErr := p.Lock(ctx)
	if lockErr != nil {
		return lockErr
	}
	defer p.Unlock()

	curState = p.state.Load()
	if len(curState.checkpoints) == 0 {
		return nil
	}

	state := curState.Copy()

	//consume checkpoints.
	if err := state.consumeCheckpoints(fn); err != nil {
		return err
	}
	state.RecordContentChange(state.appliedTo)

	if !p.state.CompareAndSwap(curState, state) {
		panic("concurrent mutation")
	}

	p.checkpointConsumed.Store(true)

	return
}

func (p *Partition) Truncate(
	ctx context.Context,
	ids [2]uint64,
	ts types.TS,
	collector *TruncateCollector,
) (err error) {
	if err = p.Lock(ctx); err != nil {
		return
	}
	defer p.Unlock()
	curState := p.state.Load()
	// Lazy replay applies older creations after the live logtail. Keep the
	// newer drops until replay succeeds, or a creation can revive an object.
	if len(curState.checkpoints) != 0 {
		return nil
	}

	// Keep publishing a new revision even when nothing expires. Truncation
	// copies only the indexes it changes. Other writers use a full Copy.
	state := *curState
	state.checkpoints = nil

	var inst time.Time
	if collector != nil {
		inst = time.Now()
	}
	state.truncate(ids, ts)
	state.RecordContentChange(ts)

	if !p.state.CompareAndSwap(curState, &state) {
		panic("concurrent mutation")
	}

	if collector != nil {
		collector.Add(TruncateInfo{
			ID:        ids[1],
			Name:      p.TableInfo.Name,
			PrevState: fmt.Sprintf("%p", curState),
			NewState:  fmt.Sprintf("%p", &state),
			Duration:  time.Since(inst),
			NewStart:  state.start.ToString(),
		})
	}

	return
}
