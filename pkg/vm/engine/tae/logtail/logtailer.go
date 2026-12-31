// Copyright 2021 Matrix Origin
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

package logtail

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
)

// Logtailer provides logtail for the specified table.
type Logtailer interface {
	// RangeLogtail returns logtail for all tables within the range (from, to].
	// NOTE: caller should keep time range monotonous, or there would be a checkpoint.
	RangeLogtail(
		ctx context.Context, from, to timestamp.Timestamp,
	) ([]logtail.TableLogtail, []func(), error)

	RegisterCallback(cb func(from, to timestamp.Timestamp, closeCB func(), tails ...logtail.TableLogtail) error)

	// TableLogtail returns the subscription delta (from, to]. If CkpLocation
	// is set, the result is self-contained: a complete checkpoint chain
	// covering the start of the phase and the commands after that chain.
	//
	// NOTE: If table not exist, logtail.TableLogtail shouldn't be a simple zero value.
	TableLogtail(
		ctx context.Context, table api.TableID, from, to timestamp.Timestamp,
	) (logtail.TableLogtail, func(), error)

	// Now is a time getter from TxnManager. Users of Logtailer should get a timestamp
	// from Now and use the timestamp to collect logtail, in that case, all txn prepared
	// before it are visible.
	Now() (timestamp.Timestamp, timestamp.Timestamp)

	// ReadBarrier returns an exact logtail frontier ordered after every
	// transaction that entered the TN logtail manager before the barrier.
	ReadBarrier(context.Context) (timestamp.Timestamp, error)
}

var _ Logtailer = (*LogtailerImpl)(nil)

type LogtailerImpl struct {
	ctx       context.Context
	ckpClient CheckpointClient
	mgr       *Manager
	c         *catalog.Catalog
}

func NewLogtailer(
	ctx context.Context,
	ckpClient CheckpointClient,
	mgr *Manager,
	c *catalog.Catalog) *LogtailerImpl {
	return &LogtailerImpl{
		ctx:       ctx,
		ckpClient: subscriptionCheckpoints{ckpClient},
		mgr:       mgr,
		c:         c,
	}
}

// A phase-two checkpoint can overlap phase one or replace its entire
// history with a new global checkpoint. Let the store choose one consistent
// chain before HandleSyncLogTailReq collects the remaining commands.
type subscriptionCheckpoints struct{ CheckpointClient }

func (c subscriptionCheckpoints) CollectCheckpointsInRange(
	ctx context.Context, from, to types.TS,
) (string, types.TS, error) {
	loc, through, err := c.CheckpointClient.CollectCheckpointsInRange(ctx, from, to)
	if err != nil || from.IsEmpty() || loc == "" {
		return loc, through, err
	}
	loc, through, err = c.CheckpointClient.CollectCheckpointsInRange(ctx, types.TS{}, to)
	// Do not discard the first phase if the new snapshot lost coverage.
	if err == nil && (loc == "" || through.LT(&from)) {
		return "", types.TS{}, moerr.NewInternalError(ctx, "subscription checkpoint no longer covers the phase boundary")
	}
	return loc, through, err
}

// Now is a time getter from TxnManager. Users of Logtailer should get a timestamp
// from Now and use the timestamp to collect logtail, in that case, all txn prepared
// before it are visible.
func (l *LogtailerImpl) Now() (timestamp.Timestamp, timestamp.Timestamp) {
	ts := l.mgr.nowClock() // now in logtail manager is the same with the one in TxnManager

	return ts.ToTimestamp(), timestamp.Timestamp{}
}

func (l *LogtailerImpl) ReadBarrier(ctx context.Context) (timestamp.Timestamp, error) {
	return l.mgr.ReadBarrier(ctx)
}

func (l *LogtailerImpl) TableReadTarget(table api.TableID) (timestamp.Timestamp, bool) {
	if l.mgr.tableReadTarget == nil {
		return timestamp.Timestamp{}, false
	}
	return l.mgr.tableReadTarget(table)
}

// TableLogtail returns logtail for the specified table.
// It boils down to calling `HandleSyncLogTailReq`
func (l *LogtailerImpl) TableLogtail(
	ctx context.Context, table api.TableID, from, to timestamp.Timestamp,
) (logtail.TableLogtail, func(), error) {
	// The previous phase already includes its waterline. Both checkpoint
	// and in-memory range readers take inclusive bounds.
	if !from.IsEmpty() {
		if from.Equal(to) {
			return logtail.TableLogtail{Table: &table, Ts: &to}, nil, nil
		}
		from = from.Next()
	}
	req := api.SyncLogTailReq{
		CnHave: &from,
		CnWant: &to,
		Table:  &table,
	}
	resp, closeCB, err := HandleSyncLogTailReq(ctx, l.ckpClient, l.mgr, l.c, req, true)
	ret := logtail.TableLogtail{}
	if err != nil {
		return ret, closeCB, err
	}
	ret.CkpLocation = resp.CkpLocation
	ret.Ts = &to
	ret.Table = &table
	ret.Commands = nonPointerEntryList(resp.Commands)
	return ret, closeCB, nil
}
func (l *LogtailerImpl) RegisterCallback(cb func(from, to timestamp.Timestamp, closeCB func(), tails ...logtail.TableLogtail) error) {
	l.mgr.RegisterCallback(cb)
}

// RangeLogtail returns logtail for all tables that are modified within the range (from, to].
// Check out all dirty tables in the time window and collect logtails for every table
func (l *LogtailerImpl) RangeLogtail(
	ctx context.Context, from, to timestamp.Timestamp,
) ([]logtail.TableLogtail, []func(), error) {
	return nil, nil, moerr.NewNYI(ctx, "RangeLogtail is deprecated")
}

// TODO: remvove this after push mode is stable
func nonPointerEntryList(src []*api.Entry) []api.Entry {
	es := make([]api.Entry, len(src))
	for i, e := range src {
		es[i] = *e
	}
	return es
}
