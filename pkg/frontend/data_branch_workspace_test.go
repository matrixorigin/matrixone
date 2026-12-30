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

package frontend

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type branchGuardTestWorkspace struct {
	client.Workspace
	readonly bool
}

func (w *branchGuardTestWorkspace) Readonly() bool { return w.readonly }

type branchGuardTestKey struct {
	account   uint32
	db, table uint64
}

type branchGuardTestChecker struct {
	branchGuardTestWorkspace
	dirty  map[branchGuardTestKey]bool
	probes []branchGuardTestKey
	calls  int
}

func (w *branchGuardTestChecker) HasUncommittedTableWrites(account uint32, db uint64, tables ...uint64) bool {
	w.calls++
	for _, table := range tables {
		key := branchGuardTestKey{account, db, table}
		w.probes = append(w.probes, key)
		if w.dirty[key] {
			return true
		}
	}
	return false
}

type branchGuardTestTxn struct {
	client.TxnOperator
	ws client.Workspace
}

func (op *branchGuardTestTxn) GetWorkspace() client.Workspace { return op.ws }

type branchGuardTestRel struct {
	engine.Relation
	db, table uint64
	t         *testing.T
	account   uint32
}

func (r *branchGuardTestRel) GetDBID(ctx context.Context) uint64 {
	account, err := defines.GetAccountId(ctx)
	require.NoError(r.t, err)
	require.Equal(r.t, r.account, account)
	return r.db
}
func (r *branchGuardTestRel) GetTableID(ctx context.Context) uint64 {
	account, err := defines.GetAccountId(ctx)
	require.NoError(r.t, err)
	require.Equal(r.t, r.account, account)
	return r.table
}

func TestRejectDataBranchUncommittedOperandWrites(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 7)
	pinned := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}}
	for _, tc := range []struct {
		name   string
		option uint32
		op     client.TxnOperator
		ctx    context.Context
		tables tableStuff
		want   string
	}{
		{name: "autocommit", ctx: t.Context()},
		{name: "no-operator", option: OPTION_BEGIN, ctx: t.Context()},
		{name: "no-workspace", option: OPTION_BEGIN, ctx: t.Context(), op: &branchGuardTestTxn{}},
		{name: "readonly", option: OPTION_NOT_AUTOCOMMIT, ctx: t.Context(), op: &branchGuardTestTxn{ws: &branchGuardTestWorkspace{readonly: true}}},
		{name: "unsupported-current", option: OPTION_BEGIN, ctx: ctx, op: &branchGuardTestTxn{ws: &branchGuardTestWorkspace{}}, want: "cannot verify"},
		{name: "unsupported-after-history", option: OPTION_BEGIN, ctx: ctx, op: &branchGuardTestTxn{ws: &branchGuardTestWorkspace{}}, tables: tableStuff{tarSnap: pinned}, want: "cannot verify"},
		{name: "unsupported-all-history", option: OPTION_BEGIN, ctx: ctx, op: &branchGuardTestTxn{ws: &branchGuardTestWorkspace{}}, tables: tableStuff{tarSnap: pinned, baseSnap: pinned}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := &Session{}
			ses.txnHandler = &TxnHandler{optionBits: tc.option, txnOp: tc.op}
			err := rejectDataBranchUncommittedOperandWrites(tc.ctx, ses, tc.tables)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
	snapshots := []*plan.Snapshot{nil, {}, pinned}
	for _, option := range []uint32{OPTION_BEGIN, OPTION_NOT_AUTOCOMMIT} {
		for _, account := range []uint32{7, 8} {
			for tIdx, tSnap := range snapshots {
				for bIdx, bSnap := range snapshots {
					for mask := 0; mask < 4; mask++ {
						for _, routed := range []bool{false, true} {
							t.Run(fmt.Sprintf("%d/%d/%d/%d/%d/%t", option, account, tIdx, bIdx, mask, routed), func(t *testing.T) {
								// Equal table IDs across databases or physical owners must not alias.
								tar, base := branchGuardTestKey{account, 11, 21}, branchGuardTestKey{account, 12, 21}
								var baseOperand *branchOperand
								if routed {
									base = branchGuardTestKey{account + 1, 11, 21}
									baseOperand = &branchOperand{physAccount: base.account, ctx: defines.AttachAccountId(t.Context(), base.account)}
								}
								dirty := map[branchGuardTestKey]bool{
									tar: mask&1 != 0, base: mask&2 != 0,
									{account + 2, 11, 21}: true, {account, 12, 22}: true,
								}
								w := &branchGuardTestChecker{dirty: dirty}
								ses := &Session{}
								ses.txnHandler = &TxnHandler{optionBits: option, txnOp: &branchGuardTestTxn{ws: w}}
								ses.SetAccountId(account)
								tables := tableStuff{
									baseOperand: baseOperand,
									tarRel:      &branchGuardTestRel{db: tar.db, table: tar.table, t: t, account: tar.account},
									baseRel:     &branchGuardTestRel{db: base.db, table: base.table, t: t, account: base.account},
									tarSnap:     tSnap, baseSnap: bSnap,
								}
								err := rejectDataBranchUncommittedOperandWrites(defines.AttachAccountId(t.Context(), account), ses, tables)
								wantDirty := (tIdx < 2 && mask&1 != 0) || (bIdx < 2 && mask&2 != 0)
								if wantDirty {
									require.ErrorContains(t, err, "uncommitted writes")
								} else {
									require.NoError(t, err)
								}
								var wantProbes []branchGuardTestKey
								if tIdx < 2 {
									wantProbes = append(wantProbes, tar)
								}
								if bIdx < 2 && !(tIdx < 2 && mask&1 != 0) {
									wantProbes = append(wantProbes, base)
								}
								require.Equal(t, wantProbes, w.probes)
							})
						}
					}
				}
			}
		}
	}
}

func (r *branchGuardTestRel) GetTableDef(context.Context) *plan.TableDef { return &plan.TableDef{} }

type branchGuardNoResolverTestRel struct {
	branchGuardTestRel
	def *plan.TableDef
}

func (r *branchGuardNoResolverTestRel) GetTableDef(context.Context) *plan.TableDef { return r.def }

func TestDataBranchNoMembershipProvider(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 7)
	for _, tc := range []struct {
		name string
		def  *plan.TableDef
		want bool
	}{
		{name: "known ordinary", def: &plan.TableDef{}, want: true},
		{name: "unknown schema"},
		{name: "partition feature flag", def: &plan.TableDef{FeatureFlag: features.Partitioned}},
		{name: "legacy partition metadata", def: &plan.TableDef{Partition: &plan.Partition{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &branchGuardNoResolverTestRel{branchGuardTestRel: branchGuardTestRel{db: 11, table: 21, t: t, account: 7}, def: tc.def}
			ids, err := dataBranchPhysicalWriteTableIDs(ctx, r)
			if tc.want {
				require.NoError(t, err)
				require.Equal(t, []uint64{21}, ids)
			} else {
				require.ErrorContains(t, err, "cannot verify current partitioned table membership")
				require.Nil(t, ids)
			}
		})
	}
}

type branchGuardPhysicalTestRel struct {
	branchGuardTestRel
	ids   []uint64
	err   error
	calls int
}

func (r *branchGuardPhysicalTestRel) GetPhysicalWriteTableIDs(context.Context) ([]uint64, error) {
	r.calls++
	return r.ids, r.err
}

func TestRejectDataBranchPhysicalMemberWrites(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 7)
	pinned := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}}
	broken := errors.New("membership resolver failed")
	for _, tc := range []struct {
		name     string
		ids      []uint64
		dirty    branchGuardTestKey
		snapshot *plan.Snapshot
		err      error
		want     string
		calls    int
	}{
		{name: "root dirty", ids: []uint64{21, 22, 23}, dirty: branchGuardTestKey{7, 11, 21}, want: "uncommitted writes", calls: 1},
		{name: "first child dirty", ids: []uint64{21, 22, 23}, dirty: branchGuardTestKey{7, 11, 22}, want: "uncommitted writes", calls: 1},
		{name: "last child dirty", ids: []uint64{21, 22, 23}, dirty: branchGuardTestKey{7, 11, 23}, want: "uncommitted writes", calls: 1},
		{name: "unrelated child", ids: []uint64{21, 22, 23}, dirty: branchGuardTestKey{7, 11, 24}, calls: 2},
		{name: "same id other database", ids: []uint64{21, 22, 23}, dirty: branchGuardTestKey{7, 12, 22}, calls: 2},
		{name: "same id other account", ids: []uint64{21, 22, 23}, dirty: branchGuardTestKey{8, 11, 22}, calls: 2},
		{name: "pinned dirty child", ids: []uint64{21, 22, 23}, dirty: branchGuardTestKey{7, 11, 22}, snapshot: pinned, calls: 1},
		{name: "missing member metadata", err: broken, want: "membership resolver failed"},
		{name: "empty current membership", want: "no tables"},
		{name: "invalid child identity", ids: []uint64{21, 0}, want: "missing table identity"},
		{name: "pinned failed resolver skipped", snapshot: pinned, err: broken, calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &branchGuardTestChecker{dirty: map[branchGuardTestKey]bool{tc.dirty: true}}
			ses := &Session{}
			ses.txnHandler = &TxnHandler{optionBits: OPTION_BEGIN, txnOp: &branchGuardTestTxn{ws: w}}
			ses.SetAccountId(7)
			r := &branchGuardPhysicalTestRel{branchGuardTestRel: branchGuardTestRel{db: 11, table: 21, t: t, account: 7}, ids: tc.ids, err: tc.err}
			tables := tableStuff{tarRel: r, baseRel: &branchGuardTestRel{db: 12, table: 25, t: t, account: 7}, tarSnap: tc.snapshot}
			err := rejectDataBranchUncommittedOperandWrites(ctx, ses, tables)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
			require.Equal(t, tc.calls, w.calls)
			if tc.snapshot != nil {
				require.Zero(t, r.calls)
			} else {
				require.Equal(t, 1, r.calls)
			}
		})
	}
}
