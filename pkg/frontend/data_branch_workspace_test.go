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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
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
}

func (w *branchGuardTestChecker) HasUncommittedTableWrites(account uint32, db, table uint64) bool {
	key := branchGuardTestKey{account, db, table}
	w.probes = append(w.probes, key)
	return w.dirty[key]
}

type branchGuardTestTxn struct {
	client.TxnOperator
	ws client.Workspace
}

func (op *branchGuardTestTxn) GetWorkspace() client.Workspace { return op.ws }

type branchGuardTestRel struct {
	engine.Relation
	db, table uint64
}

func (r *branchGuardTestRel) GetDBID(context.Context) uint64    { return r.db }
func (r *branchGuardTestRel) GetTableID(context.Context) uint64 { return r.table }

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
		{name: "missing-account", option: OPTION_BEGIN, ctx: t.Context(), op: &branchGuardTestTxn{ws: &branchGuardTestChecker{}}, want: "account"},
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
						t.Run(fmt.Sprintf("%d/%d/%d/%d/%d", option, account, tIdx, bIdx, mask), func(t *testing.T) {
							// Equal table IDs in different physical databases must not alias.
							tar, base := branchGuardTestKey{account, 11, 21}, branchGuardTestKey{account, 12, 21}
							dirty := map[branchGuardTestKey]bool{
								tar: mask&1 != 0, base: mask&2 != 0,
								{account + 1, 11, 21}: true, {account, 12, 22}: true,
							}
							w := &branchGuardTestChecker{dirty: dirty}
							ses := &Session{}
							ses.txnHandler = &TxnHandler{optionBits: option, txnOp: &branchGuardTestTxn{ws: w}}
							tables := tableStuff{
								tarRel:  &branchGuardTestRel{db: tar.db, table: tar.table},
								baseRel: &branchGuardTestRel{db: base.db, table: base.table},
								tarSnap: tSnap, baseSnap: bSnap,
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
