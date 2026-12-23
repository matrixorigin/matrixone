// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package incrservice

import (
	"context"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/stretchr/testify/require"
)

// The memory store models transaction durability. This workspace additionally
// checkpoints the durable rows at statement boundaries, like disttae.
type statementTestWorkspace struct {
	client.Workspace
	mu   sync.Mutex
	keys map[any]struct{}
	undo []func()
}

func (w *statementTestWorkspace) RegisterStatementRollback(key any, capture func() func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.keys == nil {
		w.keys = make(map[any]struct{})
	}
	if _, exists := w.keys[key]; !exists {
		w.keys[key] = struct{}{}
		w.undo = append(w.undo, capture())
	}
}

func (w *statementTestWorkspace) nextStatement() {
	w.keys = nil
	w.undo = nil
}

type statementTestTxn struct {
	client.TxnOperator
	workspace *statementTestWorkspace
}

func (op *statementTestTxn) GetWorkspace() client.Workspace { return op.workspace }

func (op *statementTestTxn) RequireAutoIncrEpochFenceCommit() {
	client.RequireAutoIncrEpochFenceCommit(op.TxnOperator)
}

func (op *statementTestTxn) checkpoint(store *memStore) func() {
	op.workspace.nextStatement()
	key := string(op.Txn().ID)
	store.Lock()
	before := maps.Clone(store.uncommitted[key])
	for id, cols := range before {
		before[id] = slices.Clone(cols)
	}
	store.Unlock()
	return func() {
		store.Lock()
		if m := store.uncommitted[key]; m != nil {
			clear(m)
			maps.Copy(m, before)
		}
		store.Unlock()
		for _, undo := range slices.Backward(op.workspace.undo) {
			if undo != nil {
				undo()
			}
		}
		op.workspace.nextStatement()
	}
}

func TestR4StatementRollbackRename(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, path := range []string{"case-only", "committed", "creator", "private", "reset"} {
			t.Run(path, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore().(*memStore)
				s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
				defer s.Close()
				raw, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer raw.Rollback(ctx)
				op := &statementTestTxn{raw, &statementTestWorkspace{}}
				var epoch uint32
				name := "id"
				cols := []AutoColumn{{ColName: name, Step: 1}}
				if path == "creator" {
					require.NoError(t, s.Create(ctx, 0, cols, op))
				} else {
					require.NoError(t, store.Create(ctx, 0, cols, nil))
					reviewInsertID[int64](t, ctx, s, nil, epoch, types.T_int64)
				}
				op.workspace.nextStatement()
				switch path {
				case "private":
					require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 0, name, "a", 0, op))
					name, epoch = "a", 1
				case "reset":
					require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, name, 49, op))
					require.NoError(t, s.CommitOffsetReset(ctx, 0, op))
					epoch = 1
				}
				op.workspace.nextStatement()
				last := reviewInsertID[int64](t, ctx, s, op, epoch, types.T_int64)
				rollback := op.checkpoint(store)
				failedName := "failed"
				if path == "case-only" {
					failedName = "ID"
				}
				require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, epoch, epoch+1, op), 0, name, failedName, 0, op))
				if path == "reset" || path == "creator" {
					require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, epoch+2, op), 0, failedName, 99, op))
					require.NoError(t, s.CommitOffsetReset(ctx, 0, op))
				}
				rollback()
				if path == "case-only" || path == "committed" {
					// Commit immediately, without a subsequent private
					// build that could incidentally mask the staged epoch.
					require.NoError(t, raw.Commit(ctx))
					require.Equal(t, epoch, s.getTableCache(0).epoch())
					require.Equal(t, last+1, reviewInsertID[int64](t, ctx, s, nil, epoch, types.T_int64))
					return
				}
				view := WithAutoIncrementEpoch(ctx, epoch, op)
				next, err := s.CurrentValue(view, 0, name)
				require.NoError(t, err)
				require.Equal(t, last+1, next)
				next, err = s.CurrentValueByIndex(view, 0, 0)
				require.NoError(t, err)
				require.Equal(t, last+1, next)
				require.Equal(t, last+1, reviewInsertID[int64](t, ctx, s, op, epoch, types.T_int64))
				op.workspace.nextStatement()
				require.NoError(t, raw.Commit(ctx))
				require.Equal(t, epoch, s.getTableCache(0).epoch())
				require.Equal(t, last+2, reviewInsertID[int64](t, ctx, s, nil, epoch, types.T_int64))
			})
		}
		t.Run("close-during-rollback", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
			defer cancel()
			store := NewMemStore().(*memStore)
			s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
			defer s.Close()
			require.NoError(t, store.Create(ctx, 0, []AutoColumn{{ColName: "id", Step: 1}}, nil))
			raw, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer raw.Rollback(ctx)
			op := &statementTestTxn{raw, &statementTestWorkspace{}}
			require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, 1, op), 0, "id", 49, op))
			op.workspace.nextStatement()
			require.Equal(t, uint64(50), reviewInsertID[int64](t, ctx, s, op, 1, types.T_int64))
			rollback := op.checkpoint(store)
			require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 1, 2, op), 0, "id", "new_id", 0, op))
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Go(func() { <-start; rollback() })
			wg.Go(func() { <-start; s.Close() })
			close(start)
			wg.Wait()
			require.NoError(t, raw.Commit(ctx))
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Empty(t, s.mu.privateCallbacks)
			require.Empty(t, s.mu.renameStates)
			require.Empty(t, s.mu.coldBuilds)
		})
		t.Run("legacy-displacement", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
			defer cancel()
			store := NewMemStore().(*memStore)
			s := NewIncrService("", store, Config{CountPerAllocate: 10}).(*service)
			defer s.Close()
			require.NoError(t, store.Create(ctx, 0, []AutoColumn{
				{ColName: "id", catalogName: "a", ColIndex: 0, Offset: 100, Step: 1},
				{ColName: "b", ColIndex: 1, Offset: 500, Step: 1},
			}, nil))
			raw, err := tc.New(ctx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer raw.Rollback(ctx)
			op := &statementTestTxn{raw, &statementTestWorkspace{}}
			rollback := op.checkpoint(store)
			require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 0, "b", "id", 1, op))
			rollback()
			require.NoError(t, raw.Commit(ctx))
			cols, err := store.GetColumns(ctx, 0, nil)
			require.NoError(t, err)
			require.Equal(t, "id", cols[0].ColName)
			require.Equal(t, "b", cols[1].ColName)
			ids, err := r4InsertPair(ctx, s, nil, 0, 1, false, types.T_int64)
			require.NoError(t, err)
			require.Equal(t, []int64{101}, ids)
			next, err := s.CurrentValueByIndex(WithAutoIncrementEpoch(ctx, 0, nil), 0, 1)
			require.NoError(t, err)
			require.Equal(t, uint64(501), next) // explicit value 1 did not consume b's range
		})
	})
}

func r4InsertPair(ctx context.Context, s *service, op client.TxnOperator, epoch uint32, rows int, autoSecond bool, typ types.T) ([]int64, error) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	a, b := vector.NewVec(types.T_int64.ToType()), vector.NewVec(typ.ToType())
	defer a.Free(mp)
	defer b.Free(mp)
	for i := 0; i < rows; i++ {
		if err := vector.AppendFixed[int64](a, 0, true, mp); err != nil {
			return nil, err
		}
		if typ == types.T_int8 {
			if err := vector.AppendFixed[int8](b, 1, autoSecond, mp); err != nil {
				return nil, err
			}
		} else {
			if err := vector.AppendFixed[int64](b, 1, autoSecond, mp); err != nil {
				return nil, err
			}
		}
	}
	_, err := s.InsertValues(ctx, 0, epoch, op, []*vector.Vector{a, b}, rows, 0)
	if err != nil {
		return nil, err
	}
	return slices.Clone(vector.MustFixedColWithTypeCheck[int64](a)), nil
}

func TestR4StatementRollbackPrivateGrants(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, path := range []string{"creator", "rename", "reset"} {
			for _, scenario := range []struct {
				name            string
				overflow, prior bool
			}{
				{"overflow-first", true, false},
				{"overflow-refill", true, true},
				{"downstream-first", false, false},
				{"downstream-refill", false, true},
			} {
				t.Run(path+"/"+scenario.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
					defer cancel()
					store := NewMemStore().(*memStore)
					s := NewIncrService("", store, Config{CountPerAllocate: 4}).(*service)
					defer s.Close()
					cold := NewIncrService("", store, Config{CountPerAllocate: 4}).(*service)
					defer cold.Close()
					raw, err := tc.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer raw.Rollback(ctx)
					op := &statementTestTxn{raw, &statementTestWorkspace{}}
					cols := []AutoColumn{{ColName: "id", Step: 1}, {ColName: "b", ColIndex: 1, Step: 1, Offset: 127, onDemand: true}}
					var epoch uint32
					if path == "creator" {
						require.NoError(t, s.Create(ctx, 0, cols, op))
					} else {
						require.NoError(t, store.Create(ctx, 0, cols, nil))
						epoch = 1
						if path == "rename" {
							require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, epoch, op), 0, "id", "ID", 0, op))
						} else {
							require.NoError(t, s.SetOffset(WithAutoIncrementEpoch(ctx, epoch, op), 0, "id", 49, op))
						}
					}
					op.workspace.nextStatement()
					next := int64(1)
					if path == "reset" {
						next = 50
					}
					// Exercise both the first lazy grant and a refill
					// after an earlier successful statement.
					if scenario.prior {
						earlier, err := r4InsertPair(ctx, s, op, epoch, 1, false, types.T_int8)
						require.NoError(t, err)
						require.Equal(t, next, earlier[0])
						next++
					}
					before, err := store.GetColumns(ctx, 0, op)
					require.NoError(t, err)
					rollback := op.checkpoint(store)
					if scenario.overflow {
						_, err = r4InsertPair(ctx, s, op, epoch, 5, true, types.T_int8)
						require.Error(t, err)
					} else {
						// Two operators in the same statement must share
						// its one pre-mutation checkpoint.
						var wg sync.WaitGroup
						errs := make(chan error, 2)
						for range 2 {
							wg.Go(func() {
								_, err := r4InsertPair(ctx, s, op, epoch, 5, false, types.T_int8)
								errs <- err
							})
						}
						wg.Wait()
						close(errs)
						for err := range errs {
							require.NoError(t, err)
						}
					}
					during, err := store.GetColumns(ctx, 0, op)
					require.NoError(t, err)
					require.Greater(t, during[0].Offset, before[0].Offset)
					rollback()
					require.NoError(t, raw.Commit(ctx))
					durable, err := store.GetColumns(ctx, 0, nil)
					require.NoError(t, err)
					require.Equal(t, before, durable)
					warmIDs, err := r4InsertPair(ctx, s, nil, epoch, 1, false, types.T_int8)
					require.NoError(t, err)
					require.Equal(t, next, warmIDs[0])
					coldIDs, err := r4InsertPair(ctx, cold, nil, epoch, 2, false, types.T_int8)
					require.NoError(t, err)
					require.Greater(t, coldIDs[0], max(warmIDs[0], int64(before[0].Offset)))
					require.Greater(t, coldIDs[1], coldIDs[0])
				})
			}
		}
	})
}

func TestR5StatementRollbackReloadCreator(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, scenario := range []string{"before-capture", "after-capture", "after-capture-replacement"} {
			for _, ending := range []string{"commit", "rollback", "close"} {
				t.Run(scenario+"/"+ending, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
					defer cancel()
					store := NewMemStore().(*memStore)
					s := NewIncrService("", store, Config{CountPerAllocate: 4}).(*service)
					defer s.Close()
					raw, err := tc.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer raw.Rollback(ctx)
					op := &statementTestTxn{raw, &statementTestWorkspace{}}
					cols := []AutoColumn{{ColName: "id", Step: 1}, {ColName: "b", ColIndex: 1, Step: 1}}
					require.NoError(t, s.Create(ctx, 0, cols, op))
					original := s.getTableCache(0)
					require.NotNil(t, original)

					undo := op.checkpoint(store)
					if scenario != "before-capture" {
						_, err := r4InsertPair(ctx, s, op, 0, 1, false, types.T_int64)
						require.NoError(t, err)
					}
					require.NoError(t, s.Reload(ctx, 0))
					require.Nil(t, s.getTableCache(0))
					_, err = r4InsertPair(ctx, s, op, 0, 1, false, types.T_int64)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)

					var replacement incrTableCache
					if scenario == "after-capture-replacement" {
						require.NoError(t, s.RenameColumn(WithAutoIncrementRenameEpoch(ctx, 0, 1, op), 0, "id", "renamed", 0, op))
						replacement = s.getTableCache(0)
						require.NotNil(t, replacement)
					}
					undo()
					// The creator remains registered, but Reload must leave the
					// table cache absent even when the statement is undone.
					s.mu.Lock()
					_, present := s.mu.tables[0]
					owner := s.mu.creators[0]
					s.mu.Unlock()
					require.Equal(t, string(raw.Txn().ID), owner)
					require.False(t, present, "statement undo reinstalled a reloaded cache or stored a nil entry")
					if replacement != nil {
						require.True(t, replacement.(*tableCache).lifecycle.retired)
					}
					require.True(t, original.(*tableCache).lifecycle.retired)
					switch ending {
					case "commit":
						require.NoError(t, raw.Commit(ctx))
					case "rollback":
						require.NoError(t, raw.Rollback(ctx))
					case "close":
						s.Close()
					}
					s.mu.Lock()
					defer s.mu.Unlock()
					require.NotContains(t, s.mu.tables, uint64(0))
					for _, cache := range s.mu.tables {
						require.NotNil(t, cache)
					}
				})
			}
		}
	})
}

func TestR5StatementRollbackListBoundaries(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		for _, scenario := range []string{"rollback-empty", "rollback-prefix", "commit-prefix"} {
			t.Run(scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 10*time.Second)
				defer cancel()
				store := NewMemStore().(*memStore)
				s := NewIncrService("", store, Config{CountPerAllocate: 4}).(*service)
				defer s.Close()
				raw, err := tc.New(ctx, timestamp.Timestamp{})
				require.NoError(t, err)
				defer raw.Rollback(ctx)
				op := &statementTestTxn{raw, &statementTestWorkspace{}}
				key := string(raw.Txn().ID)
				cols := []AutoColumn{{ColName: "id", Step: 1}}
				var priorCreates []uint64
				var priorDeletes []deleteCtx
				if scenario != "rollback-empty" {
					priorCreates = []uint64{0, 201}
					for _, id := range priorCreates {
						require.NoError(t, s.Create(ctx, id, cols, op))
					}
					// A prior CREATE + DROP, with an additional deletion
					// repeated in the next statement.
					for _, id := range []uint64{201, 1} {
						require.NoError(t, s.Delete(ctx, id, op))
						priorDeletes = append(priorDeletes, deleteCtx{tableID: id, accountID: catalog.System_Account})
					}
				}

				undo := op.checkpoint(store)
				// One replacement is dropped in this statement, the other is
				// kept. The 200 deletions include prior and new creator IDs.
				for _, id := range []uint64{99, 200} {
					require.NoError(t, s.Create(ctx, id, cols, op))
				}
				wantCreates := append(slices.Clone(priorCreates), 99, 200)
				wantDeletes := slices.Clone(priorDeletes)
				for id := uint64(0); id < 200; id++ {
					require.NoError(t, s.Delete(ctx, id, op))
					wantDeletes = append(wantDeletes, deleteCtx{tableID: id, accountID: catalog.System_Account})
				}
				checkLists := func(creates []uint64, deletes []deleteCtx) {
					t.Helper()
					s.mu.Lock()
					defer s.mu.Unlock()
					require.Equal(t, creates, s.mu.creates[key])
					require.Equal(t, deletes, s.mu.deletes[key])
					if len(creates) == 0 {
						require.NotContains(t, s.mu.creates, key)
					}
					if len(deletes) == 0 {
						require.NotContains(t, s.mu.deletes, key)
					}
				}
				checkLists(wantCreates, wantDeletes)

				// A single list checkpoint plus one checkpoint per touched
				// table (0..199 and the additional creator 200).
				require.Len(t, op.workspace.keys, 202)
				require.Contains(t, op.workspace.keys, statementListsKey{s, key})

				if scenario != "commit-prefix" {
					undo()
					checkLists(priorCreates, priorDeletes)
					require.Nil(t, s.getTableCache(99))
					require.Nil(t, s.getTableCache(200))
					for _, id := range priorCreates {
						require.NotNil(t, s.getTableCache(id))
					}
					if scenario == "rollback-prefix" {
						// Earlier CREATE + DROP still commits, while the
						// surviving earlier creator remains available.
						require.NoError(t, raw.Commit(ctx))
						require.NotNil(t, s.getTableCache(0))
						require.Nil(t, s.getTableCache(201))
					} else {
						require.NoError(t, raw.Rollback(ctx))
					}
				} else {
					op.workspace.nextStatement()
					checkLists(wantCreates, wantDeletes)
					require.NoError(t, raw.Commit(ctx))
					require.Nil(t, s.getTableCache(0))
					require.Nil(t, s.getTableCache(99))
					require.Nil(t, s.getTableCache(201))
					require.NotNil(t, s.getTableCache(200))
				}
				checkLists(nil, nil)
				s.mu.Lock()
				defer s.mu.Unlock()
				require.Empty(t, s.mu.creators)
				require.Empty(t, s.mu.creatorReady)
				require.Empty(t, s.mu.creatorReloads)
			})
		}
	})
}
