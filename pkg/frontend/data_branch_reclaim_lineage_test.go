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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func reclaimedLineageRows(rows ...databranchutils.DataBranchMetadata) []databranchutils.DataBranchMetadata {
	return rows
}

func reclaimedEndpoint(physID, logicalID uint64) dataBranchLineageEndpoint {
	return dataBranchLineageEndpoint{
		physID:     physID,
		logicalID:  logicalID,
		snapshotTS: types.BuildTS(100, 0),
	}
}

func reclaimedLineageRelation(ctrl *gomock.Controller, endpoint dataBranchLineageEndpoint) *mock_frontend.MockRelation {
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableID(gomock.Any()).Return(endpoint.physID).AnyTimes()
	rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{TblId: endpoint.physID, LogicalId: endpoint.logicalID}).AnyTimes()
	return rel
}

func newReclaimedLineageDecisionFixture(t *testing.T, tar, base dataBranchLineageEndpoint) (*Session, tableStuff) {
	t.Helper()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	t.Cleanup(ses.Close)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(100, 0).ToTimestamp()).AnyTimes()
	ses.txnHandler = &TxnHandler{txnOp: txnOp}
	return ses, tableStuff{tarRel: reclaimedLineageRelation(ctrl, tar), baseRel: reclaimedLineageRelation(ctrl, base)}
}

func runReclaimedLineageGate(
	t *testing.T,
	rows []databranchutils.DataBranchMetadata,
	tar, base dataBranchLineageEndpoint,
	tarAlias, baseAlias bool,
	history reclaimedLineageHistory,
) (uint64, uint64, bool, error) {
	t.Helper()
	dag := databranchutils.NewDAG(rows)
	return allowReclaimedLineage(
		context.Background(), nil, nil, dag, rows,
		tar, base, tarAlias, baseAlias, history,
	)
}

func TestAllowReclaimedLineagePositiveContracts(t *testing.T) {
	t.Run("issue 30854 merge and symmetric operations", func(t *testing.T) {
		rows := reclaimedLineageRows(
			databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			databranchutils.DataBranchMetadata{TableID: 31, PTableID: 30, Level: dataBranchLevel_Table},
		)
		history := reclaimedLineageHistory{
			readForkParents: func(_ context.Context, _ BackgroundExec, _ types.TS, ids []uint64) (map[uint64]uint64, error) {
				return map[uint64]uint64{ids[0]: ids[0]}, nil
			},
			creationTS: func(context.Context, FeSession, uint64, types.TS, types.TS, []byte, bool, bool) (types.TS, error) {
				return types.TS{}, nil
			},
		}
		for _, tc := range []struct {
			name string
			tar  dataBranchLineageEndpoint
			base dataBranchLineageEndpoint
		}{
			{"merge source branch into reclaimed target", reclaimedEndpoint(31, 31), reclaimedEndpoint(12, 10)},
			{"diff reclaimed target against source branch", reclaimedEndpoint(12, 10), reclaimedEndpoint(31, 31)},
			{"ordinary table as the other endpoint", reclaimedEndpoint(12, 10), reclaimedEndpoint(90, 90)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				dag := databranchutils.NewDAG(rows)
				tarID, tarAlias := dataBranchLineageTableID(context.Background(), dag, reclaimedLineageRelation(ctrl, tc.tar))
				baseID, baseAlias := dataBranchLineageTableID(context.Background(), dag, reclaimedLineageRelation(ctrl, tc.base))
				require.Equal(t, tc.tar.logicalID, tarID)
				require.Equal(t, tc.base.logicalID, baseID)
				require.True(t, tarAlias || baseAlias)
				gotTar, gotBase, allowed, err := runReclaimedLineageGate(t, rows, tc.tar, tc.base, tarAlias, baseAlias, history)
				require.NoError(t, err)
				require.True(t, allowed)
				require.Equal(t, tc.tar.physID, gotTar)
				require.Equal(t, tc.base.physID, gotBase)
			})
		}
	})

	t.Run("both endpoints are reclaimed roots", func(t *testing.T) {
		rows := reclaimedLineageRows(
			databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			databranchutils.DataBranchMetadata{TableID: 21, PTableID: 20, Level: dataBranchLevel_Table, TableDeleted: true},
		)
		gotTar, gotBase, allowed, err := runReclaimedLineageGate(
			t, rows, reclaimedEndpoint(12, 10), reclaimedEndpoint(22, 20), true, true, reclaimedLineageHistory{},
		)
		require.NoError(t, err)
		require.True(t, allowed)
		require.Equal(t, uint64(12), gotTar)
		require.Equal(t, uint64(22), gotBase)
	})

	t.Run("same physical table permits a snapshot endpoint", func(t *testing.T) {
		rows := reclaimedLineageRows(databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true})
		tar := reclaimedEndpoint(12, 10)
		tar.snapshot = &plan.Snapshot{}
		base := reclaimedEndpoint(12, 10)
		gotTar, gotBase, allowed, err := runReclaimedLineageGate(t, rows, tar, base, true, true, reclaimedLineageHistory{})
		require.NoError(t, err)
		require.True(t, allowed)
		require.Equal(t, uint64(12), gotTar)
		require.Equal(t, uint64(12), gotBase)
	})

	t.Run("unrelated copy alter branch proves a disjoint root", func(t *testing.T) {
		rows := reclaimedLineageRows(
			databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			databranchutils.DataBranchMetadata{TableID: 41, PTableID: 40, Level: dataBranchLevel_Table},
		)
		history := reclaimedLineageHistory{
			readForkParents: func(_ context.Context, _ BackgroundExec, _ types.TS, _ []uint64) (map[uint64]uint64, error) {
				return map[uint64]uint64{40: 39}, nil
			},
			creationTS: func(context.Context, FeSession, uint64, types.TS, types.TS, []byte, bool, bool) (types.TS, error) {
				return types.TS{}, nil
			},
		}
		_, _, allowed, err := runReclaimedLineageGate(
			t, rows, reclaimedEndpoint(12, 10), reclaimedEndpoint(41, 41), true, false, history,
		)
		require.NoError(t, err)
		require.True(t, allowed)
	})
}

func TestAllowReclaimedLineageRejectsUnsafeComponents(t *testing.T) {
	base := reclaimedEndpoint(90, 90)
	cases := []struct {
		name string
		rows []databranchutils.DataBranchMetadata
		tar  dataBranchLineageEndpoint
		base dataBranchLineageEndpoint
	}{
		{
			name: "live child",
			rows: reclaimedLineageRows(databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table}),
			tar:  reclaimedEndpoint(12, 10),
			base: base,
		},
		{
			name: "live sibling",
			rows: reclaimedLineageRows(
				databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
				databranchutils.DataBranchMetadata{TableID: 12, PTableID: 10, Level: dataBranchLevel_Table},
			),
			tar: reclaimedEndpoint(13, 10), base: base,
		},
		{
			name: "live grandchild",
			rows: reclaimedLineageRows(
				databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
				databranchutils.DataBranchMetadata{TableID: 12, PTableID: 11, Level: dataBranchLevel_Table},
			),
			tar: reclaimedEndpoint(13, 10), base: base,
		},
		{
			name: "remaining alter row",
			rows: reclaimedLineageRows(databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: databranchutils.AlterLineageLevel, TableDeleted: true}),
			tar:  reclaimedEndpoint(12, 10), base: base,
		},
		{
			name: "remaining truncate row",
			rows: reclaimedLineageRows(databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: databranchutils.TruncateLineageLevel, TableDeleted: true}),
			tar:  reclaimedEndpoint(12, 10), base: base,
		},
		{
			name: "unknown level",
			rows: reclaimedLineageRows(databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: "legacy", TableDeleted: true}),
			tar:  reclaimedEndpoint(12, 10), base: base,
		},
		{
			name: "empty level",
			rows: reclaimedLineageRows(databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, TableDeleted: true}),
			tar:  reclaimedEndpoint(12, 10), base: base,
		},
		{
			name: "logical id has its own broken child row",
			rows: reclaimedLineageRows(databranchutils.DataBranchMetadata{TableID: 10, PTableID: 1, Level: dataBranchLevel_Table, TableDeleted: true}),
			tar:  reclaimedEndpoint(12, 10), base: base,
		},
		{
			name: "historical endpoint",
			rows: reclaimedLineageRows(databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true}),
			tar: func() dataBranchLineageEndpoint {
				endpoint := reclaimedEndpoint(12, 10)
				endpoint.snapshot = &plan.Snapshot{}
				return endpoint
			}(),
			base: base,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, allowed, err := runReclaimedLineageGate(t, tc.rows, tc.tar, tc.base, true, false, reclaimedLineageHistory{})
			require.NoError(t, err)
			require.False(t, allowed)
		})
	}
}

func TestAllowReclaimedLineageCrossComponentProof(t *testing.T) {
	baseRows := reclaimedLineageRows(
		databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
		databranchutils.DataBranchMetadata{TableID: 31, PTableID: 30, Level: dataBranchLevel_Table},
	)

	t.Run("disconnected legacy edge collides with reclaimed component", func(t *testing.T) {
		history := reclaimedLineageHistory{
			readForkParents: func(_ context.Context, _ BackgroundExec, _ types.TS, _ []uint64) (map[uint64]uint64, error) {
				return map[uint64]uint64{30: 10}, nil
			},
			creationTS: func(context.Context, FeSession, uint64, types.TS, types.TS, []byte, bool, bool) (types.TS, error) {
				return types.TS{}, nil
			},
		}
		_, _, allowed, err := runReclaimedLineageGate(
			t, baseRows, reclaimedEndpoint(12, 10), reclaimedEndpoint(31, 31), true, false, history,
		)
		require.NoError(t, err)
		require.False(t, allowed)
	})

	t.Run("multi generation collision", func(t *testing.T) {
		rows := reclaimedLineageRows(
			databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			databranchutils.DataBranchMetadata{TableID: 32, PTableID: 30, CloneTS: 20, Level: dataBranchLevel_Table},
			databranchutils.DataBranchMetadata{TableID: 31, PTableID: 32, CloneTS: 30, Level: dataBranchLevel_Table},
		)
		history := reclaimedLineageHistory{
			readForkParents: func(_ context.Context, _ BackgroundExec, _ types.TS, _ []uint64) (map[uint64]uint64, error) {
				return map[uint64]uint64{30: 10}, nil
			},
			creationTS: func(context.Context, FeSession, uint64, types.TS, types.TS, []byte, bool, bool) (types.TS, error) {
				return types.TS{}, nil
			},
		}
		_, _, allowed, err := runReclaimedLineageGate(
			t, rows, reclaimedEndpoint(12, 10), reclaimedEndpoint(31, 31), true, false, history,
		)
		require.NoError(t, err)
		require.False(t, allowed)
	})

	t.Run("same transaction root history and zero history intermediate", func(t *testing.T) {
		rows := reclaimedLineageRows(
			databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			databranchutils.DataBranchMetadata{TableID: 21, PTableID: 20, CloneTS: 10, Level: dataBranchLevel_Table},
			databranchutils.DataBranchMetadata{TableID: 22, PTableID: 21, CloneTS: 20, Level: dataBranchLevel_Table},
		)
		creationCalls := 0
		history := reclaimedLineageHistory{
			readForkParents: func(_ context.Context, _ BackgroundExec, at types.TS, ids []uint64) (map[uint64]uint64, error) {
				if at.Physical() == 25 {
					return map[uint64]uint64{20: 20}, nil
				}
				return map[uint64]uint64{}, nil
			},
			creationTS: func(_ context.Context, _ FeSession, tableID uint64, _ types.TS, _ types.TS, _ []byte, _ bool, _ bool) (types.TS, error) {
				creationCalls++
				if tableID == 21 {
					return types.TS{}, nil
				}
				return types.BuildTS(25, 0), nil
			},
		}
		_, _, allowed, err := runReclaimedLineageGate(
			t, rows, reclaimedEndpoint(12, 10), reclaimedEndpoint(22, 22), true, false, history,
		)
		require.NoError(t, err)
		require.True(t, allowed)
		require.GreaterOrEqual(t, creationCalls, 2)
	})

	t.Run("missing and stale history fail closed", func(t *testing.T) {
		for _, historyError := range []error{nil, moerr.NewErrStaleReadNoCtx("cutoff", "read")} {
			history := reclaimedLineageHistory{
				readForkParents: func(context.Context, BackgroundExec, types.TS, []uint64) (map[uint64]uint64, error) {
					return map[uint64]uint64{}, historyError
				},
				creationTS: func(context.Context, FeSession, uint64, types.TS, types.TS, []byte, bool, bool) (types.TS, error) {
					return types.TS{}, nil
				},
			}
			_, _, allowed, err := runReclaimedLineageGate(
				t, baseRows, reclaimedEndpoint(12, 10), reclaimedEndpoint(31, 31), true, false, history,
			)
			require.NoError(t, err)
			require.False(t, allowed)
		}
	})

	t.Run("context cancellation propagates", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		dag := databranchutils.NewDAG(baseRows)
		history := reclaimedLineageHistory{
			readForkParents: func(context.Context, BackgroundExec, types.TS, []uint64) (map[uint64]uint64, error) {
				return nil, context.Canceled
			},
			creationTS: func(context.Context, FeSession, uint64, types.TS, types.TS, []byte, bool, bool) (types.TS, error) {
				return types.TS{}, nil
			},
		}
		_, _, allowed, err := allowReclaimedLineage(
			ctx, nil, nil, dag, baseRows,
			reclaimedEndpoint(12, 10), reclaimedEndpoint(31, 31), true, false, history,
		)
		require.False(t, allowed)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestDataBranchLegacyLineageErrorContract(t *testing.T) {
	err := dataBranchLegacyLineageError()
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
	require.Contains(t, err.Error(), "schema-evolution lineage metadata is missing")
	require.False(t, errors.Is(err, context.Canceled))
}

func TestReclaimedLineageBoundedPickStillChecksRestoreHistory(t *testing.T) {
	rows := reclaimedLineageRows(databranchutils.DataBranchMetadata{
		TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true,
	})
	for _, tc := range []struct {
		name       string
		targetRoot uint64
	}{
		{name: "same restore origin", targetRoot: 77},
		{name: "distinct restore origins", targetRoot: 78},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses, stuff := newReclaimedLineageDecisionFixture(t, reclaimedEndpoint(12, 10), reclaimedEndpoint(90, 90))
			bh := &backgroundExecTest{}
			bh.init()
			query := "select logical_id,root_logical_id from mo_catalog.mo_branch_restore_origin where logical_id in (10,90)"
			bh.sql2result[query] = historicalLineageTestResult([][]interface{}{
				{uint64(10), uint64(77)},
				{uint64(90), tc.targetRoot},
			}, 2)
			info, err := decideLCABranchTSFromBranchDAG(
				context.Background(), ses, bh, stuff, databranchutils.NewDAG(rows), rows, true, true,
			)
			require.Equal(t, []string{query}, bh.executedSQLs)
			if tc.targetRoot == 77 {
				require.ErrorContains(t, err, "requires branch history unavailable after restore")
				return
			}
			require.NoError(t, err)
			require.Equal(t, []uint64{12}, info.pathFromLCAToTar)
			require.Equal(t, []uint64{90}, info.pathFromLCAToBase)
			require.Equal(t, []uint64{12}, info.tarRebuildChain)
		})
	}
}

func TestDecideLCABranchTSReclaimedLineageContract(t *testing.T) {
	newFixture := func(t *testing.T, rows []databranchutils.DataBranchMetadata, tarID, tarLogical, baseID, baseLogical uint64,
		history reclaimedLineageHistory,
	) (branchMetaInfo, error) {
		t.Helper()
		ses, stuff := newReclaimedLineageDecisionFixture(t, reclaimedEndpoint(tarID, tarLogical), reclaimedEndpoint(baseID, baseLogical))

		oldHistory := reclaimedLineageHistoryLookup
		reclaimedLineageHistoryLookup = func() reclaimedLineageHistory { return history }
		t.Cleanup(func() { reclaimedLineageHistoryLookup = oldHistory })
		bh := &backgroundExecTest{}
		bh.init()
		return decideLCABranchTSFromBranchDAG(
			context.Background(), ses, bh,
			stuff,
			databranchutils.NewDAG(rows), rows, false, false,
		)
	}

	t.Run("history error classification", func(t *testing.T) {
		rows := reclaimedLineageRows(
			databranchutils.DataBranchMetadata{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			databranchutils.DataBranchMetadata{TableID: 31, PTableID: 30, CloneTS: 10, Level: dataBranchLevel_Table},
			databranchutils.DataBranchMetadata{TableID: 32, PTableID: 31, CloneTS: 20, Level: dataBranchLevel_Table},
		)
		for _, tc := range []struct {
			name        string
			err         *moerr.Error
			unavailable bool
		}{
			{"backend closed", moerr.NewBackendClosedNoCtx(), false},
			{"backend cannot connect", moerr.NewBackendCannotConnectNoCtx(), false},
			{"transaction needs retry", moerr.NewTxnNeedRetryNoCtx(), false},
			{"file not found", moerr.NewFileNotFoundNoCtx("history"), true},
			{"stale read", moerr.NewErrStaleReadNoCtx("cutoff", "read"), true},
			{"no such table", moerr.NewNoSuchTableNoCtx("mo_catalog", "mo_tables"), true},
		} {
			for _, failRead := range []bool{true, false} {
				stage := "creationTS"
				if failRead {
					stage = "readForkParents"
				}
				t.Run(stage+"/"+tc.name, func(t *testing.T) {
					var readCalls, creationCalls int
					history := reclaimedLineageHistory{
						readForkParents: func(context.Context, BackgroundExec, types.TS, []uint64) (map[uint64]uint64, error) {
							readCalls++
							if failRead {
								return nil, tc.err
							}
							return nil, nil
						},
						creationTS: func(context.Context, FeSession, uint64, types.TS, types.TS, []byte, bool, bool) (types.TS, error) {
							creationCalls++
							if !failRead {
								return types.TS{}, tc.err
							}
							return types.TS{}, nil
						},
					}
					checkProbes := func() {
						t.Helper()
						switch {
						case tc.unavailable:
							require.Equal(t, 2, readCalls)
							require.Equal(t, 2, creationCalls)
						case failRead:
							require.Equal(t, 1, readCalls)
							require.Zero(t, creationCalls)
						default:
							require.Equal(t, 2, readCalls)
							require.Equal(t, 1, creationCalls)
						}
					}
					_, _, allowed, err := runReclaimedLineageGate(t, rows, reclaimedEndpoint(12, 10), reclaimedEndpoint(32, 32), true, false, history)
					require.False(t, allowed)
					if tc.unavailable {
						require.NoError(t, err)
					} else {
						require.Same(t, tc.err, err)
					}
					checkProbes()

					readCalls, creationCalls = 0, 0
					_, err = newFixture(t, rows, 12, 10, 32, 32, history)
					if tc.unavailable {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
						require.EqualError(t, err, dataBranchLegacyLineageError().Error())
					} else {
						require.Same(t, tc.err, err)
						require.True(t, moerr.IsMoErrCode(err, tc.err.ErrorCode()))
					}
					checkProbes()
				})
			}
		}
	})

	legacyRows := func(level string, deleted bool) []databranchutils.DataBranchMetadata {
		return []databranchutils.DataBranchMetadata{{
			TableID: 11, PTableID: 10, Level: level, TableDeleted: deleted,
		}}
	}

	for _, tc := range []struct {
		name string
		rows []databranchutils.DataBranchMetadata
	}{
		{name: "live child", rows: legacyRows(dataBranchLevel_Table, false)},
		{name: "live sibling", rows: []databranchutils.DataBranchMetadata{
			{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			{TableID: 12, PTableID: 10, Level: dataBranchLevel_Table},
		}},
		{name: "live grandchild", rows: []databranchutils.DataBranchMetadata{
			{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			{TableID: 12, PTableID: 11, Level: dataBranchLevel_Table},
		}},
		{name: "topology 2 broken child", rows: legacyRows(dataBranchLevel_Table, true)},
		{name: "unknown level", rows: legacyRows("legacy", true)},
		{name: "empty level", rows: legacyRows("", true)},
		{name: "remaining alter", rows: legacyRows(databranchutils.AlterLineageLevel, true)},
		{name: "remaining truncate", rows: legacyRows(databranchutils.TruncateLineageLevel, true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := tc.rows
			tarID := uint64(12)
			if tc.name == "live sibling" || tc.name == "live grandchild" {
				tarID = 13
			}
			if tc.name == "topology 2 broken child" {
				rows = []databranchutils.DataBranchMetadata{{TableID: 10, PTableID: 1, Level: dataBranchLevel_Table, TableDeleted: true}}
			}
			_, err := newFixture(t, rows, tarID, 10, 90, 90, reclaimedLineageHistory{})
			require.EqualError(t, err, dataBranchLegacyLineageError().Error())
		})
	}

	t.Run("S1 disconnected legacy collision", func(t *testing.T) {
		rows := []databranchutils.DataBranchMetadata{
			{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			{TableID: 31, PTableID: 30, CloneTS: 10, Level: dataBranchLevel_Table},
		}
		history := reclaimedLineageHistory{
			readForkParents: func(ctx context.Context, _ BackgroundExec, _ types.TS, ids []uint64) (map[uint64]uint64, error) {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, uint32(catalog.System_Account), account)
				return map[uint64]uint64{ids[0]: 10}, nil
			},
			creationTS: func(context.Context, FeSession, uint64, types.TS, types.TS, []byte, bool, bool) (types.TS, error) {
				return types.TS{}, nil
			},
		}
		_, err := newFixture(t, rows, 12, 10, 31, 31, history)
		require.EqualError(t, err, dataBranchLegacyLineageError().Error())
	})

	t.Run("ordinary table and unrelated branch use physical singleton", func(t *testing.T) {
		rows := legacyRows(dataBranchLevel_Table, true)
		info, err := newFixture(t, rows, 90, 90, 12, 10, reclaimedLineageHistory{})
		require.NoError(t, err)
		require.Equal(t, []uint64{12}, info.pathFromLCAToBase)

		rows = append(rows, databranchutils.DataBranchMetadata{TableID: 31, PTableID: 0, Level: dataBranchLevel_Table})
		info, err = newFixture(t, rows, 31, 31, 12, 10, reclaimedLineageHistory{})
		require.NoError(t, err)
		require.Equal(t, []uint64{12}, info.pathFromLCAToBase)
	})

	t.Run("non-monotonic clone timestamps keep creation upper bound", func(t *testing.T) {
		rows := []databranchutils.DataBranchMetadata{
			{TableID: 11, PTableID: 10, Level: dataBranchLevel_Table, TableDeleted: true},
			{TableID: 31, PTableID: 30, CloneTS: 10, Level: dataBranchLevel_Table},
			{TableID: 32, PTableID: 31, CloneTS: 5, Level: dataBranchLevel_Table},
		}
		var gotCtx context.Context
		var gotUpper, gotLower types.TS
		history := reclaimedLineageHistory{
			readForkParents: func(ctx context.Context, _ BackgroundExec, at types.TS, ids []uint64) (map[uint64]uint64, error) {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, uint32(catalog.System_Account), account)
				if at.Physical() == 25 {
					return map[uint64]uint64{ids[0]: 39}, nil
				}
				return map[uint64]uint64{}, nil
			},
			creationTS: func(ctx context.Context, _ FeSession, tableID uint64, upper, lower types.TS, _ []byte, _, _ bool) (types.TS, error) {
				gotCtx, gotUpper, gotLower = ctx, upper, lower
				require.Equal(t, uint64(31), tableID)
				return types.BuildTS(25, 0), nil
			},
		}
		info, err := newFixture(t, rows, 32, 32, 12, 10, history)
		require.NoError(t, err)
		require.Equal(t, []uint64{12}, info.pathFromLCAToBase)
		require.Equal(t, types.BuildTS(100, 0), gotUpper)
		expectedLower := types.BuildTS(10, 0)
		require.Equal(t, expectedLower.Next(), gotLower)
		account, err := defines.GetAccountId(gotCtx)
		require.NoError(t, err)
		require.Equal(t, uint32(catalog.System_Account), account)
	})
}
