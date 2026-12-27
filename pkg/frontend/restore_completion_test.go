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

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Both RESTORE CLUSTER entry points reach this worker with a single
// transaction-wide batch. Preload the batch as if an account had cloned a
// table and require the worker to finish it after replaying publications.
func TestClusterRestoreCompletesDeferredBatch(t *testing.T) {
	const ts = int64(42)
	const publications = getAllPubInfoSql + " {MO_TS = 42}"
	lockFailure := errors.New("deferred admission")
	replayFailure := errors.New("publication catalog")
	for _, tc := range []struct {
		name                    string
		evolved, view           bool
		replayErr, admissionErr error
		wantLocks               int
	}{
		{name: "empty"},
		{name: "view", view: true, wantLocks: 1},
		{name: "mixed", evolved: true, view: true, wantLocks: 1},
		{name: "verification failure", evolved: true, admissionErr: lockFailure, wantLocks: 1},
		{name: "earlier failure", evolved: true, replayErr: replayFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := newTestSession(t, gomock.NewController(t))
			defer ses.Close()
			ctx, batch := compile.WithSchemaEvolutionDeferredBatch(defines.AttachAccountId(t.Context(), sysAccountID))
			bh := newLegacyAdmissionExec()
			for _, stmt := range []string{getCurrentExistsAccountsFmt, fmt.Sprintf(getPastAccountsFmt, ts), publications} {
				bh.sql2result[stmt] = newMrsForRestoreStringRows(nil, nil)
			}
			if tc.replayErr != nil {
				bh.sql2err[publications] = tc.replayErr
			}
			if tc.evolved {
				batch.AddTable(compile.SchemaEvolutionTarget{DatabaseID: 42, Database: "app", Table: "t"})
			}
			if tc.view {
				batch.AddView(compile.SchemaEvolutionDeferredView{DatabaseID: 42, Database: "app", View: "v"})
			}
			calls := 0
			defer gostub.Stub(&lockPublicationSchemaEvolution, func(lockCtx context.Context, _ BackgroundExec) error {
				require.Contains(t, bh.executedSQLs, publications)
				require.Equal(t, tc.evolved, useExclusiveSchemaEvolutionAdmission(lockCtx))
				calls++
				return tc.admissionErr
			}).Reset()
			var retired []uint32
			err := restoreToCluster(ctx, ses, bh, "history", ts, &retired)
			require.Equal(t, tc.wantLocks, calls)
			if tc.replayErr != nil {
				require.ErrorIs(t, err, tc.replayErr)
			} else {
				require.ErrorIs(t, err, tc.admissionErr)
			}
			require.Empty(t, retired)
		})
	}
}

// Record real replay reads and the first account-catalog write. This keeps
// the order tests independent of the number of schema catalog reads.
type restoreCompletionExec struct {
	*backgroundExecTest
	replaySQL string
	events    []string
}

func (e *restoreCompletionExec) Exec(ctx context.Context, sql string) error {
	switch sql {
	case e.replaySQL, getAccountIdNamesSql:
		if useExclusiveSchemaEvolutionAdmission(ctx) {
			e.events = append(e.events, "replay exclusive")
		} else {
			e.events = append(e.events, "replay")
		}
	case "delete from mo_catalog.mo_role_grant":
		e.events = append(e.events, "catalog")
	}
	return e.backgroundExecTest.Exec(ctx, sql)
}

func TestRestoreCompletionOrder(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	const ts = int64(42)
	const account = uint32(7)
	pubSQL := getPubInfoWithPitr(ts, account, "app")
	ctx, batch := compile.WithSchemaEvolutionDeferredBatch(defines.AttachAccountId(t.Context(), account))
	batch.AddTable(compile.SchemaEvolutionTarget{AccountID: account, DatabaseID: 42, Database: "app", Table: "t"})
	replayErr := errors.New("publication lookup")
	checkErr := errors.New("deferred verification")
	catalogErr := errors.New("catalog rewrite")
	for _, tc := range []struct {
		name                           string
		level                          tree.RestoreLevel
		snapshot, crossAccount, replay bool
		failReplay, failCheck          bool
		wantErr                        error
		want                           []string
	}{
		{name: "snapshot database", level: tree.RESTORELEVELDATABASE, snapshot: true, replay: true, want: []string{"replay exclusive", "verify"}},
		{name: "pitr database", level: tree.RESTORELEVELDATABASE, replay: true, want: []string{"replay exclusive", "verify"}},
		{name: "skipped database", level: tree.RESTORELEVELDATABASE, snapshot: true, want: []string{"verify"}},
		{name: "pitr subscription", level: tree.RESTORELEVELDATABASE, want: []string{"verify"}},
		{name: "cross account snapshot", level: tree.RESTORELEVELDATABASE, snapshot: true, crossAccount: true, replay: true, want: []string{"verify"}},
		{name: "failed database publication", level: tree.RESTORELEVELDATABASE, replay: true, failReplay: true, wantErr: replayErr, want: []string{"replay exclusive"}},
		{name: "failed account publication", level: tree.RESTORELEVELACCOUNT, failReplay: true, wantErr: replayErr, want: []string{"replay exclusive"}},
		{name: "account check stops catalog rewrite", level: tree.RESTORELEVELACCOUNT, failCheck: true, wantErr: checkErr, want: []string{"verify"}},
		{name: "account catalog error", level: tree.RESTORELEVELACCOUNT, snapshot: true, wantErr: catalogErr, want: []string{"verify", "catalog"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &restoreCompletionExec{backgroundExecTest: newLegacyAdmissionExec(), replaySQL: pubSQL}
			bh.sql2result[pubSQL] = newMrsForRestoreStringRows(nil, nil)
			bh.sql2err["delete from mo_catalog.mo_role_grant"] = catalogErr
			req := restoreCompletion{level: tc.level, name: "backup", ts: ts, fromSnapshot: tc.snapshot,
				sourceAccount: account, targetAccount: account, database: "app", replayDatabase: tc.replay}
			if tc.crossAccount {
				req.sourceAccount++
			}
			if tc.failReplay {
				if tc.level == tree.RESTORELEVELACCOUNT {
					req.accountPubs = []*pubsub.PubInfo{{PubName: "saved"}}
					bh.sql2err[getAccountIdNamesSql] = replayErr
				} else {
					bh.sql2err[pubSQL] = replayErr
				}
			}
			defer gostub.Stub(&lockPublicationSchemaEvolution, func(lockCtx context.Context, _ BackgroundExec) error {
				require.True(t, useExclusiveSchemaEvolutionAdmission(lockCtx))
				bh.events = append(bh.events, "verify")
				if tc.failCheck {
					return checkErr
				}
				return nil
			}).Reset()
			err := req.finish(ctx, ses, bh)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.want, bh.events)
		})
	}
}

func TestRestoreTableVerifiesBeforeRebinding(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ctx, batch := compile.WithSchemaEvolutionDeferredBatch(defines.AttachAccountId(t.Context(), 7))
	batch.AddTable(compile.SchemaEvolutionTarget{AccountID: 7, DatabaseID: 42, Database: "app", Table: "t"})
	// An invalid stored SELECT cannot be rebound. Its retry error must
	// surface only after verification succeeds.
	pending := &tableQueryPublicationRestore{
		compiler:   &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx}},
		candidates: []tableQueryPublicationRestoreCandidate{{frozen: &pubsub.QueryPublicationDefinition{SQL: "select from"}}},
	}
	ctx = context.WithValue(ctx, tableQueryPublicationRestoreKey{}, pending)
	req := restoreCompletion{level: tree.RESTORELEVELTABLE}
	blocked := errors.New("admission unavailable")
	for _, tc := range []struct {
		name         string
		admissionErr error
	}{
		{"verification fails", blocked},
		{"rebind fails", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			defer gostub.Stub(&lockPublicationSchemaEvolution, func(context.Context, BackgroundExec) error {
				calls++
				return tc.admissionErr
			}).Reset()
			err := req.finish(ctx, ses, newLegacyAdmissionExec())
			require.Equal(t, 1, calls)
			if tc.admissionErr != nil {
				require.ErrorIs(t, err, blocked)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "got %v", err)
			}
		})
	}
}
