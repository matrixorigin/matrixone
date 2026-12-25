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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type explainOutfileTestWriter struct {
	testMysqlWriter
	rows      []string
	otherRows int
	eof       int
}

func (w *explainOutfileTestWriter) WriteLengthEncodedNumber(uint64) error { return nil }

func (w *explainOutfileTestWriter) WriteColumnDef(context.Context, Column, int) error {
	return nil
}

func (w *explainOutfileTestWriter) WriteEOFIFAndNoFlush(uint16, uint16) error { return nil }

func (w *explainOutfileTestWriter) WriteEOFOrOK(uint16, uint16) error {
	w.eof++
	return nil
}

func (w *explainOutfileTestWriter) Write(_ *ExecCtx, _ *perfcounter.CounterSet, bat *batch.Batch) error {
	if bat == nil {
		return nil
	}
	if len(bat.Vecs) == 1 && bat.Vecs[0].GetType().Oid == types.T_varchar {
		for row := range bat.RowCount() {
			w.rows = append(w.rows, string(bat.Vecs[0].GetBytesAt(row)))
		}
		return nil
	}
	w.otherRows += bat.RowCount()
	return nil
}

func newExplainOutfileBatch(t *testing.T, ses *Session) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.pool)
	for _, value := range []int64{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, ses.pool))
	}
	bat.SetRowCount(3)
	t.Cleanup(func() { bat.Clean(ses.pool) })
	return bat
}

func newExplainOutfileContext(
	t *testing.T,
	cfg *tree.ExportParam,
) (*Session, *ExecCtx, *ExportConfig, *explainOutfileTestWriter) {
	t.Helper()
	ses := newValidateSession(t)
	ses.seqCurValues = make(map[uint64]string)
	ses.seqLastValue = new(string)
	ses.seqObligations = process.NewSequenceObligationSet()
	ses.proc.InitSeq()
	ses.pool = ses.proc.Mp()
	ses.proc.Base.TxnOperator = newTestTxnOp()
	ses.txnHandler = &TxnHandler{}
	ses.SetMysqlResultSet(&MysqlResultSet{})
	writer := &explainOutfileTestWriter{}
	resper := NewMysqlResp(writer)
	resper.binWr = nil
	ses.respr = resper

	selectStmt := &tree.Select{}
	if cfg != nil {
		selectStmt.Ep = cfg
		ses.InitExportConfig(cfg)
	}
	stmt := tree.NewExplainAnalyze(selectStmt, "text")
	stmt.Options = []tree.OptionElem{tree.MakeOptionElem(tree.AnalyzeOption, "true")}
	queryPlan := newResultColumnTestPlan(1)
	queryPlan.GetQuery().Nodes[0].AnalyzeInfo = &plan.AnalyzeInfo{InputRows: 3, OutputRows: 3}
	execCtx := &ExecCtx{
		reqCtx:     context.Background(),
		ses:        ses,
		proc:       ses.proc,
		stmt:       stmt,
		cw:         &TxnComputationWrapper{stmt: stmt, plan: queryPlan},
		resper:     resper,
		input:      &UserInput{},
		isLastStmt: true,
	}
	source := newExplainOutfileBatch(t, ses)
	execCtx.runner = exportStatusRunner{run: func() error {
		return compileOutputCallback(execCtx, ses, stmt, nil)(source, nil)
	}}
	ep := ses.GetExportConfig()
	t.Cleanup(func() {
		if ep != nil && ep.ctx != nil {
			ep.Close()
		}
		ses.ClearExportParam()
	})
	return ses, execCtx, ep, writer
}

func requireExportFinished(t *testing.T, ep *ExportConfig) {
	t.Helper()
	require.NotNil(t, ep)
	require.Nil(t, ep.ctx)
	require.Nil(t, ep.mrs)
	require.Nil(t, ep.ByteChan)
	require.Nil(t, ep.BatchMap)
	require.Nil(t, ep.AsyncWriter)
	require.Nil(t, ep.AsyncGroup)
}

func runDirectSelectOutfile(t *testing.T, cfg *tree.ExportParam) []byte {
	t.Helper()
	ses := newValidateSession(t)
	ses.pool = ses.proc.Mp()
	ses.SetMysqlResultSet(&MysqlResultSet{})
	ses.InitExportConfig(cfg)
	ep := ses.GetExportConfig()
	t.Cleanup(func() {
		if ep.ctx != nil {
			ep.Close()
		}
		ses.ClearExportParam()
	})
	column := &MysqlColumn{}
	column.SetName("id")
	column.SetColumnType(11)
	writer := &explainOutfileTestWriter{}
	resper := NewMysqlResp(writer)
	resper.binWr = nil
	execCtx := &ExecCtx{
		reqCtx: context.Background(),
		ses:    ses,
		proc:   ses.proc,
		stmt:   &tree.Select{Ep: cfg},
		cw:     exportStatusColumns{columns: []interface{}{column}},
		resper: resper,
	}
	source := newExplainOutfileBatch(t, ses)
	execCtx.runner = exportStatusRunner{run: func() error {
		return resper.writeClientBatch(execCtx, nil, source)
	}}
	require.NoError(t, executeStatusStmt(ses, execCtx))
	ses.ClearExportParam()
	requireExportFinished(t, ep)
	contents, err := os.ReadFile(cfg.FilePath)
	require.NoError(t, err)
	return contents
}

func TestExplainAnalyzeOutfileLifecycle(t *testing.T) {
	t.Run("outfile", func(t *testing.T) {
		cfg := newDiffCSVUserConfig()
		cfg.FilePath = filepath.Join(t.TempDir(), "analyze.csv")
		ses, execCtx, ep, writer := newExplainOutfileContext(t, cfg)

		originalClose := Close
		closeCalls := 0
		Close = func(ep *ExportConfig) error {
			closeCalls++
			return originalClose(ep)
		}
		t.Cleanup(func() { Close = originalClose })

		require.NoError(t, executeResultRowStmt(ses, execCtx))
		requireExportFinished(t, ep)
		require.Equal(t, 1, closeCalls)
		require.Empty(t, writer.rows)
		require.Zero(t, writer.otherRows, "inner rows must not reach the client")
		require.Equal(t, uint64(1), ses.GetMysqlResultSet().GetColumnCount())
		got, err := os.ReadFile(cfg.FilePath)
		require.NoError(t, err)

		controlCfg := newDiffCSVUserConfig()
		controlCfg.FilePath = filepath.Join(t.TempDir(), "control.csv")
		require.Equal(t, runDirectSelectOutfile(t, controlCfg), got)
		require.Equal(t, "1\n2\n3\n", string(got))

		// executeStmt clears the session owner before response routing. The
		// response must contain EXPLAIN statistics, not exported inner rows.
		ses.ClearExportParam()
		require.NoError(t, execCtx.resper.(*MysqlResp).respStreamResultRow(ses, execCtx))
		require.NotEmpty(t, writer.rows)
		require.Contains(t, strings.Join(writer.rows, "\n"), "outputRows=3")
		require.Zero(t, writer.otherRows)
		require.Equal(t, 1, writer.eof)
	})

	t.Run("without outfile", func(t *testing.T) {
		ses, execCtx, ep, writer := newExplainOutfileContext(t, nil)
		require.Nil(t, ep)
		require.NoError(t, executeResultRowStmt(ses, execCtx))
		require.Empty(t, writer.rows)
		require.Zero(t, writer.otherRows)
		require.NoError(t, execCtx.resper.(*MysqlResp).respStreamResultRow(ses, execCtx))
		require.NotEmpty(t, writer.rows)
		require.Contains(t, strings.Join(writer.rows, "\n"), "outputRows=3")
		require.Zero(t, writer.otherRows)
	})
}

func TestExplainAnalyzeOutfileWriterError(t *testing.T) {
	cfg := newDiffCSVUserConfig()
	cfg.FilePath = filepath.Join(t.TempDir(), "writer-error.csv")
	ses, execCtx, ep, _ := newExplainOutfileContext(t, cfg)
	injected := errors.New("injected outfile write failure")
	originalWrite := Write
	Write = func(*ExportConfig, []byte) (int, error) { return 0, injected }
	t.Cleanup(func() { Write = originalWrite })

	require.ErrorIs(t, executeResultRowStmt(ses, execCtx), injected)
	requireExportFinished(t, ep)
	ses.ClearExportParam()
	require.Nil(t, ses.GetExportConfig())
}

func TestExplainAnalyzeOutfileSequenceRetryPublication(t *testing.T) {
	installRetryState := func(ses *Session) *process.SequenceRetryState {
		retryState := process.NewSequenceRetryState()
		ses.proc.GetSessionInfo().SeqRetry = retryState
		return retryState
	}

	t.Run("export publishes before retry boundary", func(t *testing.T) {
		cfg := newDiffCSVUserConfig()
		cfg.FilePath = filepath.Join(t.TempDir(), "published.csv")
		ses, execCtx, ep, _ := newExplainOutfileContext(t, cfg)
		retryState := installRetryState(ses)

		require.False(t, retryState.Published(), "no result exists before the first export batch")
		require.NoError(t, executeResultRowStmt(ses, execCtx))
		require.True(t, retryState.Published(),
			"the real export callback must make sequence retry arbitration decline replay")
		requireExportFinished(t, ep)
		contents, err := os.ReadFile(cfg.FilePath)
		require.NoError(t, err)
		require.Equal(t, "1\n2\n3\n", string(contents))
	})

	t.Run("nil batch stays unpublished", func(t *testing.T) {
		cfg := newDiffCSVUserConfig()
		cfg.FilePath = filepath.Join(t.TempDir(), "nil.csv")
		ses, execCtx, ep, _ := newExplainOutfileContext(t, cfg)
		retryState := installRetryState(ses)
		execCtx.runner = exportStatusRunner{run: func() error {
			return compileOutputCallback(execCtx, ses, execCtx.stmt, nil)(nil, nil)
		}}

		require.NoError(t, executeResultRowStmt(ses, execCtx))
		require.False(t, retryState.Published(), "the nil early-out has no externally visible batch")
		requireExportFinished(t, ep)
	})

	t.Run("without outfile stays unpublished", func(t *testing.T) {
		ses, execCtx, ep, writer := newExplainOutfileContext(t, nil)
		retryState := installRetryState(ses)

		require.NoError(t, executeResultRowStmt(ses, execCtx))
		require.Nil(t, ep)
		require.False(t, retryState.Published(), "discard-only EXPLAIN output is not a result publication")
		require.Zero(t, writer.otherRows)
	})

	t.Run("write failure is already published", func(t *testing.T) {
		cfg := newDiffCSVUserConfig()
		cfg.FilePath = filepath.Join(t.TempDir(), "write-error.csv")
		ses, execCtx, ep, _ := newExplainOutfileContext(t, cfg)
		retryState := installRetryState(ses)
		injected := errors.New("injected ordered export failure")
		publishedAtWrite := false
		originalWrite := Write
		Write = func(*ExportConfig, []byte) (int, error) {
			publishedAtWrite = retryState.Published()
			return 0, injected
		}
		t.Cleanup(func() { Write = originalWrite })

		require.ErrorIs(t, executeResultRowStmt(ses, execCtx), injected)
		require.True(t, publishedAtWrite, "publication must precede the attempted export write")
		require.True(t, retryState.Published(), "a failed write cannot make a partial export replayable")
		requireExportFinished(t, ep)
	})
}

func TestExplainAnalyzeOutfilePanic(t *testing.T) {
	cfg := newDiffCSVUserConfig()
	cfg.FilePath = filepath.Join(t.TempDir(), "panic.csv")
	ses, execCtx, ep, _ := newExplainOutfileContext(t, cfg)
	injected := errors.New("injected outfile producer panic")
	produce := execCtx.runner
	execCtx.runner = exportStatusRunner{run: func() error {
		if _, err := produce.Run(0); err != nil {
			return err
		}
		panic(injected)
	}}

	require.PanicsWithValue(t, injected, func() { _ = executeResultRowStmt(ses, execCtx) })
	requireExportFinished(t, ep)
	ses.ClearExportParam()
	require.Nil(t, ses.GetExportConfig())
}

func TestStatementExportAdmissionCleanup(t *testing.T) {
	newStatement := func(cfg *tree.ExportParam, explain bool) tree.Statement {
		selectStmt := &tree.Select{Ep: cfg}
		if explain {
			return tree.NewExplainAnalyze(selectStmt, "text")
		}
		return selectStmt
	}
	requireFollowingQuery := func(t *testing.T, ses *Session) {
		t.Helper()
		writer := &explainOutfileTestWriter{}
		resper := NewMysqlResp(writer)
		resper.binWr = nil
		ses.pool = ses.proc.Mp()
		source := newExplainOutfileBatch(t, ses)
		execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses, proc: ses.proc, stmt: &tree.Select{}}
		require.NoError(t, resper.writeClientBatch(execCtx, nil, source))
		require.Equal(t, 3, writer.otherRows)
		require.Empty(t, writer.rows)
	}

	for _, explain := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct disable", true: "analyze disable"}[explain], func(t *testing.T) {
			ses := newValidateSession(t)
			pu := getPu(ses.GetService())
			pu.SV.DisableSelectInto = true
			t.Cleanup(func() { pu.SV.DisableSelectInto = false })
			cfg := newDiffCSVUserConfig()
			cfg.FilePath = filepath.Join(t.TempDir(), "disabled.csv")
			execCtx := &ExecCtx{
				reqCtx: context.Background(), ses: ses, stmt: newStatement(cfg, explain),
			}
			cleanup, err := initStatementExport(ses, execCtx)
			require.Error(t, err)
			require.Nil(t, cleanup)
			require.Nil(t, ses.GetExportConfig())
			require.NoFileExists(t, cfg.FilePath)
			pu.SV.DisableSelectInto = false
			requireFollowingQuery(t, ses)
		})
	}

	t.Run("analyze invalid path", func(t *testing.T) {
		ses := newValidateSession(t)
		cfg := newDiffCSVUserConfig()
		cfg.FilePath = filepath.Join(t.TempDir(), "out.csv")
		ses.proc.Base.SessionInfo.Role = "not-admin"
		execCtx := &ExecCtx{
			reqCtx: context.Background(), ses: ses, stmt: newStatement(cfg, true),
		}
		cleanup, err := initStatementExport(ses, execCtx)
		require.Error(t, err)
		require.Nil(t, cleanup)
		require.Nil(t, ses.GetExportConfig())
		require.NoFileExists(t, cfg.FilePath)
		ses.proc.Base.SessionInfo.Role = moAdminRoleName
		requireFollowingQuery(t, ses)
	})

	t.Run("plain explain", func(t *testing.T) {
		ses := newValidateSession(t)
		cfg := newDiffCSVUserConfig()
		cfg.FilePath = filepath.Join(t.TempDir(), "plain-explain.csv")
		execCtx := &ExecCtx{
			reqCtx: context.Background(), ses: ses,
			stmt: &tree.ExplainStmt{Statement: &tree.Select{Ep: cfg}},
		}
		cleanup, err := initStatementExport(ses, execCtx)
		require.NoError(t, err)
		require.Nil(t, cleanup)
		require.Nil(t, ses.GetExportConfig())
		require.NoFileExists(t, cfg.FilePath)
	})
}
