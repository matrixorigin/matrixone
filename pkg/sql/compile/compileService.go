// Copyright 2024 Matrix Origin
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

package compile

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	txnClient "github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func allocateNewCompile(proc *process.Process) *Compile {
	runningCompile := reuse.Alloc[Compile](nil)
	runningCompile.proc = proc
	runningCompile.queryNCPU = 0
	runningCompile.adaptiveMarker = nil
	runningCompile.adaptiveWrappedCtx = nil
	runningCompile.adaptivePreviousTop = nil
	runningCompile.dopReleased.Store(false)
	return runningCompile
}

func doCompileRelease(c *Compile) {
	if c != nil {
		c.releaseAdaptiveDOPSlot()
	}
	if !c.isPrepare {
		reuse.Free[Compile](c, nil)
	}
}

func markQueryRunning(
	c *Compile,
	txn txnClient.TxnOperator,
	rejectionAware bool,
	cancelOverride context.CancelCauseFunc,
) error {
	c.proc.SetBaseProcessRunningStatus(true)
	if txn == nil {
		c.runSqlToken = 0
		return nil
	}
	cancel := cancelOverride
	if cancel == nil {
		_, cancel = process.GetQueryCtxCauseCancelFromProc(c.proc)
	}
	sqlText := c.originSQL
	if sqlText == "" {
		sqlText = c.sql
	}
	var (
		token uint64
		err   error
	)
	if rejectionAware {
		token, err = txnClient.TryEnterRunSqlWithTokenAndSQLCause(txn, cancel, sqlText)
	} else {
		var legacyCancel context.CancelFunc
		if cancel != nil {
			legacyCancel = func() { cancel(nil) }
		}
		token = txn.EnterRunSqlWithTokenAndSQL(legacyCancel, sqlText)
	}
	if err != nil {
		if cancel != nil {
			cancel(nil)
		}
		c.runSqlToken = 0
		c.proc.SetBaseProcessRunningStatus(false)
		return err
	}
	c.runSqlToken = token
	return nil
}

// MarkQueryRunning preserves the original, non-rejecting API contract. Callers
// that need an admission error should use TryMarkQueryRunning.
func MarkQueryRunning(c *Compile, txn txnClient.TxnOperator) {
	_ = markQueryRunning(c, txn, false, nil)
}

// TryMarkQueryRunning marks a query as running and reports SQL admission
// rejection without publishing partial running state.
func TryMarkQueryRunning(c *Compile, txn txnClient.TxnOperator) error {
	return markQueryRunning(c, txn, true, nil)
}

func tryMarkQueryRunningWithCancel(
	c *Compile,
	txn txnClient.TxnOperator,
	cancel context.CancelCauseFunc,
) error {
	return markQueryRunning(c, txn, true, cancel)
}

func MarkQueryDone(c *Compile, txn txnClient.TxnOperator) {
	var err error
	finishQuery(c, txn, &err)
}

func finishQuery(c *Compile, txn txnClient.TxnOperator, err *error) {
	c.proc.SetBaseProcessRunningStatus(false)
	if txn == nil {
		c.runSqlToken = 0
		return
	}
	token := c.runSqlToken
	c.runSqlToken = 0
	// The fence can arrive after the last pipeline context check.
	cause := txnClient.ExitRunSQLWithCause(txn, token, false)
	if moerr.MustRollbackTxn(cause) && !moerr.MustRollbackTxn(*err) && moerr.FindTxnUnknown(*err) == nil {
		*err = cause
	}
}
