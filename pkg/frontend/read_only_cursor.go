// Copyright 2021 Matrix Origin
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
	"encoding/binary"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
)

type cursorBatch struct {
	data   *batch.Batch
	charge int64
}

// Execution may produce concurrent batches. Detach them from the query
// allocation account before the statement ends. Bound all materialized
// cursors in a session together, including small-batch overhead.
const maxSessionCursorBytes = 32 << 20

type readOnlyCursor struct {
	mu      sync.Mutex
	ses     *Session
	columns []Column
	batches []cursorBatch
	offset  int
	open    bool
}

func (c *readOnlyCursor) append(b *batch.Batch) error {
	if b == nil || b.RowCount() == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	charge := int64(b.Size()) + int64(256+len(b.Vecs)*256)
	if c.ses.cursorBytes.Add(charge) > maxSessionCursorBytes {
		c.ses.cursorBytes.Add(-charge)
		return moerr.NewInvalidInputNoCtx("read-only cursor result exceeds session limit")
	}
	clone, err := b.DupWithoutAllocationAccount(c.ses.GetMemPool())
	if err != nil {
		c.ses.cursorBytes.Add(-charge)
		return err
	}
	c.batches = append(c.batches, cursorBatch{data: clone, charge: charge})
	return nil
}

// Return the original reservation only when the entire batch is freed.
func (c *readOnlyCursor) releaseFront() {
	b := c.batches[0]
	b.data.Clean(c.ses.GetMemPool())
	c.ses.cursorBytes.Add(-b.charge)
	c.batches[0] = cursorBatch{}
	c.batches = c.batches[1:]
	c.offset = 0
}

func (c *readOnlyCursor) release() {
	for len(c.batches) > 0 {
		c.releaseFront()
	}
	c.batches = nil
	c.columns = nil
	c.open = false
}

// Keep batches local until both the opening terminator and query completion
// succeed. ExecRequest converts query failures to responses with a nil error.
func (prepareStmt *PrepareStmt) executeWithCursor(ses *Session, ec *ExecCtx, execute func() error) error {
	cursor := &readOnlyCursor{ses: ses}
	ec.cursor = cursor
	defer func() {
		ec.cursor = nil
		if prepareStmt.cursor != cursor {
			cursor.release()
		}
	}()
	if err := execute(); err != nil {
		return err
	}
	if cursor.open {
		prepareStmt.cursor = cursor
	}
	return nil
}

func (prepareStmt *PrepareStmt) closeCursor() {
	if prepareStmt.cursor != nil {
		prepareStmt.cursor.release()
		prepareStmt.cursor = nil
	}
}

func fetchPreparedRows(ses *Session, execCtx *ExecCtx, payload []byte) (err error) {
	if len(payload) != 8 {
		return moerr.NewInvalidInput(execCtx.reqCtx, "invalid COM_STMT_FETCH packet")
	}
	stmt, err := ses.GetPrepareStmt(execCtx.reqCtx, getPrepareStmtName(binary.LittleEndian.Uint32(payload)))
	if err != nil {
		return err
	}
	c := stmt.cursor
	if c == nil {
		return moerr.NewInvalidInput(execCtx.reqCtx, "statement has no open cursor")
	}
	execCtx.ses = ses
	execCtx.cursor = c
	defer func() {
		execCtx.cursor = nil
		if err != nil {
			stmt.closeCursor()
		}
	}()
	count := binary.LittleEndian.Uint32(payload[4:])
	wr := ses.GetResponser().MysqlRrWr()
	for count > 0 && len(c.batches) > 0 {
		b := c.batches[0].data
		n := min(int(count), b.RowCount()-c.offset)
		window, err := b.Window(c.offset, c.offset+n)
		if err != nil {
			return err
		}
		if err = wr.Write(execCtx, nil, window); err != nil {
			return err
		}
		count -= uint32(n)
		c.offset += n
		if c.offset == b.RowCount() {
			c.releaseFront()
		}
	}
	status := ses.GetTxnHandler().GetServerStatus()
	if len(c.batches) == 0 {
		stmt.closeCursor()
		return wr.WriteEOFOrOK(0, status|SERVER_STATUS_LAST_ROW_SENT)
	}
	return wr.WriteEOFOrOK(0, status|SERVER_STATUS_CURSOR_EXISTS)
}
