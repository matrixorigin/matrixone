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

package function

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
)

// Lock and update in the caller's statement. Only the outer compiler may
// roll back its workspace and retry after a conflicting commit.
func sequenceSQL(proc *process.Process, db, sql string) ([]any, error) {
	if proc.GetTxnOperator() == nil {
		return nil, moerr.NewInternalError(proc.Ctx, "sequence: txn operator is nil")
	}
	if err := proc.Ctx.Err(); err != nil {
		return nil, err
	}
	accountID, err := defines.GetAccountId(proc.Ctx)
	if err != nil {
		return nil, err
	}
	v, _ := runtime.ServiceRuntime(proc.GetService()).GetGlobalVariables(runtime.InternalSQLExecutor)
	exec, ok := v.(executor.SQLExecutor)
	if !ok {
		return nil, moerr.NewInternalError(proc.Ctx, "sequence: internal SQL executor is unavailable")
	}
	lowerCaseTableNames := int64(1)
	if resolve := proc.GetResolveVariableFunc(); resolve != nil {
		if value, resolveErr := resolve("lower_case_table_names", true, false); resolveErr == nil {
			if resolved, ok := value.(int64); ok {
				lowerCaseTableNames = resolved
			}
		}
	}
	opts := executor.Options{}.WithTxn(proc.GetTxnOperator()).
		WithDisableIncrStatement().WithAccountID(accountID).WithDatabase(db).
		WithLowerCaseTableNames(&lowerCaseTableNames).
		WithTimeZone(proc.GetSessionInfo().TimeZone).
		WithResolveVariableFunc(proc.GetResolveVariableFunc()).WithFrontend(proc.Base.IsFrontend)
	if proc.GetSessionInfo().LockWaitTimeoutSet {
		opts = opts.WithLockWaitTimeout(time.Duration(proc.GetSessionInfo().LockWaitTimeout) * time.Second)
	}
	// Only the validated sequence metadata write may bypass the frontend DML guard.
	ctx := context.WithValue(proc.Ctx, defines.BgKey{}, true)
	res, err := exec.Exec(ctx, sql, opts)
	if err != nil {
		return nil, err
	}
	defer res.Close()
	if err := proc.Ctx.Err(); err != nil {
		return nil, err
	}
	return sequenceMetadata(proc.Ctx, res)
}

// A write has no result. A metadata read has one row, with four sequence
// values of the declared integer type followed by increment, cycle and called.
func sequenceMetadata(ctx context.Context, res executor.Result) ([]any, error) {
	var row []any
	var err error
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		if rows != 1 || row != nil || len(cols) < 7 {
			err = moerr.NewInternalError(ctx, "invalid sequence metadata shape")
			return false
		}
		row = make([]any, 7)
		for i, col := range cols[:7] {
			if col == nil || col.Length() != 1 || col.IsConstNull() || col.GetNulls().Contains(0) {
				err = moerr.NewInternalError(ctx, "null sequence metadata")
				return false
			}
			typ := col.GetType().Oid
			if (i < 4 && typ != cols[0].GetType().Oid) || (i == 4 && typ != types.T_int64) || (i >= 5 && typ != types.T_bool) {
				err = moerr.NewInternalError(ctx, "invalid sequence metadata type")
				return false
			}
			if i == 0 {
				switch typ {
				case types.T_int16, types.T_int32, types.T_int64, types.T_uint16, types.T_uint32, types.T_uint64:
				default:
					err = moerr.NewInternalError(ctx, "invalid sequence value type")
					return false
				}
			}
			row[i] = vector.GetAny(col, 0, false)
		}
		return true
	})
	return row, err
}

func sequenceTableName(db, table string) string {
	return "`" + strings.ReplaceAll(db, "`", "``") + "`.`" + strings.ReplaceAll(table, "`", "``") + "`"
}

// requireSequence verifies the catalog-owned relation kind before a sequence
// function reads or writes the relation's sequence-shaped row. The property
// list is metadata, not an API with a fixed order, so inspect the relkind key
// explicitly and fail closed on missing or conflicting markers.
func requireSequence(ctx context.Context, rel engine.Relation) error {
	td, err := rel.TableDefs(ctx)
	if err != nil {
		return err
	}

	var foundSequence, foundOther bool
	for _, def := range td {
		properties, ok := def.(*engine.PropertiesDef)
		if !ok || properties == nil {
			continue
		}
		for _, property := range properties.Properties {
			if property.Key != catalog.SystemRelAttr_Kind {
				continue
			}
			if property.Value == catalog.SystemSequenceRel {
				foundSequence = true
			} else {
				foundOther = true
			}
		}
	}
	if !foundSequence || foundOther {
		return moerr.NewInternalError(ctx, "Table input is not a sequence")
	}
	return nil
}

func readSequenceMetadata(proc *process.Process, db, table string) ([]any, error) {
	row, err := sequenceSQL(proc, db, "select * from "+sequenceTableName(db, table)+" for update")
	if err == nil && row == nil {
		return nil, moerr.NewInternalError(proc.Ctx, "Failed to get sequence meta data.")
	}
	return row, err
}

// Nextval advances each sequence in the caller's transaction and publishes its
// current and last values to the session.
func Nextval(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	ivec := vector.GenerateFunctionStrParameter(ivecs[0])
	e := proc.Ctx.Value(defines.EngineKey{}).(engine.Engine)
	txn := proc.GetTxnOperator()
	if txn == nil {
		return moerr.NewInternalError(proc.Ctx, "Nextval: txn operator is nil")
	}

	var dbHandler engine.Database
	db := proc.GetSessionInfo().Database
	byName := make(map[string]*sequenceCursor)
	byID := make(map[uint64]*sequenceCursor)
	var ordered []*sequenceCursor
	var last *sequenceCursor
	for i := 0; i < length; i++ {
		name, null := ivec.GetStrValue(uint64(i))
		if null {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		// Acquire only for a non-NULL input. Keep the gate through all writes
		// so sibling pipelines cannot allocate the same starting values.
		if dbHandler == nil {
			release, err := proc.AcquireSequence(proc.Ctx)
			if err != nil {
				return err
			}
			defer release()
			dbHandler, err = e.Database(proc.Ctx, db, txn)
			if err != nil {
				return err
			}
		}
		// Resolve lazily in input order so an earlier exhaustion wins over
		// a later invalid name. Different spellings can identify one table.
		cur := byName[string(name)]
		if cur == nil {
			table := string(name)
			rel, err := dbHandler.Relation(proc.Ctx, table, nil)
			if err != nil {
				return err
			}
			id := rel.GetTableID(proc.Ctx)
			cur = byID[id]
			if cur == nil {
				cur, err = openSequenceCursor(proc, rel, db, table)
				if err != nil {
					return err
				}
				byID[id] = cur
				ordered = append(ordered, cur)
			}
			byName[table] = cur
		}
		value, ok := cur.next()
		if !ok {
			return moerr.NewInternalErrorf(proc.Ctx, "Reached maximum value of sequence %s", name)
		}
		cur.value = value
		if err := rs.AppendBytes(functionUtil.QuickStrToBytes(value), false); err != nil {
			return err
		}
		last = cur
	}

	// Persist once per sequence in first-use order. Publish session state
	// only after all writes succeed, with LASTVAL from the last non-NULL row.
	for _, cur := range ordered {
		query := fmt.Sprintf("update %s set last_seq_num = %s, is_called = true", sequenceTableName(db, cur.table), cur.value)
		if _, err := sequenceSQL(proc, db, query); err != nil {
			return err
		}
	}
	for id, cur := range byID {
		proc.Sequence().RecordValue(id, cur.value)
	}
	if last != nil {
		proc.Sequence().SetLastValue(last.value)
	}
	return nil
}

type sequenceCursor struct {
	table string
	value string
	next  func() (string, bool)
}

func openSequenceCursor(proc *process.Process, rel engine.Relation, db, table string) (*sequenceCursor, error) {
	if err := requireSequence(proc.Ctx, rel); err != nil {
		return nil, err
	}
	if err := proc.GetSessionInfo().SqlHelper.CheckDatabaseWrite(proc.Ctx, db); err != nil {
		return nil, err
	}
	values, err := readSequenceMetadata(proc, db, table)
	if err != nil {
		return nil, err
	}
	cur := &sequenceCursor{table: table}
	incr := values[4].(int64)
	switch values[0].(type) {
	case int16:
		cur.next = sequenceNext[int16](values, incr > math.MaxInt16 || incr < math.MinInt16)
	case int32:
		cur.next = sequenceNext[int32](values, false)
	case int64:
		cur.next = sequenceNext[int64](values, false)
	case uint16:
		cur.next = sequenceNext[uint16](values, incr > math.MaxUint16 || -incr > math.MaxUint16)
	case uint32:
		cur.next = sequenceNext[uint32](values, incr > math.MaxUint32 || -incr > math.MaxUint32)
	case uint64:
		cur.next = sequenceNext[uint64](values, false)
	default:
		return nil, moerr.NewInternalError(proc.Ctx, "invalid sequence value type")
	}
	return cur, nil
}

func makePosIncr[T constraints.Integer](incr int64) T {
	if incr < 0 {
		return T(-incr)
	}
	return T(incr)
}

// sequenceNext retains the declared integer width for overflow and cycle
// checks. The second result is false when a non-cycling sequence runs out.
func sequenceNext[T constraints.Integer](values []any, tooWide bool) func() (string, bool) {
	last, minv, maxv := values[0].(T), values[1].(T), values[2].(T)
	incr := values[4].(int64)
	cycle, called := values[5].(bool), values[6].(bool)
	step, minus := makePosIncr[T](incr), incr < 0
	return func() (string, bool) {
		if called {
			var next T
			if minus {
				next = last - step
			} else {
				next = last + step
			}
			outOfRange := tooWide || (minus && (next < minv || next > last)) || (!minus && (next > maxv || next < last))
			if outOfRange {
				if !cycle {
					return "", false
				}
				if minus {
					next = maxv
				} else {
					next = minv
				}
			}
			last = next
		} else {
			called = true
		}
		return fmt.Sprint(last), true
	}
}

func Setval(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) (err error) {
	rs := vector.MustFunctionResult[types.Varlena](result)
	tblnames := vector.GenerateFunctionStrParameter(ivecs[0])
	setnums := vector.GenerateFunctionStrParameter(ivecs[1])
	var iscalled vector.FunctionParameterWrapper[bool]
	if len(ivecs) > 2 {
		iscalled = vector.GenerateFunctionFixedTypeParameter[bool](ivecs[2])
	}

	// Txn
	e := proc.Ctx.Value(defines.EngineKey{}).(engine.Engine)
	txn := proc.GetTxnOperator()
	if txn == nil {
		return moerr.NewInternalError(proc.Ctx, "Setval: txn operator is nil")
	}

	for i := uint64(0); i < uint64(length); i++ {
		tn, tnNull := tblnames.GetStrValue(i)
		sn, snNull := setnums.GetStrValue(i)
		isc := true
		iscNull := false
		if iscalled != nil {
			isc, iscNull = iscalled.GetValue(i)
		}

		if tnNull || snNull || iscNull {
			if err = rs.AppendBytes(nil, true); err != nil {
				return
			}
		} else {
			var res string
			release, gateErr := proc.AcquireSequence(proc.Ctx)
			if gateErr != nil {
				return gateErr
			}
			func() {
				defer release()
				res, err = setval(string(tn), string(sn), isc, proc, txn, e)
			}()
			if err == nil {
				err = rs.AppendBytes(functionUtil.QuickStrToBytes(res), false)
			}
			if err != nil {
				return
			}
		}
	}
	return
}

func setval(tblname, setnum string, iscalled bool, proc *process.Process, txn client.TxnOperator, e engine.Engine) (string, error) {
	db := proc.GetSessionInfo().Database
	dbHandler, err := e.Database(proc.Ctx, db, txn)
	if err != nil {
		return "", err
	}
	rel, err := dbHandler.Relation(proc.Ctx, tblname, nil)
	if err != nil {
		return "", err
	}
	if err := requireSequence(proc.Ctx, rel); err != nil {
		return "", err
	}
	if err := proc.GetSessionInfo().SqlHelper.CheckDatabaseWrite(proc.Ctx, db); err != nil {
		return "", err
	}

	values, err := readSequenceMetadata(proc, db, tblname)
	if err != nil {
		return "", err
	}

	switch values[0].(type) {
	case int16:
		minv, maxv := values[1].(int16), values[2].(int16)
		// Parse and compare.
		setnum, err := strconv.ParseInt(setnum, 10, 64)
		if err != nil {
			return "", err
		}
		snum := int16(setnum)
		if snum < minv || snum > maxv {
			return "", moerr.NewInternalError(proc.Ctx, "Set value is not in range (minvalue, maxvlue).")
		}
		return setVal(proc, snum, iscalled, rel, db, tblname)
	case int32:
		minv, maxv := values[1].(int32), values[2].(int32)
		setnum, err := strconv.ParseInt(setnum, 10, 64)
		if err != nil {
			return "", err
		}
		snum := int32(setnum)
		if snum < minv || snum > maxv {
			return "", moerr.NewInternalError(proc.Ctx, "Set value is not in range (minvalue, maxvlue).")
		}
		return setVal(proc, snum, iscalled, rel, db, tblname)
	case int64:
		minv, maxv := values[1].(int64), values[2].(int64)
		setnum, err := strconv.ParseInt(setnum, 10, 64)
		if err != nil {
			return "", err
		}
		snum := setnum
		if snum < minv || snum > maxv {
			return "", moerr.NewInternalError(proc.Ctx, "Set value is not in range (minvalue, maxvlue).")
		}
		return setVal(proc, snum, iscalled, rel, db, tblname)
	case uint16:
		minv, maxv := values[1].(uint16), values[2].(uint16)
		setnum, err := strconv.ParseUint(setnum, 10, 64)
		if err != nil {
			return "", err
		}
		snum := uint16(setnum)
		if snum < minv || snum > maxv {
			return "", moerr.NewInternalError(proc.Ctx, "Set value is not in range (minvalue, maxvlue).")
		}
		return setVal(proc, snum, iscalled, rel, db, tblname)
	case uint32:
		minv, maxv := values[1].(uint32), values[2].(uint32)
		setnum, err := strconv.ParseUint(setnum, 10, 64)
		if err != nil {
			return "", err
		}
		snum := uint32(setnum)
		if snum < minv || snum > maxv {
			return "", moerr.NewInternalError(proc.Ctx, "Set value is not in range (minvalue, maxvlue).")
		}
		return setVal(proc, snum, iscalled, rel, db, tblname)
	case uint64:
		minv, maxv := values[1].(uint64), values[2].(uint64)
		setnum, err := strconv.ParseUint(setnum, 10, 64)
		if err != nil {
			return "", err
		}
		snum := uint64(setnum)
		if snum < minv || snum > maxv {
			return "", moerr.NewInternalError(proc.Ctx, "Set value is not in range (minvalue, maxvlue).")
		}
		return setVal(proc, snum, iscalled, rel, db, tblname)
	}
	return "", moerr.NewInternalError(proc.Ctx, "Wrong types of sequence number or failed to read the sequence table")
}

func setVal[T constraints.Integer](proc *process.Process, setv T, setisCalled bool, rel engine.Relation, db, tbl string) (string, error) {
	_, err := sequenceSQL(proc, db, fmt.Sprintf("update %s set last_seq_num = %d", sequenceTableName(db, tbl), setv))
	if err != nil {
		return "", err
	}

	ress := fmt.Sprint(setv)
	if setisCalled {
		tblId := rel.GetTableID(proc.Ctx)

		proc.Sequence().RecordValue(tblId, ress)

		// Only set lastvalue when it is already initialized.
		if proc.Sequence().LastValue() != "" {
			proc.Sequence().SetLastValue(ress)
		}
	}

	return ress, nil
}

func Currval(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) (err error) {
	rs := vector.MustFunctionResult[types.Varlena](result)
	ivec := vector.GenerateFunctionStrParameter(ivecs[0])

	// Here is the transaction
	e := proc.Ctx.Value(defines.EngineKey{}).(engine.Engine)
	txn := proc.GetTxnOperator()
	if txn == nil {
		return moerr.NewInternalError(proc.Ctx, "Currval: txn operator is nil")
	}
	release, err := proc.AcquireSequence(proc.Ctx)
	if err != nil {
		return err
	}
	defer release()

	dbHandler, err := e.Database(proc.Ctx, proc.GetSessionInfo().Database, txn)
	if err != nil {
		return
	}

	for i := uint64(0); i < uint64(length); i++ {
		v, null := ivec.GetStrValue(i)
		if null {
			if err = rs.AppendBytes(nil, true); err != nil {
				return
			}
		} else {
			var rel engine.Relation
			rel, err = dbHandler.Relation(proc.Ctx, string(v), nil)
			if err != nil {
				return
			}
			tblId := rel.GetTableID(proc.Ctx)
			value, exists := proc.Sequence().Value(tblId)
			if !exists {
				err = moerr.NewInternalErrorf(proc.Ctx, "Currvalue of %s in current session is not initialized", v)
				return
			}
			err = rs.AppendBytes(functionUtil.QuickStrToBytes(value), false)
			if err != nil {
				return
			}
		}
	}
	return
}

func Lastval(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) (err error) {
	release, err := proc.AcquireSequence(proc.Ctx)
	if err != nil {
		return err
	}
	defer release()
	// Get last value
	lastv := proc.Sequence().LastValue()
	if lastv == "" {
		return moerr.NewInternalError(proc.Ctx, "Last value of current session is not initialized.")
	}

	rs := vector.MustFunctionResult[types.Varlena](result)
	for i := uint64(0); i < uint64(length); i++ {
		if err = rs.AppendBytes(functionUtil.QuickStrToBytes(lastv), false); err != nil {
			return
		}
	}
	return
}
