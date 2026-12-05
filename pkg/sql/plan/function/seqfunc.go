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
	"bytes"
	"fmt"
	"math"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
)

// Sequence metadata SQL shares the caller's transaction. Check cancellation
// before and after the call, before publishing its result to session state.
func sequenceSQL(proc *process.Process, sql string) ([][]interface{}, error) {
	if err := proc.Ctx.Err(); err != nil {
		return nil, err
	}
	result, err := proc.GetSessionInfo().SqlHelper.ExecSqlWithCtx(proc.Ctx, sql)
	if err != nil {
		return nil, err
	}
	if err := proc.Ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func readSequenceMetadata(proc *process.Process, db, table string) ([]interface{}, error) {
	rows, err := sequenceSQL(proc, fmt.Sprintf("select * from `%s`.`%s`", db, table))
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 || len(rows[0]) < 7 {
		return nil, moerr.NewInternalError(proc.Ctx, "Failed to get sequence meta data.")
	}
	return rows[0], nil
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

	for i := 0; i < length; {
		name, null := ivec.GetStrValue(uint64(i))
		if null {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			i++
			continue
		}

		// One sequence metadata read and update suffices for consecutive rows.
		// Keep the entire read/compute/write and session publication under the
		// existing gate so sibling pipelines cannot allocate the same values.
		end := i + 1
		for end < length {
			next, nextNull := ivec.GetStrValue(uint64(end))
			if nextNull || !bytes.Equal(name, next) {
				break
			}
			end++
		}
		release, err := proc.AcquireSequence(proc.Ctx)
		if err != nil {
			return err
		}
		err = func() error {
			defer release()
			return nextval(string(name), end-i, rs, proc, e, txn)
		}()
		if err != nil {
			return err
		}
		i = end
	}
	return nil
}

func nextval(tblname string, count int, rs *vector.FunctionResult[types.Varlena], proc *process.Process, e engine.Engine, txn client.TxnOperator) error {
	db := proc.GetSessionInfo().Database
	dbHandler, err := e.Database(proc.Ctx, db, txn)
	if err != nil {
		return err
	}
	rel, err := dbHandler.Relation(proc.Ctx, tblname, nil)
	if err != nil {
		return err
	}

	td, err := rel.TableDefs(proc.Ctx)
	if err != nil {
		return err
	}
	if td[len(td)-1].(*engine.PropertiesDef).Properties[0].Value != catalog.SystemSequenceRel {
		return moerr.NewInternalError(proc.Ctx, "Table input is not a sequence")
	}
	if err := proc.GetSessionInfo().SqlHelper.CheckDatabaseWrite(proc.Ctx, db); err != nil {
		return err
	}

	values, err := readSequenceMetadata(proc, db, tblname)
	if err != nil {
		return err
	}
	switch values[0].(type) {
	case int16:
		incr := values[4].(int64)
		return nextvalValues[int16](values, count, incr > math.MaxInt16 || incr < math.MinInt16, rs, proc, rel, db, tblname)
	case int32:
		return nextvalValues[int32](values, count, false, rs, proc, rel, db, tblname)
	case int64:
		return nextvalValues[int64](values, count, false, rs, proc, rel, db, tblname)
	case uint16:
		incr := values[4].(int64)
		return nextvalValues[uint16](values, count, incr > math.MaxUint16 || -incr > math.MaxUint16, rs, proc, rel, db, tblname)
	case uint32:
		incr := values[4].(int64)
		return nextvalValues[uint32](values, count, incr > math.MaxUint32 || -incr > math.MaxUint32, rs, proc, rel, db, tblname)
	case uint64:
		return nextvalValues[uint64](values, count, false, rs, proc, rel, db, tblname)
	}
	return moerr.NewInternalError(proc.Ctx, "Wrong types of sequence number or failed to read the sequence table")
}

func makePosIncr[T constraints.Integer](incr int64) T {
	if incr < 0 {
		return T(-incr)
	}
	return T(incr)
}

func nextvalValues[T constraints.Integer](values []interface{}, count int, tooWide bool, rs *vector.FunctionResult[types.Varlena], proc *process.Process, rel engine.Relation, db, tbl string) error {
	last, minv, maxv := values[0].(T), values[1].(T), values[2].(T)
	incr := values[4].(int64)
	cycle, called := values[5].(bool), values[6].(bool)
	initiallyCalled := called
	step, minus := makePosIncr[T](incr), incr < 0
	var value string

	// Compute the batch first so exhaustion cannot publish a partial update.
	for i := 0; i < count; i++ {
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
					return moerr.NewInternalErrorf(proc.Ctx, "Reached maximum value of sequence %s", tbl)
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
		value = fmt.Sprint(last)
		if err := rs.AppendBytes(functionUtil.QuickStrToBytes(value), false); err != nil {
			return err
		}
	}

	var query string
	if !initiallyCalled && count == 1 {
		query = fmt.Sprintf("update `%s`.`%s` set is_called = true", db, tbl)
	} else if !initiallyCalled {
		query = fmt.Sprintf("update `%s`.`%s` set last_seq_num = %d, is_called = true", db, tbl, last)
	} else {
		query = fmt.Sprintf("update `%s`.`%s` set last_seq_num = %d", db, tbl, last)
	}
	if _, err := sequenceSQL(proc, query); err != nil {
		return err
	}
	proc.Sequence().RecordValue(rel.GetTableID(proc.Ctx), value)
	proc.Sequence().SetLastValue(value)
	return nil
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
	_, err := sequenceSQL(proc, fmt.Sprintf("update `%s`.`%s` set last_seq_num = %d", db, tbl, setv))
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
