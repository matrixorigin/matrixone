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
func sequenceSQL(proc *process.Process, db, sql string) (*SequenceMetadata, error) {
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

// SequenceMetadata owns the values and type from one locking read. The
// executor releases the result vectors before the caller uses this snapshot.
type SequenceMetadata struct {
	ValueType      types.Type
	Last, Min, Max any
	Increment      int64
	Cycle, Called  bool
}

// A write has no result. A metadata read has one row, with four sequence
// values of the declared integer type followed by increment, cycle and called.
func sequenceMetadata(ctx context.Context, res executor.Result) (*SequenceMetadata, error) {
	var row *SequenceMetadata
	var err error
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		if rows != 1 || row != nil || len(cols) < 7 {
			err = moerr.NewInternalError(ctx, "invalid sequence metadata shape")
			return false
		}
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
		}
		row = &SequenceMetadata{
			ValueType: *cols[0].GetType(),
			Last:      vector.GetAny(cols[0], 0, false),
			Min:       vector.GetAny(cols[1], 0, false),
			Max:       vector.GetAny(cols[2], 0, false),
			Increment: vector.GetFixedAtNoTypeCheck[int64](cols[4], 0),
			Cycle:     vector.GetFixedAtNoTypeCheck[bool](cols[5], 0),
			Called:    vector.GetFixedAtNoTypeCheck[bool](cols[6], 0),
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
	if source, ok := rel.(interface{ ValidatedCatalogKind() (string, bool) }); ok {
		if kind, valid := source.ValidatedCatalogKind(); valid {
			if kind == catalog.SystemSequenceRel {
				return nil
			}
			return moerr.NewInternalError(ctx, "Table input is not a sequence")
		}
	}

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

// ReadSequenceMetadata locks and validates the one sequence row in the caller's
// transaction. ALTER and value allocation must observe the same position.
func ReadSequenceMetadata(proc *process.Process, rel engine.Relation, db, table string) (*SequenceMetadata, error) {
	if err := requireSequence(proc.Ctx, rel); err != nil {
		return nil, err
	}
	if err := proc.GetSessionInfo().SqlHelper.CheckDatabaseWrite(proc.Ctx, db); err != nil {
		return nil, err
	}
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
		if err := writeSequenceValue(proc, db, cur.table, cur.value, true); err != nil {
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
	values, err := ReadSequenceMetadata(proc, rel, db, table)
	if err != nil {
		return nil, err
	}
	cur := &sequenceCursor{table: table}
	switch values.Last.(type) {
	case int16:
		cur.next = sequenceNext[int16](values)
	case int32:
		cur.next = sequenceNext[int32](values)
	case int64:
		cur.next = sequenceNext[int64](values)
	case uint16:
		cur.next = sequenceNext[uint16](values)
	case uint32:
		cur.next = sequenceNext[uint32](values)
	case uint64:
		cur.next = sequenceNext[uint64](values)
	default:
		return nil, moerr.NewInternalError(proc.Ctx, "invalid sequence value type")
	}
	return cur, nil
}

// AdvanceSequence checks the distance to the bound before narrowing the step.
// Unsigned subtraction is exact for ordered endpoints even across zero and
// the entire int64 range. Negating after conversion also handles MinInt64.
func AdvanceSequence[T constraints.Integer](last, minv, maxv T, incr int64) (T, bool) {
	if incr < 0 {
		if last < minv || -uint64(incr) > uint64(last)-uint64(minv) {
			return last, false
		}
	} else if last > maxv || uint64(incr) > uint64(maxv)-uint64(last) {
		return last, false
	}
	return T(uint64(last) + uint64(incr)), true
}

// sequenceNext returns false when a non-cycling sequence runs out.
func sequenceNext[T constraints.Integer](values *SequenceMetadata) func() (string, bool) {
	last, minv, maxv := values.Last.(T), values.Min.(T), values.Max.(T)
	incr := values.Increment
	cycle, called := values.Cycle, values.Called
	restart := minv
	if incr < 0 {
		restart = maxv
	}
	return func() (string, bool) {
		if !called {
			called = true
		} else if next, ok := AdvanceSequence(last, minv, maxv, incr); ok {
			last = next
		} else if cycle {
			last = restart
		} else {
			return "", false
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
	values, err := ReadSequenceMetadata(proc, rel, db, tblname)
	if err != nil {
		return "", err
	}

	// Compare at the input width so a narrow cast cannot wrap into range.
	var value string
	switch minv := values.Min.(type) {
	case int16:
		value, err = checkedSequenceValue(proc.Ctx, setnum, minv, values.Max.(int16))
	case int32:
		value, err = checkedSequenceValue(proc.Ctx, setnum, minv, values.Max.(int32))
	case int64:
		value, err = checkedSequenceValue(proc.Ctx, setnum, minv, values.Max.(int64))
	case uint16:
		value, err = checkedSequenceValue(proc.Ctx, setnum, minv, values.Max.(uint16))
	case uint32:
		value, err = checkedSequenceValue(proc.Ctx, setnum, minv, values.Max.(uint32))
	case uint64:
		value, err = checkedSequenceValue(proc.Ctx, setnum, minv, values.Max.(uint64))
	default:
		return "", moerr.NewInternalError(proc.Ctx, "invalid sequence value type")
	}
	if err != nil {
		return "", err
	}
	if err := writeSequenceValue(proc, db, tblname, value, iscalled); err != nil {
		return "", err
	}
	if iscalled {
		proc.Sequence().RecordValue(rel.GetTableID(proc.Ctx), value)
		// Only NEXTVAL initializes LASTVAL.
		if proc.Sequence().LastValue() != "" {
			proc.Sequence().SetLastValue(value)
		}
	}
	return value, nil
}

func checkedSequenceValue[T constraints.Integer](ctx context.Context, input string, minv, maxv T) (string, error) {
	if ^T(0) < 0 { // signed sequence, even if both bounds are positive
		v, err := strconv.ParseInt(input, 10, 64)
		if err == nil && v >= int64(minv) && v <= int64(maxv) {
			return strconv.FormatInt(v, 10), nil
		}
	} else {
		v, err := strconv.ParseUint(input, 10, 64)
		if err == nil && v >= uint64(minv) && v <= uint64(maxv) {
			return strconv.FormatUint(v, 10), nil
		}
	}
	return "", moerr.NewInvalidInputf(ctx, "SETVAL requires a value between %d and %d", minv, maxv)
}

// NEXTVAL and SETVAL(true) consume the position atomically. In 4.2,
// SETVAL(false) moves the position without changing its consumption state.
func writeSequenceValue(proc *process.Process, db, table, value string, called bool) error {
	sql := "update " + sequenceTableName(db, table) + " set last_seq_num = " + value
	if called {
		sql += ", is_called = true"
	}
	_, err := sequenceSQL(proc, db, sql)
	return err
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
