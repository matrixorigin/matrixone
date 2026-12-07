// Copyright 2025 MatrixOne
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

package cdc

import (
	"context"
	"database/sql"
	"regexp"
	"strings"
	"testing"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// --------------------------------------------------------------------------------
// Bound-tree builders matching the persisted generated-expression shapes that
// the real binder produces (proven by the instrumented e2e fence dump):
//
//	int g AS (a + 1):
//	  Cast(result=int32, funcid-cast, argc=2) {
//	    Plus(result=int64, funcid-+, argc=2) {
//	      Cast(result=int64) { ColRef(pos of a, typ=int32) ; Expr_T(typ=int64) }
//	    ,
//	      Lit(I64Val 1, typ=int64) ... wrapped entries below follow the same shapes }
//	    , Expr_T(typ=int32) }
//
// The positive pins here keep the real persisted layout: explicit cast nodes,
// pos-only column references (empty names), int64 literals and Expr_T markers.
// --------------------------------------------------------------------------------

func genSigColRef(pos int32, typ int32) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{ColPos: pos},
		},
		Typ: plan.Type{Id: typ},
	}
}

func genSigI64(v int64) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: v},
			},
		},
		Typ: plan.Type{Id: int32(types.T_int64)},
	}
}

func genSigTargetType(typ int32) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_T{T: &plan.TargetType{}},
		Typ:  plan.Type{Id: typ},
	}
}

func genSigCast(resultTyp int32, args ...*plan.Expr) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "cast", Obj: 90194313216},
				Args: args,
			},
		},
		Typ: plan.Type{Id: resultTyp},
	}
}

func genSigFunc(name string, resultTyp int32, args ...*plan.Expr) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: name},
				Args: args,
			},
		},
		Typ: plan.Type{Id: resultTyp},
	}
}

func genSigStrLit(v string, typ int32) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_Sval{Sval: v},
			},
		},
		Typ: plan.Type{Id: typ},
	}
}

// genSigOrdinaryBelow is the actual-class predicate for a layout whose
// ordinary replicated base columns are exactly the ordinals below the first
// generated column: every ordinal at or past it is a generated slot.
func genSigOrdinaryBelow(firstGenerated int32) func(int32) bool {
	return func(ordinal int32) bool { return ordinal >= 0 && ordinal < firstGenerated }
}

// genSigOrdinaryAt is the actual-class predicate for a concrete visible
// layout: exactly the listed ordinals are ordinary replicated base columns,
// at any position - including ordinary columns declared AFTER the first
// generated column (MatrixOne supports forward references to them).
func genSigOrdinaryAt(ordinary ...int32) func(int32) bool {
	return func(ordinal int32) bool {
		for _, o := range ordinary {
			if ordinal == o {
				return true
			}
		}
		return false
	}
}

// genSigOrdinaryAll is the actual-class predicate for a generated-free
// visible layout: every visible ordinal is an ordinary replicated base
// column.
func genSigOrdinaryAll() func(int32) bool {
	return func(ordinal int32) bool { return ordinal >= 0 }
}

// genSigPersistedAPlusOne reproduces the persisted shape of int g AS (a+1).
func genSigPersistedAPlusOne(aPos int32) *plan.Expr {
	innerPlus := genSigFunc("+", int32(types.T_int64),
		genSigCast(int32(types.T_int64), genSigColRef(aPos, int32(types.T_int32)), genSigTargetType(int32(types.T_int64))),
		genSigI64(1))
	return genSigCast(int32(types.T_int32), innerPlus, genSigTargetType(int32(types.T_int32)))
}

func TestCDCGeneratedExprSafePersistedShapes(t *testing.T) {
	int32ID := int32(types.T_int32)
	int64ID := int32(types.T_int64)

	// Positive: persisted int arithmetic (a + 1)Stored real layout.
	require.True(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: genSigPersistedAPlusOne(1), IsStored: true},
		genSigOrdinaryBelow(2), types.T_int32))

	// Positive: int multiply with the same persisted layout.
	mul := genSigFunc("*", int64ID,
		genSigCast(int64ID, genSigColRef(0, int32ID), genSigTargetType(int64ID)),
		genSigI64(10))
	require.True(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: genSigFunc("+", int64ID, mul, genSigI64(1)), IsStored: true},
		genSigOrdinaryBelow(2), types.T_int64))

	// Positive: constant WKT geometry constructor over a string literal.
	geom := genSigFunc("st_geomfromtext", int32(types.T_geometry), genSigStrLit("POINT(1 2)", int32(types.T_varchar)))
	require.True(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: geom, IsStored: true},
		genSigOrdinaryBelow(4), types.T_geometry))
	geomSrid := genSigFunc("st_geomfromtext", int32(types.T_geometry), genSigStrLit("POINT(1 2)", int32(types.T_varchar)), genSigI64(0))
	require.True(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: geomSrid, IsStored: true},
		genSigOrdinaryBelow(4), types.T_geometry))

	// Negative: session-context functions are fenced regardless of casts:
	// FROM_UNIXTIME reads the session time zone.
	fromUnix := genSigFunc("from_unixtime", int32(types.T_datetime), genSigColRef(0, int32ID))
	withDateCast := genSigCast(int32(types.T_date), fromUnix, genSigTargetType(int32(types.T_date)))
	require.False(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: withDateCast, IsStored: true},
		genSigOrdinaryBelow(2), types.T_date))

	// Negative: a cast with a non int-family result stays fenced (the typed
	// DATE(TIMESTAMP) same-instant counterexample cannot slip through a cast).
	tsToDate := genSigCast(int32(types.T_date), genSigColRef(0, int32(types.T_timestamp)), genSigTargetType(int32(types.T_date)))
	require.False(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: tsToDate, IsStored: true},
		genSigOrdinaryBelow(2), types.T_date))

	// Negative: date(VARCHAR) resolved overload - non int result cast.
	charToDate := genSigCast(int32(types.T_date), genSigColRef(0, int32(types.T_varchar)), genSigTargetType(int32(types.T_date)))
	require.False(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: charToDate, IsStored: true},
		genSigOrdinaryBelow(2), types.T_date))

	// Negative: unknown function.
	require.False(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: genSigFunc("some_future_fn", int32ID, genSigI64(1)), IsStored: true},
		genSigOrdinaryBelow(2), types.T_int32))

	// Negative: a reference to a GENERATED column - the referenced ordinal
	// is a generated slot, not an ordinary replicated base column, whatever
	// position it sits at.
	require.False(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: genSigPersistedAPlusOne(2), IsStored: true},
		genSigOrdinaryBelow(2), types.T_int32))

	// Negative: missing typed tree is never admitted.
	require.False(t, CDCGeneratedExprSafe(&plan.GeneratedCol{}, genSigOrdinaryBelow(2), types.T_int32))
	require.False(t, CDCGeneratedExprSafe(nil, genSigOrdinaryBelow(2), types.T_int32))

	// Positive (forward reference): a generated expression may reference an
	// ordinary base column declared AFTER the first generated column - for
	// example (id INT PRIMARY KEY, g INT AS (a+1) STORED, a INT): g sits at
	// ordinal 1 and references the ordinary a at ordinal 2. The actual-class
	// predicate admits it; the old position rule rejected it.
	require.True(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: genSigPersistedAPlusOne(2), IsStored: true},
		genSigOrdinaryAt(0, 2), types.T_int32))

	// Negative (forward control): the same forward position is rejected when
	// the referenced column is itself generated - ordinary work is decided
	// by the actual class, not by the position.
	require.False(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: genSigPersistedAPlusOne(2), IsStored: true},
		genSigOrdinaryAt(0, 1), types.T_int32))

	// Negative (unavailable control): a reference past the visible ordinal
	// layout never resolves to an ordinary replicated column.
	require.False(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: genSigPersistedAPlusOne(5), IsStored: true},
		genSigOrdinaryAt(0, 2), types.T_int32))

	// Positive: a generated-free definition admits every visible ordinal.
	require.True(t, CDCGeneratedExprSafe(
		&plan.GeneratedCol{Expr: genSigPersistedAPlusOne(1), IsStored: true},
		genSigOrdinaryAll(), types.T_int32))
}

func genSigVisible(defs ...*plan.ColDef) []*plan.ColDef {
	return defs
}

func genSigOrdinary(name string, typ int32) *plan.ColDef {
	return &plan.ColDef{Name: name, Typ: plan.Type{Id: typ}}
}

// genSigGeneratedStored builds a stored int generated column of the persisted
// shape used by the positive fixtures.
func genSigGeneratedStored(name string, expr *plan.Expr, typ int32) *plan.ColDef {
	return &plan.ColDef{
		Name:         name,
		Typ:          plan.Type{Id: typ},
		GeneratedCol: &plan.GeneratedCol{Expr: expr, IsStored: true},
	}
}

// -------- classify contract oracles over a mocked admission queryer --------

// TestClassifyCDCGenerationOrdinaryTargetCopiesAllValues proves the W decision
// on an all-ordinary target: every visible source ordinal copies its
// materialized value, generated slots included, and the mapping stays
// insensitive for the per-DML signature fence.
func TestClassifyCDCGenerationOrdinaryTargetCopiesAllValues(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	sourceGenerated := genSigGeneratedStored("g", genSigPersistedAPlusOne(1), int32(types.T_int32))
	visible := genSigVisible(
		genSigOrdinary("id", int32(types.T_int32)),
		genSigOrdinary("a", int32(types.T_int32)),
		sourceGenerated,
	)

	sigRows := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"})
	for i, col := range visible {
		sigRows.AddRow(int64(i), col.Name, string(CDCColumnOrdinary), int64(1), int64(0))
	}
	mock.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(sigRows)

	info := &DbTableInfo{SinkDbName: "sdb", SinkTblName: "t"}
	contract, err := classifyCDCTargetGeneration(context.Background(), db, info, CDCSinkType_MO, visible)
	require.NoError(t, err)
	require.NotNil(t, contract)
	require.Equal(t, []bool{true, true, true}, contract.Copy)
	require.Empty(t, contract.GeneratedOrdinals)
	// The copied source-generated slot makes this mapping projection
	// sensitive: its target layout drifts under the per-DML fence like any
	// schema-dependent projection.
	require.True(t, contract.ProjectionSensitive)
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestClassifyCDCGenerationGeneratedTargetAdmitsProofedOmission proves the G
// decision: the ordinary slot keeps copying while the proven compatible
// generated slot omits, with kind, safety and digest all checked.
func TestClassifyCDCGenerationGeneratedTargetAdmitsProofedOmission(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	sourceGenerated := genSigGeneratedStored("g", genSigPersistedAPlusOne(1), int32(types.T_int32))
	visible := genSigVisible(
		genSigOrdinary("id", int32(types.T_int32)),
		genSigOrdinary("a", int32(types.T_int32)),
		sourceGenerated,
	)
	// The guarded call returns the exact canonical typed digest of the
	// target column, byte-equal to the source side by proven DDL identity.
	targetDigest, targetDigestComplete := CDCColumnTypedDigestFromColDef(sourceGenerated, 2)
	require.True(t, targetDigestComplete, "the persisted int arithmetic tree must render completely")

	sigRows := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"})
	sigRows.AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(0))
	sigRows.AddRow(int64(1), "a", string(CDCColumnOrdinary), int64(1), int64(0))
	sigRows.AddRow(int64(2), "g", string(CDCColumnGeneratedStored), int64(1), int64(targetDigest))
	mock.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(sigRows)

	info := &DbTableInfo{SinkDbName: "sdb", SinkTblName: "t"}
	contract, err := classifyCDCTargetGeneration(context.Background(), db, info, CDCSinkType_MO, visible)
	require.NoError(t, err)
	require.Equal(t, []bool{true, true, false}, contract.Copy)
	require.Equal(t, []int32{2}, contract.GeneratedOrdinals)
	require.True(t, contract.ProjectionSensitive)
	require.True(t, CDCContractMatchesSignature(contract, []byte{CDCColumnOrdinary, CDCColumnOrdinary, CDCColumnGeneratedStored},
		[]uint64{0, 0, targetDigest}))
	require.False(t, CDCContractMatchesSignature(contract, []byte{CDCColumnOrdinary, CDCColumnOrdinary, CDCColumnGeneratedVirt},
		[]uint64{0, 0, targetDigest}))
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestClassifyCDCGenerationFencesDateAndDrift proves the distinct fenced
// failures: expression drift (digest mismatch), kind drift, session-context
// DATE expressions and the missing metadata boundary.
func TestClassifyCDCGenerationFencesDateAndDrift(t *testing.T) {
	ctx := context.Background()
	int32ID := int32(types.T_int32)

	// Digest mismatch: same name/type/kind with a different bound tree.
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	sourceGenerated := genSigGeneratedStored("g", genSigPersistedAPlusOne(1), int32ID)
	visible := genSigVisible(genSigOrdinary("id", int32ID), genSigOrdinary("a", int32ID), sourceGenerated)
	differentDigest, driftComplete := CDCColumnTypedDigestFromColDef(sourceGenerated, 2)
	require.True(t, driftComplete)
	differentDigest ^= 0x1
	sigRows := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"})
	sigRows.AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(0))
	sigRows.AddRow(int64(1), "a", string(CDCColumnOrdinary), int64(1), int64(0))
	sigRows.AddRow(int64(2), "g", string(CDCColumnGeneratedStored), int64(1), int64(differentDigest))
	mock.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(sigRows)
	_, err = classifyCDCTargetGeneration(ctx, db, &DbTableInfo{SinkDbName: "sdb", SinkTblName: "t"}, CDCSinkType_MO, visible)
	require.ErrorContains(t, err, "generated expression differs")
	require.NoError(t, mock.ExpectationsWereMet())
	_ = db.Close()

	// Kind drift: source stored, target virtual with equal digest.
	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	storedDigest, kindDriftComplete := CDCColumnTypedDigestFromColDef(sourceGenerated, 2)
	require.True(t, kindDriftComplete)
	rows2 := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"})
	rows2.AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(0))
	rows2.AddRow(int64(1), "a", string(CDCColumnOrdinary), int64(1), int64(0))
	rows2.AddRow(int64(2), "g", string(CDCColumnGeneratedVirt), int64(1), int64(storedDigest))
	mock2.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(rows2)
	_, err = classifyCDCTargetGeneration(ctx, db2, &DbTableInfo{SinkDbName: "sdb", SinkTblName: "t"}, CDCSinkType_MO, visible)
	require.ErrorContains(t, err, "generation kind differs")
	require.NoError(t, mock2.ExpectationsWereMet())
	_ = db2.Close()

	// Session-context expression: DATE from FROM_UNIXTIME stays fenced even
	// when the digest claims equality.
	db3, mock3, err := sqlmock.New()
	require.NoError(t, err)
	dateGen := &plan.ColDef{
		Name: "d",
		Typ:  plan.Type{Id: int32(types.T_date)},
		GeneratedCol: &plan.GeneratedCol{
			Expr: genSigCast(int32(types.T_date),
				genSigFunc("from_unixtime", int32(types.T_int64), genSigColRef(0, int32ID)),
				genSigTargetType(int32(types.T_date))),
			IsStored: true,
		},
	}
	digest3, dateComplete := CDCColumnTypedDigestFromColDef(dateGen, 2)
	require.True(t, dateComplete)
	rows3 := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"})
	rows3.AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(0))
	rows3.AddRow(int64(1), "n", string(CDCColumnOrdinary), int64(1), int64(0))
	rows3.AddRow(int64(2), "d", string(CDCColumnGeneratedStored), int64(1), int64(digest3))
	mock3.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(rows3)
	_, err = classifyCDCTargetGeneration(ctx, db3, &DbTableInfo{SinkDbName: "sdb", SinkTblName: "t"}, CDCSinkType_MO,
		genSigVisible(genSigOrdinary("id", int32ID), genSigOrdinary("n", int32ID), dateGen))
	require.ErrorContains(t, err, "session-context dependent generated expression")
	require.NoError(t, mock3.ExpectationsWereMet())
	_ = db3.Close()

	// Missing signature row: distinguished from an ordinary column.
	db4, mock4, err := sqlmock.New()
	require.NoError(t, err)
	emptyRows := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"})
	emptyRows.AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(0))
	mock4.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(emptyRows)
	_, err = classifyCDCTargetGeneration(ctx, db4, &DbTableInfo{SinkDbName: "sdb", SinkTblName: "t"}, CDCSinkType_MO, visible)
	require.ErrorContains(t, err, "has no generation metadata; the target schema is incomplete or denied")
	require.NoError(t, mock4.ExpectationsWereMet())
	_ = db4.Close()
}

// TestClassifyCDCGenerationMySQLOrdinaryCopyAndGeneratedFence pins the backend
// split: an ordinary MySQL target keeps copying source values (merge-base
// parity is preserved) while a generated target fails closed with the bounded
// alternative, before any DML or acknowledgement.
func TestClassifyCDCGenerationMySQLOrdinaryCopyAndGeneratedFence(t *testing.T) {
	ctx := context.Background()
	int32ID := int32(types.T_int32)
	sourceGenerated := genSigGeneratedStored("g", genSigPersistedAPlusOne(1), int32ID)
	visible := genSigVisible(genSigOrdinary("id", int32ID), genSigOrdinary("a", int32ID), sourceGenerated)

	// Ordinary target: EXTRA empty for every column copies all values.
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	extraRows := sqlmock.NewRows([]string{"column_name", "extra"})
	extraRows.AddRow("id", "")
	extraRows.AddRow("a", "")
	extraRows.AddRow("g", "DEFAULT_GENERATED")
	mock.ExpectQuery("SELECT column_name, extra FROM information_schema.columns").WillReturnRows(extraRows)
	contract, err := classifyCDCTargetGeneration(ctx, db, &DbTableInfo{SinkDbName: "mdb", SinkTblName: "t"}, CDCSinkType_MySQL, visible)
	require.NoError(t, err)
	require.Equal(t, []bool{true, true, true}, contract.Copy)
	require.Empty(t, contract.GeneratedOrdinals)
	require.NoError(t, mock.ExpectationsWereMet())
	_ = db.Close()

	// Generated target on MySQL: fenced unsupported recomputation.
	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	extraRows2 := sqlmock.NewRows([]string{"column_name", "extra"})
	extraRows2.AddRow("id", "")
	extraRows2.AddRow("a", "")
	extraRows2.AddRow("g", "VIRTUAL GENERATED")
	mock2.ExpectQuery("SELECT column_name, extra FROM information_schema.columns").WillReturnRows(extraRows2)
	_, err = classifyCDCTargetGeneration(ctx, db2, &DbTableInfo{SinkDbName: "mdb", SinkTblName: "t"}, CDCSinkType_MySQL, visible)
	require.ErrorContains(t, err, "generated recomputation is not supported")
	require.NoError(t, mock2.ExpectationsWereMet())
	_ = db2.Close()
}

// TestClassifyCDCGenerationWritableDecodeUnsupportedFences proves an ordinary
// writable target never silently accepts an undecodable generated payload: a
// geometry slot replicated into a writable column fails admission.
func TestClassifyCDCGenerationWritableDecodeUnsupportedFences(t *testing.T) {
	ctx := context.Background()
	geomGen := &plan.ColDef{
		Name: "gs",
		Typ:  plan.Type{Id: int32(types.T_geometry)},
		GeneratedCol: &plan.GeneratedCol{
			Expr:     genSigFunc("st_geomfromtext", int32(types.T_geometry), genSigStrLit("POINT(1 2)", int32(types.T_varchar))),
			IsStored: true,
		},
	}
	visible := genSigVisible(genSigOrdinary("id", int32(types.T_int32)), geomGen)

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	sigRows := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"})
	sigRows.AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(0))
	sigRows.AddRow(int64(1), "gs", string(CDCColumnOrdinary), int64(1), int64(0))
	mock.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(sigRows)
	_, err = classifyCDCTargetGeneration(ctx, db, &DbTableInfo{SinkDbName: "sdb", SinkTblName: "t"}, CDCSinkType_MO, visible)
	require.ErrorContains(t, err, "generated payload type cannot be decoded")
	require.NoError(t, mock.ExpectationsWereMet())
	_ = db.Close()
}

// TestCDCColumnTypedDigestFailClosed pins the shared depth bound: a tree the
// canonicalizer cannot render completely refuses (no aliasing between two
// erased deep trees) and is never session-free-proven either.
func TestCDCColumnTypedDigestFailClosed(t *testing.T) {
	var tail *plan.Expr = genSigI64(1)
	tail = genSigCast(int32(types.T_int64), tail, genSigTargetType(int32(types.T_int64)))
	for i := 0; i < 40; i++ {
		tail = genSigFunc("+", int32(types.T_int64), tail, genSigI64(1))
		tail = genSigCast(int32(types.T_int64), tail, genSigTargetType(int32(types.T_int64)))
	}
	deep := genSigGeneratedStored("deep", tail, int32(types.T_int64))
	digest, complete := CDCColumnTypedDigestFromColDef(deep, 1)
	require.False(t, complete, "a too-deep tree must refuse the digest")
	require.Zero(t, digest)
	require.False(t, CDCGeneratedExprSafe(deep.GetGeneratedCol(), genSigOrdinaryBelow(2), types.T_int64),
		"a too-deep tree is never session-free-proven")
}

// TestCDCColumnTypedDigestDiscriminatesTypeSemantics proves value-relevant
// type attributes render into the digest: equal names with different
// charsets never collide, and complete ordinary columns stay matchable.
func TestCDCColumnTypedDigestDiscriminatesTypeSemantics(t *testing.T) {
	one := genSigOrdinary("s", int32(types.T_varchar))
	one.Typ.Charset = 1
	two := genSigOrdinary("s", int32(types.T_varchar))
	two.Typ.Charset = 2
	d1, ok1 := CDCColumnTypedDigestFromColDef(one, 0)
	d2, ok2 := CDCColumnTypedDigestFromColDef(two, 0)
	require.True(t, ok1)
	require.True(t, ok2)
	require.NotEqual(t, d1, d2)
	shallow := genSigGeneratedStored("g", genSigPersistedAPlusOne(1), int32(types.T_int32))
	d3, ok3 := CDCColumnTypedDigestFromColDef(shallow, 2)
	require.True(t, ok3)
	require.NotEqual(t, d3, d1)
}

// TestRevalidateCDCTargetGenerationRoutes pins the transaction dispatcher:
// a MatrixOne-sensitive contract re-reads the guarded signature CALL inside
// the sinker transaction, every other backend re-reads the catalog layout and
// must hold the admitted names and generation classes, and an insensitive
// contract never queries at all.
func TestRevalidateCDCTargetGenerationRoutes(t *testing.T) {
	ctx := context.Background()
	newCase := func(sinkType string, sensitive bool) (*sql.DB, sqlmock.Sqlmock, *DbTableInfo) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		return db, mock, &DbTableInfo{
			SinkDbName:     "dst",
			SinkTblName:    "t",
			TargetSinkType: sinkType,
			GenerationContract: &CDCTargetGenerationContract{
				Copy:                []bool{true, true},
				TargetClass:         []byte{CDCColumnOrdinary, CDCColumnOrdinary},
				TargetNames:         []string{"id", "v"},
				TargetDigest:        []uint64{42, 43},
				ProjectionSensitive: sensitive,
				targetKeys:          &cdcTargetKeys{primary: []string{"id"}},
			},
		}
	}
	begin := func(t *testing.T, db *sql.DB) *sql.Tx {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		return tx
	}
	layoutRows := func(names ...[2]string) *sqlmock.Rows {
		rows := sqlmock.NewRows([]string{"column_name", "extra"})
		for _, pair := range names {
			rows.AddRow(pair[0], pair[1])
		}
		return rows
	}

	db, mock, info := newCase(CDCSinkType_MySQL, true)
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT column_name, extra FROM information_schema.columns").
		WithArgs("dst", "t").WillReturnRows(layoutRows([2]string{"id", ""}, [2]string{"v", ""}))
	mock.ExpectQuery("SELECT index_name, non_unique, seq_in_index, column_name, sub_part FROM information_schema.statistics").
		WithArgs("dst", "t").WillReturnRows(sqlmock.NewRows([]string{"index_name", "non_unique", "seq_in_index", "column_name", "sub_part"}).AddRow("PRIMARY", 0, 1, "id", nil))
	require.NoError(t, revalidateCDCTargetGeneration(ctx, begin(t, db), info))
	require.NoError(t, mock.ExpectationsWereMet())
	require.NoError(t, db.Close())

	db, mock, info = newCase(CDCSinkType_MO, true)
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("CALL mo_cdc_target_generation_signature('dst', 't')")).
		WillReturnRows(sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"}).
			AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(42)).
			AddRow(int64(1), "v", string(CDCColumnOrdinary), int64(1), int64(43)))
	mock.ExpectQuery("SELECT index_name, non_unique, seq_in_index, column_name, sub_part FROM information_schema.statistics").
		WithArgs("dst", "t").WillReturnRows(sqlmock.NewRows([]string{"index_name", "non_unique", "seq_in_index", "column_name", "sub_part"}).AddRow("PRIMARY", 0, 1, "id", nil))
	require.NoError(t, revalidateCDCTargetGeneration(ctx, begin(t, db), info))
	require.NoError(t, mock.ExpectationsWereMet())
	require.NoError(t, db.Close())

	for _, drift := range []struct {
		name  string
		rows  *sqlmock.Rows
		fence string
	}{
		{"renamed layout column", layoutRows([2]string{"id", ""}, [2]string{"drifted", ""}), "unexpected column layout"},
		{"generation class drift", layoutRows([2]string{"id", ""}, [2]string{"v", "VIRTUAL GENERATED"}), "changed generation class"},
		{"short layout", layoutRows([2]string{"id", ""}), "incomplete"},
	} {
		db, mock, info = newCase(CDCSinkType_MySQL, true)
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT column_name, extra FROM information_schema.columns").
			WithArgs("dst", "t").WillReturnRows(drift.rows)
		err := revalidateCDCTargetGeneration(ctx, begin(t, db), info)
		require.ErrorContains(t, err, drift.fence, drift.name)
		require.NoError(t, mock.ExpectationsWereMet())
		require.NoError(t, db.Close())
	}

	db, mock, info = newCase(CDCSinkType_MO, false)
	mock.ExpectBegin()
	require.NoError(t, revalidateCDCTargetGeneration(ctx, begin(t, db), info),
		"an insensitive contract must not query at per-DML cost")
	require.NoError(t, mock.ExpectationsWereMet())
	require.NoError(t, db.Close())
}

// TestClassifyLegacyMatrixOneFallbackMatrix pins the bounded older-target
// compatibility: ONLY an explicit not-supported/unknown-routine error naming
// the typed signature call takes the legacy branch, which must prove ordinary
// through the older catalog channel (mo_columns.attr_generated is non-empty
// exactly for generated columns). Generated, missing and denied metadata all
// fail closed, and any other error on the routine never reaches the fallback
// (the catalog query is never issued).
// genSigSval builds a trusted string literal expression (the WKT shape).
func genSigSval(v string) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: v}}},
		Typ:  plan.Type{Id: int32(types.T_varchar)},
	}
}

// genSigDval builds an untrusted floating-point literal expression.
func genSigDval(v float64) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dval{Dval: v}}},
		Typ:  plan.Type{Id: int32(types.T_float64)},
	}
}

// genSigBval builds a boolean literal expression.
func genSigBval(v bool) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: v}}},
		Typ:  plan.Type{Id: int32(types.T_bool)},
	}
}

// genSigNullLit builds a NULL literal expression.
func genSigNullLit() *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		Typ:  plan.Type{Id: int32(types.T_any)},
	}
}

// genSigMarker builds the persisted target-type marker node.
func genSigMarker(resultTyp int32) *plan.Expr {
	return &plan.Expr{Expr: &plan.Expr_T{}, Typ: plan.Type{Id: resultTyp}}
}

// genSigBadCol builds a column expression whose inner column reference is nil.
func genSigBadCol() *plan.Expr {
	return &plan.Expr{Expr: &plan.Expr_Col{}, Typ: plan.Type{Id: int32(types.T_int32)}}
}

// TestCDCGeneratedExprWalkerArms locks down the typed walker's observable
// behavior on both sides of the session-free safety boundary: every admitted
// persisted bind shape and every fail-closed counterpart. The rows assert
// real contract semantics, not coverage bookkeeping.
func TestCDCGeneratedExprWalkerArms(t *testing.T) {
	// Trusted int arithmetic over a base column still admits, including the
	// persisted cast/marker wrappers.
	require.True(t, CDCGeneratedExprSafe(&plan.GeneratedCol{Expr: genSigPersistedAPlusOne(0), IsStored: true}, genSigOrdinaryAll(), types.T_int32))
	// A nil generated column or a declared generated column without a typed
	// tree is never silently admitted as safe.
	require.False(t, CDCGeneratedExprSafe(nil, genSigOrdinaryAll(), types.T_int32))
	require.False(t, CDCGeneratedExprSafe(&plan.GeneratedCol{IsStored: true}, genSigOrdinaryAll(), types.T_int32))
	// The depth bound rejects a chain the canonicalizer cannot render.
	deep := genSigI64(1)
	cur := deep
	for i := 0; i < 70; i++ {
		next := genSigCast(int32(types.T_int64), cur)
		cur = next
	}
	require.False(t, CDCGeneratedExprSafe(&plan.GeneratedCol{Expr: cur, IsStored: true}, genSigOrdinaryAll(), types.T_int64))

	cases := []struct {
		name      string
		expr      *plan.Expr
		resultTyp types.T
		firstGen  int32
		want      bool
	}{
		{"trusted i64 literal", genSigI64(7), types.T_int64, -1, true},
		{"trusted string WKT literal", genSigSval("POINT(1 2)"), types.T_varchar, -1, true},
		{"untrusted NULL literal", genSigNullLit(), types.T_float64, -1, false},
		{"untrusted float-point literal", genSigDval(1.5), types.T_float64, -1, false},
		{"untrusted boolean literal", genSigBval(true), types.T_bool, -1, false},
		{"marker with int family admits", genSigMarker(int32(types.T_int32)), types.T_int32, -1, true},
		{"marker with non-int result rejects", genSigMarker(int32(types.T_float32)), types.T_float32, -1, false},
		{"column in an ordinary ordinal admits", genSigColRef(0, int32(types.T_int32)), types.T_int32, 2, true},
		{"column in a generated ordinal rejects", genSigColRef(2, int32(types.T_int32)), types.T_int32, 2, false},
		{"malformed column reference rejects", genSigBadCol(), types.T_int32, -1, false},
		{"cast with int family admits", genSigCast(int32(types.T_int32), genSigColRef(0, int32(types.T_int32))), types.T_int32, -1, true},
		{"cast with non-int result rejects", genSigCast(int32(types.T_float32), genSigColRef(0, int32(types.T_int32))), types.T_float32, -1, false},
		{"cast without arguments rejects", genSigCast(int32(types.T_int32)), types.T_int32, -1, false},
		{"cast over a non-int operand rejects", genSigCast(int32(types.T_int32), genSigSval("1")), types.T_int32, -1, false},
		{"cast nested over an untrusted constant rejects", genSigCast(int32(types.T_int32), genSigCast(int32(types.T_int32), genSigDval(1.5))), types.T_int32, -1, false},
		{"unknown session-dependent function rejects", genSigFunc("sin", int32(types.T_float64), genSigColRef(0, int32(types.T_float64))), types.T_float64, -1, false},
		{"absolute value over int admits", genSigFunc("abs", int32(types.T_int32), genSigColRef(0, int32(types.T_int32))), types.T_int32, -1, true},
		{"absolute value with wrong arity rejects", genSigFunc("abs", int32(types.T_int32), genSigI64(1), genSigI64(2)), types.T_int32, -1, false},
		{"absolute value over float rejects", genSigFunc("abs", int32(types.T_float64), genSigDval(1.5)), types.T_float64, -1, false},
		{"absolute value over generated column rejects", genSigFunc("abs", int32(types.T_int32), genSigColRef(2, int32(types.T_int32))), types.T_int32, 2, false},
		{"unary minus over int admits", genSigFunc("~", int32(types.T_int32), genSigColRef(0, int32(types.T_int32))), types.T_int32, -1, true},
		{"arithmetic with non-int result rejects", genSigFunc("+", int32(types.T_float64), genSigColRef(0, int32(types.T_int32)), genSigI64(1)), types.T_float64, -1, false},
		{"arithmetic with wrong arity rejects", genSigFunc("+", int32(types.T_int32), genSigColRef(0, int32(types.T_int32)), genSigI64(1), genSigI64(2)), types.T_int32, -1, false},
		{"arithmetic over a non-int operand rejects", genSigFunc("+", int32(types.T_int32), genSigColRef(0, int32(types.T_int32)), genSigSval("x")), types.T_int32, -1, false},
		{"arithmetic nested over untrusted constants rejects", genSigFunc("+", int32(types.T_int32), genSigColRef(0, int32(types.T_int32)), genSigDval(1.5)), types.T_int32, -1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ordinaryAt := genSigOrdinaryAll()
			if tc.firstGen >= 0 {
				ordinaryAt = genSigOrdinaryBelow(tc.firstGen)
			}
			got := CDCGeneratedExprSafe(&plan.GeneratedCol{Expr: tc.expr, IsStored: true}, ordinaryAt, tc.resultTyp)
			require.Equal(t, tc.want, got)
		})
	}
	// The geometry constructor family: string WKT over a geometry result
	// admits with one or two literal arguments and rejects every drift.
	geomOK1 := genSigFunc("st_geomfromtext", int32(types.T_geometry), genSigSval("POINT(1 2)"))
	require.True(t, CDCGeneratedExprSafe(&plan.GeneratedCol{Expr: geomOK1, IsStored: true}, genSigOrdinaryAll(), types.T_geometry))
	geomOK2 := genSigFunc("st_geomfromtext", int32(types.T_geometry), genSigSval("POINT(1 2)"), genSigI64(0))
	require.True(t, CDCGeneratedExprSafe(&plan.GeneratedCol{Expr: geomOK2, IsStored: true}, genSigOrdinaryAll(), types.T_geometry))
	for _, tc := range []struct {
		name  string
		expr  *plan.Expr
		reTyp types.T
	}{
		{"non-geometry result rejects", genSigFunc("st_geomfromtext", int32(types.T_varchar), genSigSval("POINT(1 2)")), types.T_varchar},
		{"wrong arity rejects", genSigFunc("st_geomfromtext", int32(types.T_geometry), genSigSval("POINT(1 2)"), genSigI64(0), genSigI64(0)), types.T_geometry},
		{"non-literal first argument rejects", genSigFunc("st_geomfromtext", int32(types.T_geometry), genSigColRef(0, int32(types.T_varchar))), types.T_geometry},
		{"non-string first argument rejects", genSigFunc("st_geomfromtext", int32(types.T_geometry), genSigI64(1)), types.T_geometry},
		{"untrusted srid argument rejects", genSigFunc("st_geomfromtext", int32(types.T_geometry), genSigSval("POINT(1 2)"), genSigDval(1.5)), types.T_geometry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, CDCGeneratedExprSafe(&plan.GeneratedCol{Expr: tc.expr, IsStored: true}, genSigOrdinaryAll(), tc.reTyp))
		})
	}

	// The diagnosable structure renderer names the node kinds without raw
	// expression contents.
	require.Equal(t, "nil", CDCGeneratedExprStructure(nil, 0))
	require.Contains(t, CDCGeneratedExprStructure(genSigPersistedAPlusOne(0), 0), "node=col,pos=0")
	require.Contains(t, CDCGeneratedExprStructure(genSigI64(1), 0), "node=lit")
	require.Contains(t, CDCGeneratedExprStructure(&plan.Expr{Expr: &plan.Expr_F{}}, 0), "node=f,bad")
	require.Contains(t, CDCGeneratedExprStructure(genSigFunc("+", int32(types.T_int32), genSigColRef(0, int32(types.T_int32)), genSigI64(1)), 0), "func=+")
	require.Contains(t, CDCGeneratedExprStructure(&plan.Expr{Expr: &plan.Expr_Vec{}, Typ: plan.Type{Id: int32(types.T_int32)}}, 0), "node=*plan.Expr_Vec")
	require.Equal(t, "nil", CDCGeneratedExprStructure(genSigI64(1), 9), "a node at the exceeded depth renders as the truncation marker")
	deep2 := genSigI64(1)
	cur2 := deep2
	for i := 0; i < 9; i++ {
		cur2 = genSigCast(int32(types.T_int64), cur2)
	}
	require.Contains(t, CDCGeneratedExprStructure(cur2, 0), " nil",
		"a chain past the depth bound renders top-down and terminates in the truncation marker")

	// The signature sort is ordinal-definite.
	rows := []CDCGenerationColumnSignature{{Ordinal: 2}, {Ordinal: 0}, {Ordinal: 1}}
	CDCColumnSigSort(rows)
	require.Equal(t, []int32{0, 1, 2}, []int32{rows[0].Ordinal, rows[1].Ordinal, rows[2].Ordinal})

	// The revalidation fence compares the COMPLETE signature and never pads a
	// short, extra-long, drifted, or unknown-class layout into a match.
	c := &CDCTargetGenerationContract{
		Copy:         []bool{true, true},
		TargetClass:  []byte{CDCColumnOrdinary, CDCColumnOrdinary},
		TargetDigest: []uint64{1, 2},
	}
	require.True(t, CDCContractMatchesSignature(c, []byte{CDCColumnOrdinary, CDCColumnOrdinary}, []uint64{1, 2}))
	require.False(t, CDCContractMatchesSignature(nil, []byte{CDCColumnOrdinary}, []uint64{1}))
	require.False(t, CDCContractMatchesSignature(&CDCTargetGenerationContract{Copy: nil}, []byte{CDCColumnOrdinary}, []uint64{1}))
	require.False(t, CDCContractMatchesSignature(c, []byte{CDCColumnOrdinary}, []uint64{1}))
	require.False(t, CDCContractMatchesSignature(c, []byte{CDCColumnOrdinary, CDCColumnOrdinary, CDCColumnOrdinary}, []uint64{1, 2, 3}))
	require.False(t, CDCContractMatchesSignature(c, []byte{0, CDCColumnOrdinary}, []uint64{1, 2}))
	require.False(t, CDCContractMatchesSignature(c, []byte{CDCColumnOrdinary, CDCColumnGeneratedStored}, []uint64{1, 2}))
	require.False(t, CDCContractMatchesSignature(c, []byte{CDCColumnOrdinary, CDCColumnOrdinary}, []uint64{1, 3}))

	// The source generated-column probe skips nil, internal and hidden
	// columns and reports the first visible generated slot.
	require.False(t, CDCSourceHasGeneratedColumn(nil))
	require.False(t, CDCSourceHasGeneratedColumn(genSigVisible(genSigOrdinary("id", int32(types.T_int32)))))
	require.False(t, CDCSourceHasGeneratedColumn(genSigVisible(genSigOrdinary("__mo_tick", int32(types.T_int64)))))
	internal := genSigOrdinary("id", int32(types.T_int32))
	internal.Hidden = true
	require.False(t, CDCSourceHasGeneratedColumn(genSigVisible(internal)))
	require.True(t, CDCSourceHasGeneratedColumn(genSigVisible(genSigOrdinary("id", int32(types.T_int32)), genSigGeneratedStored("g", genSigPersistedAPlusOne(0), int32(types.T_int32)))))

	// The typed digest is complete and collision-free for real value shapes:
	// strings, booleans and NULLs digest distinctly; an unhandled literal
	// variant fails closed instead of aliasing.
	d1, ok1 := CDCColumnTypedDigestFromColDef(genSigOrdinary("v", int32(types.T_int32)), 0)
	require.True(t, ok1)
	require.NotZero(t, d1)
	d2, ok2 := CDCColumnTypedDigestFromColDef(genSigOrdinary("v", int32(types.T_int32)), 0)
	require.True(t, ok2)
	require.Equal(t, d1, d2, "equal columns must digest identically")
	d3, ok3 := CDCColumnTypedDigestFromColDef(genSigOrdinary("w", int32(types.T_int64)), 0)
	require.True(t, ok3)
	require.NotEqual(t, d1, d3, "different column types must not collide")
	exotic := genSigOrdinary("v", int32(types.T_float64))
	exotic.GeneratedCol = &plan.GeneratedCol{Expr: &plan.Expr{
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_EnumVal{}}},
		Typ:  plan.Type{Id: int32(types.T_float64)},
	}, IsStored: true}
	_, okExotic := CDCColumnTypedDigestFromColDef(exotic, 0)
	require.False(t, okExotic, "an unhandled literal variant must fail the digest closed")
}

func TestClassifyShowColumnsOrdinaryMatrix(t *testing.T) {
	ctx := context.Background()
	headers := []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}
	headersNoExtra := []string{"Field", "Type", "Null", "Key", "Default", "Comment"}
	visible := genSigVisible(genSigOrdinary("id", int32(types.T_int32)), genSigOrdinary("v", int32(types.T_int32)))
	generatedVisible := genSigVisible(genSigOrdinary("id", int32(types.T_int32)),
		&plan.ColDef{Name: "v", Typ: plan.Type{Id: int32(types.T_int32)}, GeneratedCol: &plan.GeneratedCol{IsStored: true}})

	lowPrecGenVisible := genSigVisible(genSigOrdinary("id", int32(types.T_int32)),
		&plan.ColDef{Name: "gb", Typ: plan.Type{Id: int32(types.T_bf16)}, GeneratedCol: &plan.GeneratedCol{IsStored: true}},
		&plan.ColDef{Name: "gh", Typ: plan.Type{Id: int32(types.T_float16)}, GeneratedCol: &plan.GeneratedCol{IsStored: true}},
		&plan.ColDef{Name: "g8", Typ: plan.Type{Id: int32(types.T_float8)}, GeneratedCol: &plan.GeneratedCol{IsStored: true}},
		&plan.ColDef{Name: "g4", Typ: plan.Type{Id: int32(types.T_float4)}, GeneratedCol: &plan.GeneratedCol{IsStored: true}})
	jsonGenVisible := genSigVisible(genSigOrdinary("id", int32(types.T_int32)),
		&plan.ColDef{Name: "v", Typ: plan.Type{Id: int32(types.T_json)}, GeneratedCol: &plan.GeneratedCol{IsStored: true}})
	ordinaryTypedRows := func(names ...string) *sqlmock.Rows {
		rows := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"})
		rows.AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(7))
		for i, n := range names {
			rows.AddRow(int64(i+1), n, string(CDCColumnOrdinary), int64(1), int64(8+i))
		}
		return rows
	}

	mixedCaseVisible := genSigVisible(genSigOrdinary("id", int32(types.T_int32)),
		&plan.ColDef{Name: "myval", OriginName: "MyVal", Typ: plan.Type{Id: int32(types.T_int32)}})

	fullRows := func(pairs ...[2]string) *sqlmock.Rows {
		rows := sqlmock.NewRows(headers)
		for _, p := range pairs {
			rows.AddRow(p[0], "int(11)", "", "YES", "", nil, p[1], "select,insert,update,references", "")
		}
		return rows
	}

	routes := []struct {
		name        string
		visible     []*plan.ColDef
		rows        *sqlmock.Rows
		showErr     error
		expectTyped bool
		check       func(t *testing.T, c *CDCTargetGenerationContract, err error)
	}{
		{"ordinary states all pass", visible, fullRows([2]string{"id", ""}, [2]string{"v", "DEFAULT_GENERATED"}), nil, false,
			func(t *testing.T, c *CDCTargetGenerationContract, err error) {
				require.NoError(t, err)
				require.Equal(t, []bool{true, true}, c.Copy)
				require.Equal(t, []byte{CDCColumnOrdinary, CDCColumnOrdinary}, c.TargetClass)
				require.False(t, c.ProjectionSensitive, "an ordinary proven layout keeps zero per-DML reads")
			}},
		{"auto_increment stays ordinary", visible, fullRows([2]string{"id", "auto_increment"}, [2]string{"v", ""}), nil, false,
			func(t *testing.T, c *CDCTargetGenerationContract, err error) {
				require.NoError(t, err, "the auto-increment Extra state must not mask or invent generation")
				require.False(t, c.ProjectionSensitive)
			}},
		{"stored generated target fails closed", visible, fullRows([2]string{"id", ""}, [2]string{"v", "STORED GENERATED"}), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "is generated while the source column is not")
			}},
		{"virtual generated target fails closed", visible, fullRows([2]string{"id", ""}, [2]string{"v", "VIRTUAL GENERATED"}), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "is generated while the source column is not")
			}},
		{"null extra state fails closed", visible, sqlmock.NewRows(headers).
			AddRow("id", "int(11)", "", "YES", "", nil, nil, "select,insert,update,references", "").
			AddRow("v", "int(11)", "", "YES", "", nil, nil, "select,insert,update,references", ""), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "unknown SHOW generation state")
			}},
		{"conflicting column identity fails closed", visible, fullRows([2]string{"id", ""}, [2]string{"other", ""}), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "conflicting column identity")
			}},
		{"incomplete layout fails closed", visible, fullRows([2]string{"id", ""}), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "SHOW metadata is incomplete")
			}},
		{"header variant without Extra fails closed", visible, sqlmock.NewRows(headersNoExtra).
			AddRow("id", "int(11)", "YES", "", nil, "").
			AddRow("v", "int(11)", "YES", "", nil, ""), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "SHOW metadata header variant is unsupported")
			}},
		{"repeated Extra header fails closed before any row is trusted", visible, sqlmock.NewRows([]string{"Field", "Extra", "Extra"}).
			AddRow("id", "", "STORED GENERATED").
			AddRow("v", "", ""), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "repeats the Extra header")
			}},
		{"repeated Field header fails closed", visible, sqlmock.NewRows([]string{"Field", "Field", "Extra"}).
			AddRow("id", "v", ""), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "repeats the Field header")
			}},
		{"mixed-case generated lexeme is not admitted", visible, fullRows([2]string{"id", ""}, [2]string{"v", "stored generated"}), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "unsupported SHOW state")
			}},
		{"unrecognized Extra lexeme is not admitted", visible, fullRows([2]string{"id", ""}, [2]string{"v", "on update current_timestamp"}), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "unsupported SHOW state")
			}},
		{"NULL Field fails closed", visible, sqlmock.NewRows(headers).
			AddRow(nil, "int(11)", "", "YES", "", nil, "", "select,insert,update,references", "").
			AddRow("v", "int(11)", "", "YES", "", nil, "", "select,insert,update,references", ""), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "invalid column field")
			}},
		{"mixed-case Field matches the declared spelling", mixedCaseVisible,
			fullRows([2]string{"id", ""}, [2]string{"MyVal", "auto_increment"}), nil, false,
			func(t *testing.T, c *CDCTargetGenerationContract, err error) {
				require.NoError(t, err, "the SHOW Field must compare against the source's original-case contract")
				require.Equal(t, []bool{true, true}, c.Copy)
				require.Equal(t, "MyVal", c.TargetNames[1])
				require.False(t, c.ProjectionSensitive)
			}},
		{"case-drifted Field is a conflicting identity", mixedCaseVisible,
			fullRows([2]string{"id", ""}, [2]string{"myval", ""}), nil, false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "conflicting column identity")
			}},
		{"denied or absent target fails closed with no inference", visible, nil,
			moerr.NewInternalErrorf(ctx, "Error 20101: do not have privilege to execute the statement"), false,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.Error(t, err, "a denied or absent SHOW must fail closed")
			}},
		{name: "low-precision generated payloads copy into an ordinary writable target",
			visible:     lowPrecGenVisible,
			expectTyped: true,
			rows:        ordinaryTypedRows("gb", "gh", "g8", "g4"),
			check: func(t *testing.T, c *CDCTargetGenerationContract, err error) {
				require.NoError(t, err, "the four proven-decodable low-precision payloads must admit the W copy through the real classifier")
				require.Equal(t, []bool{true, true, true, true, true}, c.Copy)
				require.Equal(t, []byte{CDCColumnOrdinary, CDCColumnOrdinary, CDCColumnOrdinary, CDCColumnOrdinary, CDCColumnOrdinary}, c.TargetClass)
			}},
		{name: "unsupported generated payload keeps the fail-closed fence",
			visible:     jsonGenVisible,
			expectTyped: true,
			rows:        ordinaryTypedRows("v"),
			check: func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				require.ErrorContains(t, err, "cannot be decoded for replication")
			}},
		{"generated source never touches SHOW metadata", generatedVisible, nil, nil, true,
			func(t *testing.T, _ *CDCTargetGenerationContract, err error) {
				// The typed guarded path owns the outcome here - a fence for an
				// expression-less fixture contract is exactly right - while
				// ExpectationsWereMet proves the SHOW read was never issued.
				require.Error(t, err, "the expression-less fixture contract must stay on the typed path")
				require.NotContains(t, err.Error(), "SHOW", "the generation-free SHOW route must never serve a generated source")
			}},
	}
	for _, tc := range routes {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			if tc.expectTyped {
				// The shared `rows` field carries this route's typed CALL rows
				// when it supplies them; otherwise the fixture default applies.
				typedRows := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"}).
					AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(7)).
					AddRow(int64(1), "v", string(CDCColumnGeneratedStored), int64(1), int64(8))
				if tc.rows != nil {
					typedRows = tc.rows
				}
				mock.ExpectQuery(regexp.QuoteMeta("CALL mo_cdc_target_generation_signature('dst', 't')")).
					WillReturnRows(typedRows)
			} else if tc.showErr != nil {
				mock.ExpectQuery(regexp.QuoteMeta("SHOW FULL COLUMNS FROM `dst`.`t`")).WillReturnError(tc.showErr)
			} else {
				mock.ExpectQuery(regexp.QuoteMeta("SHOW FULL COLUMNS FROM `dst`.`t`")).WillReturnRows(tc.rows)
			}
			c, err := classifyCDCTargetGeneration(ctx, db, &DbTableInfo{SinkDbName: "dst", SinkTblName: "t"}, CDCSinkType_MO, tc.visible)
			tc.check(t, c, err)
			require.NoError(t, mock.ExpectationsWereMet())
			_ = db.Close()
		})
	}
}

func TestCDCOrdinaryTargetShowRowErrorPreservesCause(t *testing.T) {
	visible := genSigVisible(genSigOrdinary("id", int32(types.T_int32)), genSigOrdinary("v", int32(types.T_int32)))
	info := &DbTableInfo{SinkDbName: "dst", SinkTblName: "t", TargetIdentity: "mo:1:9"}
	for _, tc := range []struct {
		name      string
		cause     error
		retryable bool
	}{
		{"native transaction retry", moerr.NewTxnNeedRetryNoCtx(), true},
		{"wire deadlock", &mysql.MySQLError{Number: 1213, Message: "deadlock"}, true},
		{"wire permission denied", &mysql.MySQLError{Number: 1142, Message: "SELECT denied"}, false},
		{"canceled", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectQuery(regexp.QuoteMeta("SHOW FULL COLUMNS FROM `dst`.`t`")).
				WillReturnRows(sqlmock.NewRows([]string{"Field", "Extra"}).
					AddRow("id", "").AddRow("v", "").RowError(1, tc.cause)).
				RowsWillBeClosed()

			contract, err := classifyCDCTargetGeneration(t.Context(), db, info, CDCSinkType_MO, visible)
			require.Nil(t, contract, "partial metadata cannot admit a target")
			require.ErrorContains(t, err, "CDC target dst.t SHOW metadata cannot be read")
			require.ErrorIs(t, err, tc.cause)
			retryable, classified := ClassifyRetryableError(err)
			require.True(t, classified)
			require.Equal(t, tc.retryable, retryable)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// TestClassifyResumedOrdinaryTargetRequiresTheGuardedRead pins the
// durable-resume shape: an empty pre-identity with an already-acknowledged
// target identity is NOT fresh creation, so the guarded metadata read must
// prove the resumed target ordinary - and a generated column on it fails
// closed before the mapping becomes ready.
func TestClassifyResumedOrdinaryTargetRequiresTheGuardedRead(t *testing.T) {
	ctx := context.Background()
	visible := genSigVisible(genSigOrdinary("id", int32(types.T_int32)), genSigOrdinary("v", int32(types.T_int32)))
	resumed := &DbTableInfo{SinkDbName: "dst", SinkTblName: "t", TargetPreIdentity: "", TargetIdentity: "mo:1:9"}

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	mock.ExpectQuery(regexp.QuoteMeta("SHOW FULL COLUMNS FROM `dst`.`t`")).
		WillReturnRows(sqlmock.NewRows([]string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}).
			AddRow("id", "int(11)", "", "YES", "", nil, "", "select,insert,update,references", "").
			AddRow("v", "int(11)", "", "YES", "", nil, "", "select,insert,update,references", ""))
	contract, err := classifyCDCTargetGeneration(ctx, db, resumed, CDCSinkType_MO, visible)
	require.NoError(t, err)
	require.Equal(t, []bool{true, true}, contract.Copy)
	require.False(t, contract.ProjectionSensitive, "a proven ordinary resumed target keeps zero per-DML cost")
	require.NoError(t, mock.ExpectationsWereMet())
	_ = db.Close()

	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	mock2.ExpectQuery(regexp.QuoteMeta("SHOW FULL COLUMNS FROM `dst`.`t`")).
		WillReturnRows(sqlmock.NewRows([]string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}).
			AddRow("id", "int(11)", "", "YES", "", nil, "", "select,insert,update,references", "").
			AddRow("v", "int(11)", "", "YES", "", nil, "STORED GENERATED", "select,insert,update,references", ""))
	_, err = classifyCDCTargetGeneration(ctx, db2, resumed, CDCSinkType_MO, visible)
	require.ErrorContains(t, err, "is generated while the source column is not")
	require.NoError(t, mock2.ExpectationsWereMet())
	_ = db2.Close()
}

// TestClassifyGeneratedFreeMOVerifiedOrdinaryKeepsPerDmlCost: a generated-free
// ordinary mapping is classified from the guarded metadata read (exclusive
// creation is not provable - a stale absent observation can be followed by
// CREATE and a foreign replacement of equal names and types). A target
// verified ordinary copies every column and keeps ZERO per-DML reads; a
// generated column reported for the same observed-absent target fences at
// admission, which is exactly the raced-replacement discriminator.
func TestClassifyGeneratedFreeMOVerifiedOrdinaryKeepsPerDmlCost(t *testing.T) {
	ctx := context.Background()
	visible := genSigVisible(genSigOrdinary("id", int32(types.T_int32)), genSigOrdinary("v", int32(types.T_int32)))
	observedAbsent := &DbTableInfo{SinkDbName: "dst", SinkTblName: "t", TargetPreIdentity: absentCDCTargetIdentity}

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	mock.ExpectQuery(regexp.QuoteMeta("SHOW FULL COLUMNS FROM `dst`.`t`")).
		WillReturnRows(sqlmock.NewRows([]string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}).
			AddRow("id", "int(11)", "", "YES", "", nil, "", "select,insert,update,references", "").
			AddRow("v", "int(11)", "", "YES", "", nil, "", "select,insert,update,references", ""))
	contract, err := classifyCDCTargetGeneration(ctx, db, observedAbsent, CDCSinkType_MO, visible)
	require.NoError(t, err)
	require.Equal(t, []bool{true, true}, contract.Copy)
	require.Equal(t, []byte{CDCColumnOrdinary, CDCColumnOrdinary}, contract.TargetClass)
	require.False(t, contract.ProjectionSensitive,
		"an ordinary mapping verified under the guard keeps zero per-DML reads")
	require.NoError(t, mock.ExpectationsWereMet())
	_ = db.Close()

	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	mock2.ExpectQuery(regexp.QuoteMeta("SHOW FULL COLUMNS FROM `dst`.`t`")).
		WillReturnRows(sqlmock.NewRows([]string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}).
			AddRow("id", "int(11)", "", "YES", "", nil, "", "select,insert,update,references", "").
			AddRow("v", "int(11)", "", "YES", "", nil, "STORED GENERATED", "select,insert,update,references", ""))
	_, err = classifyCDCTargetGeneration(ctx, db2, observedAbsent, CDCSinkType_MO, visible)
	require.ErrorContains(t, err, "is generated while the source column is not",
		"a generated replacement after a stale absent observation must fence at admission")
	require.NoError(t, mock2.ExpectationsWereMet())
	_ = db2.Close()
}

// TestCDCSourceHasGeneratedColumn pins the unverified-mapping gate: only a
// generated visible column forbids the legacy omit-all fallback.
func TestCDCSourceHasGeneratedColumn(t *testing.T) {
	require.False(t, CDCSourceHasGeneratedColumn(nil))
	require.False(t, CDCSourceHasGeneratedColumn([]*plan.ColDef{
		genSigOrdinary("id", int32(types.T_int32)),
	}))
	require.True(t, CDCSourceHasGeneratedColumn([]*plan.ColDef{
		genSigOrdinary("id", int32(types.T_int32)),
		genSigGeneratedStored("g", genSigPersistedAPlusOne(1), int32(types.T_int32)),
	}))
}

func TestCDCGeneratedTimeLiteralSafety(t *testing.T) {
	timeID := int32(types.T_time)
	stringID := int32(types.T_varchar)
	cast := func(value *plan.Expr, scale int32) *plan.Expr {
		marker := genSigTargetType(timeID)
		marker.Typ.Scale = scale
		expr := genSigCast(timeID, value, marker)
		expr.Typ.Scale = scale
		return expr
	}
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		safe bool
	}{
		{"clock", cast(genSigStrLit("12:34:56", stringID), 0), true},
		{"fraction", cast(genSigStrLit("-12:34:56.123456", stringID), 6), true},
		{"range", cast(genSigStrLit("839:00:00", stringID), 0), false},
		{"rounding", cast(genSigStrLit("12:34:56.1", stringID), 0), false},
		{"malformed", cast(genSigStrLit("bad", stringID), 0), false},
		{"date-bearing", cast(genSigStrLit("2026-12-06 12:34:56", stringID), 0), false},
		{"column", cast(genSigColRef(0, stringID), 0), false},
		{"timestamp", cast(genSigColRef(0, int32(types.T_timestamp)), 0), false},
		{"integer", cast(genSigI64(123456), 0), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.safe, CDCGeneratedExprSafe(&plan.GeneratedCol{Expr: tc.expr, IsStored: true}, genSigOrdinaryAll(), types.T_time))
		})
	}
}

func TestCDCGeneratedTimeBoundLiteralDigest(t *testing.T) {
	makeLiteral := func(value int64, scale int32, oid types.T) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(oid), Scale: scale}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Timeval{Timeval: value}}}}
	}
	one := makeLiteral(1_000_000, 0, types.T_time)
	two := makeLiteral(2_000_000, 0, types.T_time)
	for _, e := range []*plan.Expr{one, two} {
		require.True(t, CDCGeneratedExprSafe(&plan.GeneratedCol{Expr: e, IsStored: true}, genSigOrdinaryAll(), types.T_time))
	}
	d1, ok1 := CDCColumnTypedDigestFromColDef(genSigGeneratedStored("g", one, int32(types.T_time)), 0)
	d2, ok2 := CDCColumnTypedDigestFromColDef(genSigGeneratedStored("g", two, int32(types.T_time)), 0)
	require.True(t, ok1)
	require.True(t, ok2)
	require.NotEqual(t, d1, d2)
	for _, e := range []*plan.Expr{
		makeLiteral(1_000_001, 0, types.T_time),
		makeLiteral(int64(types.MySQLTimeMax)+1, 6, types.T_time),
		makeLiteral(1_000_000, 0, types.T_timestamp),
	} {
		require.False(t, CDCGeneratedExprSafe(&plan.GeneratedCol{Expr: e, IsStored: true}, genSigOrdinaryAll(), types.T_time))
	}
}

func TestCDCGeneratedEnumZeroAdmission(t *testing.T) {
	const exhausted = "0,00,000,0000,00000,+0,-0,+00,-00,+000,-000,+0000,-0000"
	for _, tc := range []struct {
		name, members, sink string
		want                bool
	}{
		{"plain", "red,blue", CDCSinkType_MO, true},
		{"zero_label", "red,0", CDCSinkType_MO, true},
		{"multiple_numeric_labels", "0,00,000,red", CDCSinkType_MO, true},
		{"all_numeric_spellings_are_labels", exhausted, CDCSinkType_MO, true},
		{"other_backend", "red,blue", CDCSinkType_MySQL, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := genSigGeneratedStored("g", genSigStrLit("red", int32(types.T_varchar)), int32(types.T_enum))
			payload, encoding, err := types.EncodeEnumMembers(strings.Split(tc.members, ","))
			require.NoError(t, err)
			source.Typ.Enumvalues = payload
			source.Typ.Charset = encoding
			source.Typ.EnumCollation = types.EnumCollationUTF8Bin
			id := genSigOrdinary("id", int32(types.T_int32))
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			if tc.sink == CDCSinkType_MO {
				rows := sqlmock.NewRows([]string{"ordinal", "name", "class", "not_null", "digest"}).
					AddRow(0, "id", "O", 1, 0).AddRow(1, "g", "O", 0, 0)
				mock.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(rows)
			} else {
				rows := sqlmock.NewRows([]string{"column_name", "extra"}).AddRow("id", "").AddRow("g", "")
				mock.ExpectQuery("SELECT column_name, extra FROM information_schema.columns").WillReturnRows(rows)
			}
			contract, err := classifyCDCTargetGeneration(t.Context(), db, &DbTableInfo{SinkDbName: "s", SinkTblName: "t"}, tc.sink, genSigVisible(id, source))
			require.NoError(t, mock.ExpectationsWereMet())
			if !tc.want {
				require.ErrorContains(t, err, "preservation of generated ENUM ordinal zero")
				return
			}
			require.NoError(t, err)
			require.Equal(t, []bool{true, true}, contract.Copy)
			def := &plan.TableDef{Name: "t", Cols: []*plan.ColDef{id, source}, Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0, "g": 1}}
			builder, err := NewCDCStatementBuilder("s", "t", def, 1024, true, contract)
			require.NoError(t, err)
			for _, x := range []struct {
				value any
				want  string
			}{
				{types.Enum(0), "(1,0)"},
				{nil, "(1,NULL)"},
				{types.Enum(1), "(1,1)"},
			} {
				sql, err := builder.formatInsertRow(t.Context(), []any{int32(1), x.value}, false)
				require.NoError(t, err)
				require.Equal(t, x.want, string(sql))
			}
			sql, err := builder.formatInsertRow(t.Context(), []any{int32(1), types.Enum(0)}, true)
			require.NoError(t, err)
			require.Equal(t, "1,v", string(sql))
		})
	}
}

// Guarded admission must reject a recomputed non-key target before exposing
// its projection or entering the legacy unique-index REPLACE writer.
func TestVerifyCDCTargetGeneratedReplaceStrategy(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		generated, unique, reject bool
	}{
		{"generated-unique", true, true, true},
		{"generated-nonunique", true, false, false},
		{"copied-unique", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer func() { _ = db.Close() }()
			int32ID := int32(types.T_int32)
			g := genSigGeneratedStored("g", genSigPersistedAPlusOne(1), int32ID)
			def := &plan.TableDef{
				Cols:          genSigVisible(genSigOrdinary("id", int32ID), genSigOrdinary("a", int32ID), g),
				Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
				Name2ColIndex: map[string]int32{"id": 0, "a": 1, "g": 2},
				Indexes:       []*plan.IndexDef{{IndexName: "idx_a", Unique: tc.unique, Parts: []string{"a"}}},
			}
			columns := sqlmock.NewRows([]string{"column_name", "column_type", "collation_name", "numeric_scale"})
			for _, col := range def.Cols {
				columns.AddRow(col.Name, "int", nil, nil)
			}
			mock.ExpectQuery("SELECT column_name, column_type, collation_name, numeric_scale FROM information_schema.columns").WillReturnRows(columns)
			signature := sqlmock.NewRows([]string{"column_ordinal", "column_name", "generation_class", "not_null", "typed_digest"})
			signature.AddRow(int64(0), "id", string(CDCColumnOrdinary), int64(1), int64(0))
			signature.AddRow(int64(1), "a", string(CDCColumnOrdinary), int64(1), int64(0))
			if tc.generated {
				digest, complete := CDCColumnTypedDigestFromColDef(g, 2)
				require.True(t, complete)
				signature.AddRow(int64(2), "g", string(CDCColumnGeneratedStored), int64(1), int64(digest))
			} else {
				signature.AddRow(int64(2), "g", string(CDCColumnOrdinary), int64(1), int64(0))
			}
			mock.ExpectQuery("CALL mo_cdc_target_generation_signature").WillReturnRows(signature)
			if !tc.reject {
				indices := sqlmock.NewRows([]string{"index_name", "non_unique", "seq_in_index", "column_name", "sub_part"}).
					AddRow("PRIMARY", 0, 1, "id", nil)
				nonUnique := 1
				if tc.unique {
					nonUnique = 0
				}
				indices.AddRow("idx_a", nonUnique, 1, "a", nil)
				mock.ExpectQuery("SELECT index_name, non_unique, seq_in_index, column_name, sub_part FROM information_schema.statistics").WillReturnRows(indices)
			}
			info := &DbTableInfo{SinkDbName: "sdb", SinkTblName: "t"}
			err = verifyCDCTargetTableWithQuery(t.Context(), db, info, def, CDCSinkType_MO)
			if tc.reject {
				require.ErrorContains(t, err, "cannot safely replay generated target columns with REPLACE")
				require.Nil(t, info.GenerationContract)
			} else {
				require.NoError(t, err)
				require.Equal(t, []bool{true, true, !tc.generated}, info.GenerationContract.Copy)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
