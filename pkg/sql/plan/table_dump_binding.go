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

package plan

import (
	"context"
	"encoding/hex"
	"errors"
	"iter"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	tableDumpMaxExpressionText  = 1 << 20
	tableDumpMaxExpressionNodes = 16_384
	tableDumpMaxCandidateVisits = 1_000_000
)

type tableDumpBindingBudget struct {
	text, nodes, visits int
	sessionHints        []tableDumpSessionHint
	probeMemo           legacyFloatProbeMemo
	probeTimeZones      func(func(*time.Location) bool)
}

type tableDumpExpressionVisitor struct {
	nodes                       int
	hasColumn                   bool
	hasDivision                 bool
	hasIntegerDivision          bool
	hasSpecial                  bool
	hasPower                    bool
	hasBinary                   bool
	hasBitCount                 bool
	hasRandomBytes              bool
	hasTimestampAdd             bool
	hasNoArgClock               bool
	hasUnixTimestamp            bool
	mayUseJapaneseMonthAbbrev   bool
	hasJSON                     bool
	hasJSONInsertion            bool
	hasJSONType                 bool
	hasIncompleteTemporal       bool
	hasTimeString               bool
	hasRadixCast                bool
	hasDatetimeFractionalString bool
	hasBitType                  bool
}

func (v *tableDumpExpressionVisitor) Enter(e tree.Expr) (tree.Expr, bool) {
	v.nodes++

	if cast, ok := e.(*tree.CastExpr); ok {
		if typ, ok := cast.Type.(*tree.T); ok {
			v.hasBitType = v.hasBitType || defines.MysqlType(typ.InternalType.Oid) == defines.MYSQL_TYPE_BIT
		}
		if typ, ok := cast.Type.(*tree.T); ok &&
			defines.MysqlType(typ.InternalType.Oid) == defines.MYSQL_TYPE_DECIMAL {
			if num, ok := unwrapParenExpr(cast.Expr).(*tree.NumVal); ok {
				v.hasRadixCast = v.hasRadixCast || num.ValType == tree.P_hexnum || num.ValType == tree.P_bit
			}
		}
	}
	if _, ok := e.(*tree.UnresolvedName); ok {
		v.hasColumn = true
	}
	if literal, ok := e.(*tree.NumVal); ok {
		var text string
		switch literal.ValType {
		case tree.P_char, tree.P_ScoreBinary:
			text = literal.String()
		case tree.P_ScoreBinaryHexnum:
			// Mode-independent formatting persists _binary text as _binary 0x....
			// Decode the same bytes the binder will see before probing the value.
			encoded := literal.String()
			if len(encoded) >= 2 {
				digits := encoded[2:]
				if len(digits)%2 != 0 {
					digits = "0" + digits
				}
				if decoded, err := hex.DecodeString(digits); err == nil {
					text = string(decoded)
				}
			}
		}
		if text != "" {
			// Any fractional value that can change at a column's scale also
			// changes at scale zero. Use the production decision only to bound
			// the candidate census; exact rebinding still proves the full tree.
			probe := makePlan2StringConstExprWithType(text)
			promote, _ := datetimeStringLiteralPromotion(probe, 0)
			v.hasDatetimeFractionalString = v.hasDatetimeFractionalString || promote
		}
	}
	if binary, ok := e.(*tree.BinaryExpr); ok {
		v.hasDivision = v.hasDivision || binary.Op == tree.DIV
		v.hasIntegerDivision = v.hasIntegerDivision || binary.Op == tree.INTEGER_DIV
	}
	if fn, ok := e.(*tree.FuncExpr); ok {
		switch numericAstFunctionName(fn) {
		case "bit_count":
			v.hasBitCount = true
		case "format", "makedate", "maketime":
			v.hasSpecial = true
		case "pow", "power":
			v.hasPower = true
		case "binary":
			v.hasBinary = true
		case "random_bytes":
			v.hasRandomBytes = true
		case "time":
			v.hasTimeString = true
		case "current_timestamp", "now", "localtime", "localtimestamp":
			v.hasNoArgClock = v.hasNoArgClock || len(fn.Exprs) == 0
		case "timestampadd":
			v.hasTimestampAdd = true
		case "unix_timestamp":
			v.hasUnixTimestamp = v.hasUnixTimestamp || len(fn.Exprs) != 0
		case "json_set", "json_insert":
			v.hasJSONInsertion = true
			v.hasJSON = true
		case "json_length", "json_replace":
			v.hasJSON = true
		case "json_type":
			v.hasJSONType = true
		case "date_format", "datediff", "to_days", "to_seconds", "dayofweek", "week":
			v.hasIncompleteTemporal = true
			if numericAstFunctionName(fn) == "date_format" {
				mayUseAbbrev := true
				if len(fn.Exprs) >= 2 {
					switch format := unwrapParenExpr(fn.Exprs[1]).(type) {
					case *tree.StrVal:
						mayUseAbbrev = strings.Contains(format.String(), "%b")
					case *tree.NumVal:
						if format.ValType == tree.P_char {
							mayUseAbbrev = strings.Contains(format.String(), "%b")
						}
					}
				}
				v.mayUseJapaneseMonthAbbrev = v.mayUseJapaneseMonthAbbrev || mayUseAbbrev
			}
		}
	}
	return e, false
}

func (v *tableDumpExpressionVisitor) Exit(e tree.Expr) (tree.Expr, bool) {
	return e, true
}

type tableDumpBindContext struct {
	CompilerContext
	ctx       context.Context
	increment int64
	proc      *process.Process
}

func (c *tableDumpBindContext) unwrapCompilerContext() CompilerContext { return c.CompilerContext }

func (c tableDumpBindContext) GetContext() context.Context { return c.ctx }

func (c tableDumpBindContext) GetProcess() *process.Process {
	if c.proc != nil {
		return c.proc
	}
	return c.CompilerContext.GetProcess()
}

// Rebinding changes expression policy, not ownership of catalog execution.
func (c tableDumpBindContext) getInternalSQLExecutor(proc *process.Process) (executor.SQLExecutor, bool) {
	if provider, ok := c.CompilerContext.(interface {
		getInternalSQLExecutor(*process.Process) (executor.SQLExecutor, bool)
	}); ok {
		return provider.getInternalSQLExecutor(proc)
	}
	return nil, false
}

func (c tableDumpBindContext) ResolveVariable(name string, system, global bool) (any, error) {
	if strings.EqualFold(name, "div_precision_increment") && system && !global {
		return c.increment, nil
	}
	return c.CompilerContext.ResolveVariable(name, system, global)
}

type tableDumpExpression struct {
	kind, name, origin string
	col                *planpb.ColDef
	check              *planpb.CheckDef
	expr               *planpb.Expr
}

func tableDumpExpressions(def *planpb.TableDef) []tableDumpExpression {
	var result []tableDumpExpression
	for item := range persistedTableExpressions(def) {
		result = append(result, item)
	}
	return result
}

// Resolution usually has no legacy expression. Yield owners lazily so that
// migration can filter/cancel without allocating a slice for every default.
// DUMP collects the same ordered traversal when it needs indexed declarations.
func persistedTableExpressions(def *planpb.TableDef) iter.Seq[tableDumpExpression] {
	return func(yield func(tableDumpExpression) bool) {
		for _, col := range def.Cols {
			if col == nil {
				continue
			}
			if col.Default != nil && col.Default.Expr != nil && !yield(tableDumpExpression{"default", col.Name, col.Default.OriginString, col, nil, col.Default.Expr}) {
				return
			}
			if col.OnUpdate != nil && col.OnUpdate.Expr != nil && !yield(tableDumpExpression{"on_update", col.Name, col.OnUpdate.OriginString, col, nil, col.OnUpdate.Expr}) {
				return
			}
			if col.GeneratedCol != nil && col.GeneratedCol.Expr != nil && !yield(tableDumpExpression{"generated", col.Name, col.GeneratedCol.OriginString, col, nil, col.GeneratedCol.Expr}) {
				return
			}
		}
		for _, check := range def.Checks {
			if check != nil && check.Check != nil && !yield(tableDumpExpression{"check", check.Name, check.OriginSql, nil, check, check.Check}) {
				return
			}
		}
	}
}

func tableDumpParserModes() []string {
	return tableDumpParserModesForFlags(0b111)
}

// TableDumpParserModesForOrigin selects parser modes when the origin contains syntax
// whose meaning that mode changes. Omitting an irrelevant mode is equivalent
// to the default parse, while retaining every relevant combination preserves
// the complete migration witness set.
func TableDumpParserModesForOrigin(origin string) []string {
	var relevant int
	if strings.ContainsRune(origin, '\\') {
		relevant |= 1 << 0 // NO_BACKSLASH_ESCAPES
	}
	if strings.ContainsRune(origin, '"') {
		relevant |= 1 << 1 // ANSI_QUOTES
	}
	if strings.Contains(origin, "||") {
		relevant |= 1 << 2 // PIPES_AS_CONCAT
	}
	return tableDumpParserModesForFlags(relevant)
}

func tableDumpParserModesForFlags(relevant int) []string {
	flags := []string{"NO_BACKSLASH_ESCAPES", "ANSI_QUOTES", "PIPES_AS_CONCAT"}
	modes := make([]string, 0, 1<<len(flags))
	for mask := 0; mask < 8; mask++ {
		if mask&^relevant != 0 {
			continue
		}
		var parts []string
		for i, flag := range flags {
			if mask&(1<<i) != 0 {
				parts = append(parts, flag)
			}
		}
		modes = append(modes, strings.Join(parts, ","))
	}
	return modes
}

func parseTableDumpExpression(ctx context.Context, origin, mode string) (tree.Statement, tree.Expr, *tableDumpExpressionVisitor, error) {
	stmt, err := parsers.ParseOneWithSQLMode(ctx, dialect.MYSQL, "select "+origin, 1, mode)
	if err != nil {
		return nil, nil, nil, err
	}
	selectStmt, ok := stmt.(*tree.Select)
	if !ok {
		stmt.Free()
		return nil, nil, nil, moerr.NewInvalidInput(ctx, "invalid persisted table expression")
	}
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 {
		stmt.Free()
		return nil, nil, nil, moerr.NewInvalidInput(ctx, "invalid persisted table expression")
	}
	expr := clause.Exprs[0].Expr
	visitor := &tableDumpExpressionVisitor{}
	if _, ok = expr.Accept(visitor); !ok {
		stmt.Free()
		return nil, nil, nil, moerr.NewInvalidInput(ctx, "invalid persisted table expression")
	}
	return stmt, expr, visitor, nil
}

// tableDumpBindingMode is an internal compatibility-era bitmask. Keep room for
// independently developed eras without silently aliasing a newer upstream flag.
type tableDumpBindingMode uint64

const (
	tableDumpBindingCurrent tableDumpBindingMode = iota
	tableDumpBindingLegacyTimestampAdd
	tableDumpBindingLegacyDecimalIntegerDiv
	tableDumpBindingLegacySpecial
	tableDumpBindingImplicitTimestamp
	tableDumpBindingLegacyZeroTemporalDefault
)

// A flag selects one coherent pre-migration binding, never per-node metadata.
const (
	tableDumpBindingLegacyJapaneseMonthAbbrev       tableDumpBindingMode = 1 << 5
	tableDumpBindingPreTemporalNullability          tableDumpBindingMode = 1 << 7
	tableDumpBindingPreUnixTimestampDatetime        tableDumpBindingMode = 1 << 8
	tableDumpBindingPreUnixTimestampBounds          tableDumpBindingMode = 1 << 24
	tableDumpBindingReleasedUnixTimestamp           tableDumpBindingMode = 1 << 25
	tableDumpBindingPreJSON                         tableDumpBindingMode = 1 << 6
	tableDumpBindingPreIncompleteTemporal           tableDumpBindingMode = 1 << 10
	tableDumpBindingDDLColumnScope                  tableDumpBindingMode = 1 << 9
	tableDumpBindingPreIntegerDecimal               tableDumpBindingMode = 1 << 15
	tableDumpBindingPreDecimalPrecision             tableDumpBindingMode = 1 << 16
	tableDumpBindingPreTimeNullability              tableDumpBindingMode = 1 << 17
	tableDumpBindingPrePowerNullResults             tableDumpBindingMode = 1 << 18
	tableDumpBindingPreEnumSetLabelDisplay          tableDumpBindingMode = 1 << 19
	tableDumpBindingReleasedRandomBytes             tableDumpBindingMode = 1 << 20
	tableDumpBindingLegacyBitCount                  tableDumpBindingMode = 1 << 21
	tableDumpBindingReleasedFloatCasts              tableDumpBindingMode = 1 << 22
	tableDumpBindingLegacyClock                     tableDumpBindingMode = 1 << 23
	tableDumpBindingPreRadixMagnitude               tableDumpBindingMode = 1 << 26
	tableDumpBindingReleasedRadixMetadata           tableDumpBindingMode = 1 << 27
	tableDumpBindingLegacyTemporalSelector          tableDumpBindingMode = 1 << 28
	tableDumpBindingReleasedJSONType                tableDumpBindingMode = 1 << 29
	tableDumpBindingPreDatetimeFractionalComparison tableDumpBindingMode = 1 << 30
	tableDumpBindingLegacyBinary                    tableDumpBindingMode = 1 << 32
	tableDumpBindingV42Binary                       tableDumpBindingMode = 1 << 33
	tableDumpBindingPreJSONInsertion                tableDumpBindingMode = 1 << 34
	tableDumpBindingPreMixedBitInteger              tableDumpBindingMode = 1 << 37
	tableDumpBindingReleasedMixedBitInteger         tableDumpBindingMode = 1 << 38
	tableDumpBindingHistoricalJSON                                       = tableDumpBindingPreJSON | tableDumpBindingPreJSONInsertion
)

// The ENUM/SET display-label era changed how generated and CHECK expressions
// bind column references: a binding produced before the change stored the raw
// column reference, binding one today synthesizes the display wrapper. The era
// bit makes the legacy binding reproducible for verification and v1 recovery,
// and the context key below carries the era into the persisted-expression
// binders, mirroring the other legacy-era flags.
type tableDumpEnumSetOrdinalBindingKey struct{}

type tableDumpLegacyClockKey struct{}

type tableDumpPreDatetimeFractionalComparisonKey struct{}

func withTableDumpEnumSetOrdinalBinding(ctx context.Context) context.Context {
	return context.WithValue(ctx, tableDumpEnumSetOrdinalBindingKey{}, true)
}

func tableDumpEnumSetOrdinalBinding(ctx context.Context) bool {
	return ctx.Value(tableDumpEnumSetOrdinalBindingKey{}) != nil
}

func tableDumpPreDatetimeFractionalComparison(ctx context.Context) bool {
	return ctx != nil && ctx.Value(tableDumpPreDatetimeFractionalComparisonKey{}) != nil
}

const tableDumpBindingLegacyFloat tableDumpBindingMode = 1 << 11
const tableDumpBindingLegacyFloatFormatting tableDumpBindingMode = 1 << 12
const tableDumpBindingFrozenFloatDefaults tableDumpBindingMode = 1 << 13
const tableDumpBindingPreJSONFolding tableDumpBindingMode = 1 << 14
const tableDumpBindingLegacyJSONDecimal tableDumpBindingMode = 1 << 35
const tableDumpBindingReleasedJSONDecimalDefault tableDumpBindingMode = 1 << 36
const tableDumpBindingPreExactJSONDecimalDefault tableDumpBindingMode = 1 << 39

const tableDumpBindingReleasedBitCount = tableDumpBindingLegacyBitCount | tableDumpBindingReleasedFloatCasts

type tableDumpReleasedBindingProof struct {
	expr                               *planpb.Expr
	releasedPower, releasedRandomBytes bool
	matched, ambiguous                 bool
}

// TableDumpV1RandomBytesEra describes which binding a verified v1 schema
// fingerprint can establish for RANDOM_BYTES. Unknown schemas need both proofs.
type TableDumpV1RandomBytesEra uint8

const (
	TableDumpV1RandomBytesUnknown TableDumpV1RandomBytesEra = iota
	TableDumpV1RandomBytesReleased
	TableDumpV1RandomBytesCurrent
)

type tableDumpV1BindingRecovery struct {
	expressions     map[int]*planpb.Expr
	randomBytesEra  TableDumpV1RandomBytesEra
	releasedPower   bool
	verifiedRelease bool
	ambiguousBinary bool
}

type tableDumpDefaultSession struct {
	mixedBitInteger              *bool
	timeZone, locale, folded     bool
	observed, incompleteTemporal bool
	unfolded                     *planpb.Expr
	budget                       *tableDumpBindingBudget
	// The initial bind discovers candidate modes and session dependencies.
	// Rebinding a known candidate only needs the resulting expression.
	captureUnfolded                bool
	floatFormatting                bool
	opaqueJSONFolding              bool
	jsonDecimal                    bool
	observeBitCount, floatBitCount bool
	releasedPower                  bool
}

// Inspect the unfolded source: folding removes the registry and width witness.
// An unaffected default needs no duplicate historical timezone/locale search.
func tableDumpIncompleteTemporalBinding(expr *planpb.Expr) bool {
	features, err := planpb.RequiredRemoteExpressionFeatures(expr)
	if err != nil || features.IncompleteTemporalStrings {
		return true
	}
	var changedWidth func(*planpb.Expr) bool
	changedWidth = func(current *planpb.Expr) bool {
		if current == nil {
			return false
		}
		if fn := current.GetF(); fn != nil {
			if fn.Func != nil && strings.EqualFold(fn.Func.ObjName, "date_format") && len(fn.Args) == 2 {
				if format := fn.Args[1].GetLit(); format != nil && !format.Isnull {
					if value, ok := format.Value.(*planpb.Literal_Sval); ok &&
						mysqlDateFormatWidthForCalendar("date_format", value.Sval, true) !=
							mysqlDateFormatWidthForCalendar("date_format", value.Sval, false) {
						return true
					}
				}
			}
			for _, arg := range fn.Args {
				if changedWidth(arg) {
					return true
				}
			}
		}
		if list := current.GetList(); list != nil {
			for _, item := range list.List {
				if changedWidth(item) {
					return true
				}
			}
		}
		return false
	}
	return changedWidth(expr)
}

// Only decimal coercions owned by numeric operators changed in this migration.
// In particular, a folded ordinary integer default must not pay for redundant
// historical candidates or exhaust the existing candidate-work budget.
func tableDumpHasIntegerDecimalCoercion(expr *planpb.Expr) bool {
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		if catalogDecimalOperator(fn.Func.ObjName, len(fn.Args)) {
			for _, arg := range fn.Args {
				if source := catalogImplicitDecimalSource(arg); source != nil &&
					(makeTypeByPlan2Type(source.Typ).IsIntOrUint() || types.T(source.Typ.Id) == types.T_bit) {
					return true
				}
			}
		}
		for _, arg := range fn.Args {
			if tableDumpHasIntegerDecimalCoercion(arg) {
				return true
			}
		}
	}
	if lit := expr.GetLit(); lit != nil {
		return tableDumpHasIntegerDecimalCoercion(lit.Src)
	}
	return false
}

// Decimal repair can replace the old integer -> decimal cast with an exact
// integer operand. Only a separately bound float DEFAULT will use this hint to
// reconstruct that historical era; the hint never proves a payload valid.
func tableDumpHasIntegerNumericOperand(expr *planpb.Expr) bool {
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		if catalogDecimalOperator(fn.Func.ObjName, len(fn.Args)) {
			for _, arg := range fn.Args {
				if arg != nil && (makeTypeByPlan2Type(arg.Typ).IsIntOrUint() || types.T(arg.Typ.Id) == types.T_bit) {
					return true
				}
			}
		}
		for _, arg := range fn.Args {
			if tableDumpHasIntegerNumericOperand(arg) {
				return true
			}
		}
	}
	if lit := expr.GetLit(); lit != nil {
		return tableDumpHasIntegerNumericOperand(lit.Src)
	}
	return false
}

// Decimal-only trees need their own precision era even without an integer
// cast. Ordinary integer defaults must not acquire extra candidate searches.
func tableDumpHasLegacyDecimalPrecision(expr *planpb.Expr) bool {
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		switch fn.Func.ObjName {
		case "+", "-", "*":
			if len(fn.Args) == 2 && ((fn.Args[0] != nil && types.T(fn.Args[0].Typ.Id).IsDecimal()) ||
				(fn.Args[1] != nil && types.T(fn.Args[1].Typ.Id).IsDecimal())) {
				return true
			}
		case "round", "ceil", "ceiling", "floor":
			if len(fn.Args) >= 1 && len(fn.Args) <= 2 && fn.Args[0] != nil && types.T(fn.Args[0].Typ.Id).IsDecimal() {
				return true
			}
		}
		for _, arg := range fn.Args {
			if tableDumpHasLegacyDecimalPrecision(arg) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, entry := range list.List {
			if tableDumpHasLegacyDecimalPrecision(entry) {
				return true
			}
		}
	}
	if lit := expr.GetLit(); lit != nil {
		return tableDumpHasLegacyDecimalPrecision(lit.Src)
	}
	return false
}

// tableDumpHasTimeStringConversion reports a stored tree with a TIME()
// string conversion whose published binding metadata changed with the
// row-local NULL synthesis contract; only such trees need the intermediate
// post-8dd candidate era.
func tableDumpHasTimeStringConversion(expr *planpb.Expr) bool {
	return tableDumpTimeBinding(expr, false)
}

func tableDumpTimeBinding(expr *planpb.Expr, legacyOnly bool) bool {
	if expr == nil {
		return false
	}
	if f := expr.GetF(); f != nil {
		fid, oid := function.DecodeOverloadID(f.Func.Obj)
		if fid == function.TIME && (oid >= 5 && oid <= 8 || !legacyOnly && oid >= 11 && oid <= 14) {
			return true
		}
		if legacyOnly && fid == function.CAST && oid == 0 && types.T(expr.Typ.Id) == types.T_time &&
			len(f.Args) == 2 && f.Args[0] != nil && types.T(f.Args[0].Typ.Id).IsMySQLString() &&
			!shortTimeLiteral(f.Args[0]) {
			return true
		}
		for _, arg := range f.Args {
			if tableDumpTimeBinding(arg, legacyOnly) {
				return true
			}
		}
	}
	if entry := expr.GetList(); entry != nil {
		for _, arg := range entry.List {
			if tableDumpTimeBinding(arg, legacyOnly) {
				return true
			}
		}
	}
	if lit := expr.GetLit(); lit != nil {
		return tableDumpTimeBinding(lit.Src, legacyOnly)
	}
	return false
}

// Float compatibility uses the same complete-era binder as DUMP/LOAD.
func bindFloatTableDumpExpression(ctx CompilerContext, def *planpb.TableDef, item tableDumpExpression, ast tree.Expr, increment int64, legacy bool, legacyFloat ...bool) (*planpb.Expr, error) {
	mode := tableDumpBindingCurrent
	if legacy {
		mode = tableDumpBindingLegacySpecial
	}
	if len(legacyFloat) > 0 && legacyFloat[0] {
		mode |= tableDumpBindingLegacyFloat
	}
	return bindTableDumpExpression(ctx, def, item, ast, increment, mode, &tableDumpDefaultSession{})
}

func tableDumpExpressionContainsBit(expr *planpb.Expr) bool {
	found := false
	_ = planpb.VisitExprTree(expr, func(node *planpb.Expr) error {
		found = found || node.Typ.Id == int32(types.T_bit)
		return nil
	})
	return found
}

// tableDumpReferencesEnumSetColumn reports whether a persisted expression
// tree references a stored ENUM/SET column directly or through the display
// wrapper around one. Only generated and CHECK expressions bind those
// references through the display opt-in, so this predicate bounds the era
// candidate census and its verification budget.
func tableDumpReferencesEnumSetColumn(expr *planpb.Expr) bool {
	found := false
	_ = planpb.VisitExprTree(expr, func(expr *planpb.Expr) error {
		if expr.GetCol() != nil && isEnumOrSetPlanType(&expr.Typ) {
			found = true
		}
		return nil
	})
	return found
}

// tableDumpReconstructReleasedJSONTypeMetadata restores the default text
// provenance absent from the released JSON_TYPE expression trees. It runs only
// on a newly rebound candidate; supplied catalog and archive bytes stay intact.
func tableDumpReconstructReleasedJSONTypeMetadata(expr *planpb.Expr) *planpb.Expr {
	if expr == nil {
		return nil
	}
	expr = DeepCopyExpr(expr)
	_ = planpb.VisitExprTree(expr, func(node *planpb.Expr) error {
		if node.Typ.Charset == uint32(types.CharsetUTF8MB4Bin) || node.Typ.Charset == uint32(types.CharsetUTF8) {
			node.Typ.Charset = uint32(types.CharsetLegacy)
		}
		if lit := node.GetLit(); lit != nil && lit.LiteralForm == planpb.StringLiteralForm_STRING_LITERAL_TEXT {
			lit.LiteralForm = planpb.StringLiteralForm_STRING_LITERAL_NONE
		}
		return nil
	})
	return expr
}

func bindTableDumpExpression(ctx CompilerContext, def *planpb.TableDef, item tableDumpExpression, ast tree.Expr, increment int64, mode tableDumpBindingMode, session *tableDumpDefaultSession) (*planpb.Expr, error) {
	bindCtx := function.WithDivPrecisionIncrement(ctx.GetContext(), int32(increment))
	// Reconstruct the stored expression without rewriting its overload IDs.
	if tableDumpTimeBinding(item.expr, true) {
		bindCtx = function.WithLegacyTimeDuration(bindCtx)
	}
	if session.mixedBitInteger != nil {
		bindCtx = function.WithMixedBitIntegerBindingProbe(bindCtx, session.mixedBitInteger)
	}
	if item.kind == "generated" || item.kind == "check" {
		bindCtx = WithLegacyTableExpressionReplay(bindCtx)
	}
	if mode&tableDumpBindingReleasedJSONDecimalDefault != 0 {
		mode &^= tableDumpBindingReleasedJSONDecimalDefault
		mode |= tableDumpBindingLegacyJSONDecimal | tableDumpBindingPrePowerNullResults
	}
	if mode&tableDumpBindingLegacyJSONDecimal != 0 {
		bindCtx = function.WithLegacyJSONDecimalBinding(bindCtx)
	}
	if mode&(tableDumpBindingReleasedRandomBytes|tableDumpBindingReleasedJSONType) != 0 ||
		item.kind == "check" && mode&tableDumpBindingReleasedBitCount == tableDumpBindingReleasedBitCount {
		bindCtx = function.WithV42TableDumpBinding(bindCtx)
	}
	mode &^= tableDumpBindingReleasedRandomBytes
	if mode&(tableDumpBindingLegacyBinary|tableDumpBindingV42Binary) != 0 {
		bindCtx = function.WithLegacyBinaryForTableDump(bindCtx)
		if mode&tableDumpBindingV42Binary != 0 {
			// v4.2 used an ordinary assignment cast and omitted the modern
			// binary metadata. Pre-PR main used overload 0 without those changes.
			bindCtx = function.WithV42TableDumpBinding(bindCtx)
		}
		mode &^= tableDumpBindingLegacyBinary | tableDumpBindingV42Binary
	}
	if mode&(tableDumpBindingPreMixedBitInteger|tableDumpBindingReleasedMixedBitInteger) != 0 {
		bindCtx = function.WithLegacyMixedBitIntegerBinding(bindCtx)
		mode &^= tableDumpBindingPreMixedBitInteger | tableDumpBindingReleasedMixedBitInteger
	}
	if mode&tableDumpBindingLegacyClock != 0 {
		bindCtx = context.WithValue(bindCtx, tableDumpLegacyClockKey{}, true)
		mode &^= tableDumpBindingLegacyClock
	}
	if mode&tableDumpBindingLegacyTemporalSelector != 0 {
		bindCtx = context.WithValue(bindCtx, legacyTemporalSelectorIntegerBindingKey{}, true)
		mode &^= tableDumpBindingLegacyTemporalSelector
	}
	if mode&tableDumpBindingPreDatetimeFractionalComparison != 0 {
		bindCtx = context.WithValue(bindCtx, tableDumpPreDatetimeFractionalComparisonKey{}, true)
	}
	if mode&tableDumpBindingReleasedRadixMetadata != 0 {
		// Actual v4.2 radix casts predate the binary-literal provenance
		// fields and the folded decimal string-source flag. Reconstruct
		// that producer; never erase metadata from an untrusted payload.
		bindCtx = context.WithValue(bindCtx, releasedRadixMetadataKey{}, true)
		mode |= tableDumpBindingPrePowerNullResults
	}
	// Frozen DEFAULT witnesses bind both sides recursively. Keep the JSON
	// conversion mode on both sides until their constant values are proved.
	baseMode := mode &^ (tableDumpBindingPreExactJSONDecimalDefault | tableDumpBindingLegacyJSONDecimal | tableDumpBindingPreTemporalNullability | tableDumpBindingHistoricalJSON | tableDumpBindingPreUnixTimestampDatetime | tableDumpBindingPreUnixTimestampBounds | tableDumpBindingReleasedUnixTimestamp | tableDumpBindingPreIntegerDecimal | tableDumpBindingPreDecimalPrecision | tableDumpBindingPreIncompleteTemporal | tableDumpBindingDDLColumnScope | tableDumpBindingLegacyFloat | tableDumpBindingLegacyFloatFormatting | tableDumpBindingFrozenFloatDefaults | tableDumpBindingPreJSONFolding | tableDumpBindingPreTimeNullability | tableDumpBindingLegacyJapaneseMonthAbbrev | tableDumpBindingPrePowerNullResults | tableDumpBindingPreEnumSetLabelDisplay | tableDumpBindingReleasedBitCount | tableDumpBindingPreRadixMagnitude | tableDumpBindingReleasedRadixMetadata | tableDumpBindingReleasedJSONType | tableDumpBindingPreDatetimeFractionalComparison)
	bindCtx = function.WithPersistedRadixBinding(bindCtx, mode&tableDumpBindingPreRadixMagnitude != 0)
	// A proof candidate owns one complete era. Do not inherit the
	// provisional CREATE scaffold's retry policy.
	bindCtx = context.WithValue(bindCtx, tableDumpRadixReplayKey{}, false)
	if mode&tableDumpBindingPreEnumSetLabelDisplay != 0 {
		bindCtx = withTableDumpEnumSetOrdinalBinding(bindCtx)
	}
	if mode&tableDumpBindingPrePowerNullResults != 0 {
		bindCtx = function.WithLegacyPowerForTableDump(bindCtx)
	}
	if session.observeBitCount || mode&tableDumpBindingLegacyBitCount != 0 {
		policy := &bitCountDumpBinding{
			legacy:       mode&tableDumpBindingLegacyBitCount != 0,
			releaseCasts: mode&tableDumpBindingReleasedFloatCasts != 0,
		}
		bindCtx = context.WithValue(bindCtx, bitCountDumpBindingKey{}, policy)
		defer func() { session.floatBitCount = session.floatBitCount || policy.sawFloat }()
	}
	if mode&tableDumpBindingPreDecimalPrecision != 0 {
		bindCtx = function.WithLegacyDecimalIntermediatePrecision(bindCtx)
	}
	if mode&tableDumpBindingPreIntegerDecimal != 0 {
		bindCtx = function.WithLegacyIntegerDecimalCoercions(bindCtx)
	}
	if mode&tableDumpBindingPreJSONFolding != 0 {
		bindCtx = context.WithValue(bindCtx, historicalFloatDefaultFoldingKey{}, true)
	}
	if mode&tableDumpBindingLegacyFloatFormatting != 0 {
		bindCtx = function.WithLegacyFloatStringFormatting(bindCtx)
	}
	if mode&tableDumpBindingLegacyFloat != 0 {
		bindCtx = function.WithLegacyFloatStringBounds(bindCtx)
	}
	if mode&tableDumpBindingPreTemporalNullability != 0 {
		bindCtx = function.WithLegacyTemporalNullability(bindCtx)
	}
	if mode&tableDumpBindingPreTimeNullability != 0 {
		bindCtx = function.WithLegacyTimeNullability(bindCtx)
	}
	switch {
	case mode&tableDumpBindingReleasedUnixTimestamp != 0:
		bindCtx = function.WithUnixTimestampBinding(bindCtx, function.UnixTimestampV42)
	case mode&tableDumpBindingPreUnixTimestampDatetime != 0:
		bindCtx = function.WithUnixTimestampBinding(bindCtx, function.UnixTimestampBeforeDatetime)
	case mode&tableDumpBindingPreUnixTimestampBounds != 0:
		bindCtx = function.WithUnixTimestampBinding(bindCtx, function.UnixTimestampBeforeBounds)
	}
	if mode&tableDumpBindingPreIncompleteTemporal != 0 {
		bindCtx = function.WithLegacyIncompleteTemporalStrings(bindCtx)
	}
	switch baseMode {
	case tableDumpBindingLegacyTimestampAdd:
		bindCtx = function.WithLegacyTimestampAddSecond(bindCtx)
	case tableDumpBindingLegacyDecimalIntegerDiv:
		bindCtx = function.WithLegacyDecimalIntegerDiv(bindCtx)
	case tableDumpBindingLegacySpecial:
		bindCtx = function.WithLegacySpecialConsumers(bindCtx)
	}
	proc := ctx.GetProcess()
	if proc == nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "table dump expression binding requires a process")
	}
	if mode&tableDumpBindingLegacyJapaneseMonthAbbrev != 0 {
		bindCtx = function.WithLegacyJapaneseMonthAbbrev(bindCtx)
		previous := proc.GetTopContext()
		proc.ReplaceTopCtx(function.WithLegacyJapaneseMonthAbbrev(previous))
		defer proc.ReplaceTopCtx(previous)
	}
	if mode&tableDumpBindingPreExactJSONDecimalDefault != 0 {
		bindCtx = function.WithPreExactJSONDecimalFold(bindCtx)
	}
	if mode&(tableDumpBindingHistoricalJSON|tableDumpBindingPreExactJSONDecimalDefault|tableDumpBindingLegacyJSONDecimal) != 0 {
		// Constant folding executes with proc.Ctx. This process is private to
		// origin verification; restore its context before the next candidate.
		if mode&tableDumpBindingPreJSON != 0 {
			bindCtx = function.WithLegacyJSONBinding(bindCtx)
		} else if mode&tableDumpBindingPreJSONInsertion != 0 {
			bindCtx = function.WithLegacyJSONInsertion(bindCtx)
		}
		previous := proc.Ctx
		proc.Ctx = bindCtx
		defer func() { proc.Ctx = previous }()
	}
	if baseMode == tableDumpBindingImplicitTimestamp {
		// Old implicit defaults and ON UPDATE clauses saved CURRENT_TIMESTAMP()
		// as their origin, but used the column precision and this distinct DDL
		// owner. Reproduce that whole tree, including its assignment cast.
		return buildImplicitCurrentTimestampExpr(item.col.Typ, proc)
	}
	switch item.kind {
	case "default":
		if mode&tableDumpBindingFrozenFloatDefaults != 0 {
			if session.budget == nil {
				return nil, moerr.NewInternalError(bindCtx, "missing frozen default proof budget")
			}
			currentSession := &tableDumpDefaultSession{budget: session.budget, captureUnfolded: true, observeBitCount: session.observeBitCount}
			_, err := bindTableDumpExpression(ctx, def, item, ast, increment, mode&^tableDumpBindingFrozenFloatDefaults, currentSession)
			if err != nil {
				return nil, err
			}
			oldSession := &tableDumpDefaultSession{budget: session.budget, captureUnfolded: true, observeBitCount: session.observeBitCount}
			old, err := bindTableDumpExpression(ctx, def, item, ast, increment, (mode&^tableDumpBindingFrozenFloatDefaults)|tableDumpBindingLegacyFloat, oldSession)
			if err != nil {
				return nil, err
			}
			proofProc := floatStringProofProcess(bindCtx, proc)
			currentSource := currentSession.unfolded
			var assignment *planpb.Expr
			if oldSession.unfolded != nil && isSameColumnType(oldSession.unfolded.Typ, item.col.Typ) {
				// Widening can newly require a declared assignment boundary.
				// Align only its value child with the old root, then retain
				// the complete current wrapper and its strict width policy.
				if fn := currentSource.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "cast_strict" && !fn.SyntaxExplicitCast && len(fn.Args) == 2 && fn.Args[1] != nil && fn.Args[1].GetT() != nil &&
					isSameColumnType(currentSource.Typ, item.col.Typ) && proto.Equal(&fn.Args[1].Typ, &currentSource.Typ) && !isSameColumnType(fn.Args[0].Typ, item.col.Typ) &&
					(oldSession.unfolded.GetF() == nil || oldSession.unfolded.GetF().Func.Obj != fn.Func.Obj) {
					if err = chargeFloatStringRebind(currentSource, session.budget); err != nil {
						return nil, err
					}
					witness, bindErr := makePlan2AssignmentCastExpr(bindCtx, DeepCopyExpr(fn.Args[0]), item.col.Typ)
					if bindErr != nil || !sameTableDumpBoundExpression(witness, currentSource) {
						return nil, errLegacyFloatStringRebind
					}
					assignment = currentSource
					currentSource = fn.Args[0]
				}
			}
			frozen, _, err := freezeVerifiedFloatDefault(bindCtx, old, oldSession.unfolded, currentSource, proofProc, session.budget)
			if err != nil {
				return nil, err
			}
			if assignment != nil {
				if err = chargeFloatStringRebind(assignment, session.budget); err != nil {
					return nil, err
				}
				frozen, err = makePlan2AssignmentCastExpr(bindCtx, frozen, item.col.Typ)
				if err != nil {
					return nil, err
				}
			}
			if err = chargeFloatStringRebind(frozen, session.budget); err != nil {
				return nil, err
			}
			frozen, err = ConstantFold(batch.EmptyForConstFoldBatch, frozen, proofProc, false, true)
			if !session.captureUnfolded {
				currentSession.unfolded = nil
				currentSession.captureUnfolded = false
			}
			*session = *currentSession
			return frozen, err
		}
		col := &tree.ColumnTableDef{
			Name: tree.NewUnresolvedColName(item.name),
			Attributes: []tree.ColumnAttribute{
				&tree.AttributeNull{Is: item.col.Default.NullAbility},
				&tree.AttributeDefault{Expr: ast},
			},
		}
		purpose := defaultExprForPersistedVerification
		if baseMode == tableDumpBindingLegacyZeroTemporalDefault {
			purpose = defaultExprForPersistedLegacyZero
		}
		var unfolded *planpb.Expr
		columns := def.Cols
		if mode&tableDumpBindingPrePowerNullResults != 0 {
			// Released DEFAULT could not refer to other columns in the row.
			columns = nil
		}
		bound, err := buildDefaultExprWithColumnsObserved(bindCtx, col, item.col.Typ, floatStringProofProcess(bindCtx, proc), columns, purpose, func(source, assigned *planpb.Expr) {
			if !session.captureUnfolded {
				return
			}
			// A folded DEFAULT can be a bare literal. Inspect the resolved SQL
			// before folding, including a cast inserted by column assignment.
			if assigned == nil {
				_ = planpb.VisitExprTree(source, func(node *planpb.Expr) error {
					session.jsonDecimal = session.jsonDecimal || isJSONDecimalConversion(node)
					return nil
				})
			} else {
				session.jsonDecimal = session.jsonDecimal || isJSONDecimalConversion(assigned)
			}
			// Observe before assignment/folding can fail in the reading zone.
			// Inspect the resolved source, not the assignment cast's target type:
			// a plain NULL/zero TIMESTAMP needs no timezone reconstruction.
			session.observed = true
			if mode&tableDumpBindingPrePowerNullResults != 0 {
				// Folding may erase the function ID. Record the identity from
				// the checked SQL binding before the folder sees the value.
				session.releasedPower = tableDumpHasPower(source, true)
			}
			session.incompleteTemporal = tableDumpIncompleteTemporalBinding(source)
			if features, err := planpb.RequiredRemoteExpressionFeatures(assigned); err == nil {
				session.opaqueJSONFolding = features.JSONOpaqueTextContracts
			}
			tz, locale := tableDumpDefaultDependencies(source)
			session.timeZone = session.timeZone || tz
			session.locale = session.locale || locale
			unfolded = assigned
			session.floatFormatting = session.floatFormatting || hasFloatDefaultFormatting(source) || hasFloatDefaultFormatting(assigned)
		})
		if err != nil {
			return nil, err
		}
		if session.captureUnfolded {
			session.unfolded = unfolded
			if (session.timeZone || session.locale) && !sameTableDumpBoundExpression(unfolded, bound.Expr) {
				session.folded = true
			}
		}
		return bound.Expr, nil
	case "on_update":
		col := &tree.ColumnTableDef{
			Name:       tree.NewUnresolvedColName(item.name),
			Attributes: []tree.ColumnAttribute{&tree.AttributeOnUpdate{Expr: ast}},
		}
		bound, err := buildOnUpdate(bindCtx, col, item.col.Typ, proc)
		if err != nil {
			return nil, err
		}
		return bound.Expr, nil
	case "generated":
		col := &tree.ColumnTableDef{
			Name:       tree.NewUnresolvedColName(item.name),
			Attributes: []tree.ColumnAttribute{&tree.AttributeGeneratedAlways{Expr: ast, Stored: item.col.GeneratedCol.IsStored}},
		}
		cols := make([]*planpb.ColDef, 0, len(def.Cols))
		for _, candidate := range def.Cols {
			if candidate != nil && !candidate.Hidden {
				cols = append(cols, candidate)
			}
		}
		bound, err := buildGeneratedExpr(bindCtx, col, item.col.Typ, cols, proc)
		if err != nil {
			return nil, err
		}
		if exprReferencesColumn(bound.Expr, item.name, cols) {
			return nil, moerr.NewInvalidInputf(ctx.GetContext(), "generated column '%s' cannot refer to itself", item.name)
		}
		// Rebind the legacy generated assignment using its original cast
		// boundary. The caller still verifies the entire reconstructed tree
		// against the catalog expression.
		if isTemporalBigIntAssignmentWrapper(bound.Expr) && isCastOverload(item.expr, 0) {
			return makePlan2CastExpr(bindCtx, bound.Expr.GetF().Args[0], bound.Expr.Typ)
		}
		return bound.Expr, nil
	case "check":
		wrapper := tableDumpBindContext{CompilerContext: ctx, ctx: bindCtx, increment: increment}
		scratch := *def
		scratch.Checks = nil
		if err := appendCheckDef(wrapper, &scratch, item.name, ast, -1, 0); err != nil {
			return nil, err
		}
		if len(scratch.Checks) != 1 {
			return nil, moerr.NewInternalError(ctx.GetContext(), "check expression binding did not produce one check")
		}
		return scratch.Checks[0].Check, nil
	default:
		return nil, moerr.NewInvalidInput(ctx.GetContext(), "unknown persisted table expression kind")
	}
}

// tableDumpBoundExpressionNeedsNormalization follows exactly the edges that
// the compatibility normalization below changes. Other expression variants
// must retain their exact protobuf comparison semantics.
func tableDumpBoundExpressionNeedsNormalization(expr *planpb.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.Typ.Table != "" || (expr.Typ.Id == int32(types.T_time) && expr.Typ.Width != 0 && expr.Typ.Width == expr.Typ.Scale) {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if tableDumpBoundExpressionNeedsNormalization(arg) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, entry := range list.List {
			if tableDumpBoundExpressionNeedsNormalization(entry) {
				return true
			}
		}
	}
	if lit := expr.GetLit(); lit != nil {
		return tableDumpBoundExpressionNeedsNormalization(lit.Src)
	}
	return false
}

func sameTableDumpBoundExpression(a, b *planpb.Expr) bool {
	if a == nil || b == nil {
		return a == b
	}
	// Session candidates often differ only in a folded string. Neither
	// lineage nor TIME width normalization can change its value.
	if x, ok := a.GetLit().GetValue().(*planpb.Literal_Sval); ok && x != nil {
		if y, ok := b.GetLit().GetValue().(*planpb.Literal_Sval); ok && y != nil && x.Sval != y.Sval {
			return false
		}
	}
	// Preserve the allocation-free protobuf path for canonical trees.
	if !tableDumpBoundExpressionNeedsNormalization(a) && !tableDumpBoundExpressionNeedsNormalization(b) {
		return proto.Equal(a, b)
	}
	return sameProjectedBoundExpression(a, b, boundExpressionNormalized)
}

// sameTableDumpLegacyBinaryAfterInplace verifies the one historical divergence
// produced by released INPLACE widening: the declaration advances, while the
// persisted direct BINARY column argument retains its previous narrower width.
// Only the independently rebound candidate is projected. The complete stored
// tree, including the 255-byte result metadata and all collation fields, must
// otherwise match exactly.
func sameTableDumpLegacyBinaryAfterInplace(want, candidate *planpb.Expr) bool {
	argument := func(expr *planpb.Expr) (*planpb.Expr, int) {
		var result *planpb.Expr
		calls := 0
		_ = planpb.VisitExprTree(expr, func(node *planpb.Expr) error {
			if fn := node.GetF(); legacyBinaryOverload(fn) {
				calls++
				if len(fn.Args) == 1 && fn.Args[0].GetCol() != nil {
					result = fn.Args[0]
				}
			}
			return nil
		})
		return result, calls
	}
	wantArgument, wantCalls := argument(want)
	candidateArgument, candidateCalls := argument(candidate)
	if wantCalls != 1 || candidateCalls != 1 || wantArgument == nil || candidateArgument == nil ||
		!legacyBinaryVarcharWidening(wantArgument.Typ, candidateArgument.Typ) {
		return false
	}
	projected := DeepCopyExpr(candidate)
	projectedArgument, projectedCalls := argument(projected)
	if projectedCalls != 1 || projectedArgument == nil {
		return false
	}
	projectedArgument.Typ.Width = wantArgument.Typ.Width
	return sameTableDumpBoundExpression(want, projected)
}

// SQL-only v1 archives can ignore a string overload change only when
// every affected literal is stable, or when the complete saved target
// already proves the released binding. Never project a supplied payload.
func sameTableDumpV1UnixTimestampBinding(target, a, b *planpb.Expr) bool {
	if a == nil || b == nil {
		return false
	}
	if sameProjectedBoundExpression(a, b, boundExpressionStableUnixTimestamp) {
		return true
	}
	if target == nil || !sameTableDumpBoundExpression(target, a) && !sameTableDumpBoundExpression(target, b) {
		return false
	}
	found, eligible := false, true
	_ = planpb.VisitExprTree(target, func(node *planpb.Expr) error {
		fn := node.GetF()
		if fn == nil || fn.Func == nil || !strings.EqualFold(fn.Func.ObjName, "unix_timestamp") {
			return nil
		}
		id, overload := function.DecodeOverloadID(fn.Func.Obj)
		found = true
		eligible = eligible && id == function.UNIX_TIMESTAMP && (overload == 2 || overload == 3) &&
			len(fn.Args) > 0 && fn.Args[0].GetLit() != nil
		return nil
	})
	return found && eligible && sameProjectedBoundExpression(a, b, boundExpressionSavedUnixTimestamp)
}

func sameTableDumpBoundType(a, b planpb.Type) bool {
	return sameTableDumpBoundExpression(&planpb.Expr{Typ: a}, &planpb.Expr{Typ: b})
}

func tableDumpImplicitTimestamp(item tableDumpExpression, ast tree.Expr) bool {
	if item.col == nil || item.col.Typ.Id != int32(types.T_timestamp) ||
		(item.kind != "default" && item.kind != "on_update") {
		return false
	}
	if item.kind == "default" && item.col.Default.NullAbility {
		return false
	}
	fn, ok := unwrapParenExpr(ast).(*tree.FuncExpr)
	return ok && numericAstFunctionName(fn) == "current_timestamp" && len(fn.Exprs) == 0
}

func tableDumpTimestampLiteral(expr *planpb.Expr) (int64, bool) {
	if expr == nil || expr.Typ.Id != int32(types.T_timestamp) {
		return 0, false
	}
	lit := expr.GetLit()
	if lit == nil || lit.Isnull {
		return 0, false
	}
	value, ok := lit.Value.(*planpb.Literal_Timestampval)
	if !ok || value.Timestampval == int64(types.ZeroTimestamp) {
		return 0, false
	}
	return value.Timestampval, true
}

// Inspect resolved types before constant folding. Implicit TIMESTAMP casts can
// occur anywhere in a default, including beneath a non-temporal result. The
// lexical conversions below read the session zone without a TIMESTAMP input;
// UUID's deterministic datetime overload does so at its epoch conversion too.
// Localized name/format consumers read lc_time_names independently of the zone.
func tableDumpDefaultDependencies(expr *planpb.Expr) (zone, locale bool) {
	if expr == nil {
		return false, false
	}
	zone = expr.Typ.Id == int32(types.T_timestamp)
	merge := func(child *planpb.Expr) {
		childZone, childLocale := tableDumpDefaultDependencies(child)
		zone, locale = zone || childZone, locale || childLocale
	}
	if fn := expr.GetF(); fn != nil {
		switch fn.Func.ObjName {
		case "from_unixtime", "unix_timestamp", "microsecond":
			zone = true
		case "monthname", "dayname", "date_format":
			locale = true
		case "uuid", "uuid_v1", "uuid_v6", "uuid_v7":
			for _, arg := range fn.Args {
				if arg.Typ.Id == int32(types.T_datetime) {
					zone = true
				}
			}
		}
		for _, arg := range fn.Args {
			merge(arg)
		}
	}
	if list := expr.GetList(); list != nil {
		for _, entry := range list.List {
			merge(entry)
		}
	}
	if literal := expr.GetLit(); literal != nil {
		merge(literal.Src)
	}
	return zone, locale
}

func matchTableDumpTimestampDefault(want, candidate *planpb.Expr, zone *time.Location, bind func(*time.Location) (*planpb.Expr, error)) bool {
	utc := candidate
	if zone != time.UTC || utc == nil {
		var err error
		utc, err = bind(time.UTC)
		if err != nil {
			return false
		}
	}
	utcValue, utcOK := tableDumpTimestampLiteral(utc)
	storedValue, storedOK := tableDumpTimestampLiteral(want)
	if !utcOK || !storedOK {
		return false
	}
	// A probe in UTC may cross a TIMESTAMP boundary that the creation offset
	// avoided. Check subtraction itself rather than rejecting that probe.
	if (storedValue < 0 && utcValue > math.MaxInt64+storedValue) ||
		(storedValue > 0 && utcValue < math.MinInt64+storedValue) {
		return false
	}
	// A legal fixed offset proves origin reachability, not payload authenticity.
	// The full
	// rebind still verifies the expression's type, precision and every field.
	delta := utcValue - storedValue
	const minute = 60 * types.MicroSecsPerSec
	if delta%minute != 0 || delta <= -14*60*minute || delta > 14*60*minute {
		return false
	}
	tz := time.FixedZone("table dump binding", int(delta/types.MicroSecsPerSec))
	rebound, err := bind(tz)
	return err == nil && sameTableDumpBoundExpression(want, rebound)
}

// AnalyzeTableDumpBindings proves that every supplied bound expression is
// reachable from its SQL origin through ordinary DDL binding. It reports
// whether a binding varies across supported migration eras or division precision.
// A nil supplied definition checks a v1 target against the bindings available
// to SQL-only manifests.
func AnalyzeTableDumpBindings(ctx CompilerContext, target, supplied *planpb.TableDef) (bool, error) {
	return analyzeTableDumpBindingsWithCandidateVisitLimit(ctx, target, supplied, tableDumpMaxCandidateVisits)
}

// AnalyzeTableDumpWriteBindings reports whether a complete historical BIT
// witness was needed. Publication of those dumps additionally requires that
// the current loader can reconstruct the physical schema.
func AnalyzeTableDumpWriteBindings(ctx CompilerContext, def *planpb.TableDef) (sensitive, historicalMixedBitInteger bool, err error) {
	sensitive, err = analyzeTableDumpBindings(ctx, def, def, tableDumpMaxCandidateVisits, nil, nil, &historicalMixedBitInteger)
	return
}

// ProveTableDumpReleasedPower verifies the complete supplied bindings and
// reports whether at least one matches a released POW binding.
func ProveTableDumpReleasedPower(ctx CompilerContext, target, supplied *planpb.TableDef) (bool, error) {
	releasedPower := false
	_, err := analyzeTableDumpBindings(ctx, target, supplied, tableDumpMaxCandidateVisits, nil, &releasedPower, nil)
	return releasedPower && err == nil, err
}

// RecoverTableDumpV1Bindings verifies a SQL-only archive whose schema
// fingerprint does not identify a released writer.
func RecoverTableDumpV1Bindings(ctx CompilerContext, target *planpb.TableDef) (*planpb.TableDef, bool, error) {
	return RecoverTableDumpV1BindingsForEra(ctx, target, TableDumpV1RandomBytesUnknown)
}

// RecoverTableDumpV1BindingsForEra returns an owned definition when any
// expression changes and reports whether a released POW binding was proved.
func RecoverTableDumpV1BindingsForEra(ctx CompilerContext, target *planpb.TableDef, randomBytesEra TableDumpV1RandomBytesEra) (*planpb.TableDef, bool, error) {
	return recoverTableDumpV1Bindings(ctx, target, randomBytesEra, false)
}

// RecoverTableDumpV1BindingsForVerifiedRelease recovers producer-specific
// expression bindings from a release-qualified physical v1 archive.
func RecoverTableDumpV1BindingsForVerifiedRelease(ctx CompilerContext, target *planpb.TableDef) (*planpb.TableDef, bool, error) {
	return recoverTableDumpV1Bindings(ctx, target, TableDumpV1RandomBytesReleased, true)
}

func recoverTableDumpV1Bindings(ctx CompilerContext, target *planpb.TableDef, randomBytesEra TableDumpV1RandomBytesEra, verifiedRelease bool) (*planpb.TableDef, bool, error) {
	recovery := tableDumpV1BindingRecovery{
		expressions:     make(map[int]*planpb.Expr),
		randomBytesEra:  randomBytesEra,
		verifiedRelease: verifiedRelease,
	}
	sensitive, err := analyzeTableDumpBindings(ctx, target, nil, tableDumpMaxCandidateVisits, &recovery, nil, nil)
	if err != nil {
		return nil, false, err
	}
	if sensitive {
		if recovery.ambiguousBinary {
			return nil, false, moerr.NewInvalidInput(ctx.GetContext(), "unqualified LOAD TABLE cannot verify the historical BINARY binding; create a new dump or use WITH RELEASE with the verified producer release and manifest SHA-256")
		}
		return nil, false, moerr.NewInvalidInput(ctx.GetContext(), "legacy table dump cannot verify persisted expression bindings; create a new dump")
	}
	if len(recovery.expressions) == 0 {
		return nil, false, nil
	}
	var replacement *planpb.TableDef
	var owners []tableDumpExpression
	for i, item := range tableDumpExpressions(target) {
		expr := recovery.expressions[i]
		if verifiedRelease && expr != nil {
			pinReleasedJSONDecimal(expr)
		}
		if expr == nil || proto.Equal(item.expr, expr) {
			continue
		}
		if replacement == nil {
			// Keep the catalog identity and any unknown protobuf fields.
			replacement = proto.Clone(target).(*planpb.TableDef)
			// The clone preserves the proof's declaration order.
			owners = tableDumpExpressions(replacement)
		}
		switch owner := owners[i]; owner.kind {
		case "check":
			owner.check.Check = expr
		case "default":
			owner.col.Default.Expr = expr
		case "on_update":
			owner.col.OnUpdate.Expr = expr
		case "generated":
			owner.col.GeneratedCol.Expr = expr
		}
	}
	return replacement, recovery.releasedPower, nil
}

// Only stamp an independently reconstructed tree. A raw CAST 0/1 from an
// unqualified archive must keep its ambiguity across LOAD and ALTER COPY.
func pinReleasedJSONDecimal(expr *planpb.Expr) {
	_ = planpb.VisitExprTree(expr, func(node *planpb.Expr) error {
		if isJSONDecimalConversion(node) && (isCastOverload(node, 0) || isCastOverload(node, 1)) {
			node.GetF().Func.Obj = function.EncodeOverloadID(function.CAST, function.ReleasedJSONDecimalCastOverload)
		}
		return nil
	})
}

func tableDumpHasPower(expr *planpb.Expr, releasedOnly bool) bool {
	found := false
	_ = planpb.VisitExprTree(expr, func(expr *planpb.Expr) error {
		if ref := expr.GetF().GetFunc(); ref != nil {
			fid, overload := function.DecodeOverloadID(ref.Obj)
			found = found || fid == function.POW && (!releasedOnly || overload == 0)
		}
		return nil
	})
	return found
}

type releasedBitCountProof struct {
	table       *planpb.TableDef
	defaultType *planpb.Type
}

func (proof releasedBitCountProof) matches(ctx context.Context, item tableDumpExpression, expr tree.Expr, bound *planpb.Expr) bool {
	switch item.kind {
	case "generated":
		return proof.arithmeticIsBounded(expr)
	case "check":
		return releasedV1CheckMatches(ctx, proof.table, expr, bound, proof.boundedCheckLeaf)
	case "default":
		typ := item.col.Typ
		if bound.GetLit() == nil || !releasedBitCountNativeNumericType(types.T(typ.Id)) || isAttributedDecimalPlanType(typ) {
			return false
		}
		proof.defaultType = &typ
		return proof.arithmeticIsBounded(expr)
	default:
		return false
	}
}

func (proof releasedBitCountProof) boundedCheckLeaf(expr tree.Expr, _ *planpb.Expr) bool {
	switch e := unwrapParenExpr(expr).(type) {
	case *tree.NumVal:
		return e.ValType == tree.P_bool || e.ValType == tree.P_null
	case *tree.ComparisonExpr:
		_, comparison := releasedV1ComparisonIDs[e.Op]
		return comparison && e.SubOp == 0 && e.Escape == nil && proof.arithmeticIsBounded(e.Left) && proof.arithmeticIsBounded(e.Right)
	case *tree.IsNullExpr:
		return proof.checkUsesNumericColumn(e.Expr)
	case *tree.IsNotNullExpr:
		return proof.checkUsesNumericColumn(e.Expr)
	case *tree.RangeCond:
		return proof.arithmeticIsBounded(e.Left) &&
			proof.arithmeticIsBounded(e.From) && proof.arithmeticIsBounded(e.To)
	}
	return false
}

func (proof releasedBitCountProof) checkUsesNumericColumn(expr tree.Expr) bool {
	col, ok := unwrapParenExpr(expr).(*tree.UnresolvedName)
	return ok && col.NumParts == 1 && proof.columnOperandType(col) != types.T_any
}

type releasedBitCountBounds struct {
	min, max uint64
}

func (proof releasedBitCountProof) arithmeticIsBounded(expr tree.Expr) bool {
	_, ok := proof.arithmeticBounds(expr)
	return ok
}

func releasedBitCountNativeNumericType(oid types.T) bool {
	return releasedBitCountFloatOverload(oid) >= 0 || oid.ToType().IsIntOrUint() ||
		oid.IsDecimal() || oid == types.T_bit
}

func releasedBitCountFloatCastType(cast *tree.CastExpr) types.T {
	if typ, ok := cast.Type.(*tree.T); ok {
		switch defines.MysqlType(typ.InternalType.Oid) {
		case defines.MYSQL_TYPE_FLOAT:
			return types.T_float32
		case defines.MYSQL_TYPE_DOUBLE:
			return types.T_float64
		}
	}
	return types.T_any
}

// During release replay, the operand witness is confined to known numeric
// types and explicit FLOAT/DOUBLE casts. Unary signs preserve a floating
// operand's type and do not consult SQL mode. Integer negation, cross-domain
// conversions and binary arithmetic can have different coercion or overflow.
func (proof releasedBitCountProof) columnOperandType(expr tree.Expr) types.T {
	switch e := unwrapParenExpr(expr).(type) {
	case *tree.UnresolvedName:
		if e.Star {
			return types.T_any
		}
		col := FindColumn(proof.table.Cols, e.ColName())
		if col != nil && !col.Hidden && col.Typ.Enumvalues == "" {
			oid := types.T(col.Typ.Id)
			if releasedBitCountNativeNumericType(oid) {
				return oid
			}
		}
	case *tree.CastExpr:
		oid := releasedBitCountFloatCastType(e)
		if oid != types.T_any && proof.columnOperandType(e.Expr) != types.T_any {
			return oid
		}
	case *tree.UnaryExpr:
		if e.Op == tree.UNARY_MINUS || e.Op == tree.UNARY_PLUS {
			oid := proof.columnOperandType(e.Expr)
			if releasedBitCountFloatOverload(oid) >= 0 {
				return oid
			}
		}
	}
	return types.T_any
}

func (proof releasedBitCountProof) operandIsBounded(operand tree.Expr) bool {
	if proof.defaultType == nil {
		return proof.columnOperandType(operand) != types.T_any
	}

	cast, ok := unwrapParenExpr(operand).(*tree.CastExpr)
	if !ok || releasedBitCountFloatCastType(cast) == types.T_any {
		return false
	}
	// A released DEFAULT must bind a numeric token under the declared
	// destination type. The released binder rejected a plain decimal token
	// under an integer destination even inside this explicit CAST.
	number, ok := unwrapParenExpr(cast.Expr).(*tree.NumVal)
	if !ok {
		return false
	}
	switch number.ValType {
	case tree.P_float64:
		return true
	case tree.P_decimal:
		oid := types.T(proof.defaultType.Id)
		return releasedBitCountFloatOverload(oid) >= 0 || oid.IsDecimal()
	default:
		return false
	}
}

// BIT_COUNT yields an integer in [0, 64] or NULL. The released binders can
// promote surrounding arithmetic to DOUBLE, so every intermediate value
// must remain exact with either numeric representation. Subtraction must
// also stay nonnegative to be independent of unsigned subtraction rules.
func (proof releasedBitCountProof) arithmeticBounds(expr tree.Expr) (releasedBitCountBounds, bool) {
	const maxExactInteger = 1 << 53
	switch e := unwrapParenExpr(expr).(type) {
	case *tree.FuncExpr:
		if numericAstFunctionName(e) != "bit_count" || len(e.Exprs) != 1 {
			return releasedBitCountBounds{}, false
		}
		return releasedBitCountBounds{max: 64}, proof.operandIsBounded(e.Exprs[0])
	case *tree.NumVal:
		if e.ValType != tree.P_int64 {
			return releasedBitCountBounds{}, false
		}
		value, ok := e.Int64()
		if !ok || value < 0 || value > maxExactInteger {
			return releasedBitCountBounds{}, false
		}
		return releasedBitCountBounds{min: uint64(value), max: uint64(value)}, true
	case *tree.BinaryExpr:
		if e.Op != tree.PLUS && e.Op != tree.MINUS && e.Op != tree.MULTI {
			return releasedBitCountBounds{}, false
		}
		left, leftOK := proof.arithmeticBounds(e.Left)
		right, rightOK := proof.arithmeticBounds(e.Right)
		if !leftOK || !rightOK {
			return releasedBitCountBounds{}, false
		}
		switch e.Op {
		case tree.PLUS:
			sum := releasedBitCountBounds{min: left.min + right.min, max: left.max + right.max}
			return sum, sum.max <= maxExactInteger
		case tree.MINUS:
			if left.min < right.max {
				return releasedBitCountBounds{}, false
			}
			return releasedBitCountBounds{min: left.min - right.max, max: left.max - right.min}, true
		case tree.MULTI:
			if right.max != 0 && left.max > maxExactInteger/right.max {
				return releasedBitCountBounds{}, false
			}
			return releasedBitCountBounds{min: left.min * right.min, max: left.max * right.max}, true
		}
	}
	return releasedBitCountBounds{}, false
}

// newTableDumpProofProcess isolates speculative session settings and warnings.
// The caller owns and frees the returned process.
func newTableDumpProofProcess(ctx CompilerContext) *process.Process {
	parent := ctx.GetProcess()
	proc := parent.NewViewBindingProcess(ctx.GetContext())
	proc.WarningSink = &process.WarningProbe{}
	proc.Base.UnixTime = parent.Base.UnixTime
	proc.GetSessionInfo().DefaultWeekFormat = parent.GetSessionInfo().DefaultWeekFormat
	proc.GetSessionInfo().DefaultWeekFormatSet = parent.GetSessionInfo().DefaultWeekFormatSet
	proc.GetSessionInfo().LCTimeNames = function.TemporalLocaleNameForProcess(parent)
	resolve := proc.GetResolveVariableFunc()
	proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
		if system && !global && strings.EqualFold(name, "lc_time_names") {
			return proc.GetSessionInfo().LCTimeNames, nil
		}
		if resolve != nil {
			return resolve(name, system, global)
		}
		return nil, nil
	})
	return proc
}

type tableDumpSessionCandidate struct {
	increment      int64
	mode           tableDumpBindingMode
	dependency     tableDumpDefaultSession
	folded, stored bool
}

func tableDumpStringSimilarity(want, candidate *planpb.Expr, maskDigits bool) int {
	if want == nil || candidate == nil || want.GetLit() == nil || candidate.GetLit() == nil {
		return 0
	}
	wantValue, wantOK := want.GetLit().Value.(*planpb.Literal_Sval)
	candidateValue, candidateOK := candidate.GetLit().Value.(*planpb.Literal_Sval)
	if !wantOK || !candidateOK {
		return 0
	}
	characters := func(value string) []rune {
		result := []rune(strings.ToLower(value))
		if maskDigits {
			for i, char := range result {
				if unicode.IsDigit(char) {
					result[i] = '#'
				}
			}
		}
		return result
	}
	left, right := characters(wantValue.Sval), characters(candidateValue.Sval)
	limit := min(len(left), len(right))
	var prefix, suffix int
	for prefix < limit && left[prefix] == right[prefix] {
		prefix++
	}
	for suffix < limit-prefix && left[len(left)-1-suffix] == right[len(right)-1-suffix] {
		suffix++
	}
	return prefix + suffix
}

func tableDumpFoldedStringSimilarity(want, candidate *planpb.Expr) int {
	return tableDumpStringSimilarity(want, candidate, true)
}

func tableDumpLiteralDateMinutes(expr *planpb.Expr) []int64 {
	if expr == nil || expr.GetLit() == nil {
		return nil
	}
	literal, ok := expr.GetLit().Value.(*planpb.Literal_Sval)
	if !ok {
		return nil
	}
	value := literal.Sval
	var minutes []int64
	attempts := 0
	for i := 0; i+16 <= len(value) && len(minutes) < 8 && attempts < 32; i++ {
		if value[i+4] != '-' || value[i+7] != '-' ||
			(value[i+10] != ' ' && value[i+10] != 'T') || value[i+13] != ':' {
			continue
		}
		if i > 0 && value[i-1] >= '0' && value[i-1] <= '9' {
			continue
		}
		layout := "2006-01-02 15:04"
		if value[i+10] == 'T' {
			layout = "2006-01-02T15:04"
		}
		attempts++
		parsed, err := time.Parse(layout, value[i:i+16])
		if err == nil {
			minutes = append(minutes, parsed.Unix()/60)
			i += 15
		}
	}
	return minutes
}

// Numeric date/time text can suggest a fixed-offset witness even when other
// parts of the folded result hide the creation locale at the sample zones.
// Hints only change search order; the complete rebound expression must match.
func tableDumpLiteralMinuteOffsets(wantMinutes []int64, candidate *planpb.Expr) []int {
	candidateMinutes := tableDumpLiteralDateMinutes(candidate)
	var offsets []int
	seen := make(map[int]struct{})
	for i := range min(len(wantMinutes), len(candidateMinutes)) {
		delta := wantMinutes[i] - candidateMinutes[i]
		if delta < tableDumpMinTimeZoneMinute || delta > tableDumpMaxTimeZoneMinute {
			continue
		}
		offset := int(delta)
		if _, found := seen[offset]; !found {
			seen[offset] = struct{}{}
			offsets = append(offsets, offset)
		}
	}
	return offsets
}

// Try all cheap locale witnesses before any exhaustive timezone search. The bind
// callback owns cancellation/budget checks and returns only fatal proof errors.
func matchTableDumpSessions(want *planpb.Expr, zone *time.Location, locale string,
	timeZones func(func(*time.Location) bool), sessions []tableDumpSessionCandidate,
	budget *tableDumpBindingBudget, candidateVisitLimit, visitNodes int,
	bind func(tableDumpSessionCandidate, *time.Location, string) (*planpb.Expr, error),
	match func(tableDumpSessionCandidate, *planpb.Expr) bool) (bool, error) {
	locales := []string{locale}
	if locale != "ja_JP" {
		locales = append(locales, "ja_JP")
	}
	for _, other := range function.TemporalLocaleNames() {
		if other != locale && other != "ja_JP" {
			locales = append(locales, other)
		}
	}
	// A folded literal may include arbitrary constant text from its SQL origin.
	// Rank locales by complete rebindings at a few fixed zones, so a word in
	// that constant text cannot mislead the search. Numeric clock fields are
	// ignored for the primary rank. Exact digits break ties when a locale's
	// output includes a number, such as LENGTH of a localized month name.
	// Acceptance still compares the full expression.
	if want.GetLit() != nil {
		var sample *tableDumpSessionCandidate
		for i := range sessions {
			if sessions[i].dependency.locale && sessions[i].mode&tableDumpBindingLegacyJapaneseMonthAbbrev == 0 {
				sample = &sessions[i]
				break
			}
		}
		if sample != nil {
			type localeScore struct{ folded, exact int }
			scores := make(map[string]localeScore, len(locales))
			zones := []*time.Location{zone,
				time.FixedZone("table dump locale probe", 14*3600),
				time.FixedZone("table dump locale probe", -(13*3600 + 59*60))}
			for _, lc := range locales {
				for _, tz := range zones {
					candidate, err := bind(*sample, tz, lc)
					if err != nil {
						return false, err
					}
					folded := tableDumpFoldedStringSimilarity(want, candidate)
					exact := tableDumpStringSimilarity(want, candidate, false)
					if score := scores[lc]; folded > score.folded || folded == score.folded && exact > score.exact {
						scores[lc] = localeScore{folded, exact}
					}
				}
			}
			sort.SliceStable(locales, func(i, j int) bool {
				left, right := scores[locales[i]], scores[locales[j]]
				if left.folded != right.folded {
					return left.folded > right.folded
				}
				return left.exact > right.exact
			})
		}
	}
	localesFor := func(search tableDumpSessionCandidate) []string {
		if search.mode&tableDumpBindingLegacyJapaneseMonthAbbrev != 0 {
			return []string{"ja_JP"}
		}
		if search.dependency.locale {
			return locales
		}
		return []string{locale}
	}
	legacy := false
	for _, search := range sessions {
		legacy = legacy || search.mode&tableDumpBindingLegacyJapaneseMonthAbbrev != 0
	}
	if legacy {
		// A long folded default can exhaust the shared budget while searching
		// the wrong binding era. Rank complete rebindings at bounded sample
		// zones before searching every named zone and minute offset. The score
		// chooses search order only; a full expression match still proves it.
		type scoredSession struct {
			search tableDumpSessionCandidate
			score  int
			gap    int
		}
		ranked := make([]scoredSession, len(sessions))
		for i, search := range sessions {
			ranked[i].search = search
			ranked[i].gap = math.MaxInt
			for _, tz := range []*time.Location{zone,
				time.FixedZone("table dump era probe", 14*3600),
				time.FixedZone("table dump era probe", -(13*3600 + 59*60))} {
				candidate, err := bind(search, tz, localesFor(search)[0])
				if err != nil {
					return false, err
				}
				ranked[i].score = max(ranked[i].score, tableDumpFoldedStringSimilarity(want, candidate))
				if want.GetLit() != nil && candidate != nil && candidate.GetLit() != nil {
					wantValue, wantOK := want.GetLit().Value.(*planpb.Literal_Sval)
					candidateValue, candidateOK := candidate.GetLit().Value.(*planpb.Literal_Sval)
					if wantOK && candidateOK {
						gap := len(wantValue.Sval) - len(candidateValue.Sval)
						if gap < 0 {
							gap = -gap
						}
						ranked[i].gap = min(ranked[i].gap, gap)
					}
				}
			}
		}
		sort.SliceStable(ranked, func(i, j int) bool {
			if ranked[i].score != ranked[j].score {
				return ranked[i].score > ranked[j].score
			}
			if ranked[i].gap != ranked[j].gap {
				return ranked[i].gap < ranked[j].gap
			}
			if ranked[i].search.increment != ranked[j].search.increment {
				return ranked[i].search.increment < ranked[j].search.increment
			}
			return ranked[i].search.mode&tableDumpBindingLegacyJapaneseMonthAbbrev == 0 &&
				ranked[j].search.mode&tableDumpBindingLegacyJapaneseMonthAbbrev != 0
		})
		for i := range sessions {
			sessions[i] = ranked[i].search
		}
	}
	for _, search := range sessions {
		for _, other := range localesFor(search) {
			if other == locale {
				continue
			}
			rebound, err := bind(search, zone, other)
			if err != nil {
				return false, err
			}
			if match(search, rebound) {
				return true, nil
			}
		}
	}
	// Before exhausting one locale's full timezone inventory, try offsets
	// implied by numeric date/time text in the complete folded result. A
	// conditional locale expression can tie at every cheap sample zone while
	// still exposing its creation offset in another formatted value.
	if wantMinutes := tableDumpLiteralDateMinutes(want); len(wantMinutes) != 0 {
		for _, sample := range sessions {
			if !sample.dependency.timeZone || !sample.dependency.locale ||
				sample.mode&tableDumpBindingLegacyJapaneseMonthAbbrev != 0 {
				continue
			}
			utc, err := bind(sample, time.UTC, locale)
			if err != nil {
				return false, err
			}
			offsets := tableDumpLiteralMinuteOffsets(wantMinutes, utc)
			for _, search := range sessions {
				if !search.dependency.timeZone {
					continue
				}
				for _, lc := range localesFor(search) {
					for _, offset := range offsets {
						tz := time.FixedZone("table dump literal witness", offset*60)
						rebound, err := bind(search, tz, lc)
						if err != nil {
							return false, err
						}
						if match(search, rebound) {
							return true, nil
						}
					}
				}
			}
			break
		}
	}
	// When the stored literal does not use the ISO layout, rank fixed offsets
	// using a complete rebind under one locale. The ranking compares output
	// text, without parsing a particular DATE_FORMAT layout. It only schedules
	// witnesses; every accepted candidate still needs a full expression match.
	if want.GetLit() != nil && len(tableDumpLiteralDateMinutes(want)) == 0 {
		var sample *tableDumpSessionCandidate
		for i := range sessions {
			if sessions[i].dependency.timeZone && sessions[i].dependency.locale &&
				sessions[i].mode&tableDumpBindingLegacyJapaneseMonthAbbrev == 0 {
				sample = &sessions[i]
				break
			}
		}
		const maxRankedOffsets = 4
		const offsetCount = tableDumpMaxTimeZoneMinute - tableDumpMinTimeZoneMinute + 1
		// A fallback that spends the entire shared budget before trying other
		// witnesses would recreate the original failure. Keep enough room for
		// every ranked offset, locale, and binding mode.
		estimatedVisits := 2 * int64(visitNodes) *
			(int64(offsetCount) + int64(maxRankedOffsets)*int64(len(locales))*int64(len(sessions)))
		if sample != nil && int64(candidateVisitLimit-budget.visits) > estimatedVisits {
			type rankedOffset struct{ minute, score int }
			ranked := make([]rankedOffset, 0, offsetCount)
			for minute := tableDumpMinTimeZoneMinute; minute <= tableDumpMaxTimeZoneMinute; minute++ {
				tz := time.FixedZone("table dump ranked offset", minute*60)
				candidate, err := bind(*sample, tz, locale)
				if err != nil {
					return false, err
				}
				ranked = append(ranked, rankedOffset{minute, tableDumpStringSimilarity(want, candidate, false)})
			}
			sort.SliceStable(ranked, func(i, j int) bool { return ranked[i].score > ranked[j].score })
			// A tied score conveys no useful offset information; leave those
			// candidates to the ordinary bounded search below.
			if ranked[0].score > 0 && ranked[0].score > ranked[maxRankedOffsets].score {
				for _, candidate := range ranked[:maxRankedOffsets] {
					for _, search := range sessions {
						if !search.dependency.timeZone {
							continue
						}
						for _, lc := range localesFor(search) {
							tz := time.FixedZone("table dump ranked witness", candidate.minute*60)
							rebound, err := bind(search, tz, lc)
							if err != nil {
								return false, err
							}
							if match(search, rebound) {
								return true, nil
							}
						}
					}
				}
			}
		}
	}
	for _, search := range sessions {
		if !search.dependency.timeZone && !search.folded && !search.stored {
			continue
		}
		for _, lc := range localesFor(search) {
			if legacy {
				for hour := -13; hour <= 14; hour++ {
					tz := time.FixedZone("table dump common offset", hour*3600)
					rebound, err := bind(search, tz, lc)
					if err != nil {
						return false, err
					}
					if match(search, rebound) {
						return true, nil
					}
				}
			}
			if search.folded || search.stored {
				var fatal error
				matched := matchTableDumpTimestampDefault(want, nil, zone, func(tz *time.Location) (*planpb.Expr, error) {
					if fatal != nil {
						return nil, fatal
					}
					var result *planpb.Expr
					result, fatal = bind(search, tz, lc)
					return result, fatal
				})
				if fatal != nil {
					return false, fatal
				}
				if matched {
					return true, nil
				}
			}
			for tz := range timeZones {
				rebound, err := bind(search, tz, lc)
				if err != nil {
					return false, err
				}
				if match(search, rebound) {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

// tableDumpDDLColumnScope recreates CREATE's pre-catalog column declarations.
// The returned witness owns its changed columns; persisted declarations stay exact.
func tableDumpDDLColumnScope(target *planpb.TableDef) *planpb.TableDef {
	var ddlScope *planpb.TableDef
	for i, col := range target.Cols {
		if col == nil || !col.Typ.NotNullable {
			continue
		}
		if ddlScope == nil {
			scope := *target
			scope.Cols = append([]*planpb.ColDef(nil), target.Cols...)
			ddlScope = &scope
		}
		copy := *col
		copy.Typ.NotNullable = false
		ddlScope.Cols[i] = &copy
	}
	return ddlScope
}

// Released CREATE bound these expressions using SQL column types. The
// catalog later added the relation name and nullability from the column's
// Default metadata. Remove those derived fields only from the proof inputs.
func tableDumpV1ReleaseColumn(col *planpb.ColDef, table string) *planpb.ColDef {
	if col == nil {
		return col
	}
	catalogTable := col.Typ.Table != "" && col.Typ.Table == table
	catalogNotNullable := col.Typ.NotNullable && col.Default != nil && !col.Default.NullAbility
	if !catalogTable && !catalogNotNullable {
		return col
	}
	decl := *col
	if catalogTable {
		decl.Typ.Table = ""
	}
	if catalogNotNullable {
		decl.Typ.NotNullable = false
	}
	return &decl
}

func tableDumpV1ReleaseScope(target *planpb.TableDef) *planpb.TableDef {
	scope := *target
	scope.Cols = append([]*planpb.ColDef(nil), target.Cols...)
	for i, col := range scope.Cols {
		scope.Cols[i] = tableDumpV1ReleaseColumn(col, target.Name)
	}
	return &scope
}

func tableDumpBindingScope(target, ddlScope *planpb.TableDef, item tableDumpExpression, mode tableDumpBindingMode) (*planpb.TableDef, tableDumpExpression, tableDumpBindingMode) {
	if mode&tableDumpBindingDDLColumnScope == 0 {
		return target, item, mode
	}
	mode &^= tableDumpBindingDDLColumnScope
	if item.col != nil {
		col := *item.col
		col.Typ.NotNullable = false
		item.col = &col
	}
	return ddlScope, item, mode
}

func analyzeTableDumpBindingsWithCandidateVisitLimit(ctx CompilerContext, target, supplied *planpb.TableDef, candidateVisitLimit int) (bool, error) {
	return analyzeTableDumpBindings(ctx, target, supplied, candidateVisitLimit, nil, nil, nil)
}

func analyzeTableDumpBindings(ctx CompilerContext, target, supplied *planpb.TableDef, candidateVisitLimit int,
	recovery *tableDumpV1BindingRecovery, matchedReleasedPower, matchedHistoricalMixedBitInteger *bool,
) (bool, error) {
	if ctx == nil || target == nil {
		return false, moerr.NewInvalidInputNoCtx("table dump binding context is unavailable")
	}
	items := tableDumpExpressions(target)
	var sourceItems []tableDumpExpression
	if supplied != nil {
		sourceItems = tableDumpExpressions(supplied)
		if len(sourceItems) != len(items) {
			return false, moerr.NewInvalidInputNoCtx("table dump expression count does not match target")
		}
	}
	if len(items) == 0 {
		return false, nil
	}
	// CREATE binds against declared column types before the catalog adds
	// NotNullable from Default.NullAbility. ALTER can bind against the catalog
	// scope instead. Keep both complete witnesses; never discard nullability
	// from supplied expressions or change the target's stored declarations.
	ddlScope := tableDumpDDLColumnScope(target)
	parent := ctx.GetProcess()
	if parent == nil {
		return false, moerr.NewInternalError(ctx.GetContext(), "table dump expression binding requires a process")
	}
	proc := newTableDumpProofProcess(ctx)
	defer proc.Free()
	locale := function.TemporalLocaleNameForProcess(proc)
	zone := proc.GetSessionInfo().TimeZone
	ctx = tableDumpBindContext{CompilerContext: ctx, ctx: ctx.GetContext(), proc: proc}
	budget := &tableDumpBindingBudget{}
	timeZones := newTableDumpTimeZones(time.LoadLocation)
	var sensitive bool
	verifiedRelease := recovery != nil && recovery.verifiedRelease
	var v1ReleaseScope *planpb.TableDef
	for i, item := range items {
		if err := ctx.GetContext().Err(); err != nil {
			return false, err
		}
		if supplied != nil && (sourceItems[i].kind != item.kind || !strings.EqualFold(sourceItems[i].name, item.name) || sourceItems[i].origin != item.origin) {
			return false, moerr.NewInvalidInputNoCtx("table dump expression declaration does not match target")
		}
		want := item.expr
		if supplied != nil {
			want = sourceItems[i].expr
		}
		var previousRegistry, hasBoundLegacyClock, hasWholeSecondsUnix, hasBoundLegacyTemporalSelector bool
		var hasJSONDecimal, hasPinnedJSONDecimal, hasBoundBit bool
		_ = planpb.VisitExprTree(want, func(node *planpb.Expr) error {
			if isJSONDecimalConversion(node) {
				hasJSONDecimal = true
				hasPinnedJSONDecimal = hasPinnedJSONDecimal || isCastOverload(node, function.ReleasedJSONDecimalCastOverload)
			}
			hasBoundBit = hasBoundBit || node.Typ.Id == int32(types.T_bit)
			hasBoundLegacyClock = hasBoundLegacyClock || legacyNoArgCurrentTimestamp(node) != nil
			hasBoundLegacyTemporalSelector = hasBoundLegacyTemporalSelector || hasLegacyTemporalSelectorIntegerArm(node)
			if fn := node.GetF(); fn != nil && fn.Func != nil && fn.RoutineCall == nil {
				previousRegistry = previousRegistry || currentCatalogCallID(ctx.GetContext(), fn) != fn.Func.Obj
				// Only a saved whole-second call on a fractional input can
				// distinguish the released TIMESTAMP overload from later ID 1.
				if fn.Func.Obj == function.EncodeOverloadID(function.UNIX_TIMESTAMP, 1) && len(fn.Args) == 1 &&
					fn.Args[0] != nil && fn.Args[0].Typ.Scale > 0 && node.Typ.Id == int32(types.T_int64) {
					hasWholeSecondsUnix = true
				}
			}
			return nil
		})
		integerDecimal := tableDumpHasIntegerDecimalCoercion(item.expr)
		decimalPrecision := tableDumpHasLegacyDecimalPrecision(item.expr)
		normalizedDecimal := item.kind == "default" && tableDumpHasIntegerNumericOperand(item.expr)
		if supplied != nil {
			integerDecimal = integerDecimal || tableDumpHasIntegerDecimalCoercion(sourceItems[i].expr)
			decimalPrecision = decimalPrecision || tableDumpHasLegacyDecimalPrecision(sourceItems[i].expr)
			normalizedDecimal = normalizedDecimal || item.kind == "default" && tableDumpHasIntegerNumericOperand(sourceItems[i].expr)
		}
		// The display-label era can rebind only generated and CHECK
		// expressions that reference an ENUM/SET column; defaults never opt in.
		enumSetLabelDisplay := item.kind != "default" &&
			(tableDumpReferencesEnumSetColumn(item.expr) ||
				supplied != nil && tableDumpReferencesEnumSetColumn(sourceItems[i].expr))
		if len(item.origin) == 0 {
			return false, moerr.NewInvalidInputNoCtx("persisted table expression has no SQL origin")
		}
		budget.text += len(item.origin)
		if budget.text > tableDumpMaxExpressionText {
			return false, moerr.NewInvalidInputNoCtx("table dump expression text exceeds limit")
		}
		var matched bool
		var parsed bool
		recoverRelease := false
		var requireReleasedBinding bool
		recoverPowerOwner := recovery != nil &&
			(item.kind == "default" || (item.kind == "check" || item.kind == "generated") && tableDumpHasPower(item.expr, false))
		// The released CREATE and ALTER paths could bind against declared
		// types or read-back catalog types respectively.
		var releasedDeclaration, releasedCatalog tableDumpReleasedBindingProof
		parserModes := TableDumpParserModesForOrigin(item.origin)
		ordinaryParserModes := len(parserModes)
		for parserIndex := 0; parserIndex < len(parserModes); parserIndex++ {
			if err := ctx.GetContext().Err(); err != nil {
				return false, err
			}
			mode := parserModes[parserIndex]
			exactRelease := parserIndex >= ordinaryParserModes
			stmt, ast, visit, err := parseTableDumpExpression(ctx.GetContext(), item.origin, mode)
			if err != nil {
				continue
			}
			parsed = true
			if !exactRelease {
				budget.nodes += visit.nodes
			}
			if budget.nodes > tableDumpMaxExpressionNodes {
				stmt.Free()
				return false, moerr.NewInvalidInputNoCtx("table dump expression AST exceeds limit")
			}
			// Literal-only expressions can lose operand types during folding.
			// Explicit BIT syntax provides a witness in that case. Column
			// domains are still present in the complete bound expression.
			hasMixedBitInteger := visit.hasBitType || hasBoundBit ||
				(supplied != nil && tableDumpExpressionContainsBit(item.expr))
			if hasMixedBitInteger {
				// Resolve the original operand types before considering a new
				// era. An unrelated BIT arm, explicit CAST to another type,
				// or same-domain BIT comparison does not change this binding.
				// This also sees comparisons synthesized by CASE and NULLIF,
				// whose SQL origins do not contain a comparison operator.
				budget.visits += visit.nodes
				if budget.visits > candidateVisitLimit {
					stmt.Free()
					return false, moerr.NewInvalidInputNoCtx("table dump expression binding exceeds limit")
				}
				var mixed bool
				scope, declaration, mode := tableDumpBindingScope(target, ddlScope, item, tableDumpBindingCurrent)
				declaration.expr = want
				proc.GetSessionInfo().TimeZone, proc.GetSessionInfo().LCTimeNames = zone, locale
				probe := tableDumpDefaultSession{mixedBitInteger: &mixed, budget: budget}
				_, probeErr := bindTableDumpExpression(ctx, scope, declaration, ast, 0, mode, &probe)
				// An earlier, unrelated historical binding may prevent this
				// probe from reaching the operator. The full proof still has
				// to verify the tree exactly.
				hasMixedBitInteger = mixed || probeErr != nil
			}
			hasRandomBytes := visit.hasRandomBytes && (item.kind == "check" || item.kind == "generated")
			randomBytesEra := TableDumpV1RandomBytesUnknown
			if recovery != nil {
				randomBytesEra = recovery.randomBytesEra
			}
			proveReleasedRandomBytes := hasRandomBytes && randomBytesEra == TableDumpV1RandomBytesReleased
			hasJSONTypeBinding := visit.hasJSONType && (item.kind == "check" || item.kind == "generated")
			proveReleasedPower := recoverPowerOwner && visit.hasPower
			hasClockBinding := visit.hasNoArgClock && (item.kind == "default" || item.kind == "on_update")
			proveReleasedClock := hasClockBinding && verifiedRelease
			// The same no-argument clock SQL can bind at scale zero or six.
			// A v1 fingerprint only records the SQL. New dumps must store
			// the bound expression, and a v1 restore needs producer proof.
			if hasClockBinding && !proveReleasedClock {
				sensitive = true
			}
			if recovery == nil && visit.hasBinary {
				// The main logical schema hash predates the uncapped BINARY overload.
				// New dumps must pin the complete tree; that marker cannot prove
				// current write semantics for a SQL-only v1 archive.
				sensitive = true
			}
			var releasedModes tableDumpBindingMode
			if proveReleasedClock {
				releasedModes |= tableDumpBindingLegacyClock
			}
			// A qualified v4.2 archive fixes the registry for the entire
			// expression, including calls nested inside another default.
			if verifiedRelease && visit.hasUnixTimestamp {
				releasedModes |= tableDumpBindingReleasedUnixTimestamp
			}
			if verifiedRelease && hasJSONDecimal && item.kind != "default" {
				releasedModes |= tableDumpBindingLegacyJSONDecimal
			}
			if verifiedRelease && hasJSONTypeBinding {
				releasedModes |= tableDumpBindingReleasedJSONType
			}
			if (verifiedRelease || recovery != nil && recovery.randomBytesEra == TableDumpV1RandomBytesReleased) && visit.hasBinary {
				// A qualified label or independently proved released fingerprint fixes
				// the complete v4.2 BINARY binding even when the new target is current.
				releasedModes |= tableDumpBindingV42Binary
			}
			if verifiedRelease && hasMixedBitInteger {
				releasedModes |= tableDumpBindingReleasedMixedBitInteger
			}
			requireReleasedBinding = requireReleasedBinding || releasedModes != 0
			if proveReleasedPower {
				releasedModes |= tableDumpBindingPrePowerNullResults
			}
			if proveReleasedRandomBytes {
				releasedModes |= tableDumpBindingReleasedRandomBytes
			}
			if releasedModes != 0 {
				recoverRelease = true
				if v1ReleaseScope == nil {
					v1ReleaseScope = tableDumpV1ReleaseScope(target)
				}
			}
			maxIncrement := int64(0)
			if visit.hasDivision {
				maxIncrement = 30
			}
			// Each migration era must reproduce the whole tree; no partial matching
			// or semantic normalization is permitted for supplied expressions.
			modes := []tableDumpBindingMode{tableDumpBindingCurrent}
			sawTimeEra := false
			appendTimeEraCandidates := func() {
				modes = append(modes, tableDumpBindingCurrent|tableDumpBindingPreTimeNullability)
				if visit.hasTimestampAdd {
					modes = append(modes, tableDumpBindingLegacyTimestampAdd|tableDumpBindingPreTimeNullability)
				}
				if visit.hasIntegerDivision {
					modes = append(modes, tableDumpBindingLegacyDecimalIntegerDiv|tableDumpBindingPreTimeNullability)
				}
				if visit.hasSpecial {
					modes = append(modes, tableDumpBindingLegacySpecial|tableDumpBindingPreTimeNullability)
				}
			}
			zeroTemporal := false
			if item.kind == "default" {
				_, zeroTemporal = zeroTemporalDefaultLiteral(unwrapParenExpr(ast), item.col.Typ)
			}
			if item.kind == "default" && zeroTemporal {
				// Integer-zero origins are literals, disjoint from function eras.
				modes = append(modes, tableDumpBindingLegacyZeroTemporalDefault)
			} else if !proveReleasedClock && tableDumpImplicitTimestamp(item, ast) {
				modes = append(modes, tableDumpBindingImplicitTimestamp)
			} else {
				// The prior PR can contain fractional intervals with pre-8dd
				// nullability. Published main after 8dd also needs the independent
				// pre-fractional/current-nullability era. Compare complete trees.
				modes = append(modes, tableDumpBindingCurrent|tableDumpBindingPreTemporalNullability)
				if visit.hasTimestampAdd {
					modes = append(modes, tableDumpBindingLegacyTimestampAdd,
						tableDumpBindingLegacyTimestampAdd|tableDumpBindingPreTemporalNullability)
				}
				if visit.hasIntegerDivision {
					modes = append(modes, tableDumpBindingLegacyDecimalIntegerDiv|tableDumpBindingPreTemporalNullability)
				}
				if visit.hasSpecial {
					modes = append(modes, tableDumpBindingLegacySpecial|tableDumpBindingPreTemporalNullability)
				}
				if visit.hasTimeString || tableDumpHasTimeStringConversion(item.expr) {
					// Constant folding may replace the TIME() string
					// conversion with a literal that preserves its
					// nullability metadata, so applicability comes from the
					// SQL origin or the stored tree. The intermediate
					// post-8dd era kept TIME() NOT NULL while DATE
					// conversions were already nullable.
					appendTimeEraCandidates()
					sawTimeEra = true
				}
			}
			if visit.hasJSON {
				// #30806 postdates the existing migration eras.
				for i, mode := range modes {
					if mode != tableDumpBindingCurrent {
						modes[i] = mode | tableDumpBindingPreJSON
					}
				}
				modes = append(modes, tableDumpBindingCurrent|tableDumpBindingPreJSON)
				if sawTimeEra {
					// The window between #30806 and the TIME() change
					// still used the old array insertion rules.
					start := len(modes)
					appendTimeEraCandidates()
					if visit.hasJSONInsertion {
						for i := start; i < len(modes); i++ {
							modes[i] |= tableDumpBindingPreJSONInsertion
						}
					}
				}
			}
			var v1Replay tableDumpBindingMode
			if visit.hasJSONInsertion {
				// A SQL-only writer could omit bindings only when the original
				// and post-#30806 trees agreed. Compare those two on recovery;
				// a new target is proved separately below.
				if recovery != nil {
					v1Replay |= tableDumpBindingPreJSONInsertion
				} else {
					modes = append(modes, tableDumpBindingPreJSONInsertion)
				}
			}
			if hasJSONTypeBinding && !verifiedRelease {
				// Bound archives carry the exact overload. SQL-only v1 archives
				// cannot choose between these trees and remain sensitive below.
				for _, mode := range slices.Clone(modes) {
					modes = append(modes, mode|tableDumpBindingReleasedJSONType)
				}
			}
			if visit.hasUnixTimestamp && !verifiedRelease {
				for _, mode := range modes {
					modes = append(modes, mode|tableDumpBindingPreUnixTimestampBounds,
						mode|tableDumpBindingPreUnixTimestampDatetime)
					if hasWholeSecondsUnix {
						modes = append(modes, mode|tableDumpBindingReleasedUnixTimestamp)
					}
				}
			}
			if visit.hasIncompleteTemporal {
				// Each candidate reconstructs the whole registry era; exact tree
				// equality below still rejects mixed or forged physical metadata.
				baseModes := append([]tableDumpBindingMode(nil), modes...)
				for _, mode := range baseModes {
					modes = append(modes, mode|tableDumpBindingPreIncompleteTemporal)
				}
			}
			// SQL alone cannot choose between the old and current contracts.
			// Include both when checking a supplied tree or an unproven v1 era.
			if hasRandomBytes && randomBytesEra == TableDumpV1RandomBytesUnknown {
				for _, mode := range slices.Clone(modes) {
					modes = append(modes, mode|tableDumpBindingReleasedRandomBytes)
				}
			}
			if ddlScope != nil && visit.hasColumn {
				for _, mode := range append([]tableDumpBindingMode(nil), modes...) {
					modes = append(modes, mode|tableDumpBindingDDLColumnScope)
				}
			}
			if decimalPrecision || integerDecimal {
				baseModes := append([]tableDumpBindingMode(nil), modes...)
				if decimalPrecision {
					for _, mode := range baseModes {
						modes = append(modes, mode|tableDumpBindingPreDecimalPrecision)
					}
				}
				if integerDecimal {
					// Compose complete eras, without redundant precision/integer
					// combinations: the integer era already predates precision.
					for _, mode := range baseModes {
						modes = append(modes, mode|tableDumpBindingPreIntegerDecimal)
					}
				}
			}
			if enumSetLabelDisplay {
				// Compose the label era with every other applicable era so the
				// whole-tree comparison below stays complete; the raw era binds
				// the same generated/CHECK expression with the display opt-in
				// disabled, exactly the pre-change binding.
				baseModes := append([]tableDumpBindingMode(nil), modes...)
				for _, mode := range baseModes {
					modes = append(modes, mode|tableDumpBindingPreEnumSetLabelDisplay)
				}
			}
			primaryMode := tableDumpBindingCurrent | releasedModes
			if recovery == nil && hasBoundLegacyClock && visit.hasNoArgClock {
				for _, mode := range modes {
					modes = append(modes, mode|tableDumpBindingLegacyClock)
				}
			}
			if visit.hasPower && supplied == nil {
				// POW plans in SQL-only v1 manifests predate the NULL-producing
				// overload. Verify or reconstruct the released binding.
				primaryMode |= tableDumpBindingPrePowerNullResults
			} else if visit.hasPower {
				for _, mode := range modes {
					modes = append(modes, mode|tableDumpBindingPrePowerNullResults)
				}
			}
			if containsLegacyBinary(want) || recovery != nil && visit.hasBinary && recovery.randomBytesEra != TableDumpV1RandomBytesReleased {
				// Overload 0 has two complete historical shapes: pre-PR main and
				// v4.2. Prove each independently. SQL-only current and unknown eras
				// are both ambiguous for BINARY: the logical main hash predates the
				// current overload. Only a proved released era selects its old tree.
				for _, mode := range slices.Clone(modes) {
					modes = append(modes, mode|tableDumpBindingLegacyBinary, mode|tableDumpBindingV42Binary)
				}
			}
			if visit.hasRadixCast {
				if recovery != nil {
					// The SQL-only format predates magnitude authoring. Rebind
					// it under the historical policy, not the restoring CN's.
					v1Replay |= tableDumpBindingPreRadixMagnitude
				} else {
					// Verify a complete archived binding across the applicable eras.
					sensitive = true
					for _, mode := range modes {
						legacy := mode | tableDumpBindingPreRadixMagnitude
						modes = append(modes, legacy, legacy|tableDumpBindingReleasedRadixMetadata)
					}
				}
			}
			if recovery == nil && hasBoundLegacyTemporalSelector {
				// Bound archives can predate DATE policy propagation through
				// selectors. Rebind the full SQL under that policy, including
				// every applicable radix era, before accepting a supplied tree.
				for _, mode := range modes {
					modes = append(modes, mode|tableDumpBindingLegacyTemporalSelector)
				}
			}
			if hasJSONDecimal && item.kind != "default" && !verifiedRelease {
				// Pre-change main also wrote CAST 0/1, independently of other
				// v4.2 policies. Rebind the entire SQL under each applicable era.
				for _, mode := range modes {
					modes = append(modes, mode|tableDumpBindingLegacyJSONDecimal)
				}
			}
			if hasMixedBitInteger && !verifiedRelease {
				// Test each complete historical binding, including the
				// declaration-scope variants. Unknown v1 bindings that differ
				// by era fail the existing sensitivity check before CREATE.
				for _, mode := range slices.Clone(modes) {
					modes = append(modes, mode|tableDumpBindingPreMixedBitInteger)
					if recovery == nil {
						modes = append(modes, mode|tableDumpBindingReleasedMixedBitInteger)
					}
				}
			}
			if visit.hasDatetimeFractionalString {
				// A fractional DATETIME string can affect any persisted expression,
				// including a folded one. Rebind every applicable complete era with
				// the pre-promotion policy; only an exact tree match can accept it.
				for _, mode := range slices.Clone(modes) {
					modes = append(modes, mode|tableDumpBindingPreDatetimeFractionalComparison)
				}
			}
			primaryMode |= v1Replay
			if primaryMode != tableDumpBindingCurrent {
				for i := range modes {
					modes[i] |= primaryMode
				}
			}
			// All session witnesses share the ordinary cancellation and total
			// candidate-node budget. Only complete rebound trees can match.
			var fatal error
			var dependency tableDumpDefaultSession
			bind := func(increment int64, mode tableDumpBindingMode, tz *time.Location, lc string) (*planpb.Expr, error) {
				if fatal = ctx.GetContext().Err(); fatal != nil {
					return nil, fatal
				}
				budget.visits += visit.nodes
				if mode&tableDumpBindingFrozenFloatDefaults != 0 {
					budget.visits += visit.nodes
				}
				dependency.budget = budget
				if budget.visits > candidateVisitLimit {
					fatal = moerr.NewInvalidInputNoCtx("table dump expression binding exceeds limit")
					return nil, fatal
				}
				proc.GetSessionInfo().TimeZone = tz
				proc.GetSessionInfo().LCTimeNames = lc
				scope, declaration, bindingMode := tableDumpBindingScope(target, ddlScope, item, mode)
				if releasedModes != 0 {
					if mode&tableDumpBindingDDLColumnScope == 0 {
						scope = v1ReleaseScope
						declaration.col = tableDumpV1ReleaseColumn(item.col, target.Name)
					} else {
						scope, declaration = target, item
					}
				}
				declaration.expr = want
				var releasedMixedBitInteger bool
				if bindingMode&tableDumpBindingReleasedMixedBitInteger != 0 {
					dependency.mixedBitInteger = &releasedMixedBitInteger
				}
				releasedJSONDefault := bindingMode&tableDumpBindingReleasedJSONDecimalDefault != 0
				dependency.captureUnfolded = dependency.captureUnfolded || releasedJSONDefault
				result, err := bindTableDumpExpression(ctx, scope, declaration, ast, increment, bindingMode, &dependency)
				if err == nil && hasPinnedJSONDecimal && (bindingMode&tableDumpBindingLegacyJSONDecimal != 0 || releasedJSONDefault) {
					// A subsequent DUMP of a verified LOAD must reproduce the
					// entire pinned expression, never a per-node mixture.
					pinReleasedJSONDecimal(result)
				}
				if err == nil && releasedJSONDefault && result.GetLit() != nil && isJSONDecimalConversion(dependency.unfolded) {
					// v4.2 copied nullability from the JSON operand before folding.
					// JSON_EXTRACT then inferred it from all its arguments. Restore
					// only the independently rebound literal, never the supplied tree.
					input := dependency.unfolded.GetF().Args[0]
					result.Typ.NotNullable = input.Typ.NotNullable
					if fn := input.GetF(); fn != nil && fn.GetFunc().GetObjName() == "json_extract" {
						result.Typ.NotNullable = true
						for _, arg := range fn.Args {
							result.Typ.NotNullable = result.Typ.NotNullable && arg.Typ.NotNullable
						}
					}
				}
				if err == nil && releasedMixedBitInteger {
					// The release predated explicit cast provenance. Rebind
					// independently and restore only that producer's marker
					// layout. Never rewrite a supplied binding into validity.
					_ = planpb.VisitExprTree(result, func(node *planpb.Expr) error {
						if fn := node.GetF(); fn.GetSyntaxExplicitCast() {
							fn.SyntaxExplicitCast = false
						}
						return nil
					})
					// The same producer folded a mixed IF assigned directly
					// to DECIMAL without the expression-owned literal flag.
					// Reconstruct only that folded root, not child provenance
					// or any fields in the original archive.
					if item.kind == "default" && result != nil && types.T(result.Typ.Id).IsDecimal() {
						if lit := result.GetLit(); lit != nil &&
							lit.StringSource == uint32(types.StringSourceExpression)+1 {
							lit.StringSource = 0
						}
					}
				}
				if err == nil && bindingMode&tableDumpBindingReleasedJSONType != 0 {
					result = tableDumpReconstructReleasedJSONTypeMetadata(result)
				}
				if fatal = ctx.GetContext().Err(); fatal != nil {
					return nil, fatal
				}
				if budget.visits > candidateVisitLimit {
					fatal = moerr.NewInvalidInputNoCtx("table dump expression binding exceeds limit")
					return nil, fatal
				}
				var proofLimit *floatStringProofBudgetError
				if errors.As(err, &proofLimit) {
					fatal = err
				}
				return result, err
			}
			// Probe qualified defaults before selecting the complete release
			// binding. A current conversion can fail during folding, after
			// the observer has already identified the historical dependency.
			if verifiedRelease && item.kind == "default" {
				dependency = tableDumpDefaultSession{captureUnfolded: true}
				_, _ = bind(0, v1Replay, zone, locale)
				if fatal != nil {
					stmt.Free()
					return false, fatal
				}
				if dependency.jsonDecimal {
					requireReleasedBinding, recoverRelease = true, true
					releasedModes |= tableDumpBindingReleasedJSONDecimalDefault
					primaryMode |= tableDumpBindingReleasedJSONDecimalDefault
					for i := range modes {
						modes[i] |= tableDumpBindingReleasedJSONDecimalDefault
					}
					if v1ReleaseScope == nil {
						v1ReleaseScope = tableDumpV1ReleaseScope(target)
					}
				}
			}
			// v1 records neither SQL mode nor the resolved operand type. Recover
			// only a mode-independent floating binding. Integer bindings must
			// still round-trip through an ordinary v1 dump.
			bitCountProof := releasedBitCountProof{table: target}
			proveBitCount := verifiedRelease && visit.hasBitCount && ordinaryParserModes == 1 &&
				bitCountProof.matches(ctx.GetContext(), item, ast, item.expr)
			if proveBitCount {
				dependency = tableDumpDefaultSession{observeBitCount: true}
				_, err := bind(0, v1Replay, zone, locale)
				if err != nil {
					stmt.Free()
					return false, err
				}
				proveBitCount = dependency.floatBitCount
			}
			if proveBitCount {
				requireReleasedBinding = true
				releasedModes |= tableDumpBindingReleasedBitCount
				recoverRelease = true
				if v1ReleaseScope == nil {
					v1ReleaseScope = tableDumpV1ReleaseScope(target)
				}
			}
			// A qualified v1 restore or exact historical payload fixes the
			// BIT_COUNT and float CAST bindings for the complete tree.
			if proveBitCount || exactRelease {
				primaryMode |= tableDumpBindingReleasedBitCount
				for i := range modes {
					modes[i] |= tableDumpBindingReleasedBitCount
				}
			}
			var first *planpb.Expr
			matchCandidate := func(mode tableDumpBindingMode, candidate *planpb.Expr) (accepted bool, matchErr error) {
				defer func() {
					if accepted && matchErr == nil {
						if item.kind == "default" {
							budget.rememberSession(proc.GetSessionInfo().TimeZone, proc.GetSessionInfo().LCTimeNames)
						}
						if matchedHistoricalMixedBitInteger != nil && mode&(tableDumpBindingPreMixedBitInteger|tableDumpBindingReleasedMixedBitInteger) != 0 {
							*matchedHistoricalMixedBitInteger = true
						}
					}
				}()
				if exactRelease {
					return sameTableDumpBoundExpression(want, candidate), nil
				}
				if sameTableDumpBoundExpression(want, candidate) ||
					previousRegistry && sameProjectedBoundExpression(want, candidate, boundExpressionPreviousMainRegistry) ||
					mode&tableDumpBindingLegacyFloat != 0 && sameHistoricalFloatBoundExpression(want, candidate) {
					return true, nil
				}
				// LIKE and COPY retain the literal authored by instant ADD even
				// when ordinary DDL binds DEFAULT NULL through an assignment
				// cast. Require a successful bind and the exact literal for the
				// declaration, then pin it in the archive for ordinary CREATE.
				if mode == tableDumpBindingCurrent && candidate != nil && item.kind == "default" &&
					item.col.Default.NullAbility && !item.col.Typ.NotNullable && !item.col.Typ.AutoIncr &&
					strings.EqualFold(item.origin, "null") && isNullAstExpr(ast) &&
					proto.Equal(want, typedNullExpr(tableDumpV1ReleaseColumn(item.col, target.Name).Typ)) {
					sensitive = true
					return true, nil
				}
				if item.kind == "generated" && mode&tableDumpBindingV42Binary != 0 &&
					sameTableDumpLegacyBinaryAfterInplace(want, candidate) {
					return true, nil
				}
				if mode&tableDumpBindingLegacyClock != 0 && recovery == nil && candidate != nil {
					// v4.2 bound explicit CAST before the syntax marker existed.
					// Compare a complete independently rebound tree in that format.
					legacy := DeepCopyExpr(candidate)
					_ = planpb.VisitExprTree(legacy, func(node *planpb.Expr) error {
						if fn := node.GetF(); fn.GetSyntaxExplicitCast() {
							fn.SyntaxExplicitCast = false
						}
						return nil
					})
					if sameTableDumpBoundExpression(want, legacy) {
						return true, nil
					}
				}
				if !integerDecimal || mode&tableDumpBindingFrozenFloatDefaults == 0 || candidate == nil {
					return false, nil
				}
				// ALTER can persist the execution-owned float -> decimal repair.
				// Reconstruct that complete state from a trusted SQL-bound tree;
				// never normalize the supplied payload into validity. Charge each
				// subtree before the normalizer's possible ancestor deep copies.
				if err := planpb.VisitExprTree(candidate, func(expr *planpb.Expr) error {
					return chargeFloatStringRebind(expr, budget)
				}); err != nil {
					return false, err
				}
				if budget.visits > candidateVisitLimit {
					return false, moerr.NewInvalidInputNoCtx("table dump expression binding exceeds limit")
				}
				normalized, changed, err := normalizeCatalogExpr(ctx.GetContext(), candidate)
				if err != nil {
					return false, ctx.GetContext().Err()
				}
				return changed && sameTableDumpBoundExpression(want, normalized), nil
			}
			eras := append([]tableDumpBindingMode(nil), modes...)
			if hasLegacyFloatStringCast(want) {
				for _, era := range eras {
					modes = append(modes, era|tableDumpBindingLegacyFloat)
				}
			}
			floatCandidatesAdded := false
			foldingCandidatesAdded := false
			jsonDecimalCandidatesAdded := verifiedRelease
			bitCountCandidatesAdded := exactRelease || proveBitCount
			// Give every cheap precision/era witness priority over a wrong
			// precision's exhaustive session search. Retain flags, not trees.
			var sessions []tableDumpSessionCandidate
			var probes []*legacyFloatSessionProbe
			probeKeys := make(map[string]int)
			// A regular verification needs one complete match per expression
			// and one reason to capture bindings for the whole table. Release
			// recovery and POWER detection also need independent era evidence.
			complete := func() bool {
				return matched && (exactRelease || sensitive && recovery == nil && matchedReleasedPower == nil)
			}
			for increment := int64(0); increment <= maxIncrement && !complete(); increment++ {
				if err := ctx.GetContext().Err(); err != nil {
					stmt.Free()
					return false, err
				}
				needsIncompleteEra := true
				for modeIndex := 0; modeIndex < len(modes) && !complete(); modeIndex++ {
					mode := modes[modeIndex]
					if item.kind == "default" && mode&tableDumpBindingPreIncompleteTemporal != 0 && !needsIncompleteEra {
						continue
					}
					dependency = tableDumpDefaultSession{captureUnfolded: item.kind == "default", observeBitCount: visit.hasBitCount}
					candidate, err := bind(increment, mode, zone, locale)
					if dependency.jsonDecimal && !jsonDecimalCandidatesAdded {
						// The same CAST IDs folded differently on main and v4.2.
						// Probe both before trusting a SQL-only archive.
						addJSONDecimalModes := func(list []tableDumpBindingMode) []tableDumpBindingMode {
							for _, era := range list {
								list = append(list, era|tableDumpBindingPreExactJSONDecimalDefault, era|tableDumpBindingLegacyJSONDecimal)
								if recovery == nil {
									list = append(list, era|tableDumpBindingReleasedJSONDecimalDefault)
								}
							}
							return list
						}
						eras = addJSONDecimalModes(eras)
						modes = addJSONDecimalModes(modes)
						jsonDecimalCandidatesAdded = true
					}
					if dependency.floatBitCount && !bitCountCandidatesAdded {
						// Only resolved FLOAT/DOUBLE BIT_COUNT needs historical
						// witnesses. The merge-base and v4.2.8 used the same
						// registry entries but different float CAST bindings.
						for _, era := range append([]tableDumpBindingMode(nil), eras...) {
							eras = append(eras, era|tableDumpBindingLegacyBitCount,
								era|tableDumpBindingReleasedBitCount)
						}
						for _, era := range append([]tableDumpBindingMode(nil), modes...) {
							modes = append(modes, era|tableDumpBindingLegacyBitCount,
								era|tableDumpBindingReleasedBitCount)
						}
						bitCountCandidatesAdded = true
					}
					if normalizedDecimal && dependency.floatFormatting && !integerDecimal {
						// A persisted ALTER may already have removed the old casts.
						// Expand once, only after the independent SQL binding confirms
						// the float DEFAULT dependency, before taking folding eras.
						integerDecimal = true
						for _, era := range append([]tableDumpBindingMode(nil), eras...) {
							if era&tableDumpBindingPreDecimalPrecision != 0 {
								continue
							}
							eras = append(eras, era|tableDumpBindingPreIntegerDecimal)
						}
						for _, era := range append([]tableDumpBindingMode(nil), modes...) {
							if era&tableDumpBindingPreDecimalPrecision != 0 {
								continue
							}
							modes = append(modes, era|tableDumpBindingPreIntegerDecimal)
						}
					}
					if mode == primaryMode && dependency.observed {
						needsIncompleteEra = dependency.incompleteTemporal
					}
					if item.kind == "default" && dependency.opaqueJSONFolding && !foldingCandidatesAdded {
						// Resolved contracts also catch CAST(JSON AS CHAR) and JSON
						// column consumers whose SQL contains no json_* function.
						for _, era := range append([]tableDumpBindingMode(nil), eras...) {
							eras = append(eras, era|tableDumpBindingPreJSONFolding)
						}
						for _, era := range append([]tableDumpBindingMode(nil), modes...) {
							modes = append(modes, era|tableDumpBindingPreJSONFolding)
						}
						foldingCandidatesAdded = true
					}
					if item.kind == "default" && dependency.floatFormatting && !floatCandidatesAdded {
						// Inspect resolved pre-fold types, since a fully folded
						// stored literal no longer carries its conversion. Do
						// not multiply unrelated arithmetic/temporal witnesses.
						for _, era := range eras {
							modes = append(modes, era|tableDumpBindingLegacyFloatFormatting,
								era|tableDumpBindingLegacyFloatFormatting|tableDumpBindingLegacyFloat,
								era|tableDumpBindingFrozenFloatDefaults,
								era|tableDumpBindingFrozenFloatDefaults|tableDumpBindingLegacyFloatFormatting)
						}
						floatCandidatesAdded = true
					}
					if fatal != nil {
						stmt.Free()
						return false, fatal
					}
					// Release detection needs an authentic storage-era witness.
					// A label-era candidate that rebinds the released POWER
					// overload proves current-target reachability, not
					// pre-label release provenance, so it must not raise the
					// released-power flag alone; byte-identical eras keep
					// proving through their reachable raw candidate.
					if recovery == nil && matchedReleasedPower != nil && !*matchedReleasedPower && mode&tableDumpBindingPrePowerNullResults != 0 && err == nil &&
						(mode&tableDumpBindingPreEnumSetLabelDisplay != 0 || !enumSetLabelDisplay) &&
						(dependency.releasedPower || tableDumpHasPower(candidate, true)) && sameTableDumpBoundExpression(want, candidate) {
						*matchedReleasedPower = true
					}
					if releasedModes != 0 {
						proof := &releasedDeclaration
						if mode&tableDumpBindingDDLColumnScope != 0 {
							proof = &releasedCatalog
						}
						// A SQL-only v1 manifest predates the ENUM/SET label
						// change, so only a storage-era candidate is an
						// authentic released witness; its recovered tree is
						// exactly the binding the v1 writer stored. Treating
						// the label-era tree as an alternative released
						// author would reject valid pre-label archives the
						// base accepted. The label-era candidate still
						// proves current-target reachability below and never
						// supplies the ancient recovered tree.
						releasedWitness := mode&tableDumpBindingPreEnumSetLabelDisplay != 0 || !enumSetLabelDisplay
						// Check the released binding under the same owner rules as the target.
						if err != nil || proveBitCount && !bitCountProof.matches(ctx.GetContext(), item, ast, candidate) {
							if releasedWitness {
								proof.ambiguous = true
							}
						} else {
							if releasedWitness {
								if proof.expr == nil {
									proof.expr = candidate
								} else if !proto.Equal(proof.expr, candidate) {
									proof.ambiguous = true
								}
								// The released-overload witness has the same
								// era scoping as the tree witness: state that
								// a released POWER binding was found only
								// from an authentic storage-era candidate.
								proof.releasedPower = proof.releasedPower || proveReleasedPower &&
									(dependency.releasedPower || tableDumpHasPower(candidate, true))
								proof.releasedRandomBytes = proof.releasedRandomBytes || proveReleasedRandomBytes
							}
							if !proof.matched {
								proof.matched = sameTableDumpBoundExpression(want, candidate)
								if !proof.matched {
									// Both the released binding and the corresponding
									// current binding must use the same DDL scope. The
									// stored target selects a scope by complete match.
									legacyDependency := dependency
									dependency = tableDumpDefaultSession{}
									current, currentErr := bind(increment, mode&^releasedModes, zone, locale)
									dependency = legacyDependency
									if fatal != nil {
										stmt.Free()
										return false, fatal
									}
									proof.matched = currentErr == nil && sameTableDumpBoundExpression(want, current)
									if !proof.matched && v1Replay != 0 {
										dependency = tableDumpDefaultSession{}
										current, currentErr = bind(increment, mode&^(releasedModes|v1Replay), zone, locale)
										dependency = legacyDependency
										if fatal != nil {
											stmt.Free()
											return false, fatal
										}
										proof.matched = currentErr == nil && sameTableDumpBoundExpression(want, current)
									}
								}
								matched = matched || proof.matched
							}
						}
					} else if err != nil {
						// An unavailable era (for example, before protocol promotion)
						// cannot prove that the successful bindings are independent.
						// Still require an exact successful match before capture.
						sensitive = true
					} else if first == nil {
						first = candidate
					} else if (!sensitive || recovery != nil) && !sameTableDumpBoundExpression(first, candidate) {
						if recovery != nil && recovery.randomBytesEra != TableDumpV1RandomBytesReleased && visit.hasBinary &&
							mode&(tableDumpBindingLegacyBinary|tableDumpBindingV42Binary) != 0 {
							recovery.ambiguousBinary = true
						}
						if mode&tableDumpBindingPreEnumSetLabelDisplay != 0 && recovery != nil && enumSetLabelDisplay {
							// A SQL-only v1 manifest predates the label change, and
							// the shipping writer never emits an ambiguous SQL-only
							// archive, so only the raw era can have written these
							// generated or CHECK expressions. Capture the proved
							// legacy binding; further raw-era witnesses (for
							// example the DDL-scope variants) must agree with it,
							// and every other era divergence keeps its own
							// sensitivity rules.
							if recovery.expressions[i] == nil {
								recovery.expressions[i] = candidate
							} else if !sameTableDumpBoundExpression(recovery.expressions[i], candidate) {
								sensitive = true
							}
						} else {
							// A SQL-only v1 archive may reproduce a released UNIX_TIMESTAMP
							// binding or differ only in declaration/catalog annotations.
							unixV1 := supplied == nil && visit.hasUnixTimestamp &&
								sameTableDumpV1UnixTimestampBinding(want, first, candidate)
							sameDDLScope := recovery != nil && mode&tableDumpBindingDDLColumnScope != 0 &&
								sameProjectedBoundExpression(first, candidate, boundExpressionCatalogColumnScope)
							if !unixV1 && !sameDDLScope {
								sensitive = true
							}
						}
					}
					if v1Replay != 0 && !matched && err == nil && releasedModes == 0 &&
						!sameTableDumpBoundExpression(want, candidate) {
						// Prove the complete current target before restoring the
						// SQL-only writer's radix or JSON insertion binding.
						legacyDependency := dependency
						dependency = tableDumpDefaultSession{}
						current, currentErr := bind(increment, mode&^v1Replay, zone, locale)
						dependency = legacyDependency
						if fatal != nil {
							stmt.Free()
							return false, fatal
						}
						if currentErr == nil && sameTableDumpBoundExpression(want, current) {
							recovery.expressions[i] = candidate
							matched = true
						}
					}
					if !matched {
						var matchErr error
						matched, matchErr = matchCandidate(mode, candidate)
						if matchErr != nil {
							stmt.Free()
							return false, matchErr
						}
					}
					if !matched && item.kind == "default" && (dependency.timeZone || dependency.locale) {
						readingDependency := dependency
						var hintErr error
						matched, hintErr = budget.matchSessionHints(zone, locale,
							func(tz *time.Location, lc string) (*planpb.Expr, error) {
								dependency = tableDumpDefaultSession{}
								bound, _ := bind(increment, mode, tz, lc)
								return bound, fatal
							}, func(bound *planpb.Expr) (bool, error) { return matchCandidate(mode, bound) })
						dependency = readingDependency
						proc.GetSessionInfo().TimeZone, proc.GetSessionInfo().LCTimeNames = zone, locale
						if hintErr != nil {
							stmt.Free()
							return false, hintErr
						}
						if matched {
							sensitive = true
						}
					}

					if item.kind == "default" {
						_, folded := tableDumpTimestampLiteral(candidate)
						_, stored := tableDumpTimestampLiteral(want)
						// A successful binding with a different result type cannot
						// match under another timezone or locale: those witnesses only
						// change folded values. Keep failed binds, since another session
						// may make the expression bindable there.
						typeCanMatch := err != nil || candidate == nil || want == nil ||
							sameTableDumpBoundType(candidate.Typ, want.Typ)
						if typeCanMatch && (folded || stored || dependency.folded || err != nil && (dependency.timeZone || dependency.locale)) {
							sensitive = true
							if matched {
								continue
							}
							flags := tableDumpDefaultSession{timeZone: dependency.timeZone, locale: dependency.locale, folded: dependency.folded}
							search := tableDumpSessionCandidate{increment, mode, flags, folded, stored}
							sessions = append(sessions, search)
							if dependency.floatFormatting {
								if err := addLegacyFloatSessionProbe(ctx, want, candidate, dependency.unfolded, search, &probes, probeKeys, budget); err != nil {
									stmt.Free()
									return false, err
								}
								if budget.visits > candidateVisitLimit {
									stmt.Free()
									return false, moerr.NewInvalidInputNoCtx("table dump expression binding exceeds limit")
								}
							}
						}
					}
				}
			}
			if !matched && item.kind == "default" && visit.mayUseJapaneseMonthAbbrev {
				for increment := int64(0); increment <= maxIncrement && !matched; increment++ {
					for _, mode := range modes {
						legacyMode := mode | tableDumpBindingLegacyJapaneseMonthAbbrev
						dependency = tableDumpDefaultSession{captureUnfolded: true}
						candidate, bindErr := bind(increment, legacyMode, zone, "ja_JP")
						if fatal != nil {
							stmt.Free()
							return false, fatal
						}
						if bindErr == nil {
							var matchErr error
							matched, matchErr = matchCandidate(legacyMode, candidate)
							if matchErr != nil {
								stmt.Free()
								return false, matchErr
							}
							if matched {
								sensitive = true
								break
							}
						}
						if !matched && (dependency.timeZone || dependency.locale) {
							// Reuse a proven table timezone, but bind this historical
							// spelling only under ja_JP and compare the whole tree.
							readingDependency := dependency
							var hintErr error
							matched, hintErr = budget.matchSessionHints(zone, "ja_JP",
								func(tz *time.Location, _ string) (*planpb.Expr, error) {
									dependency = tableDumpDefaultSession{}
									bound, _ := bind(increment, legacyMode, tz, "ja_JP")
									return bound, fatal
								}, func(bound *planpb.Expr) (bool, error) { return matchCandidate(legacyMode, bound) })
							dependency = readingDependency
							proc.GetSessionInfo().TimeZone, proc.GetSessionInfo().LCTimeNames = zone, locale
							if hintErr != nil {
								stmt.Free()
								return false, hintErr
							}
							if matched {
								sensitive = true
								break
							}
						}
						_, folded := tableDumpTimestampLiteral(candidate)
						_, stored := tableDumpTimestampLiteral(want)
						typeCanMatch := bindErr != nil || candidate == nil || want == nil || sameTableDumpBoundType(candidate.Typ, want.Typ)
						if typeCanMatch && (dependency.timeZone || folded || stored) {
							sessions = append(sessions, tableDumpSessionCandidate{increment, legacyMode,
								tableDumpDefaultSession{timeZone: dependency.timeZone, locale: dependency.locale}, folded, stored})
						}
					}
				}
			}
			if !matched {
				bindSession := func(search tableDumpSessionCandidate, tz *time.Location, lc string) (*planpb.Expr, error) {
					if fatal != nil {
						return nil, fatal
					}
					dependency = search.dependency
					result, _ := bind(search.increment, search.mode, tz, lc)
					return result, fatal
				}
				matchSession := func(search tableDumpSessionCandidate, rebound *planpb.Expr) bool {
					var result bool
					result, fatal = matchCandidate(search.mode, rebound)
					if result && search.mode&tableDumpBindingLegacyJapaneseMonthAbbrev != 0 {
						sensitive = true
					}
					return result
				}
				matched, err = matchLegacyFloatSessionProbes(ctx, zone, locale, timeZones, probes, budget, candidateVisitLimit, bindSession,
					func(search tableDumpSessionCandidate, rebound *planpb.Expr) (bool, error) {
						return matchCandidate(search.mode, rebound)
					})
				if !matched && err == nil && fatal == nil {
					matched, err = matchTableDumpSessions(want, zone, locale, timeZones, sessions,
						budget, candidateVisitLimit, visit.nodes, bindSession, matchSession)
				}
				if err == nil {
					err = fatal
				}
				if err != nil {
					stmt.Free()
					return false, err
				}
			}
			stmt.Free()
			if !matched && !exactRelease && supplied != nil && visit.hasBitCount && !bitCountCandidatesAdded {
				// Keep verification of a persisted v4.2.8 integer BIT_COUNT
				// tree, but try it only after every ordinary parser mode.
				parserModes = append(parserModes, mode)
			}
			if matched && exactRelease {
				sensitive = true
			}
			if matched && !recoverRelease {
				break
			}
		}
		if releasedDeclaration.matched || releasedCatalog.matched {
			sensitive = sensitive || releasedDeclaration.ambiguous || releasedCatalog.ambiguous
			// The v1 archive could have been produced from either scope.
			// Only catalog-derived type annotations may differ between the
			// complete released trees, even if only one matches the target.
			if releasedDeclaration.expr != nil && releasedCatalog.expr != nil &&
				!sameProjectedBoundExpression(releasedDeclaration.expr, releasedCatalog.expr, boundExpressionCatalogColumnScope) {
				sensitive = true
			}
			if releasedDeclaration.matched && (releasedDeclaration.releasedPower || releasedDeclaration.releasedRandomBytes || requireReleasedBinding) {
				recovery.expressions[i] = releasedDeclaration.expr
				recovery.releasedPower = recovery.releasedPower || releasedDeclaration.releasedPower
			}
			if releasedCatalog.matched && (releasedCatalog.releasedPower || releasedCatalog.releasedRandomBytes || requireReleasedBinding) &&
				(recovery.expressions[i] == nil || proto.Equal(item.expr, releasedCatalog.expr)) {
				recovery.expressions[i] = releasedCatalog.expr
				recovery.releasedPower = recovery.releasedPower || releasedCatalog.releasedPower
			}
		}
		if requireReleasedBinding && recovery.expressions[i] == nil {
			matched = false
		}
		if !parsed || !matched {
			return false, moerr.NewInvalidInputNoCtxf("table dump cannot verify bound %s expression %s", item.kind, item.name)
		}
		if item.kind == "generated" && isTemporalBigIntAssignmentWrapper(want) {
			if recovery == nil {
				// New dumps carry the bound wrapper so SQL-only archives
				// remain unambiguously in the truncating catalog era.
				sensitive = true
			} else {
				candidate := recovery.expressions[i]
				if candidate == nil {
					candidate = want
				}
				if isTemporalBigIntAssignmentWrapper(candidate) {
					legacy, err := makePlan2CastExpr(ctx.GetContext(), candidate.GetF().Args[0], candidate.Typ)
					if err != nil {
						return false, err
					}
					recovery.expressions[i] = legacy
				}
			}
		}
	}
	return sensitive, nil
}

// TableCheckDeclarationNames reads CHECK names in declaration order from a CREATE
// belonging to the given table. An empty name denotes an anonymous CHECK.
func TableCheckDeclarationNames(ctx context.Context, sql, database, table string) []string {
	return readTableCheckDeclarationNames(ctx, sql, func(create *tree.CreateTable) bool {
		return MatchesCatalogTableName(&create.Table, database, table)
	})
}

func readTableCheckDeclarationNames(ctx context.Context, sql string, accept func(*tree.CreateTable) bool) []string {
	for _, mode := range TableDumpParserModesForOrigin(sql) {
		node, err := mysql.ParseOneWithSQLMode(ctx, sql, 0, mode)
		if err != nil {
			continue
		}
		if create, ok := node.(*tree.CreateTable); ok && IsTableDumpTargetDefinition(create) && accept(create) {
			names, _ := TableDumpCheckDeclarations(create)
			node.Free()
			return names
		}
		node.Free()
	}
	return nil
}

// TableDumpCheckDeclarations extracts the names and charset evidence used by archive fingerprints.
func TableDumpCheckDeclarations(create *tree.CreateTable) (names []string, implicitCharset bool) {
	for _, def := range create.Defs {
		switch def := def.(type) {
		case *tree.CheckIndex:
			names = append(names, def.ConstraintSymbol)
		case *tree.ColumnTableDef:
			for _, attr := range def.Attributes {
				if check, ok := attr.(*tree.AttributeCheckConstraint); ok {
					names = append(names, check.Name)
				}
			}
		}
	}
	implicitCharset = true
	for _, option := range create.Options {
		switch option.(type) {
		case *tree.TableOptionCharset, *tree.TableOptionCollate:
			implicitCharset = false
		}
	}
	return names, implicitCharset
}

// MatchesCatalogTableName recognizes the logical owner of retained CREATE SQL.
// The released COPY implementation left its internal CREATE in the catalog
// after renaming the relation. It used this qualified, canonical UUIDv7 name.
func MatchesCatalogTableName(table *tree.TableName, database, name string) bool {
	actual := string(table.ObjectName)
	if strings.EqualFold(actual, name) {
		return true
	}
	if database == "" || !table.ExplicitSchema || table.AtTsExpr != nil || table.IcebergRef != nil ||
		!strings.EqualFold(string(table.SchemaName), database) {
		return false
	}
	prefix := name + "_copy_"
	if len(actual) != len(prefix)+36 || !strings.EqualFold(actual[:len(prefix)], prefix) {
		return false
	}
	return IsCanonicalUUIDv7(actual[len(prefix):])
}

// IsCanonicalUUIDv7 recognizes the canonical identifiers used in released catalog names.
func IsCanonicalUUIDv7(suffix string) bool {
	id, err := uuid.Parse(suffix)
	return err == nil && id.Version() == 7 && id.Variant() == uuid.RFC4122 && id.String() == suffix
}

// IsTableDumpTargetDefinition identifies standalone ordinary CREATE TABLE definitions.
func IsTableDumpTargetDefinition(create *tree.CreateTable) bool {
	return !(create.Temporary || create.IsClusterTable || create.IsAsSelect ||
		create.AsSource != nil || create.IsAsLike || create.PartitionOption != nil ||
		create.Param != nil || create.IcebergParam != nil || create.MongoDBParam != nil ||
		create.DataStreamParam != nil || create.ForeignParam != nil || create.KafkaParam != nil ||
		create.SubscriptionOption != nil)
}
