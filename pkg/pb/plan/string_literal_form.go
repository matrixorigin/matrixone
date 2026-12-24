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
	"reflect"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

func isPlanMySQLStringType(id int32) bool {
	switch id {
	// char, varchar, binary, varbinary, blob, text, and the RuneX types
	// (77..80) that back short CHAR / VARCHAR columns
	case 60, 61, 64, 65, 70, 71, 77, 78, 79, 80:
		return true
	default:
		return false
	}
}

// ValidateStringLiteralForms rejects unknown wire enum values at a plan owner
// boundary. Protobuf intentionally preserves unknown enum integers, so callers
// must validate a decoded expression before treating its literal provenance as
// executable state.
func (m *Expr) ValidateStringLiteralForms() error {
	return m.walkStringLiterals(func(expr *Expr, lit *Literal) error {
		return expr.validateStringLiteralForm(lit)
	})
}

func (m *Expr) validateOwnStringLiteralForm() error {
	if m == nil || m.GetLit() == nil {
		return nil
	}
	return m.validateStringLiteralForm(m.GetLit())
}

func (m *Expr) validateStringLiteralForm(lit *Literal) error {
	if lit.LiteralForm < StringLiteralForm_STRING_LITERAL_NONE ||
		lit.LiteralForm > StringLiteralForm_STRING_LITERAL_BIT {
		return moerr.NewInvalidInputNoCtxf("invalid string literal form %d", lit.LiteralForm)
	}
	if lit.LiteralForm == StringLiteralForm_STRING_LITERAL_NONE {
		return nil
	}
	if lit.Isnull || lit.Value == nil {
		return moerr.NewInvalidInputNoCtx("string literal form requires a non-NULL literal value")
	}
	if _, ok := lit.Value.(*Literal_Sval); !ok || !isPlanMySQLStringType(m.Typ.Id) {
		return moerr.NewInvalidInputNoCtx("string literal form requires a string literal and string type")
	}
	binarySyntax := lit.LiteralForm == StringLiteralForm_STRING_LITERAL_HEX ||
		lit.LiteralForm == StringLiteralForm_STRING_LITERAL_BIT
	if lit.IsBin != binarySyntax {
		return moerr.NewInvalidInputNoCtx("string literal form and isBin disagree")
	}
	return nil
}

// NormalizeTextLiteralFormsForCompatibility maps the explicit ordinary TEXT
// spelling to the zero value used by older serialized plans. Semantic forms
// such as HEX, BIT, and BINARY_INTRODUCER remain distinct.
func (m *Expr) NormalizeTextLiteralFormsForCompatibility() error {
	if err := m.ValidateStringLiteralForms(); err != nil {
		return err
	}
	return m.walkStringLiterals(func(expr *Expr, lit *Literal) error {
		if lit.LiteralForm == StringLiteralForm_STRING_LITERAL_TEXT &&
			staticStringDomainForPlanType(expr.Typ) == planStringDomainText {
			lit.LiteralForm = StringLiteralForm_STRING_LITERAL_NONE
		}
		return nil
	})
}

const (
	planStringDomainNone uint8 = iota
	planStringDomainText
	planStringDomainBinary
)

func staticStringDomainForPlanType(typ Type) uint8 {
	if !isPlanMySQLStringType(typ.Id) {
		return planStringDomainNone
	}
	// CharsetBinary is 1 in the plan wire contract and is authoritative even
	// for CHAR/VARCHAR/TEXT-shaped OIDs.
	if typ.Charset == 1 {
		return planStringDomainBinary
	}
	switch typ.Id {
	case 64, 65, 70: // BINARY, VARBINARY, BLOB
		return planStringDomainBinary
	default:
		return planStringDomainText
	}
}

const (
	possibleStringDomainText uint8 = 1 << iota
	possibleStringDomainBinary
)

func possibleStringDomainForStaticType(typ Type) uint8 {
	switch staticStringDomainForPlanType(typ) {
	case planStringDomainText:
		return possibleStringDomainText
	case planStringDomainBinary:
		return possibleStringDomainBinary
	default:
		return 0
	}
}

// RequiresMORPCVersion23StringProvenance reports whether an owner can produce
// runtime string provenance that differs from an expression's static domain.
// Besides cross-domain literals, IF/CASE/COALESCE preserve the domain of their
// selected value through binder-inserted casts. Older workers cannot represent
// that dynamic provenance, so such plans cannot cross a remote owner boundary
// before MORPC version 23.
func RequiresMORPCVersion23StringProvenance(owner any) (bool, error) {
	required := false
	err := walkExpressionsInOwner(owner, func(expr *Expr) error {
		_, exprRequired, err := expr.possibleRuntimeStringDomains()
		required = required || exprRequired
		return err
	})
	return required, err
}

// RequiresMORPCVersion23StringLiterals is retained for callers built against
// the original literal-only API. Its result now includes dynamic provenance.
func RequiresMORPCVersion23StringLiterals(owner any) (bool, error) {
	return RequiresMORPCVersion23StringProvenance(owner)
}

// RequiresMORPCVersion30NumericPrefix reports whether an owner contains a
// planner-injected CAST that uses the numeric-prefix sentinel.
func RequiresMORPCVersion30NumericPrefix(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.NumericPrefix, err
}

// RequiresMORPCVersion36JSONComparisonParam reports whether an owner contains
// the internal prepared-JSON comparison function.  The function is deliberately
// identified by its numeric ID: unlike ordinary SQL functions, its name is an
// implementation detail and the receiver dispatches it by ID after decoding.
func RequiresMORPCVersion36JSONComparisonParam(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.JSONComparisonParam, err
}

// RequiresMORPCVersion36MixedJSONBooleanEquality reports whether an owner
// contains an equality operation whose physical operands are JSON and BOOL.
// Pre-v36 workers dispatch such plans through varlena comparison overloads and
// cannot safely execute the BOOL vector.
func RequiresMORPCVersion36MixedJSONBooleanEquality(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.MixedJSONBooleanEquality, err
}

// RequiresMORPCVersion59NumericFormatArguments reports whether an owner
// contains FORMAT with a physical numeric first argument. The v59 fence is
// needed even when the function keeps overload IDs 0/1: those IDs were
// historically string-only on older receivers.
func RequiresMORPCVersion59NumericFormatArguments(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.FormatNumericArguments, err
}

// RequiresMORPCVersion72IPFunctionSemantics reports whether an owner contains
// an IP function whose serialized execution contract changed in MORPC v72.
func RequiresMORPCVersion72IPFunctionSemantics(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.IPFunctionSemantics, err
}

// RequiresMORPCVersion80StringNumericResultContracts reports whether an owner
// contains one of the corrected fixed-width string numeric result contracts.
func RequiresMORPCVersion80StringNumericResultContracts(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.StringNumericResultContracts, err
}

// RequiresMORPCVersion83BoundedConditionalStringDomains reports whether an
// owner contains a conditional string overload introduced with the bounded
// CHAR/VARCHAR and BINARY/VARBINARY result-domain contract.
func RequiresMORPCVersion83BoundedConditionalStringDomains(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.BoundedConditionalStringDomains, err
}

// RequiresMORPCVersion86ExpressionResultContracts reports whether an owner
// contains a follow-up expression contract that changes a result domain or
// overload identity.
func RequiresMORPCVersion86ExpressionResultContracts(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.ExpressionResultMetadataContracts ||
		features.TOBase64ResultContracts || features.IPFunctionResultContracts, err
}

// RequiresMORPCVersion85ExpressionResultContracts is retained for source
// compatibility with callers introduced before MORPC v85 was reserved for
// integer-parameter coercion. The actual admission epoch is v86.
// Deprecated: use RequiresMORPCVersion86ExpressionResultContracts.
func RequiresMORPCVersion85ExpressionResultContracts(owner any) (bool, error) {
	return RequiresMORPCVersion86ExpressionResultContracts(owner)
}

// RequiresMORPCVersion89DecimalLiteralSemantics reports whether an owner
// contains a plain decimal literal whose exact normalized binding must not be
// replayed by a pre-v89 binder.
func RequiresMORPCVersion89DecimalLiteralSemantics(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.DecimalLiteralSemantics, err
}

// RequiresMORPCVersion88DecimalLiteralSemantics is retained as a source-level
// compatibility alias. MORPC v88 is owned by canonical vector HLL keys.
// Deprecated: use RequiresMORPCVersion89DecimalLiteralSemantics.
func RequiresMORPCVersion88DecimalLiteralSemantics(owner any) (bool, error) {
	return RequiresMORPCVersion89DecimalLiteralSemantics(owner)
}

// RequiresMORPCVersion87DecimalLiteralSemantics is retained as a source-level
// compatibility alias. Decimal literal admission moved to v89 because v87 and
// v88 are owned by grouping provenance and canonical vector HLL keys.
// Deprecated: use RequiresMORPCVersion89DecimalLiteralSemantics.
func RequiresMORPCVersion87DecimalLiteralSemantics(owner any) (bool, error) {
	return RequiresMORPCVersion89DecimalLiteralSemantics(owner)
}

// RequiresMORPCVersion84DecimalLiteralSemantics is retained as a source-level
// compatibility alias. Decimal literal admission moved to v89 because v84 is
// already owned by the extended discrete percentile contract on main.
// Deprecated: use RequiresMORPCVersion89DecimalLiteralSemantics.
func RequiresMORPCVersion84DecimalLiteralSemantics(owner any) (bool, error) {
	return RequiresMORPCVersion89DecimalLiteralSemantics(owner)
}

// RequiresMORPCVersion82DecimalLiteralSemantics is retained as a source-level
// compatibility alias for callers introduced with the original decimal marker.
// Deprecated: use RequiresMORPCVersion89DecimalLiteralSemantics.
func RequiresMORPCVersion82DecimalLiteralSemantics(owner any) (bool, error) {
	return RequiresMORPCVersion89DecimalLiteralSemantics(owner)
}

// RequiresMORPCVersion90SpatialDistanceSemantics reports whether an owner
// contains a spatial-distance expression whose meaning or overload contract
// changed in MORPC v90. Constant folding must retain such an expression until
// persisted-expression admission has observed this requirement.
func RequiresMORPCVersion90SpatialDistanceSemantics(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.SpatialDistanceSemantics, err
}

// RequiresMORPCVersion89SpatialDistanceSemantics retains the pre-main source alias.
// Deprecated: use RequiresMORPCVersion90SpatialDistanceSemantics; admission is v90.
func RequiresMORPCVersion89SpatialDistanceSemantics(owner any) (bool, error) {
	return RequiresMORPCVersion90SpatialDistanceSemantics(owner)
}

// RequiresMORPCVersion86SpatialDistanceSemantics retains the original source alias.
// Deprecated: use RequiresMORPCVersion90SpatialDistanceSemantics; admission is v90.
func RequiresMORPCVersion86SpatialDistanceSemantics(owner any) (bool, error) {
	return RequiresMORPCVersion90SpatialDistanceSemantics(owner)
}

// RequiresMORPCVersion87SpatialDistanceSemantics retains the unmerged stack alias.
// Deprecated: use RequiresMORPCVersion90SpatialDistanceSemantics; admission is v90.
func RequiresMORPCVersion87SpatialDistanceSemantics(owner any) (bool, error) {
	return RequiresMORPCVersion90SpatialDistanceSemantics(owner)
}

// RequiresMORPCVersion88SpatialDistanceSemantics retains the pre-main source alias.
// Deprecated: use RequiresMORPCVersion90SpatialDistanceSemantics; admission is v90.
func RequiresMORPCVersion88SpatialDistanceSemantics(owner any) (bool, error) {
	return RequiresMORPCVersion90SpatialDistanceSemantics(owner)
}

const (
	equalFunctionID                  int32 = 0
	notEqualFunctionID               int32 = 1
	nullSafeEqualFunctionID          int32 = 406
	internalJSONComparisonFunctionID int32 = 577
	planBooleanTypeID                int32 = 10
	planJSONTypeID                   int32 = 62
	planInt32TypeID                  int32 = 22
	planEnumTypeID                   int32 = 66
	// These stable function IDs are mirrored from pkg/sql/plan/function to
	// avoid a dependency cycle. The generic CAST operator is not an assignment
	// bounds check; these three internal assignment casts are.
	mediumIntStrictCastFunctionID     int32 = 541
	mediumIntAssignmentCastFunctionID int32 = 554
	mediumIntIgnoreCastFunctionID     int32 = 555
	castJSONToArrayFunctionID         int32 = 513
	binFunctionID                     int32 = 270
	convFunctionID                    int32 = 367
	asciiFunctionID                   int32 = 52
	asciiInt32ResultTypeID            int32 = 22
	findInSetFunctionID               int32 = 101
	lengthUTF8FunctionID              int32 = 125
	strCmpFunctionID                  int32 = 344
	uncompressedLengthFunctionID      int32 = 389
	crc32FunctionID                   int32 = 81
	coalesceFunctionID                int32 = 74
	caseFunctionID                    int32 = 71
	iffFunctionID                     int32 = 113
	leftFunctionID                    int32 = 123
	rightFunctionID                   int32 = 166
	substringFunctionID               int32 = 210
	stringNumericInt32ResultTypeID    int32 = 22
	stringNumericInt64ResultTypeID    int32 = 23
	stringNumericUint64ResultTypeID   int32 = 28
	planVarcharTypeID                 int32 = 61
	planBinaryTypeID                  int32 = 64
	planVarbinaryTypeID               int32 = 65
	planBlobTypeID                    int32 = 70
	planTextTypeID                    int32 = 71
	ipInt32ResultTypeID               int32 = 22
	planCharTypeID                    int32 = 60
	planDateTypeID                    int32 = 50
	planTimeTypeID                    int32 = 51
	planDatetimeTypeID                int32 = 52
	planTimestampTypeID               int32 = 53
	planInt64TypeID                   int32 = 23
	planUint32TypeID                  int32 = 27
	planAnyTypeID                     int32 = 0
	internalTableCollationFunctionID  int32 = 600
	loadFKIgnoreCheckFunctionID       int32 = 602
	maxVarcharWidth                   int32 = 65535
)

// RemoteExpressionFeatures is the complete set of versioned expression
// capabilities that can make a pipeline unsafe on an older remote worker.
// NumericPrefix requires MORPC v30. JSONComparisonParam and
// MixedJSONBooleanEquality require MORPC v36. FormatNumericArguments requires
// MORPC v59. TypedConversionFunctions requires MORPC v64 because BIN/CONV
// overload identities and their fixed-width execution contracts changed in
// the same release. ASCIIInt32Result requires MORPC v65 because ASCII keeps
// its overload IDs but changes its physical result vector from UINT8 to INT32.
// A struct makes compatibility call sites name every capability instead of
// relying on positional booleans.
// RowDependentConvBases requires MORPC v69 for nonconstant or unsigned bases.
// IPFunctionSemantics requires MORPC v72 because the IP functions change
// existing overload semantics and add numeric INET_NTOA overloads.
// StringNumericResultContracts requires MORPC v80 because the listed string
// numeric functions keep overload IDs while changing their physical result
// vectors to signed INT/ BIGINT or BIGINT UNSIGNED.
// BoundedConditionalStringDomains requires MORPC v83 because the bounded
// BINARY/VARBINARY COALESCE overload identities are new to the registry.
// DecimalLiteralSemantics requires MORPC v89 because plain DECIMAL256
// literals are normalized and kept exact by the new planner, while older
// binders can round or reject the same persisted SQL at the Decimal128
// boundary.
// TOBase64ResultContracts and IPFunctionResultContracts require MORPC v86:
// the former changes a VARCHAR result bound and adds binary overloads, while
// the latter changes IP predicate results to INT32 and adds domain-aware
// INET_NTOA overloads.
// ExpressionResultMetadataContracts also requires MORPC v86 because bounded
// character slicing and fractional temporal conditional results change the
// serialized result metadata consumed by persisted views and remote workers.
// SpatialDistanceSemantics requires MORPC v90 because geodetic
// ST_FRECHETDISTANCE/ST_HAUSDORFFDISTANCE change the meaning of existing
// overloads and the distance family adds length-unit overloads.
// PreparedPrecisionScalar requires MORPC v95 because older executors lose
// scalar identity when CEIL/FLOOR precision passes through private CAST 5/6.
// DecimalDivisionSemantics requires MORPC v97 for new plans because older
// executors derive the quotient scale from the left operand instead of the
// result type. Legacy plans remain executable by v97 receivers.
// JSONInputContracts and YearBitCast require MORPC v101 for their new
// execution contracts.
// JSONScalarLiteralContracts requires MORPC v104 because older executors
// decode JSON-typed Sval literals as VARCHAR rather than encoded JSON.
// MediumIntAssignmentBounds requires MORPC v110 because older executors treat
// the shared INT32 storage type as a full-width INT rather than a 24-bit value.
// DateNumericResultContracts requires MORPC v112 for signed INT WEEK and
// DAYOFYEAR vectors; historical narrow serialized results remain supported.
// DecimalStatisticalResultContracts requires MORPC v113 for DOUBLE output
// from native DECIMAL64/128 variance and standard deviation.
// TableCollationFunction requires MORPC v118 for INTERNAL_TABLE_COLLATION's
// execution identity, including directly authored catalog expressions.
// CalendarIntervalNormalization requires MORPC v115 for the new normalization identity.
// TimestampDatetimeResultContracts requires MORPC v122 for appended unary
// TIMESTAMP identities; released unary identities retain TIMESTAMP vectors.
// DynamicTimeResultContracts uses the same epoch for prepared TIME results
// over string/calendar ADDTIME/SUBTIME inputs; native TIME inputs are unchanged.
// IncompleteTemporalStrings requires MORPC v130 for raw-calendar string
// overloads and incomplete-input rejection diagnostics.
type RemoteExpressionFeatures struct {
	GuardedLiteralCase            bool
	SessionLastInsertIDBaseline   bool
	ODKUStatementResult           bool
	JSONMinMaxTypedComparison     bool
	FloatConversionSemantics      bool // v132: decimal rounding, MySQL text parsing and DML context
	JSONStringConsumerOverload    bool
	JSONOpaqueTextContracts       bool
	LoadFKIgnoreCheck             bool // v125: LOAD IGNORE FK admission and diagnostics
	JSONNumericComparisons        bool
	DependentPrograms             bool
	CalendarIntervalNormalization bool
	// ScalarDivision is syntactic only. SELECT warning policy supplies its
	// execution-only floor; persisted expression contracts remain unchanged.
	ScalarDivision bool
	// ViewMetadataFunctions requires v126 for MO_VIEW_DEFINITION/CHECK_OPTION.
	ViewMetadataFunctions           bool
	JSONScalarLiteralContracts      bool
	JSONInputContracts              bool
	YearBitCast                     bool
	NumericPrefix                   bool
	JSONComparisonParam             bool
	MixedJSONBooleanEquality        bool
	FormatNumericArguments          bool
	TypedConversionFunctions        bool
	IntegerArithmeticDomains        bool
	RowDependentConvBases           bool
	ASCIIInt32Result                bool
	StringNumericResultContracts    bool
	BoundedConditionalStringDomains bool
	IPFunctionSemantics             bool
	// IntegerParameterCoercion requires v85 for private CAST 5..8.
	IntegerParameterCoercion          bool
	TOBase64ResultContracts           bool
	IPFunctionResultContracts         bool
	ExpressionResultMetadataContracts bool
	DecimalLiteralSemantics           bool
	SpatialDistanceSemantics          bool
	PreparedPrecisionScalar           bool
	DecimalDivisionSemantics          bool
	DecimalIntegerDivisionSemantics   bool // v121: unsigned DIV overload and display precision
	// SpecialIntegerConsumers requires v98 independently of private CASTs.
	SpecialIntegerConsumers                 bool
	TemporalResultContracts                 bool
	InvalidTemporalResultContract           bool
	NormalizedIntervalUnits                 bool
	TimestampAddSecondIntervals             bool
	LegacyIntervalUnits                     bool
	WeekSessionDefault                      bool
	MediumIntAssignmentBounds               bool
	DateNumericResultContracts              bool
	TimestampDatetimeResultContracts        bool
	DynamicTimeResultContracts              bool
	IncompleteTemporalStrings               bool
	DecimalStatisticalResultContracts       bool
	TableCollationFunction                  bool
	InvalidDecimalStatisticalResultContract bool
	// LeastGreatestCollationSemantics requires v117 for appended overload 4.
	// Released overload 0 retains its historical byte-order contract.
	LeastGreatestCollationSemantics bool
	// JSONBooleanConditionContracts marks expressions whose evaluation depends
	// on the MySQL conditional-boolean contracts fixed by this change: IF/CASE
	// condition slots that admit T_json in-domain (values evaluated with MySQL
	// conditional numeric coercion) and the ENUM storage-truth admission that
	// casts the stored ordinal to BOOL. Under the repository's shutdown-only
	// upgrade contract every in-cluster peer runs the same binary, so the
	// flag requires no protocol version; its consumer is the persisted
	// expression cross-mode consumption gate (pkg/sql/plan/persisted_ip.go),
	// which keeps a MatrixOne-native session from re-binding a catalog
	// definition authored under the MySQL contracts.
	JSONBooleanConditionContracts bool
}

func (features RemoteExpressionFeatures) Any() bool {
	return features.GuardedLiteralCase || features.FloatConversionSemantics || features.JSONStringConsumerOverload || features.JSONOpaqueTextContracts || features.JSONNumericComparisons || features.LoadFKIgnoreCheck || features.DependentPrograms || features.CalendarIntervalNormalization || features.ViewMetadataFunctions || features.JSONScalarLiteralContracts || features.JSONInputContracts || features.YearBitCast || features.NumericPrefix ||
		features.ODKUStatementResult || features.SessionLastInsertIDBaseline || features.JSONMinMaxTypedComparison ||
		features.JSONComparisonParam ||
		features.MixedJSONBooleanEquality ||
		features.FormatNumericArguments ||
		features.TypedConversionFunctions ||
		features.ASCIIInt32Result ||
		features.IntegerArithmeticDomains ||
		features.RowDependentConvBases ||
		features.StringNumericResultContracts ||
		features.BoundedConditionalStringDomains ||
		features.IPFunctionSemantics ||
		features.IntegerParameterCoercion ||
		features.TOBase64ResultContracts ||
		features.IPFunctionResultContracts ||
		features.ExpressionResultMetadataContracts ||
		features.DecimalLiteralSemantics ||
		features.SpatialDistanceSemantics ||
		features.PreparedPrecisionScalar ||
		features.SpecialIntegerConsumers ||
		features.DecimalDivisionSemantics ||
		features.DecimalIntegerDivisionSemantics ||
		features.TemporalResultContracts ||
		features.InvalidTemporalResultContract ||
		features.NormalizedIntervalUnits ||
		features.TimestampAddSecondIntervals ||
		features.LegacyIntervalUnits ||
		features.WeekSessionDefault ||
		features.MediumIntAssignmentBounds ||
		features.TimestampDatetimeResultContracts || features.DynamicTimeResultContracts ||
		features.DateNumericResultContracts ||
		features.IncompleteTemporalStrings ||
		features.DecimalStatisticalResultContracts ||
		features.TableCollationFunction ||
		features.InvalidDecimalStatisticalResultContract || features.ScalarDivision ||
		features.LeastGreatestCollationSemantics ||
		features.JSONBooleanConditionContracts
}

func isPlanMediumIntType(typ Type) bool {
	return typ.Width == 24 && (typ.Id == planInt32TypeID || typ.Id == planUint32TypeID)
}

func hasMediumIntTypeName(typeName string) bool {
	normalized := strings.ToLower(strings.NewReplacer("(", " ", ")", " ", ",", " ").Replace(typeName))
	for _, token := range strings.Fields(normalized) {
		if token == "mediumint" || token == "int3" {
			return true
		}
	}
	return false
}

func isMediumIntArrayCast(current *Expr, fn *Function) bool {
	if current != nil && hasMediumIntTypeName(current.Typ.Enumvalues) {
		return true
	}
	if fn == nil || len(fn.Args) == 0 || fn.Args[0] == nil || fn.Args[0].GetLit() == nil {
		return false
	}
	literal, ok := fn.Args[0].GetLit().Value.(*Literal_Sval)
	return ok && hasMediumIntTypeName(literal.Sval)
}

func hasPrivateIntegerPrecisionCast(expr *Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	if int32(fn.Func.Obj>>32) == 21 {
		overload := int32(fn.Func.Obj)
		if overload == 5 || overload == 6 {
			return true
		}
	}
	for _, arg := range fn.Args {
		if hasPrivateIntegerPrecisionCast(arg) {
			return true
		}
	}
	return false
}

func isBoundedConditionalStringDomain(fn *Function) bool {
	if fn == nil || fn.Func == nil {
		return false
	}
	functionID := int32(fn.Func.Obj >> 32)
	overloadID := int32(fn.Func.Obj)
	return functionID == coalesceFunctionID && (overloadID == 30 || overloadID == 31)
}

// These IDs are kept numeric deliberately: pkg/pb/plan cannot import the
// planner's function package without creating an import cycle. Every listed
// function either changed the interpretation of an existing overload or
// gained overloads in the IP-function compatibility fix. The remote fence is
// therefore based on function identity, not on the operand types selected by a
// particular planner invocation.
const (
	remoteIPInet6AtonFunctionID       int32 = 392
	remoteIPInet6NtoaFunctionID       int32 = 393
	remoteIPInetAtonFunctionID        int32 = 394
	remoteIPInetNtoaFunctionID        int32 = 395
	remoteIPIsIPv4FunctionID          int32 = 396
	remoteIPIsIPv6FunctionID          int32 = 397
	remoteIPIsIPv4CompatFunctionID    int32 = 398
	remoteIPIsIPv4MappedFunctionID    int32 = 399
	remoteTOBase64FunctionID          int32 = 213
	remoteINETNTOAFunctionID          int32 = 395
	remoteSpatialDistanceFunctionID   int32 = 421
	remoteFrechetDistanceFunctionID   int32 = 506
	remoteHausdorffDistanceFunctionID int32 = 507
)

// isPlanRuneType reports the RuneX types (77..80). The binder casts a RuneX
// argument to the CHAR / VARCHAR it stands for, so no integer argument reads
// one.
func isPlanRuneType(id int32) bool {
	return id >= 77 && id <= 80
}

func isValidIntegerArgumentSource(id, source int32) bool {
	text := isPlanMySQLStringType(source) && !isPlanRuneType(source)
	standard := source == 0 || source == 10 || isPlanNumericType(source) ||
		source == 55 || source == 66 || text
	if id == 7 {
		return source == 0 || text
	}
	if id == 8 {
		return standard || (source >= 50 && source <= 53) || source == 63
	}
	return standard
}

func validateIntegerArgumentCast(expr *Expr, overload int32) error {
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 || fn.Args[0] == nil || fn.Args[1] == nil {
		return moerr.NewNotSupportedNoCtx("invalid private integer parameter CAST arity")
	}
	target := int32(23)
	if overload == 7 || (overload != 8 && expr.Typ.Id == 28) {
		target = 28
	}
	if !isValidIntegerArgumentSource(overload, fn.Args[0].Typ.Id) {
		return moerr.NewNotSupportedNoCtx("invalid private integer parameter CAST source type")
	}
	if fn.Args[1].GetT() == nil || fn.Args[1].Typ.Id != target {
		return moerr.NewNotSupportedNoCtx("invalid private integer parameter CAST target marker")
	}
	if expr.Typ.Id != target {
		return moerr.NewNotSupportedNoCtx("invalid private integer parameter CAST result type")
	}
	return nil
}

func isRemoteIPFunction(functionID int32) bool {
	switch functionID {
	case remoteIPInet6AtonFunctionID,
		remoteIPInet6NtoaFunctionID,
		remoteIPInetAtonFunctionID,
		remoteIPInetNtoaFunctionID,
		remoteIPIsIPv4FunctionID,
		remoteIPIsIPv6FunctionID,
		remoteIPIsIPv4CompatFunctionID,
		remoteIPIsIPv4MappedFunctionID:
		return true
	default:
		return false
	}
}

func isTOBase64ResultContract(expr *Expr) bool {
	if expr == nil || expr.Typ.Id == 0 {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || int32(fn.Func.Obj>>32) != remoteTOBase64FunctionID {
		return false
	}
	overloadID := int32(fn.Func.Obj)
	return overloadID >= 3 || (overloadID == 0 && expr.Typ.Id == planVarcharTypeID)
}

func isIPFunctionResultContract(expr *Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	functionID := int32(fn.Func.Obj >> 32)
	overloadID := int32(fn.Func.Obj)
	if functionID == remoteINETNTOAFunctionID {
		return overloadID >= 9
	}
	if functionID == remoteIPIsIPv4FunctionID ||
		functionID == remoteIPIsIPv6FunctionID ||
		functionID == remoteIPIsIPv4CompatFunctionID ||
		functionID == remoteIPIsIPv4MappedFunctionID {
		return expr.Typ.Id == ipInt32ResultTypeID
	}
	return false
}

func isPlanTemporalType(id int32) bool {
	switch id {
	case planDateTypeID, planTimeTypeID, planDatetimeTypeID, planTimestampTypeID:
		return true
	default:
		return false
	}
}

func isKnownIntegerLiteral(expr *Expr) bool {
	if expr == nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil {
		if lit.Isnull {
			return false
		}
		switch lit.Value.(type) {
		case *Literal_I8Val, *Literal_I16Val, *Literal_I32Val, *Literal_I64Val,
			*Literal_U8Val, *Literal_U16Val, *Literal_U32Val, *Literal_U64Val:
			return true
		default:
			return false
		}
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.GetObjName() != "cast" ||
		fn.GetSyntaxExplicitCast() || len(fn.Args) != 2 {
		return false
	}
	return isKnownIntegerLiteral(fn.Args[0])
}

// expressionCharacterWidth recovers the source width through an implicit
// planner cast. A new bounded slice commonly stores its source as an implicit
// VARCHAR(n) cast, while an explicit CAST is a user-requested semantic
// boundary and must not be treated as evidence that the outer slice changed.
func expressionCharacterWidth(expr *Expr) (int32, bool) {
	if expr == nil {
		return 0, false
	}
	fn := expr.GetF()
	if fn != nil && fn.Func != nil && fn.Func.GetObjName() == "cast" &&
		!fn.GetSyntaxExplicitCast() && len(fn.Args) > 0 {
		return expressionCharacterWidth(fn.Args[0])
	}
	if isPlanStringType(expr.Typ.Id) {
		maxWidth := maxVarcharWidth
		if isPlanBinaryType(expr.Typ.Id) {
			maxWidth = maxVarbinaryWidth
		}
		if expr.Typ.Width > 0 && expr.Typ.Width != maxWidth {
			return expr.Typ.Width, true
		}
	}
	if lit := expr.GetLit(); lit != nil && !lit.Isnull {
		if value, ok := lit.Value.(*Literal_Sval); ok {
			if isPlanBinaryType(expr.Typ.Id) {
				return int32(len(value.Sval)), true
			}
			return int32(utf8.RuneCountInString(value.Sval)), true
		}
	}
	return 0, false
}

const maxVarbinaryWidth int32 = 65535

func isPlanBinaryType(id int32) bool {
	switch id {
	case planBinaryTypeID, planVarbinaryTypeID, planBlobTypeID:
		return true
	default:
		return false
	}
}

func isPlanStringType(id int32) bool {
	switch id {
	case planCharTypeID, planVarcharTypeID, planTextTypeID,
		planBinaryTypeID, planVarbinaryTypeID, planBlobTypeID:
		return true
	default:
		return false
	}
}

func isChangedCharacterSliceResultContract(expr *Expr, functionID int32, name string) bool {
	if !isPlanStringType(expr.Typ.Id) {
		return false
	}
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	var source, length *Expr
	switch {
	case functionID == leftFunctionID || functionID == rightFunctionID || name == "left" || name == "right":
		if len(fn.Args) != 2 {
			return false
		}
		source, length = fn.Args[0], fn.Args[1]
	case functionID == substringFunctionID || name == "substring" || name == "substr" || name == "mid":
		// The two-argument SUBSTRING(source, start) has no fixed output
		// length. Only the explicit length form can be narrower than the
		// already source-derived legacy metadata.
		if len(fn.Args) != 3 {
			return false
		}
		source, length = fn.Args[0], fn.Args[2]
	default:
		return false
	}
	if !isKnownIntegerLiteral(length) || expr.Typ.Width < 0 {
		return false
	}
	if sourceWidth, known := expressionCharacterWidth(source); known {
		return expr.Typ.Width < sourceWidth
	}
	if isPlanBinaryType(expr.Typ.Id) {
		return expr.Typ.Width != maxVarbinaryWidth
	}
	return expr.Typ.Width != maxVarcharWidth
}

func conditionalFirstValue(fn *Function, functionID int32, name string) *Expr {
	if fn == nil || len(fn.Args) == 0 {
		return nil
	}
	switch {
	case functionID == coalesceFunctionID || name == "coalesce":
		return fn.Args[0]
	case functionID == caseFunctionID || functionID == iffFunctionID ||
		name == "case" || name == "if" || name == "iff":
		if len(fn.Args) > 1 {
			return fn.Args[1]
		}
	}
	return nil
}

func expressionSourceType(expr *Expr) Type {
	if expr == nil {
		return Type{}
	}
	fn := expr.GetF()
	if fn != nil && fn.Func != nil && fn.Func.GetObjName() == "cast" &&
		!fn.GetSyntaxExplicitCast() && len(fn.Args) > 0 {
		return expressionSourceType(fn.Args[0])
	}
	return expr.Typ
}

func conditionalValueSources(fn *Function, functionID int32, name string) (values []*Expr, omittedElse bool) {
	if fn == nil {
		return nil, false
	}
	switch {
	case functionID == caseFunctionID || name == "case":
		// CASE arguments are condition/value pairs, followed by an optional
		// ELSE value. An even number of arguments therefore means that the
		// implicit ELSE NULL is part of the result contract.
		for i := 1; i < len(fn.Args); i += 2 {
			values = append(values, fn.Args[i])
		}
		if len(fn.Args)%2 == 1 && len(fn.Args) > 0 {
			values = append(values, fn.Args[len(fn.Args)-1])
		}
		return values, len(fn.Args)%2 == 0
	case functionID == iffFunctionID || name == "if" || name == "iff":
		if len(fn.Args) >= 3 {
			return fn.Args[1:3], false
		}
	}
	return nil, false
}

func conditionalConditionNeedsMetadataFence(fn *Function, functionID int32, name string) bool {
	if fn == nil {
		return false
	}
	switch {
	case functionID == caseFunctionID || name == "case":
		// CASE conditions are lowered to BOOL. Preserve the original source
		// type so a legacy condition cast cannot silently select the old
		// temporal overload.
		for i := 0; i+1 < len(fn.Args); i += 2 {
			if expressionSourceType(fn.Args[i]).Id != planBooleanTypeID {
				return true
			}
		}
	case functionID == iffFunctionID || name == "if" || name == "iff":
		// IF/IFF intentionally keep the legacy numeric/string condition
		// behavior. Only an unresolved ANY condition needs the new fence.
		return len(fn.Args) == 0 || expressionSourceType(fn.Args[0]).Id == planAnyTypeID
	}
	return false
}

func isChangedTemporalConditionalResultContract(expr *Expr, functionID int32, name string) bool {
	if !isPlanTemporalType(expr.Typ.Id) || expr.Typ.Scale <= 0 {
		return false
	}
	fn := expr.GetF()
	switch {
	case functionID == coalesceFunctionID || name == "coalesce":
		// DATETIME used the first branch's FSP historically; TIME used the
		// zero-FSP overload. TIMESTAMP already merged source FSP before this
		// follow-up and therefore needs no new fence.
		if expr.Typ.Id == planTimeTypeID {
			return true
		}
		if expr.Typ.Id != planDatetimeTypeID {
			return false
		}
		first := expressionSourceType(conditionalFirstValue(fn, functionID, name))
		return expr.Typ.Scale > first.Scale
	case functionID == caseFunctionID || functionID == iffFunctionID ||
		name == "case" || name == "if" || name == "iff":
		if conditionalConditionNeedsMetadataFence(fn, functionID, name) {
			return true
		}
		values, omittedElse := conditionalValueSources(fn, functionID, name)
		if omittedElse {
			return true
		}
		for _, value := range values {
			source := expressionSourceType(value)
			if source.Id == planAnyTypeID {
				return true
			}
			if isPlanTemporalType(source.Id) && source.Id != expr.Typ.Id {
				return true
			}
		}
		first := expressionSourceType(conditionalFirstValue(fn, functionID, name))
		return expr.Typ.Scale > first.Scale
	default:
		return false
	}
}

// isExpressionResultMetadataContract identifies only the follow-up metadata
// changes from the result-contract fixes. It deliberately keys off the
// serialized function identity and result type rather than fencing every
// conditional or string expression at v86. Legacy plans with the old
// unbounded slice metadata or zero-FSP conditional metadata remain usable.
func isExpressionResultMetadataContract(expr *Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	functionID := int32(fn.Func.Obj >> 32)
	name := strings.ToLower(fn.Func.GetObjName())
	switch functionID {
	case leftFunctionID, rightFunctionID, substringFunctionID:
		return isChangedCharacterSliceResultContract(expr, functionID, name)
	case caseFunctionID, coalesceFunctionID, iffFunctionID:
		return isChangedTemporalConditionalResultContract(expr, functionID, name)
	default:
		switch name {
		case "left", "right", "substring", "substr", "mid":
			return isChangedCharacterSliceResultContract(expr, functionID, name)
		case "case", "coalesce", "if", "iff":
			return isChangedTemporalConditionalResultContract(expr, functionID, name)
		default:
			return false
		}
	}
}

// isMySQLBooleanConditionContractNode reports whether one expression node uses
// a boolean-condition semantic that depends on the MySQL conditional-boolean
// contracts fixed by this change: a T_json condition slot of IF/CASE that
// evaluates in-domain with MySQL conditional numeric coercion (native-mode
// statements keep the pre-change admission), or the ENUM storage-truth
// admission that casts the stored ordinal to BOOL. The walk flag feeds only
// the same-version cross-mode consumption gate in pkg/sql/plan/persisted_ip.go:
// under the repository's shutdown-only upgrade contract every in-cluster
// worker and rebinder runs the same binary, so the expression carries no
// protocol requirement: no per-feature MORPC version and no
// version gate. SET storage conditions are exempt (design revision
// 8, finding F8): the persisted binder binds their raw uint64
// storage type and
// MySQL-mode query plans recover the same numeric operand, so the
// pre-existing numeric admission, uint64 truth and numeric-to-BOOL cast
// kernels evaluate them identically in any receiver and session mode -
// classifying them would refuse an unchanged execution and lock native
// sessions out of SET catalog definitions base already serves.
func isMySQLBooleanConditionContractNode(expr *Expr, fn *Function, id int32) bool {
	if fn == nil {
		return false
	}
	switch id {
	case 21: // generic CAST
		if expr == nil || expr.Typ.Id != planBooleanTypeID {
			return false
		}
		if len(fn.Args) == 0 || fn.Args[0] == nil {
			return false
		}
		src := fn.Args[0].Typ
		return src.Id == planEnumTypeID
	case iffFunctionID:
		if len(fn.Args) == 0 || fn.Args[0] == nil {
			return false
		}
		// iffCheck admits the ENUM condition in-domain exactly the way
		// caseCheck's condition slots stay typed, so the IFF condition needs
		// the same consumption-gate mark the CASE contract does: an ENUM
		// condition evaluates through the new storage-truth kernel on a
		// MySQL-mode statement, while a native-mode session keeps the old
		// admission. A SET condition keeps its raw numeric uint64 type here
		// and everywhere else, so the unchanged kernel row never needs the
		// mark.
		cond := fn.Args[0].Typ
		return cond.Id == planJSONTypeID || cond.Id == planEnumTypeID
	case caseFunctionID:
		for i := 0; i+1 < len(fn.Args); i += 2 {
			arg := fn.Args[i]
			if arg == nil {
				continue
			}
			if arg.Typ.Id == planJSONTypeID || arg.Typ.Id == planEnumTypeID {
				return true
			}
		}
	}
	return false
}

// RequiredRemoteExpressionFeatures reports the independent versioned
// expression features present in owner. Keep the features separate so callers
// can retain precise diagnostics, while sharing one owner walk so adding one
// feature cannot accidentally replace another feature's compatibility gate.
func RequiredRemoteExpressionFeatures(owner any) (features RemoteExpressionFeatures, err error) {
	err = walkExpressionsInOwner(owner, func(expr *Expr) error {
		return VisitExprTree(expr, func(current *Expr) error {
			// Typed prepared FLOAT parameters still arrive through TEXT transport
			// and execute a private cast in the parameter executor.
			if current.GetP() != nil && (current.Typ.Id == 30 || current.Typ.Id == 31) {
				features.FloatConversionSemantics = true
			}
			features.DependentPrograms = features.DependentPrograms || current.GetDependent() != nil || current.GetSlot() != nil
			if literal := current.GetLit(); literal != nil && !literal.Isnull && current.Typ.Id == planJSONTypeID {
				_, encodedJSON := literal.Value.(*Literal_Sval)
				features.JSONScalarLiteralContracts = features.JSONScalarLiteralContracts || encodedJSON
			}
			if !features.DecimalLiteralSemantics {
				if literal := current.GetLit(); literal != nil {
					features.DecimalLiteralSemantics = literal.DecimalLiteralRequiresV82
				}
				if literalVec := current.GetVec(); literalVec != nil {
					features.DecimalLiteralSemantics = literalVec.DecimalLiteralRequiresV82
				}
			}
			fn := current.GetF()
			// The remaining contracts describe function expressions. Keep checks
			// for other expression kinds above this guard; VisitExprTree still
			// traverses their children after this visitor returns.
			if fn == nil {
				return nil
			}
			if fn.Func != nil {
				features.JSONMinMaxTypedComparison = features.JSONMinMaxTypedComparison || IsJSONMinMaxAggregate(fn.Func.Obj, fn.Args)
				id, overload := int32(fn.Func.Obj>>32), int32(fn.Func.Obj)
				features.GuardedLiteralCase = features.GuardedLiteralCase ||
					(id == caseFunctionID && overload == GuardedLiteralCaseOverload)
				// LAST_INSERT_ID() is function237/overload0; remote evaluation
				// needs the captured session baseline, not a worker-local zero.
				features.SessionLastInsertIDBaseline = features.SessionLastInsertIDBaseline || (id == 237 && overload == 0)
				features.FloatConversionSemantics = features.FloatConversionSemantics || isFloatConversionContract(current, id)
				features.JSONStringConsumerOverload = features.JSONStringConsumerOverload || isRemoteJSONStringConsumerOverload(id, overload)
				features.JSONOpaqueTextContracts = features.JSONOpaqueTextContracts || isJSONOpaqueTextContract(current, fn, id)
				if id == loadFKIgnoreCheckFunctionID {
					features.LoadFKIgnoreCheck = true
				}
				features.JSONNumericComparisons = features.JSONNumericComparisons ||
					isMixedJSONNumericComparison(fn) || ((id == 546 || id == internalJSONComparisonFunctionID) && overload == 1)

				if id == internalTableCollationFunctionID {
					features.TableCollationFunction = true
				}
				if (id == 104 || id == 122) && overload == 4 { // GREATEST/LEAST collation-aware ordering
					features.LeastGreatestCollationSemantics = true
				}
				if id == 598 { // TO_CALENDAR_INTERVAL; append-only execution identity
					features.CalendarIntervalNormalization = true
				}
				// Scalar /, DIV and MOD use function IDs 13..15. Numeric
				// storage domains are 20..34; BIT uses the uint64 domain.
				if id >= 13 && id <= 15 && len(fn.Args) == 2 && fn.Args[1] != nil {
					denominator := fn.Args[1].Typ.Id
					features.ScalarDivision = features.ScalarDivision || (denominator >= 20 && denominator <= 34) || denominator == 11
				}
				// Aliases and DISTINCT share these aggregate IDs. Inspect the
				// argument domain even for legacy DECIMAL-typed result plans.
				statisticalID := id & 0x7fffffff // remove the DISTINCT flag
				if (statisticalID == 180 || statisticalID == 181 || statisticalID == 199 || statisticalID == 200) &&
					len(fn.Args) == 1 && fn.Args[0] != nil &&
					(fn.Args[0].Typ.Id == 32 || fn.Args[0].Typ.Id == 33) {
					features.DecimalStatisticalResultContracts = true
					features.InvalidDecimalStatisticalResultContract = features.InvalidDecimalStatisticalResultContract || current.Typ.Id != 31
				}
				mediumIntAssignmentTarget := len(fn.Args) > 1 && fn.Args[1] != nil &&
					isPlanMediumIntType(fn.Args[1].Typ)
				if (id == mediumIntStrictCastFunctionID ||
					id == mediumIntAssignmentCastFunctionID ||
					id == mediumIntIgnoreCastFunctionID) && mediumIntAssignmentTarget {
					features.MediumIntAssignmentBounds = true
				}
				if id == castJSONToArrayFunctionID && isMediumIntArrayCast(current, fn) {
					features.MediumIntAssignmentBounds = true
				}
				// The planner depends on this package, so registry IDs cannot be
				// imported here. Compile tests bind these IDs to the registry.
				if id == 603 || id == 604 { // MO_VIEW_DEFINITION / MO_VIEW_CHECK_OPTION
					features.ViewMetadataFunctions = true
				}
				if id == 21 && current.Typ.Id == 11 && len(fn.Args) > 0 &&
					fn.Args[0] != nil && fn.Args[0].Typ.Id == 55 { // CAST YEAR -> BIT
					features.YearBitCast = true
				}
				if id == 21 || id == caseFunctionID || id == iffFunctionID {
					features.JSONBooleanConditionContracts = features.JSONBooleanConditionContracts ||
						isMySQLBooleanConditionContractNode(current, fn, id)
				}
				if id == 16 || id == 76 { // CONCAT / CONCAT_WS
					for _, arg := range fn.Args {
						if arg != nil && arg.Typ.Id == planJSONTypeID {
							features.JSONInputContracts = true
						}
					}
				}
				if id == 584 && len(fn.Args) == 1 && fn.Args[0] != nil &&
					staticStringDomainForPlanType(fn.Args[0].Typ) == planStringDomainBinary { // JSON_DEPTH
					features.JSONInputContracts = true
				}
				special, err := isSpecialIntegerConsumer(fn, id, overload)
				if err != nil {
					return err
				}
				features.SpecialIntegerConsumers = features.SpecialIntegerConsumers || special
				// DIV overload 0 keeps its function identity, but v97 changes
				// decimal result scale and coefficient interpretation.
				if id == 13 && overload == 0 &&
					(current.Typ.Id == 32 || current.Typ.Id == 33 || current.Typ.Id == 34) {
					features.DecimalDivisionSemantics = true
				}
				if id == 14 && (overload == 1 || (overload == 0 && current.Typ.Width > 0 && current.Typ.Width <= 20 && current.Typ.Scale == 0)) {
					features.DecimalIntegerDivisionSemantics = true
				}
				// Function IDs live in the function registry, which cannot be
				// imported here because the planner depends on this package.
				if id == 189 { // legacy TO_INTERVAL: ambiguous across pre-v97 and v97 binaries
					features.LegacyIntervalUnits = true
				}
				if id == 601 { // TIMESTAMPADD_SECOND_INTERVAL
					features.TimestampAddSecondIntervals = true
				}
				if id == 583 { // TO_INTERVAL_MICROSECOND
					features.NormalizedIntervalUnits = true
				}
				if (id == 224 || id == 225) && overload >= 8 && overload <= 15 { // DATE_ADD/SUB raw TIME interval
					features.NormalizedIntervalUnits = true
				}
				if (id == 205 || id == 218 || id == 141) && overload == 2 { // DAY/YEAR/MONTH(VARCHAR) raw field contract
					features.TemporalResultContracts = true
				}
				if current.Typ.Id == planInt32TypeID &&
					((id == 216 && overload >= 0 && overload <= 5) || (id == 206 && overload == 0)) {
					features.DateNumericResultContracts = true
				}
				if id == 216 && (overload == 0 || overload == 1 || overload == 4) { // one-arg WEEK: DATE/DATETIME/VARCHAR
					features.WeekSessionDefault = true
				}
				timestamp, dynamicTime := TemporalResultContractFeatures(current)
				features.TimestampDatetimeResultContracts = features.TimestampDatetimeResultContracts || timestamp
				features.DynamicTimeResultContracts = features.DynamicTimeResultContracts || dynamicTime
				if id == 250 && overload >= 0 && overload <= 10 { // TIMESTAMP
					want := planTimestampTypeID
					if overload >= 5 {
						want = planDatetimeTypeID
					}
					features.InvalidTemporalResultContract = features.InvalidTemporalResultContract || current.Typ.Id != want
				}
				// New string identities cannot execute on pre-v127 workers.
				// Released LAST_DAY and DATE_ADD/SUB string identities also
				// need the new incomplete-calendar warning contract.
				if (id == 251 && overload == 2) || // DATE_FORMAT
					(id == 93 && overload >= 1 && overload <= 3) || // DATEDIFF
					((id == 222 || id == 223) && overload == 1) || // TO_DAYS/TO_SECONDS
					(id == 216 && (overload == 4 || overload == 5)) || // WEEK
					(id == 360 && overload == 3) || // DAYOFWEEK
					(id == 201 && (overload == 0 || overload == 1)) || // LAST_DAY
					(id == 224 && (overload == 2 || overload == 3 || overload == 6)) || // DATE_ADD
					(id == 225 && (overload == 2 || overload == 3 || overload == 5)) { // DATE_SUB
					features.IncompleteTemporalStrings = true
				}
				// Released overloads retain their physical vector ABI. The new
				// numeric EXTRACT and string ADDTIME/SUBTIME results use appended
				// identities, so 4.2 catalog expressions remain executable.
				if id == 208 && overload >= 0 && overload <= 9 {
					want := planVarcharTypeID
					if overload == 1 {
						want = planUint32TypeID
					}
					if overload >= 5 {
						want = planInt64TypeID
						features.TemporalResultContracts = true
					}
					features.InvalidTemporalResultContract = features.InvalidTemporalResultContract || current.Typ.Id != want
				}
				if (id == 41 && overload >= 6 && overload <= 11) || (id == 378 && overload >= 6 && overload <= 15) {
					want := planDatetimeTypeID
					preparedTime := false
					if (id == 41 && overload >= 9) || (id == 378 && overload >= 11) {
						want = planVarcharTypeID
						// A direct prepared first marker has a TIME(6) result;
						// its string payload still uses this executor.
						preparedTime = current.Typ.Id == planTimeTypeID
						features.TemporalResultContracts = true
					}
					features.InvalidTemporalResultContract = features.InvalidTemporalResultContract || (!preparedTime && current.Typ.Id != want)
				}
				// A stable physical ABI does not imply stable value/diagnostic
				// semantics. Newly executing arithmetic must use one final
				// temporal contract, including on released 4.2 workers.
				if (id == 41 || id == 378) && overload >= 0 && overload <= 5 {
					features.TemporalResultContracts = true
				}
				switch id {
				case 93, 94, 95, 224, 225, 250, 364, 373, 375, 376: // differences, arithmetic, construction, periods
					features.TemporalResultContracts = true
				case 141, 201, 203, 204, 205, 206, 216, 217, 218, 219, 220, 221, 222, 223,
					360, 361, 362, 368, 369, 370, 374, 383: // components, zero calendars and week modes
					features.TemporalResultContracts = true
				case 187, 188, 196, 197, 251, 363: // parsing, Unix conversion and formatting
					features.TemporalResultContracts = true
				}

				// CAST keeps its physical identity. The changed TIME conversion
				// includes numeric inputs; other temporal casts use the shared
				// text parser, or (for explicit typed DATE) the zero-date policy.
				// SQL HEX/BIT literals also changed numeric coercion.
				if id == 21 && len(fn.Args) > 0 && fn.Args[0] != nil {
					source := fn.Args[0]
					if isPlanTemporalType(current.Typ.Id) &&
						(isPlanStringType(source.Typ.Id) ||
							(current.Typ.Id == planTimeTypeID && isPlanNumericType(source.Typ.Id)) ||
							(overload == 1 && current.Typ.Id == planDateTypeID &&
								(source.Typ.Id == planDateTypeID || source.Typ.Id == planDatetimeTypeID))) {
						features.TemporalResultContracts = true
					}
					if isPlanNumericType(current.Typ.Id) {
						if lit := source.GetLit(); lit != nil &&
							(lit.LiteralForm == StringLiteralForm_STRING_LITERAL_HEX ||
								lit.LiteralForm == StringLiteralForm_STRING_LITERAL_BIT) {
							features.TemporalResultContracts = true
						}
					}
				}

				if (id == 72 || id == 103) && len(fn.Args) == 2 &&
					hasPrivateIntegerPrecisionCast(fn.Args[1]) {
					features.PreparedPrecisionScalar = true
				}
				// CAST is stable function ID 21. Match execution identity, not
				// names or source types; legacy CAST 0..4 remains executable.
				if id == 21 && overload >= 5 && overload <= 8 {
					if err := validateIntegerArgumentCast(current, overload); err != nil {
						return err
					}
					features.IntegerParameterCoercion = true
				}
				// PLUS/MINUS/MULTI are stable function IDs 10/11/12.
				if (id >= 10 && id <= 12 && overload == 2) || (id == 11 && overload == 3) {
					features.IntegerArithmeticDomains = true
				}
			}
			if !features.NumericPrefix && current.Typ.Charset == 255 && fn.Func != nil &&
				strings.EqualFold(fn.Func.GetObjName(), "cast") {
				features.NumericPrefix = true
			}
			if !features.JSONComparisonParam && fn.Func != nil &&
				int32(fn.Func.Obj>>32) == internalJSONComparisonFunctionID {
				features.JSONComparisonParam = true
			}
			if !features.MixedJSONBooleanEquality && isMixedJSONBooleanEquality(fn) {
				features.MixedJSONBooleanEquality = true
			}
			formatNumericArguments, err := isNumericFormatFunction(fn)
			if err != nil {
				return err
			}
			if formatNumericArguments {
				features.FormatNumericArguments = true
			}
			if !features.TypedConversionFunctions && isTypedConversionFunction(fn) {
				features.TypedConversionFunctions = true
			}
			if fn.Func != nil && int32(fn.Func.Obj>>32) == convFunctionID && len(fn.Args) == 3 {
				for _, base := range fn.Args[1:] {
					// Only literal INT64 bases prove the pre-v65 constant-vector
					// contract. Unknown or not-yet-folded expressions fail closed.
					if base == nil || base.Typ.Id != 23 || base.GetLit() == nil {
						features.RowDependentConvBases = true
					}
				}
			}
			if !features.ASCIIInt32Result && isASCIIInt32Result(current) {
				features.ASCIIInt32Result = true
			}
			if !features.StringNumericResultContracts && isStringNumericResultContract(current) {
				features.StringNumericResultContracts = true
			}
			if !features.BoundedConditionalStringDomains && isBoundedConditionalStringDomain(fn) {
				features.BoundedConditionalStringDomains = true
			}
			if !features.TOBase64ResultContracts && isTOBase64ResultContract(current) {
				features.TOBase64ResultContracts = true
			}
			if !features.IPFunctionResultContracts && isIPFunctionResultContract(current) {
				features.IPFunctionResultContracts = true
			}
			if !features.ExpressionResultMetadataContracts && isExpressionResultMetadataContract(current) {
				features.ExpressionResultMetadataContracts = true
			}
			if !features.IPFunctionSemantics && fn.Func != nil {
				features.IPFunctionSemantics = isRemoteIPFunction(int32(fn.Func.Obj >> 32))
			}
			if !features.SpatialDistanceSemantics && fn.Func != nil {
				functionID := int32(fn.Func.Obj >> 32)
				overloadID := int32(fn.Func.Obj)
				switch functionID {
				case remoteFrechetDistanceFunctionID, remoteHausdorffDistanceFunctionID:
					// Overloads 0/1 are the historical planar identities. The
					// unit overloads 2/3 and the corrected two-argument
					// geodetic identities 4/5 are v90 contracts.
					features.SpatialDistanceSemantics = overloadID >= 2 && overloadID <= 5
				case remoteSpatialDistanceFunctionID:
					// ST_DISTANCE overloads 4/5 are the new length-unit forms.
					// Legacy two-argument and explicit-SRID forms retain their
					// historical wire contract.
					features.SpatialDistanceSemantics = overloadID == 4 || overloadID == 5
				}
			}
			return nil
		})
	}, func(owner any) {
		// The same owner walk sees lowered protobuf tracking metadata even
		// when there are no session-function expressions. Getter interfaces
		// avoid coupling plan to pipeline, which already imports plan.
		switch metadata := owner.(type) {
		case interface{ GetTrackOdkuResult() bool }:
			features.ODKUStatementResult = features.ODKUStatementResult || metadata.GetTrackOdkuResult()
		case interface{ GetOdkuResultTracking() bool }:
			features.ODKUStatementResult = features.ODKUStatementResult || metadata.GetOdkuResultTracking()
		case *DedupJoinCtx:
			features.ODKUStatementResult = features.ODKUStatementResult ||
				(metadata.OdkuOrdinalCol != nil && metadata.OdkuGeneratedCol != nil)
		}
	})
	return
}

// isASCIIInt32Result identifies the new physical result contract of ASCII.
// Older serialized plans use the same overload IDs with UINT8 results, so the
// result type must participate in the feature check; gating every ASCII call
// would unnecessarily block compatible legacy plans during a rolling upgrade.
func isASCIIInt32Result(expr *Expr) bool {
	if expr == nil || expr.Typ.Id != asciiInt32ResultTypeID {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	return int32(fn.Func.Obj>>32) == asciiFunctionID ||
		strings.EqualFold(fn.Func.GetObjName(), "ascii")
}

// isStringNumericResultContract identifies the new physical result contracts
// of the affected string numeric functions. Legacy serialized plans use the
// same overload IDs with their historical result wrappers, so the result type
// participates in the feature check just as it does for ASCII.
func isStringNumericResultContract(expr *Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	functionID := int32(fn.Func.Obj >> 32)
	name := strings.ToLower(fn.Func.GetObjName())
	switch functionID {
	case findInSetFunctionID, strCmpFunctionID:
		return expr.Typ.Id == stringNumericInt32ResultTypeID
	case lengthUTF8FunctionID, uncompressedLengthFunctionID:
		return expr.Typ.Id == stringNumericInt64ResultTypeID
	case crc32FunctionID:
		return expr.Typ.Id == stringNumericUint64ResultTypeID
	default:
		switch name {
		case "find_in_set", "findinset", "strcmp":
			return expr.Typ.Id == stringNumericInt32ResultTypeID
		case "char_length", "character_length", "length_utf8", "uncompressed_length":
			return expr.Typ.Id == stringNumericInt64ResultTypeID
		case "crc32":
			return expr.Typ.Id == stringNumericUint64ResultTypeID
		default:
			return false
		}
	}
}

// RequiresMORPCVersion64TypedConversion reports whether an owner contains a
// BIN/CONV expression whose serialized overload or physical argument contract
// is not executable with the pre-v64 function registry.
func RequiresMORPCVersion64TypedConversion(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.TypedConversionFunctions, err
}

// RequiresMORPCVersion65ASCIIResult reports whether an owner contains the
// signed INT physical result contract introduced for ASCII.
func RequiresMORPCVersion65ASCIIResult(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.ASCIIInt32Result, err
}

// isTypedConversionFunction identifies only the BIN/CONV forms changed by the
// typed-dispatch fix. Plain string BIN/CONV and integer BIN retain their old
// wire/execution contract and remain usable during a rolling upgrade.
func isTypedConversionFunction(function *Function) bool {
	if function == nil || function.Func == nil {
		return false
	}

	functionID := int32(function.Func.Obj >> 32)
	name := strings.ToLower(function.Func.GetObjName())
	firstType := int32(0)
	if len(function.Args) > 0 && function.Args[0] != nil {
		firstType = function.Args[0].Typ.Id
	}
	overloadID := int32(function.Func.Obj)

	switch {
	case functionID == convFunctionID || name == "conv":
		// CONV overloads 3..12 are the typed integer/float forms. The dynamic
		// overload is 13. BOOL/DECIMAL/temporal values use the historical
		// overload 0 but carry a fixed-width vector, so inspect the argument
		// type as well.
		return overloadID >= 3 || !isPlanMySQLStringType(firstType)
	case functionID == binFunctionID || name == "bin":
		// BIN overloads 8/9 are FLOAT32/FLOAT64 and now use MySQL's numeric
		// prefix representation. Overload 11 is the new dynamic fixed-width
		// path; overload 10 remains the string path.
		return overloadID == 8 || overloadID == 9 || overloadID >= 11 ||
			firstType == 30 || firstType == 31 // FLOAT32/FLOAT64
	default:
		return false
	}
}

// Stable execution IDs and type IDs are part of the wire contract. Keep this
// validation independent of container/types and function (which import plan).
func isSpecialIntegerConsumer(fn *Function, id, overload int32) (bool, error) {
	count, integerCount := 0, 0
	switch {
	case id == 262 && (overload == 2 || overload == 3): // FORMAT
		count = int(overload)
	case id == 202 && overload == 1: // MAKEDATE
		count, integerCount = 2, 2
	case id == 373 && overload >= 36 && overload <= 38: // MAKETIME
		count, integerCount = 3, 2
	default:
		return false, nil
	}
	if len(fn.Args) != count {
		return false, moerr.NewInvalidInputNoCtx("invalid special integer consumer arity")
	}
	for _, arg := range fn.Args {
		if arg == nil {
			return false, moerr.NewInvalidInputNoCtx("missing special integer consumer argument")
		}
	}
	for i := 0; i < integerCount; i++ {
		if fn.Args[i].Typ.Id != 23 {
			return false, moerr.NewInvalidInputNoCtx("special integer consumer requires INT64 operands")
		}
	}
	if id == 262 {
		if fn.Args[1].Typ.Id != 23 {
			return false, moerr.NewInvalidInputNoCtx("FORMAT precision requires INT64")
		}
		if !isPlanNumericType(fn.Args[0].Typ.Id) && !isPlanMySQLStringType(fn.Args[0].Typ.Id) {
			return false, moerr.NewInvalidInputNoCtx("invalid FORMAT number signature")
		}
		if count == 3 && !isPlanMySQLStringType(fn.Args[2].Typ.Id) {
			return false, moerr.NewInvalidInputNoCtx("invalid FORMAT locale signature")
		}
	}
	if id == 373 {
		second := int32(31) // FLOAT64
		if overload == 37 {
			second = 61
		} // VARCHAR
		if overload == 38 {
			second = 28
		} // UINT64
		if fn.Args[2].Typ.Id != second {
			return false, moerr.NewInvalidInputNoCtx("invalid MAKETIME seconds signature")
		}
	}
	return true, nil
}

// FORMAT reuses its historical VARCHAR overload IDs for the new typed numeric
// execution path. A pre-v59 receiver still interprets those vectors as
// Varlena and can panic while decoding the first argument, so this physical
// argument contract must be fenced at the remote pipeline boundary.
func isNumericFormatFunction(function *Function) (bool, error) {
	if function == nil || function.Func == nil || len(function.Args) < 2 {
		return false, nil
	}
	const formatFunctionID int32 = 262
	functionID := int32(function.Func.Obj >> 32)
	if functionID != formatFunctionID && !strings.EqualFold(function.Func.GetObjName(), "format") {
		return false, nil
	}
	if function.Args[0] == nil {
		return false, moerr.NewInvalidInputNoCtx("FORMAT is missing its first argument")
	}
	return isPlanNumericType(function.Args[0].Typ.Id), nil
}

// isPlanNumericType mirrors container/types.Type.IsNumeric without importing
// that package (container/types itself depends on pb/plan). The IDs are part
// of the plan wire contract and include BIT, integer, floating-point and
// decimal families.
func isPlanNumericType(id int32) bool {
	switch id {
	case 11, // BIT
		20, 21, 22, 23, // signed integers
		25, 26, 27, 28, // unsigned integers
		30, 31, // floating point
		73, 74, 75, 76, // bf16, float16, float8, float4
		32, 33, 34: // decimals
		return true
	default:
		return false
	}
}

func isMixedJSONBooleanEquality(function *Function) bool {
	if function == nil || function.Func == nil || len(function.Args) != 2 {
		return false
	}
	functionID := int32(function.Func.Obj >> 32)
	switch functionID {
	case equalFunctionID, notEqualFunctionID, nullSafeEqualFunctionID:
	default:
		return false
	}
	leftType := function.Args[0].Typ.Id
	rightType := function.Args[1].Typ.Id
	return leftType == planJSONTypeID && rightType == planBooleanTypeID ||
		leftType == planBooleanTypeID && rightType == planJSONTypeID
}

func (m *Expr) possibleRuntimeStringDomains() (uint8, bool, error) {
	if m == nil {
		return 0, false, nil
	}
	staticDomains := possibleStringDomainForStaticType(m.Typ)
	if lit := m.GetLit(); lit != nil {
		if err := m.validateStringLiteralForm(lit); err != nil {
			return 0, false, err
		}
		domains := staticDomains
		ownRequired := false
		switch lit.LiteralForm {
		case StringLiteralForm_STRING_LITERAL_TEXT:
			domains = possibleStringDomainText
			ownRequired = staticDomains == possibleStringDomainBinary
		case StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER,
			StringLiteralForm_STRING_LITERAL_HEX,
			StringLiteralForm_STRING_LITERAL_BIT:
			domains = possibleStringDomainBinary
			ownRequired = lit.LiteralForm == StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER &&
				staticDomains == possibleStringDomainText
		}
		_, childRequired, err := lit.Src.possibleRuntimeStringDomains()
		return domains, childRequired || ownRequired, err
	}

	fn := m.GetF()
	if fn == nil {
		required := false
		visit := func(expr *Expr) error {
			_, childRequired, err := expr.possibleRuntimeStringDomains()
			required = required || childRequired
			return err
		}
		if list := m.GetList(); list != nil {
			for _, item := range list.List {
				if err := visit(item); err != nil {
					return 0, false, err
				}
			}
		}
		if subquery := m.GetSub(); subquery != nil {
			if err := visit(subquery.Child); err != nil {
				return 0, false, err
			}
		}
		if window := m.GetW(); window != nil {
			if err := visit(window.WindowFunc); err != nil {
				return 0, false, err
			}
			for _, item := range window.PartitionBy {
				if err := visit(item); err != nil {
					return 0, false, err
				}
			}
			for _, order := range window.OrderBy {
				if order != nil {
					if err := visit(order.Expr); err != nil {
						return 0, false, err
					}
				}
			}
			if window.Frame != nil {
				if window.Frame.Start != nil {
					if err := visit(window.Frame.Start.Val); err != nil {
						return 0, false, err
					}
				}
				if window.Frame.End != nil {
					if err := visit(window.Frame.End.Val); err != nil {
						return 0, false, err
					}
				}
			}
		}
		return staticDomains, required, nil
	}
	required := false
	argDomains := make([]uint8, len(fn.Args))
	for i, arg := range fn.Args {
		domains, argRequired, err := arg.possibleRuntimeStringDomains()
		if err != nil {
			return 0, false, err
		}
		argDomains[i] = domains
		required = required || argRequired
	}
	name := ""
	functionID := int32(0)
	if fn.Func != nil {
		name = strings.ToLower(fn.Func.ObjName)
		functionID = int32(fn.Func.Obj >> 32)
	}
	if (name == "cast" || functionID == 21) &&
		len(argDomains) != 0 && fn.Func != nil && int32(fn.Func.Obj) == 0 {
		// The low 32 bits encode the overload. Overload zero is the binder's
		// implicit cast and is transparent to flow-control selected values.
		return argDomains[0], required, nil
	}

	selectedDomains := uint8(0)
	switch {
	case name == "if" || name == "iff" || functionID == 113:
		for i := 1; i < len(argDomains); i++ {
			selectedDomains |= argDomains[i]
		}
	case name == "case" || functionID == 71:
		for i := 1; i < len(argDomains); i += 2 {
			selectedDomains |= argDomains[i]
		}
		if len(argDomains)%2 == 1 {
			selectedDomains |= argDomains[len(argDomains)-1]
		}
	case name == "coalesce" || functionID == 74:
		for _, domains := range argDomains {
			selectedDomains |= domains
		}
	default:
		return staticDomains, required, nil
	}
	if selectedDomains != 0 && selectedDomains&^staticDomains != 0 {
		required = true
	}
	return selectedDomains, required, nil
}

func (m *Expr) walkStringLiterals(visitor func(*Expr, *Literal) error) error {
	if m == nil {
		return nil
	}
	if lit := m.GetLit(); lit != nil {
		if err := visitor(m, lit); err != nil {
			return err
		}
		return lit.Src.walkStringLiterals(visitor)
	}
	if fn := m.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if err := arg.walkStringLiterals(visitor); err != nil {
				return err
			}
		}
	}
	if list := m.GetList(); list != nil {
		for _, item := range list.List {
			if err := item.walkStringLiterals(visitor); err != nil {
				return err
			}
		}
	}
	if subquery := m.GetSub(); subquery != nil {
		if err := subquery.Child.walkStringLiterals(visitor); err != nil {
			return err
		}
	}
	if window := m.GetW(); window != nil {
		if err := window.WindowFunc.walkStringLiterals(visitor); err != nil {
			return err
		}
		for _, item := range window.PartitionBy {
			if err := item.walkStringLiterals(visitor); err != nil {
				return err
			}
		}
		for _, order := range window.OrderBy {
			if order != nil {
				if err := order.Expr.walkStringLiterals(visitor); err != nil {
					return err
				}
			}
		}
		if window.Frame != nil {
			if window.Frame.Start != nil {
				if err := window.Frame.Start.Val.walkStringLiterals(visitor); err != nil {
					return err
				}
			}
			if window.Frame.End != nil {
				return window.Frame.End.Val.walkStringLiterals(visitor)
			}
		}
	}
	return nil
}

func (p *Plan) ValidateStringLiteralForms() error {
	return validateStringLiteralFormsInOwner(p)
}

func ValidateStringLiteralFormsInOwner(owner any) error {
	return validateStringLiteralFormsInOwner(owner)
}

// VisitExprTree visits expr and every nested expression in deterministic order.
func VisitExprTree(expr *Expr, visitor func(*Expr) error) error {
	if expr == nil {
		return nil
	}
	// Most expression trees need only a small pending stack. Wider trees grow
	// the same slice without changing their traversal order.
	var local [16]*Expr
	pending := append(local[:0], expr)
	for len(pending) > 0 {
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if current == nil {
			continue
		}
		if err := visitor(current); err != nil {
			return err
		}
		// Push in reverse visitation order; dependent operands are part of the
		// caller expression while the program root belongs to the query graph.
		if d := current.GetDependent(); d != nil {
			pending = append(pending, d.Comparison)
			for i := len(d.Lhs) - 1; i >= 0; i-- {
				pending = append(pending, d.Lhs[i])
			}
			for i := len(d.Inputs) - 1; i >= 0; i-- {
				pending = append(pending, d.Inputs[i])
			}
		}
		if w := current.GetW(); w != nil {
			if w.Frame != nil {
				if w.Frame.End != nil {
					pending = append(pending, w.Frame.End.Val)
				}
				if w.Frame.Start != nil {
					pending = append(pending, w.Frame.Start.Val)
				}
			}
			for i := len(w.OrderBy) - 1; i >= 0; i-- {
				if w.OrderBy[i] != nil {
					pending = append(pending, w.OrderBy[i].Expr)
				}
			}
			for i := len(w.PartitionBy) - 1; i >= 0; i-- {
				pending = append(pending, w.PartitionBy[i])
			}
			pending = append(pending, w.WindowFunc)
		}
		if sub := current.GetSub(); sub != nil {
			pending = append(pending, sub.Child)
		}
		if list := current.GetList(); list != nil {
			for i := len(list.List) - 1; i >= 0; i-- {
				pending = append(pending, list.List[i])
			}
		}
		if fn := current.GetF(); fn != nil {
			cfg := fn.AggConfig.ConfigExprs()
			for i := len(cfg) - 1; i >= 0; i-- {
				pending = append(pending, *cfg[i])
			}
			for i := len(fn.Args) - 1; i >= 0; i-- {
				pending = append(pending, fn.Args[i])
			}
		}
		if lit := current.GetLit(); lit != nil {
			pending = append(pending, lit.Src)
		}
	}
	return nil
}

// VisitExpressionsInOwner visits each expression root contained in an owner.
func VisitExpressionsInOwner(owner any, visitor func(*Expr) error) error {
	return walkExpressionsInOwner(owner, visitor)
}

// validateStringLiteralFormsInOwner validates every expression nested in a
// decoded plan without coupling this boundary check to every plan node shape.
func validateStringLiteralFormsInOwner(owner any) error {
	return walkExpressionsInOwner(owner, func(expr *Expr) error {
		return expr.ValidateStringLiteralForms()
	})
}

func walkExpressionsInOwner(owner any, visitor func(*Expr) error, metadataVisitors ...func(any)) error {
	seen := make(map[uintptr]struct{})
	var walk func(reflect.Value) error
	walk = func(value reflect.Value) error {
		if !value.IsValid() {
			return nil
		}
		if value.Kind() == reflect.Interface {
			if value.IsNil() {
				return nil
			}
			return walk(value.Elem())
		}
		if value.Kind() == reflect.Pointer {
			if value.IsNil() {
				return nil
			}
			if expr, ok := value.Interface().(*Expr); ok {
				return visitor(expr)
			}
			pointer := value.Pointer()
			if _, ok := seen[pointer]; ok {
				return nil
			}
			seen[pointer] = struct{}{}
			for _, observe := range metadataVisitors {
				observe(value.Interface())
			}
			return walk(value.Elem())
		}
		switch value.Kind() {
		case reflect.Struct:
			// For tiny structs (notably oneof wrappers), inspecting the
			// fields directly costs less than a shared cache lookup.
			if n := value.NumField(); n <= 2 {
				for i := range n {
					child := value.Field(i)
					if !child.CanInterface() {
						continue
					}
					if err := walk(child); err != nil {
						return err
					}
				}
				return nil
			}
			for _, field := range expressionOwnerFields(value.Type()) {
				if err := walk(value.Field(field)); err != nil {
					return err
				}
			}
		case reflect.Slice, reflect.Array:
			if !expressionOwnerContainer(value.Type().Elem().Kind()) {
				return nil
			}
			for item := 0; item < value.Len(); item++ {
				if err := walk(value.Index(item)); err != nil {
					return err
				}
			}
		case reflect.Map:
			if !expressionOwnerContainer(value.Type().Elem().Kind()) {
				return nil
			}
			iterator := value.MapRange()
			for iterator.Next() {
				if err := walk(iterator.Value()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return walk(reflect.ValueOf(owner))
}

// Cache only the exported field indices, never values from a particular plan.
// Every pointer can supply metadata even if it contains no expressions.
var expressionOwnerFieldCache sync.Map // reflect.Type -> []int

func expressionOwnerFields(t reflect.Type) []int {
	if cached, ok := expressionOwnerFieldCache.Load(t); ok {
		return cached.([]int)
	}
	var fields []int
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		switch f.Type.Kind() {
		case reflect.Interface, reflect.Pointer:
		case reflect.Struct:
			// Only inline structs recurse. Recursive owner types must cross
			// a pointer or a container and are handled by the value walk.
			if len(expressionOwnerFields(f.Type)) == 0 {
				continue
			}
		case reflect.Slice, reflect.Array, reflect.Map:
			if !expressionOwnerContainer(f.Type.Elem().Kind()) {
				continue
			}
		default:
			continue
		}
		fields = append(fields, i)
	}
	expressionOwnerFieldCache.Store(t, fields)
	return fields
}

// Scalar payloads cannot contain an expression root, irrespective of their
// size. Interfaces and every container kind remain open to new owner shapes.
func expressionOwnerContainer(kind reflect.Kind) bool {
	switch kind {
	case reflect.Interface, reflect.Pointer, reflect.Struct, reflect.Slice, reflect.Array, reflect.Map:
		return true
	default:
		return false
	}
}

// RequiresMORPCVersion129JSONStringConsumerOverload detects the distinct JSON-aware
// ELT identity and the independent opaque producer/rendering contract.
// CONCAT and CONCAT_WS keep overload 0 but require corrected visible text.
func RequiresMORPCVersion129JSONStringConsumerOverload(owner any) (bool, error) {
	features, err := RequiredRemoteExpressionFeatures(owner)
	return features.JSONStringConsumerOverload || features.JSONOpaqueTextContracts, err
}

const (
	remoteJSONStringConsumerELTFunctionID int32  = 384
	remoteJSONStringGroupConcatFunctionID int32  = 185
	remoteAggregateDistinctFlag           uint64 = 1 << 63
)

func isRemoteJSONStringConsumerOverload(functionID, overloadID int32) bool {
	if overloadID != 1 {
		return false
	}
	switch functionID {
	case remoteJSONStringConsumerELTFunctionID:
		return true
	default:
		return false
	}
}

// IsJSONMinMaxAggregate identifies the unchanged MIN/MAX overload zero with a
// physical JSON argument. DISTINCT sets the high bit of the aggregate identity.
// Lowered pipelines retain Op and arguments but no outer function expression.
func IsJSONMinMaxAggregate(op int64, args []*Expr) bool {
	op = int64(uint64(op) & ^(uint64(1) << 63))
	return (op == int64(139)<<32 || op == int64(137)<<32) &&
		len(args) > 0 && args[0] != nil && args[0].Typ.Id == planJSONTypeID
}

// isJSONOpaqueTextContract fences operations that create subtype-preserving
// opaque JSON or render its MySQL line-wrapped visible text. Stored JSON can
// contain an opaque value at any nesting depth, without a CAST in this plan.
func isJSONOpaqueTextContract(expr *Expr, fn *Function, id int32) bool {
	stringType := func(id int32) bool {
		switch id {
		case 60, 61, 64, 65, 70, 71, 72:
			return true
		}
		return false
	}
	// GROUP_CONCAT and its LISTAGG alias carry JSON arguments in the serialized
	// aggregate descriptor. Older finalizers render stored opaque JSON
	// differently, including at the truncation boundary.
	if fn != nil && fn.Func != nil &&
		int32((uint64(fn.Func.Obj)&^remoteAggregateDistinctFlag)>>32) == remoteJSONStringGroupConcatFunctionID {
		for _, arg := range fn.Args {
			if arg != nil && arg.Typ.Id == planJSONTypeID {
				return true
			}
		}
	}
	switch id {
	case 21, mediumIntStrictCastFunctionID, mediumIntAssignmentCastFunctionID, mediumIntIgnoreCastFunctionID:
		if len(fn.Args) == 0 || fn.Args[0] == nil {
			return false
		}
		source := fn.Args[0].Typ.Id
		// A marker itself can be provisionally TEXT before binary binding.
		// A deterministic numeric or explicit text conversion around a marker
		// owns its result type; do not rescan its subtree or infer uncertainty.
		parameterSource := fn.Args[0].GetP() != nil
		if expr.Typ.Id == planJSONTypeID {
			return parameterSource || source == 0 || source == 64 || source == 65 || source == 70
		}
		return source == planJSONTypeID && stringType(expr.Typ.Id)
	case 326: // Python UDF transports JSON as its visible text, regardless of return type.
		for _, arg := range fn.Args {
			if arg != nil && arg.Typ.Id == planJSONTypeID {
				return true
			}
		}
		return false
	case 366: // JSON_OBJECT renders typed keys; values retain their binary JSON.
		for i := 0; i < len(fn.Args); i += 2 {
			if arg := fn.Args[i]; arg != nil {
				switch arg.Typ.Id {
				case planJSONTypeID:
					return true
				}
			}
		}
		return false
	case 16, 76, 253, 256, 257, 459, 460, 461, 462: // JSON text renderers and schema validators
		for _, arg := range fn.Args {
			if arg != nil && arg.Typ.Id == planJSONTypeID {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// TemporalResultContractFeatures classifies one expression before folding.
// Native TIME inputs keep their released physical result contract.
func TemporalResultContractFeatures(expr *Expr) (timestampDatetime, dynamicTime bool) {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false, false
	}
	id, overload := int32(fn.Func.Obj>>32), int32(fn.Func.Obj)
	return id == 250 && overload >= 6 && overload <= 10,
		(id == 41 || id == 378) && expr.Typ.Id == planTimeTypeID &&
			len(fn.Args) == 2 && fn.Args[0] != nil && fn.Args[0].Typ.Id != planTimeTypeID
}

// Stable storage and registry identities avoid a dependency cycle with the
// function package. INT128/UINT128 and BIT/YEAR/ENUM are not this domain.
func isMixedJSONNumericComparison(fn *Function) bool {
	if fn == nil || fn.Func == nil || len(fn.Args) != 2 || fn.Args[0] == nil || fn.Args[1] == nil {
		return false
	}
	id := int32(fn.Func.Obj >> 32)
	if !(id >= 0 && id <= 5 || id == nullSafeEqualFunctionID) {
		return false
	}
	left, right := fn.Args[0].Typ.Id, fn.Args[1].Typ.Id
	if left == planJSONTypeID {
		left, right = right, left
	}
	return right == planJSONTypeID && ((left >= 20 && left <= 23) || (left >= 25 && left <= 28) || (left >= 30 && left <= 34))
}

// isFloatConversionContract follows stable execution IDs across binding and
// assignment overloads; printed names and syntax aliases are irrelevant.
func isFloatConversionContract(expr *Expr, id int32) bool {
	if id == 585 { // JSON_AGG_TO_DOUBLE shares MySQL text-to-float parsing.
		return true
	}
	if id != 21 && id != 541 && id != 554 && id != 555 && id != 113 {
		return false
	}
	fn := expr.GetF()
	if len(fn.Args) == 0 || fn.Args[0] == nil {
		return false
	}
	source, target := fn.Args[0].Typ.Id, expr.Typ.Id
	floatSource := source == 30 || source == 31
	floatTarget := target == 30 || target == 31
	if floatTarget || id == 113 {
		if lit := fn.Args[0].GetLit(); lit != nil && (lit.IsBin || lit.LiteralForm == StringLiteralForm_STRING_LITERAL_HEX || lit.LiteralForm == StringLiteralForm_STRING_LITERAL_BIT) {
			return false // raw binary payloads retain the released conversion
		}
	}
	// IF/IFF keeps its string condition; both vector and dependent execution
	// call the float parser directly instead of inserting a CAST node.
	if id == 113 {
		return isPlanStringType(source)
	}
	return (floatTarget && isPlanStringType(source)) ||
		((target == 32 || target == 33) && (floatSource || source == planJSONTypeID))
}

// GuardedLiteralCaseOverload is the internal CASE overload emitted for SQL UDF argument guards.
const GuardedLiteralCaseOverload int32 = 1

// IsGuardedLiteralCase identifies the internal, single-result CASE used to
// evaluate omitted SQL UDF arguments while retaining the body's provenance.
func IsGuardedLiteralCase(fn *Function) bool {
	return fn != nil && fn.Func != nil && int32(fn.Func.Obj>>32) == caseFunctionID &&
		int32(fn.Func.Obj) == GuardedLiteralCaseOverload && len(fn.Args) == 2
}

// GuardedValueSource returns the source value under any internal UDF argument
// guards. Other value selectors and casts remain computed expressions.
// Callers that replace a value must retain the guards' evaluation.
func GuardedValueSource(expr *Expr) *Expr {
	for expr != nil && IsGuardedLiteralCase(expr.GetF()) {
		expr = expr.GetF().Args[1]
	}
	return expr
}

// NumericLiteralSource returns the literal behind a transparent UDF guard.
func NumericLiteralSource(expr *Expr) *Literal {
	return GuardedValueSource(expr).GetLit()
}
