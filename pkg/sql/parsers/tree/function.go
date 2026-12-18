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

package tree

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
)

func init() {
	reuse.CreatePool[DropFunction](
		func() *DropFunction { return &DropFunction{} },
		func(d *DropFunction) { d.reset() },
		reuse.DefaultOptions[DropFunction](), //.
	) //WithEnableChecker()

	reuse.CreatePool[FunctionArgDecl](
		func() *FunctionArgDecl { return &FunctionArgDecl{} },
		func(f *FunctionArgDecl) { f.reset() },
		reuse.DefaultOptions[FunctionArgDecl](), //.
	) //WithEnableChecker()

	reuse.CreatePool[ReturnType](
		func() *ReturnType { return &ReturnType{} },
		func(r *ReturnType) { r.reset() },
		reuse.DefaultOptions[ReturnType](), //.
	) //WithEnableChecker()

	reuse.CreatePool[FunctionName](
		func() *FunctionName { return &FunctionName{} },
		func(f *FunctionName) { f.reset() },
		reuse.DefaultOptions[FunctionName](), //.
	) //WithEnableChecker()

	reuse.CreatePool[CreateFunction](
		func() *CreateFunction { return &CreateFunction{} },
		func(c *CreateFunction) { c.reset() },
		reuse.DefaultOptions[CreateFunction](), //.
	) //WithEnableChecker()

}

type FunctionArg interface {
	NodeFormatter
	Expr
	GetName(ctx *FmtCtx) string
	// Deprecated: use plan.GetFunctionArgTypeStrFromAst instead
	GetType(ctx *FmtCtx) string
}

type FunctionArgImpl struct {
	FunctionArg
}

// container holding list of arguments in udf
type FunctionArgs []FunctionArg

type FunctionArgDecl struct {
	FunctionArgImpl
	Name       *UnresolvedName
	Type       ResolvableTypeReference
	DefaultVal Expr
}

func (node *FunctionArgDecl) Format(ctx *FmtCtx) {
	if node.Name != nil {
		node.Name.Format(ctx)
		ctx.WriteByte(' ')
	}
	node.Type.(*T).InternalType.Format(ctx)
	if node.DefaultVal != nil {
		ctx.WriteString(" default ")
		ctx.PrintExpr(node, node.DefaultVal, true)
	}
}

func (node *FunctionArgDecl) GetName(ctx *FmtCtx) string {
	if node.Name == nil {
		return ""
	}
	node.Name.Format(ctx)
	return ctx.String()
}

func (node *FunctionArgDecl) GetType(ctx *FmtCtx) string {
	node.Type.(*T).InternalType.Format(ctx)
	return ctx.String()
}

func (node FunctionArgDecl) TypeName() string { return "tree.FunctionArgDecl" }

func (node *FunctionArgDecl) reset() {
	// if node.Name != nil {
	// node.Name.Free()
	// }
	*node = FunctionArgDecl{}
}

func (node *FunctionArgDecl) Free() {
	reuse.Free[FunctionArgDecl](node, nil)
}

// ReturnType is a function's declared result: one value; with
// RETURNS (t1, ..., tN), N values per call (either every value has a name or
// none has); or, for RETURNS TABLE, the named output columns, in order.
// Values is empty for a table function, Columns for any other.
type ReturnType struct {
	Values  []ReturnValue
	Columns []*ReturnColumn
}

// ReturnValue is one value of a scalar ReturnType. Name is empty when
// unnamed.
type ReturnValue struct {
	Name Identifier
	Type ResolvableTypeReference
}

// ReturnColumn is one output column of RETURNS TABLE.
type ReturnColumn struct {
	Name Identifier
	Type ResolvableTypeReference
}

// SingleType is the type of a single-value return, nil for RETURNS TABLE.
func (node *ReturnType) SingleType() ResolvableTypeReference {
	if len(node.Values) == 0 {
		return nil
	}
	return node.Values[0].Type
}

// Multi reports whether the function returns several values per call.
func (node *ReturnType) Multi() bool {
	return len(node.Values) > 1
}

// validColumns checks that the columns of RETURNS TABLE have distinct names.
func (node *ReturnType) validColumns() error {
	seen := make(map[string]struct{}, len(node.Columns))
	for _, col := range node.Columns {
		name := strings.ToLower(string(col.Name))
		if _, dup := seen[name]; dup {
			return moerr.NewInvalidInputNoCtxf("duplicate column name '%s' in RETURNS TABLE", col.Name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

// IsTable reports whether the function is declared RETURNS TABLE.
func (node *ReturnType) IsTable() bool {
	return node != nil && len(node.Columns) != 0
}

func (node *ReturnType) Format(ctx *FmtCtx) {
	if node.IsTable() {
		ctx.WriteString("table (")
		for i, col := range node.Columns {
			if i != 0 {
				ctx.WriteString(", ")
			}
			col.Name.Format(ctx)
			ctx.WriteByte(' ')
			col.Type.(*T).InternalType.Format(ctx)
		}
		ctx.WriteByte(')')
		return
	}
	if !node.Multi() {
		node.Values[0].Type.(*T).InternalType.Format(ctx)
		return
	}
	ctx.WriteByte('(')
	for i, v := range node.Values {
		if i > 0 {
			ctx.WriteString(", ")
		}
		if v.Name != "" {
			ctx.WriteIdentifier(v.Name)
			ctx.WriteByte(' ')
		}
		v.Type.(*T).InternalType.Format(ctx)
	}
	ctx.WriteByte(')')
}

func (node ReturnType) TypeName() string { return "tree.ReturnType" }

func (node *ReturnType) reset() {
	*node = ReturnType{}
}

func (node *ReturnType) Free() {
	reuse.Free[ReturnType](node, nil)
}

type FunctionName struct {
	Name objName
}

func (node *FunctionName) Format(ctx *FmtCtx) {
	if node.Name.ExplicitCatalog {
		ctx.WriteString(string(node.Name.CatalogName))
		ctx.WriteByte('.')
	}
	if node.Name.ExplicitSchema {
		ctx.WriteString(string(node.Name.SchemaName))
		ctx.WriteByte('.')
	}
	ctx.WriteString(string(node.Name.ObjectName))
}

func (node *FunctionName) HasNoNameQualifier() bool {
	return !node.Name.ExplicitCatalog && !node.Name.ExplicitSchema
}

func (node FunctionName) TypeName() string { return "tree.FunctionName" }

func (node *FunctionName) reset() {
	*node = FunctionName{}
}

func (node *FunctionName) Free() {
	reuse.Free[FunctionName](node, nil)
}

type FunctionLanguage string

const (
	SQL      FunctionLanguage = "sql"
	PYTHON   FunctionLanguage = "python"
	STARLARK FunctionLanguage = "starlark"
	JQ       FunctionLanguage = "jq"
	// C is C source the CN compiles; LIB a function of a shared library.
	C   FunctionLanguage = "c"
	LIB FunctionLanguage = "lib"
)

type CreateFunction struct {
	statementImpl
	Replace    bool
	Name       *FunctionName
	Args       FunctionArgs
	ReturnType *ReturnType
	Language   string
	Import     bool
	Body       string
	Handler    string
	// Mode (Python, Starlark, jq) and NullPolicy (Python) are routine
	// options. Empty values mean that the language default applies; the
	// frontend persists the resolved values in the routine body so execution
	// never has to infer them later.
	Mode       string
	NullPolicy string
	// Aggregate makes the statement CREATE AGGREGATE: Args are its inputs
	// and the options name its functions. ReturnType, Language and Body are
	// unset.
	Aggregate *AggregateOptions
	// Callbacks makes the statement a callback table function: RETURNS
	// TABLE followed by the functions the engine drives. Language, Body and
	// Handler are unset.
	Callbacks *TableCallbacks
}

// TableCallbacks are the options of a callback table function,
// CREATE FUNCTION f(...) RETURNS TABLE (...) (STYPE = ..., INITFUNC = ...,
// NEXTFUNC = ...).
type TableCallbacks struct {
	// SType is the state's types, nil for the argument types; Multi says it
	// was a parenthesized list.
	SType    []ResolvableTypeReference
	Multi    bool
	InitFunc *AggregateFuncRef
	NextFunc *AggregateFuncRef
}

// Merge adds the options of o, failing when one is given twice.
func (node *TableCallbacks) Merge(o *TableCallbacks) error {
	dup := func(name string) error {
		return moerr.NewInvalidInputNoCtxf("table function option %s given twice", name)
	}
	for _, r := range []struct {
		name string
		dst  **AggregateFuncRef
		src  *AggregateFuncRef
	}{
		{"INITFUNC", &node.InitFunc, o.InitFunc},
		{"NEXTFUNC", &node.NextFunc, o.NextFunc},
	} {
		if r.src == nil {
			continue
		}
		if *r.dst != nil {
			return dup(r.name)
		}
		*r.dst = r.src
	}
	if o.SType != nil {
		if node.SType != nil {
			return dup("STYPE")
		}
		node.SType, node.Multi = o.SType, o.Multi
	}
	return nil
}

func (node *TableCallbacks) Format(ctx *FmtCtx) {
	ctx.WriteByte('(')
	if node.SType != nil {
		ctx.WriteString("stype = ")
		formatAggregateList(ctx, node.Multi, len(node.SType), func(i int) {
			node.SType[i].(*T).InternalType.Format(ctx)
		})
		ctx.WriteString(", ")
	}
	if node.InitFunc != nil {
		ctx.WriteString("initfunc = ")
		node.InitFunc.Format(ctx)
		ctx.WriteString(", ")
	}
	ctx.WriteString("nextfunc = ")
	node.NextFunc.Format(ctx)
	ctx.WriteByte(')')
}

// AggregateFuncRef names a function a user-defined aggregate calls: a name,
// bare or qualified (db.name, always a UDF), or a string literal ('+',
// 'greatest'), matched case-insensitively.
type AggregateFuncRef struct {
	// Name is the name, when it was not a string.
	Name *FunctionName
	// Quoted is the string, when Name is nil.
	Quoted string
}

func (node *AggregateFuncRef) Format(ctx *FmtCtx) {
	if node.Name != nil {
		node.Name.Format(ctx)
		return
	}
	ctx.WriteByte('\'')
	ctx.WriteString(strings.ReplaceAll(node.Quoted, "'", "''"))
	ctx.WriteByte('\'')
}

// AggregateOptions are the options of CREATE AGGREGATE.
type AggregateOptions struct {
	SFunc       *AggregateFuncRef
	CombineFunc *AggregateFuncRef
	FinalFunc   *AggregateFuncRef
	// SType is the state's types; Multi says it was a parenthesized list.
	SType []ResolvableTypeReference
	Multi bool
	// InitCond is the initial state, literals; nil when absent.
	InitCond []Expr
	// Moving holds the moving-aggregate options (MSFUNC, MINVFUNC, MSTYPE,
	// MFINALFUNC, MINITCOND) as SFunc, InvFunc, SType, FinalFunc and
	// InitCond; nil when none is given.
	Moving *AggregateOptions
	// InvFunc is MINVFUNC, of Moving.
	InvFunc *AggregateFuncRef
}

// Merge adds the options of o, failing when one is given twice.
func (node *AggregateOptions) Merge(o *AggregateOptions) error {
	return node.merge(o, "")
}

// merge is Merge of options whose names take prefix ("M" for Moving's).
func (node *AggregateOptions) merge(o *AggregateOptions, prefix string) error {
	dup := func(name string) error {
		return moerr.NewInvalidInputNoCtxf("aggregate option %s%s given twice", prefix, name)
	}
	for _, r := range []struct {
		name string
		dst  **AggregateFuncRef
		src  *AggregateFuncRef
	}{
		{"SFUNC", &node.SFunc, o.SFunc},
		{"COMBINEFUNC", &node.CombineFunc, o.CombineFunc},
		{"FINALFUNC", &node.FinalFunc, o.FinalFunc},
		{"INVFUNC", &node.InvFunc, o.InvFunc},
	} {
		if r.src == nil {
			continue
		}
		if *r.dst != nil {
			return dup(r.name)
		}
		*r.dst = r.src
	}
	if o.SType != nil {
		if node.SType != nil {
			return dup("STYPE")
		}
		node.SType, node.Multi = o.SType, o.Multi
	}
	if o.InitCond != nil {
		if node.InitCond != nil {
			return dup("INITCOND")
		}
		node.InitCond = o.InitCond
	}
	if o.Moving != nil {
		if node.Moving == nil {
			node.Moving = &AggregateOptions{}
		}
		return node.Moving.merge(o.Moving, "M")
	}
	return nil
}

func (node *AggregateOptions) Format(ctx *FmtCtx) {
	ctx.WriteString("(sfunc = ")
	node.SFunc.Format(ctx)
	ctx.WriteString(", stype = ")
	formatAggregateList(ctx, node.Multi, len(node.SType), func(i int) {
		node.SType[i].(*T).InternalType.Format(ctx)
	})
	if node.CombineFunc != nil {
		ctx.WriteString(", combinefunc = ")
		node.CombineFunc.Format(ctx)
	}
	if node.FinalFunc != nil {
		ctx.WriteString(", finalfunc = ")
		node.FinalFunc.Format(ctx)
	}
	if node.InitCond != nil {
		ctx.WriteString(", initcond = ")
		node.formatInitCond(ctx)
	}
	if m := node.Moving; m != nil {
		ctx.WriteString(", msfunc = ")
		m.SFunc.Format(ctx)
		ctx.WriteString(", minvfunc = ")
		m.InvFunc.Format(ctx)
		ctx.WriteString(", mstype = ")
		formatAggregateList(ctx, m.Multi, len(m.SType), func(i int) {
			m.SType[i].(*T).InternalType.Format(ctx)
		})
		if m.FinalFunc != nil {
			ctx.WriteString(", mfinalfunc = ")
			m.FinalFunc.Format(ctx)
		}
		if m.InitCond != nil {
			ctx.WriteString(", minitcond = ")
			m.formatInitCond(ctx)
		}
	}
	ctx.WriteByte(')')
}

func (node *AggregateOptions) formatInitCond(ctx *FmtCtx) {
	formatAggregateList(ctx, len(node.InitCond) != 1 || node.Multi, len(node.InitCond), func(i int) {
		text, _ := node.InitCondText(i)
		ctx.WriteString(text)
	})
}

// valid checks the options whose names take prefix ("M" for Moving's).
func (node *AggregateOptions) valid(prefix string) error {
	if node.SFunc == nil {
		return moerr.NewInvalidInputNoCtxf("CREATE AGGREGATE needs %sSFUNC", prefix)
	}
	if len(node.SType) == 0 {
		return moerr.NewInvalidInputNoCtxf("CREATE AGGREGATE needs %sSTYPE", prefix)
	}
	if node.InitCond != nil && len(node.InitCond) != len(node.SType) {
		return moerr.NewInvalidInputNoCtxf("%sINITCOND has %d values, %sSTYPE has %d",
			prefix, len(node.InitCond), prefix, len(node.SType))
	}
	for _, e := range node.InitCond {
		if u, ok := e.(*UnaryExpr); ok && u.Op == UNARY_MINUS {
			e = u.Expr
		}
		if _, ok := e.(*NumVal); !ok {
			return moerr.NewInvalidInputNoCtxf("%sINITCOND takes literals", prefix)
		}
	}
	return nil
}

// InitCondText is the SQL text of INITCOND value i; null is true when it is
// NULL.
func (node *AggregateOptions) InitCondText(i int) (text string, null bool) {
	e := node.InitCond[i]
	minus := ""
	if u, ok := e.(*UnaryExpr); ok && u.Op == UNARY_MINUS {
		minus, e = "-", u.Expr
	}
	num, ok := e.(*NumVal)
	if !ok {
		// Valid refuses anything but a literal.
		return "null", true
	}
	switch num.ValType {
	case P_null:
		return "null", true
	case P_char:
		quoted := strings.NewReplacer(`\`, `\\`, "'", "''").Replace(num.String())
		return minus + "'" + quoted + "'", false
	}
	return minus + num.String(), false
}

func formatAggregateList(ctx *FmtCtx, paren bool, n int, item func(int)) {
	if paren {
		ctx.WriteByte('(')
	}
	for i := 0; i < n; i++ {
		if i != 0 {
			ctx.WriteString(", ")
		}
		item(i)
	}
	if paren {
		ctx.WriteByte(')')
	}
}

// NewCreateAggregate makes CREATE [OR REPLACE] AGGREGATE name (args) (opts).
func NewCreateAggregate(replace bool, name *FunctionName, args FunctionArgs, opts *AggregateOptions) *CreateFunction {
	node := reuse.Alloc[CreateFunction](nil)
	node.Replace = replace
	node.Name = name
	node.Args = args
	node.Aggregate = opts
	return node
}

type PythonFunctionOptions struct {
	Mode       string
	NullPolicy string
}

func NewCreateFunction(replace bool, name *FunctionName, args FunctionArgs, returnType *ReturnType, lang string, import_ bool, body string, handler string) *CreateFunction {
	createFunction := reuse.Alloc[CreateFunction](nil)
	createFunction.Replace = replace
	createFunction.Name = name
	createFunction.Args = args
	createFunction.ReturnType = returnType
	createFunction.Language = lang
	createFunction.Import = import_
	createFunction.Body = body
	createFunction.Handler = handler
	return createFunction
}

func (node *CreateFunction) Valid() error {
	if node.Aggregate != nil {
		if err := node.Aggregate.valid(""); err != nil {
			return err
		}
		if m := node.Aggregate.Moving; m != nil {
			if m.InvFunc == nil {
				return moerr.NewInvalidInputNoCtx("CREATE AGGREGATE needs MINVFUNC with MSFUNC")
			}
			return m.valid("M")
		}
		return nil
	}
	if node.Callbacks != nil {
		if !node.ReturnType.IsTable() {
			return moerr.NewInvalidInputNoCtx("table function options need RETURNS TABLE")
		}
		if node.Callbacks.NextFunc == nil {
			return moerr.NewInvalidInputNoCtx("a callback table function needs NEXTFUNC")
		}
		return node.ReturnType.validColumns()
	}
	node.Language = strings.ToLower(node.Language)
	if node.ReturnType.IsTable() {
		if node.Language != string(SQL) {
			return moerr.NewNotSupportedNoCtxf("RETURNS TABLE with LANGUAGE %s", node.Language)
		}
		if err := node.ReturnType.validColumns(); err != nil {
			return err
		}
	}
	switch node.Language {
	case string(SQL):
		if node.Import {
			return moerr.NewInvalidInputNoCtx("import")
		}
		if node.Mode != "" || node.NullPolicy != "" {
			return moerr.NewInvalidInputNoCtx("Python function options require LANGUAGE PYTHON")
		}
		return nil
	case string(STARLARK):
		if node.Import {
			return moerr.NewInvalidInputNoCtx("Starlark functions take an inline body; IMPORT is not supported")
		}
		if err := node.validNullPolicy("Starlark"); err != nil {
			return err
		}
		return node.validScriptMode("Starlark")
	case string(JQ):
		if node.Import {
			return moerr.NewInvalidInputNoCtx("jq functions take an inline body; IMPORT is not supported")
		}
		if node.Handler != "" {
			return moerr.NewInvalidInputNoCtx("jq functions take no HANDLER")
		}
		if err := node.validNullPolicy("jq"); err != nil {
			return err
		}
		return node.validScriptMode("jq")
	case string(C), string(LIB):
		label := "C"
		if node.Language == string(LIB) {
			label = "LIB"
		}
		if node.Import {
			return moerr.NewInvalidInputNoCtxf("LANGUAGE %s functions take AS, not IMPORT", label)
		}
		if node.Handler == "" {
			return moerr.NewInvalidInputNoCtxf("LANGUAGE %s functions need a HANDLER", label)
		}
		if err := node.validNullPolicy(label); err != nil {
			return err
		}
		return node.validScriptMode(label)
	case string(PYTHON):
		if node.Import {
			return moerr.NewNotSupportedNoCtx("Python artifact import requires the immutable artifact catalog")
		}
		if node.Mode != "" {
			node.Mode = strings.ToUpper(node.Mode)
			if node.Mode != "SCALAR" && node.Mode != "VECTOR" {
				return moerr.NewInvalidArgNoCtx("Python function mode", node.Mode)
			}
		}
		return node.validNullPolicy("Python")
	default:
		return moerr.NewInvalidArgNoCtx("function language", node.Language)
	}
}

// validNullPolicy checks the NULL policy: CALLED ON NULL INPUT, the
// default, or RETURNS NULL ON NULL INPUT.
func (node *CreateFunction) validNullPolicy(label string) error {
	if node.NullPolicy == "" {
		return nil
	}
	node.NullPolicy = strings.ToUpper(node.NullPolicy)
	if node.NullPolicy != "CALLED_ON_NULL_INPUT" && node.NullPolicy != "RETURNS_NULL_ON_NULL_INPUT" {
		return moerr.NewInvalidArgNoCtx(label+" function NULL policy", node.NullPolicy)
	}
	return nil
}

// validScriptMode checks the MODE of a Starlark, jq, C or LIB function: SCALAR (the
// handler is called per row) or VECTOR (once per batch).
func (node *CreateFunction) validScriptMode(label string) error {
	if node.Mode == "" {
		return nil
	}
	node.Mode = strings.ToUpper(node.Mode)
	if node.Mode != "SCALAR" && node.Mode != "VECTOR" {
		return moerr.NewInvalidArgNoCtx(label+" function mode", node.Mode)
	}
	return nil
}

func (node *CreateFunction) Format(ctx *FmtCtx) {
	ctx.WriteString("create ")
	if node.Replace {
		ctx.WriteString("or replace ")
	}
	if node.Aggregate != nil {
		ctx.WriteString("aggregate ")
	} else {
		ctx.WriteString("function ")
	}

	// func_name (args)
	node.Name.Format(ctx)
	ctx.WriteString(" (")
	for i, def := range node.Args {
		if i != 0 {
			ctx.WriteString(",")
			ctx.WriteByte(' ')
		}
		def.Format(ctx)
	}
	ctx.WriteString(")")
	if node.Aggregate != nil {
		ctx.WriteByte(' ')
		node.Aggregate.Format(ctx)
		return
	}

	// returns type
	ctx.WriteString(" returns ")
	node.ReturnType.Format(ctx)
	if node.Callbacks != nil {
		ctx.WriteByte(' ')
		node.Callbacks.Format(ctx)
		return
	}

	// language lang
	ctx.WriteString(" language ")
	ctx.WriteString(node.Language)

	// as 'body', or import 'body'
	if !node.Import {
		ctx.WriteString(" as '")
	} else {
		ctx.WriteString(" import '")
	}
	ctx.WriteString(node.Body)
	ctx.WriteString("'")

	// handler 'handler'
	if node.Handler != "" {
		ctx.WriteString(" handler '")
		ctx.WriteString(node.Handler)
		ctx.WriteString("'")
	}
	if node.Mode != "" {
		ctx.WriteString(" mode ")
		ctx.WriteString(strings.ToLower(node.Mode))
	}
	if node.NullPolicy != "" {
		ctx.WriteByte(' ')
		ctx.WriteString(strings.ToLower(strings.ReplaceAll(node.NullPolicy, "_", " ")))
	}
}

func (node *CreateFunction) GetStatementType() string { return "CreateFunction" }
func (node *CreateFunction) GetQueryType() string     { return QueryTypeDDL }

func (node CreateFunction) TypeName() string { return "tree.CreateFunction" }

func (node *CreateFunction) reset() {
	if node.Name != nil {
		node.Name.Free()
	}
	if node.ReturnType != nil {
		node.ReturnType.Free()
	}
	*node = CreateFunction{}
}

func (node *CreateFunction) Free() {
	reuse.Free[CreateFunction](node, nil)
}

type DropFunction struct {
	statementImpl
	Name     *FunctionName
	Args     FunctionArgs
	IfExists bool
	// Aggregate makes the statement DROP AGGREGATE.
	Aggregate bool
}

func (node DropFunction) TypeName() string { return "tree.DropFunction" }

func (node *DropFunction) Free() {
	reuse.Free[DropFunction](node, nil)
}

func (node *DropFunction) reset() {
	if node.Name != nil {
		node.Name.Free()
	}
	*node = DropFunction{}
}

func (node *DropFunction) Format(ctx *FmtCtx) {
	if node.Aggregate {
		ctx.WriteString("drop aggregate ")
	} else {
		ctx.WriteString("drop function ")
	}
	if node.IfExists {
		ctx.WriteString("if exists ")
	}
	node.Name.Format(ctx)
	ctx.WriteString(" (")

	for i, def := range node.Args {
		if i != 0 {
			ctx.WriteString(",")
			ctx.WriteByte(' ')
		}
		def.Format(ctx)
	}

	ctx.WriteString(")")
}

func (node *DropFunction) GetStatementType() string { return "DropFunction" }
func (node *DropFunction) GetQueryType() string     { return QueryTypeDDL }
func NewDropFunction(name *FunctionName, args FunctionArgs) *DropFunction {
	dropFunction := reuse.Alloc[DropFunction](nil)
	dropFunction.Name = name
	dropFunction.Args = args
	return dropFunction
}

func NewFunctionArgDecl(n *UnresolvedName, t ResolvableTypeReference, d Expr) *FunctionArgDecl {
	return &FunctionArgDecl{
		Name:       n,
		Type:       t,
		DefaultVal: d,
	}
}

func NewFuncName(name Identifier, prefix ObjectNamePrefix) *FunctionName {
	return &FunctionName{
		Name: objName{
			ObjectName:       name,
			ObjectNamePrefix: prefix,
		},
	}
}

func NewReturnType(t ResolvableTypeReference) *ReturnType {
	return &ReturnType{
		Values: []ReturnValue{{Type: t}},
	}
}

// ValidateReturnValues checks a RETURNS (...) list: at least two values, and
// either every value is named or none is, with names unique.
func ValidateReturnValues(values []ReturnValue) error {
	if len(values) < 2 {
		return moerr.NewSyntaxErrorNoCtx("RETURNS (...) needs at least two values")
	}
	named := values[0].Name != ""
	seen := make(map[Identifier]struct{}, len(values))
	for _, v := range values {
		if (v.Name != "") != named {
			return moerr.NewSyntaxErrorNoCtx("RETURNS (...) must name every value or none")
		}
		if !named {
			continue
		}
		if _, dup := seen[v.Name]; dup {
			return moerr.NewSyntaxErrorNoCtxf("RETURNS (...) names %s twice", string(v.Name))
		}
		seen[v.Name] = struct{}{}
	}
	return nil
}

// NewMultiReturnType is RETURNS (v1, ..., vN).
func NewMultiReturnType(values []ReturnValue) *ReturnType {
	return &ReturnType{Values: values}
}

// NewTableReturnType is the result of RETURNS TABLE (col type, ...).
func NewTableReturnType(cols []*ReturnColumn) *ReturnType {
	return &ReturnType{Columns: cols}
}
