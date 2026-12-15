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
	// Mode and NullPolicy are Python routine options. Empty values mean that
	// the language default applies; the frontend persists the resolved values
	// in the routine body so execution never has to infer them later.
	Mode       string
	NullPolicy string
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
	node.Language = strings.ToLower(node.Language)
	if node.ReturnType.IsTable() {
		if node.Language != string(SQL) {
			return moerr.NewNotSupportedNoCtxf("RETURNS TABLE with LANGUAGE %s", node.Language)
		}
		seen := make(map[string]struct{}, len(node.ReturnType.Columns))
		for _, col := range node.ReturnType.Columns {
			name := strings.ToLower(string(col.Name))
			if _, dup := seen[name]; dup {
				return moerr.NewInvalidInputNoCtxf("duplicate column name '%s' in RETURNS TABLE", col.Name)
			}
			seen[name] = struct{}{}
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
		if node.Mode != "" || node.NullPolicy != "" {
			return moerr.NewInvalidInputNoCtx("Python function options require LANGUAGE PYTHON")
		}
		return nil
	case string(JQ):
		if node.Import {
			return moerr.NewInvalidInputNoCtx("jq functions take an inline body; IMPORT is not supported")
		}
		if node.Handler != "" {
			return moerr.NewInvalidInputNoCtx("jq functions take no HANDLER")
		}
		if node.Mode != "" || node.NullPolicy != "" {
			return moerr.NewInvalidInputNoCtx("Python function options require LANGUAGE PYTHON")
		}
		return nil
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
		if node.NullPolicy != "" {
			node.NullPolicy = strings.ToUpper(node.NullPolicy)
			if node.NullPolicy != "CALLED_ON_NULL_INPUT" && node.NullPolicy != "RETURNS_NULL_ON_NULL_INPUT" {
				return moerr.NewInvalidArgNoCtx("Python function NULL policy", node.NullPolicy)
			}
		}
		return nil
	default:
		return moerr.NewInvalidArgNoCtx("function language", node.Language)
	}
}

func (node *CreateFunction) Format(ctx *FmtCtx) {
	ctx.WriteString("create ")
	if node.Replace {
		ctx.WriteString("or replace ")
	}
	ctx.WriteString("function ")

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

	// returns type
	ctx.WriteString(" returns ")
	node.ReturnType.Format(ctx)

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
	ctx.WriteString("drop function ")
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
