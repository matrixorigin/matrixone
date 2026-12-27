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
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
)

func init() {
	reuse.CreatePool(
		func() *DropProcedure { return &DropProcedure{} },
		func(d *DropProcedure) { d.reset() },
		reuse.DefaultOptions[DropProcedure](), //.
	) //WithEnableChecker()

	reuse.CreatePool(
		func() *ProcedureArgDecl { return &ProcedureArgDecl{} },
		func(p *ProcedureArgDecl) { p.reset() },
		reuse.DefaultOptions[ProcedureArgDecl](), //.
	) //WithEnableChecker()

	reuse.CreatePool(
		func() *ProcedureName { return &ProcedureName{} },
		func(p *ProcedureName) { p.reset() },
		reuse.DefaultOptions[ProcedureName](), //.
	) //WithEnableChecker()

	reuse.CreatePool(
		func() *CreateProcedure { return &CreateProcedure{} },
		func(c *CreateProcedure) { c.reset() },
		reuse.DefaultOptions[CreateProcedure](), //.
	) //WithEnableChecker()

	reuse.CreatePool(
		func() *CallStmt { return &CallStmt{} },
		func(c *CallStmt) { c.reset() },
		reuse.DefaultOptions[CallStmt](), //.
	) //WithEnableChecker()
}

type InOutArgType int

const (
	TYPE_IN InOutArgType = iota
	TYPE_OUT
	TYPE_INOUT
)

type ProcedureArgType struct {
	Type InOutArgType
}

type ProcedureArg interface {
	NodeFormatter
	GetName(ctx *FmtCtx) string
	GetType() int
}

type ProcedureArgImpl struct {
	ProcedureArg
}

// container holding list of arguments in udf
type ProcedureArgs []ProcedureArg

type ProcedureArgDecl struct {
	ProcedureArgImpl
	Name      *UnresolvedName
	Type      ResolvableTypeReference
	InOutType InOutArgType
}

func (node *ProcedureArgDecl) Format(ctx *FmtCtx) {
	// in out type
	switch node.InOutType {
	case TYPE_IN:
		ctx.WriteString("in ")
	case TYPE_OUT:
		ctx.WriteString("out ")
	case TYPE_INOUT:
		ctx.WriteString("inout ")
	}
	if node.Name != nil {
		node.Name.Format(ctx)
		ctx.WriteByte(' ')
	}
	node.Type.(*T).InternalType.Format(ctx)
}

func (node *ProcedureArgDecl) GetName(ctx *FmtCtx) string {
	node.Name.Format(ctx)
	return ctx.String()
}

func (node *ProcedureArgDecl) GetType() int {
	return int(node.InOutType)
}

func (node *ProcedureArgDecl) reset() {
	// if node.Name != nil {
	// node.Name.Free()
	// }
	*node = ProcedureArgDecl{}
}

func (node ProcedureArgDecl) TypeName() string { return "tree.ProcedureArgDecl" }

func (node *ProcedureArgDecl) Free() {
	reuse.Free(node, nil)
}

type ProcedureArgForMarshal struct {
	ArgName   string
	Name      *UnresolvedName
	Type      *T
	InOutType InOutArgType
}

type ProcedureName struct {
	Name objName
}

func (node *ProcedureName) Format(ctx *FmtCtx) {
	if node.Name.ExplicitCatalog {
		ctx.WriteIdentifier(node.Name.CatalogName)
		ctx.WriteByte('.')
	}
	if node.Name.ExplicitSchema {
		ctx.WriteIdentifier(node.Name.SchemaName)
		ctx.WriteByte('.')
	}
	ctx.WriteIdentifier(node.Name.ObjectName)
}

func (node *ProcedureName) HasNoNameQualifier() bool {
	return !node.Name.ExplicitCatalog && !node.Name.ExplicitSchema
}

func (node *ProcedureName) reset() {
	*node = ProcedureName{}
}

func (node ProcedureName) TypeName() string { return "tree.ProcedureName" }

func (node *ProcedureName) Free() {
	reuse.Free(node, nil)
}

func NewProcedureName(name Identifier, prefix ObjectNamePrefix) *ProcedureName {
	return &ProcedureName{
		Name: objName{
			ObjectName:       name,
			ObjectNamePrefix: prefix,
		},
	}
}

func NewProcedureArgDecl(f InOutArgType, n *UnresolvedName, t ResolvableTypeReference) *ProcedureArgDecl {
	return &ProcedureArgDecl{
		Name:      n,
		Type:      t,
		InOutType: f,
	}
}

// RoutineDefiner stores decoded account components. Their escaping is
// determined by the SQL mode of the output, not that of the input.
type RoutineDefiner struct {
	Username    string
	Hostname    string
	CurrentUser bool
}

func routineFmtCtx(ctx *FmtCtx) *FmtCtx {
	routine := *ctx
	routine.quoteSpecialIdentifiers = true
	routine.explicitFloatZeroScale = true
	if routine.identifierNeedsQuotes == nil {
		routine.identifierNeedsQuotes = mysqlIdentifierNeedsQuotes
	}
	return &routine
}

// RoutineCharacteristics are declarations, not permission grants or
// instructions to evaluate a routine outside the caller's session.
type RoutineCharacteristics struct {
	Comment        *string
	Language       string
	LanguageQuoted bool
	Determinism    string
	DataAccess     string
	Security       string
}

func (c RoutineCharacteristics) Format(ctx *FmtCtx) {
	if c.Language != "" {
		ctx.WriteString(" language ")
		if c.LanguageQuoted || mysqlIdentifierNeedsQuotes(c.Language) {
			ctx.WriteString(sqlquote.StringWithMode(c.Language, ctx.NoBackslashEscape()))
		} else {
			ctx.WriteString(c.Language)
		}
	}
	if c.Determinism != "" {
		ctx.WriteByte(' ')
		ctx.WriteString(c.Determinism)
	}
	if c.DataAccess != "" {
		ctx.WriteByte(' ')
		ctx.WriteString(c.DataAccess)
	}
	if c.Security != "" {
		ctx.WriteString(" sql security ")
		ctx.WriteString(c.Security)
	}
	if c.Comment != nil {
		ctx.WriteString(" comment ")
		ctx.WriteString(sqlquote.StringWithMode(*c.Comment, ctx.NoBackslashEscape()))
	}
}

func formatRoutinePrefix(ctx *FmtCtx, replace bool, definer *RoutineDefiner, kind string, ifNotExists bool) {
	ctx.WriteString("create ")
	if replace {
		ctx.WriteString("or replace ")
	}
	if definer != nil {
		ctx.WriteString("definer = ")
		if definer.CurrentUser {
			ctx.WriteString("current_user")
		} else {
			ctx.WriteString(sqlquote.StringWithMode(definer.Username, ctx.NoBackslashEscape()))
			ctx.WriteByte('@')
			ctx.WriteString(sqlquote.StringWithMode(definer.Hostname, ctx.NoBackslashEscape()))
		}
		ctx.WriteByte(' ')
	}
	ctx.WriteString(kind)
	ctx.WriteByte(' ')
	if ifNotExists {
		ctx.WriteString("if not exists ")
	}
}

type CreateProcedure struct {
	IfNotExists     bool
	Definer         *RoutineDefiner
	Characteristics RoutineCharacteristics
	Compound        bool
	statementImpl
	Replace bool
	Name    *ProcedureName
	Args    ProcedureArgs
	Lang    string
	Body    string
}

func NewCreateProcedure(replace bool, n *ProcedureName, a ProcedureArgs, lang string, b string) *CreateProcedure {
	createProcedure := reuse.Alloc[CreateProcedure](nil)
	createProcedure.Replace = replace
	createProcedure.Name = n
	createProcedure.Args = a
	createProcedure.Lang = lang
	createProcedure.Body = b
	return createProcedure
}

func (node *CreateProcedure) Format(ctx *FmtCtx) {
	ctx = routineFmtCtx(ctx)
	formatRoutinePrefix(ctx, node.Replace, node.Definer, "procedure", node.IfNotExists)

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

	node.Characteristics.Format(ctx)
	if node.Compound {
		ctx.WriteByte(' ')
		ctx.WriteString(node.Body)
		return
	}
	lang := node.Lang
	if lang == "" {
		lang = "sql"
	}
	if node.Characteristics.Language == "" {
		ctx.WriteString(" language ")
		ctx.WriteString(sqlquote.StringWithMode(lang, ctx.NoBackslashEscape()))
	}
	ctx.WriteByte(' ')
	ctx.WriteString(sqlquote.StringWithMode(node.Body, ctx.NoBackslashEscape()))
}

func (node *CreateProcedure) GetStatementType() string { return "Create Procedure" }

func (node *CreateProcedure) GetQueryType() string { return QueryTypeOth }

func (node *CreateProcedure) reset() {
	if node.Name != nil {
		node.Name.Free()
	}
	*node = CreateProcedure{}
}

func (node CreateProcedure) TypeName() string { return "tree.CreateProcedure" }

func (node *CreateProcedure) Free() {
	reuse.Free(node, nil)
}

type DropProcedure struct {
	statementImpl
	Name     *ProcedureName
	IfExists bool
}

func (node *DropProcedure) Free() {
	reuse.Free(node, nil)
}

func (node DropProcedure) TypeName() string { return "tree.DropProcedure" }

func (node *DropProcedure) reset() {
	if node.Name != nil {
		node.Name.Free()
	}
	*node = DropProcedure{}
}

func (node *DropProcedure) Format(ctx *FmtCtx) {
	ctx = routineFmtCtx(ctx)
	ctx.WriteString("drop procedure ")
	if node.IfExists {
		ctx.WriteString("if exists ")
	}
	node.Name.Format(ctx)
}

func (node *DropProcedure) GetStatementType() string { return "Drop Procedure" }

func (node *DropProcedure) GetQueryType() string { return QueryTypeOth }

func NewDropProcedure(n *ProcedureName, i bool) *DropProcedure {
	dropProcedure := reuse.Alloc[DropProcedure](nil)
	dropProcedure.Name = n
	dropProcedure.IfExists = i
	return dropProcedure
}

type CallStmt struct {
	statementImpl
	Name *ProcedureName
	Args Exprs
}

func (node *CallStmt) Format(ctx *FmtCtx) {
	ctx = routineFmtCtx(ctx)
	ctx.WriteString("call ")
	node.Name.Format(ctx)
	ctx.WriteString("(")
	if len(node.Args) != 0 {
		node.Args.Format(ctx)
	}
	ctx.WriteString(")")
}

func (node *CallStmt) GetStatementType() string { return "Call" }

func (node *CallStmt) GetQueryType() string { return QueryTypeOth }

func (node *CallStmt) reset() {
	if node.Name != nil {
		node.Name.Free()
	}
	*node = CallStmt{}
}

func (node CallStmt) TypeName() string { return "tree.CallStmt" }

func (node *CallStmt) Free() {
	reuse.Free(node, nil)
}
