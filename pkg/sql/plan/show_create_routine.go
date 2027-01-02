// Copyright 2026 Matrix Origin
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

package plan

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	jqudf "github.com/matrixorigin/matrixone/pkg/udf/jq"
	nativeudf "github.com/matrixorigin/matrixone/pkg/udf/native"
	starlarkudf "github.com/matrixorigin/matrixone/pkg/udf/starlark"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// FunctionCatalogRow is what SHOW CREATE FUNCTION reads of one row of
// mo_catalog.mo_user_defined_function.
type FunctionCatalogRow struct {
	Name             string
	Args             string
	RetType          string
	Body             string
	Language         string
	ReturnDescriptor string
	SQLMode          string
}

// ProcedureCatalogRow is what SHOW CREATE PROCEDURE reads of the row of
// mo_catalog.mo_stored_procedure.
type ProcedureCatalogRow struct {
	Name    string
	Args    string
	Lang    string
	Body    string
	SQLMode string
}

// ShowCreateFunctionSQL rebuilds the CREATE FUNCTION (or CREATE AGGREGATE)
// statement of a catalog row. The catalog keeps no statement text, so this is
// the definition the catalog executes: an argument or a single return value
// of a SQL, Starlark or jq function has only the logical type the catalog
// records (VARCHAR without its width, DECIMAL without precision). Literals
// are written for the routine's SQL mode, which the statement is replayed in.
func ShowCreateFunctionSQL(ctx context.Context, row FunctionCatalogRow) (string, error) {
	var args []function.Arg
	if err := json.Unmarshal([]byte(row.Args), &args); err != nil {
		return "", moerr.NewInternalErrorf(ctx, "function %s has invalid arguments: %v", row.Name, err)
	}
	argTypes := make([]string, len(args))
	for i, arg := range args {
		argTypes[i] = arg.Type
	}
	quote := func(s string) string { return routineLiteral(s, row.SQLMode) }

	language := strings.ToLower(row.Language)
	if language == udf.LanguageAggregate {
		body, err := DecodeUdaBody(row.Body)
		if err != nil {
			return "", err
		}
		var b strings.Builder
		b.WriteString("CREATE AGGREGATE ")
		b.WriteString(sqlquote.Ident(row.Name))
		writeRoutineArgs(&b, args, argTypes)
		options := udaOptions(body, "")
		if body.Moving != nil {
			options = append(options, udaOptions(body.Moving, "m")...)
		}
		b.WriteString(" (" + strings.Join(options, ", ") + ")")
		return b.String(), nil
	}

	returns := row.RetType
	var values []function.ReturnValue
	var source, options string
	switch language {
	case udf.LanguageSQL:
		if IsTableUdfRetType(row.RetType) {
			desc, err := decodeTableUdfReturnDescriptor(ctx, row.ReturnDescriptor)
			if err != nil {
				return "", err
			}
			if len(desc.Args) == len(argTypes) {
				copy(argTypes, desc.Args)
			}
			cols := make([]string, len(desc.Columns))
			for i, col := range desc.Columns {
				cols[i] = sqlquote.Ident(col.Name) + " " + col.Type
			}
			returns = "TABLE (" + strings.Join(cols, ", ") + ")"
		} else {
			var err error
			if values, err = function.DecodeSQLReturns(row.Body); err != nil {
				return "", err
			}
		}
		source, _ = function.DecodeSQLUdfBody(row.Body)
	case udf.LanguagePython:
		// Read the definition only: decoding it for execution would also
		// require the current Python environment.
		var body function.PythonRoutineBody
		if err := json.Unmarshal([]byte(row.Body), &body); err != nil {
			return "", moerr.NewInternalErrorf(ctx, "function %s has an invalid Python definition: %v", row.Name, err)
		}
		// The Python body keeps the declared types in full.
		if len(body.ArgTypes) == len(argTypes) {
			for i, descriptor := range body.ArgTypes {
				argTypes[i] = routineTypeText(descriptor.Type())
			}
		}
		if values = body.ReturnValues(); values == nil && body.ReturnType != nil {
			returns = routineTypeText(body.ReturnType.Type())
		}
		source = body.Source
		options = " HANDLER " + quote(body.Handler) +
			" MODE " + body.Mode +
			" " + strings.ReplaceAll(body.NullPolicy, "_", " ")
	case udf.LanguageStarlark:
		body, err := starlarkudf.DecodeBody(row.Body)
		if err != nil {
			return "", err
		}
		values, source = body.Returns, body.Source
		options = " HANDLER " + quote(body.Handler) + scriptModeOption(body.Mode) + scriptNullOption(body.NullPolicy)
	case udf.LanguageJq:
		body, err := jqudf.DecodeBody(row.Body)
		if err != nil {
			return "", err
		}
		values, source = body.Returns, body.Source
		options = scriptModeOption(body.Mode) + scriptNullOption(body.NullPolicy)
	case udf.LanguageC, udf.LanguageLib:
		body, err := nativeudf.DecodeBody(language, row.Body)
		if err != nil {
			return "", err
		}
		values, source = body.Returns, body.Source
		if typ, ok := body.ReturnType(); ok {
			returns = routineTypeText(typ)
		}
		options = " HANDLER " + quote(body.Handler) + scriptModeOption(body.Mode) + scriptNullOption(body.NullPolicy)
	default:
		return "", moerr.NewNotSupportedf(ctx, "SHOW CREATE FUNCTION of a %s function", row.Language)
	}
	if values != nil {
		returns = routineReturnValues(values)
	}

	var b strings.Builder
	b.WriteString("CREATE FUNCTION ")
	b.WriteString(sqlquote.Ident(row.Name))
	writeRoutineArgs(&b, args, argTypes)
	b.WriteString(" RETURNS ")
	b.WriteString(returns)
	b.WriteString(" LANGUAGE ")
	b.WriteString(language)
	b.WriteString(" AS ")
	b.WriteString(quote(source))
	b.WriteString(options)
	return b.String(), nil
}

// scriptModeOption is the MODE option of a script function: none for
// SCALAR, the default.
func scriptModeOption(mode string) string {
	if mode == "" {
		return ""
	}
	return " MODE " + mode
}

// scriptNullOption is the NULL policy option of a script function: none for
// CALLED ON NULL INPUT, the default.
func scriptNullOption(policy string) string {
	if policy == "" {
		return ""
	}
	return " " + strings.ReplaceAll(policy, "_", " ")
}

// ShowCreateProcedureSQL rebuilds the CREATE PROCEDURE statement of a catalog
// row. A procedure's catalog row keeps its arguments' declared types.
func ShowCreateProcedureSQL(ctx context.Context, row ProcedureCatalogRow) (string, error) {
	var args []tree.ProcedureArgForMarshal
	if err := json.Unmarshal([]byte(row.Args), &args); err != nil {
		return "", moerr.NewInternalErrorf(ctx, "procedure %s has invalid arguments: %v", row.Name, err)
	}
	body := row.Body
	if strings.ToLower(row.Lang) == string(tree.SQL) {
		body, _, _ = function.DecodeSQLProcedurePolicy(body)
	}
	inOut := map[tree.InOutArgType]string{tree.TYPE_IN: "IN ", tree.TYPE_OUT: "OUT ", tree.TYPE_INOUT: "INOUT "}
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL)
	var b strings.Builder
	b.WriteString("CREATE PROCEDURE ")
	b.WriteString(sqlquote.Ident(row.Name))
	b.WriteString("(")
	for i, arg := range args {
		if i > 0 {
			b.WriteString(", ")
		}
		fmtCtx.Reset()
		arg.Type.InternalType.Format(fmtCtx)
		b.WriteString(inOut[arg.InOutType] + sqlquote.Ident(arg.ArgName) + " " + fmtCtx.String())
	}
	b.WriteString(") LANGUAGE ")
	b.WriteString(routineLiteral(row.Lang, row.SQLMode))
	b.WriteByte(' ')
	b.WriteString(routineLiteral(body, row.SQLMode))
	return b.String(), nil
}

// writeRoutineArgs writes the parenthesized arguments of a function: each
// one's quoted catalog name, when it has one, and its type.
func writeRoutineArgs(b *strings.Builder, args []function.Arg, argTypes []string) {
	b.WriteByte('(')
	for i, arg := range args {
		if i > 0 {
			b.WriteString(", ")
		}
		if arg.Name != "" {
			b.WriteString(sqlquote.Ident(arg.Name))
			b.WriteByte(' ')
		}
		b.WriteString(argTypes[i])
	}
	b.WriteByte(')')
}

// udaOptions is the options of an aggregate definition, each name taking
// prefix ("m" for the moving definition's).
func udaOptions(body *UdaBody, prefix string) []string {
	var options []string
	ref := func(name string, r *UdaFuncRef) {
		if r == nil {
			return
		}
		value := sqlquote.Ident(r.Db) + "." + sqlquote.Ident(r.Name)
		if r.Builtin != "" {
			value = routineLiteral(r.Builtin, "")
		}
		options = append(options, prefix+name+" = "+value)
	}
	ref("sfunc", &body.SFunc)
	ref("invfunc", body.InvFunc)
	stype := make([]string, len(body.SType))
	for i, v := range body.SType {
		stype[i] = routineTypeText(v.Type())
	}
	options = append(options, prefix+"stype = "+udaList(stype))
	ref("combinefunc", body.CombineFunc)
	ref("finalfunc", body.FinalFunc)
	if body.InitCond != nil {
		init := make([]string, len(body.InitCond))
		for i, v := range body.InitCond {
			if v == nil {
				init[i] = "NULL"
			} else {
				init[i] = *v
			}
		}
		options = append(options, prefix+"initcond = "+udaList(init))
	}
	return options
}

// udaList is one item, or several in parentheses.
func udaList(items []string) string {
	if len(items) == 1 {
		return items[0]
	}
	return "(" + strings.Join(items, ", ") + ")"
}

// routineReturnValues is the RETURNS (...) list of a function returning
// several values, each with its name when the values are named.
func routineReturnValues(values []function.ReturnValue) string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = routineTypeText(v.Type())
		if v.Name != "" {
			parts[i] = sqlquote.Ident(v.Name) + " " + parts[i]
		}
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// routineTypeText is the SQL text of a declared type.
func routineTypeText(typ types.Type) string {
	return FormatColType(makePlan2Type(&typ))
}

// routineLiteral is a string literal that reparses to s under sqlMode. Unlike
// the literals of SHOW CREATE TABLE it keeps line breaks, so a routine body
// reads as it was written.
func routineLiteral(s, sqlMode string) string {
	s = strings.ReplaceAll(s, "'", "''")
	if !mysql.ParseSQLModeFlags(sqlMode).Has(mysql.SQLModeNoBackslashEscapes) {
		s = strings.ReplaceAll(s, `\`, `\\`)
	}
	return "'" + s + "'"
}
