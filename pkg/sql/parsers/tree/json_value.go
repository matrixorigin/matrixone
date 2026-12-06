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

package tree

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/defines"
)

// JsonValueResponseMode describes how JSON_VALUE responds when extraction or
// conversion cannot produce the requested value.
type JsonValueResponseMode uint8

const (
	JsonValueImplicitResponse JsonValueResponseMode = iota
	JsonValueNullResponse
	JsonValueErrorResponse
	JsonValueDefaultResponse
)

// JsonValueResponse is the response policy for one of the ON EMPTY/ON ERROR
// clauses. Default is populated only for JsonValueDefaultResponse.
type JsonValueResponse struct {
	Mode    JsonValueResponseMode
	Default Expr
}

// JsonValueSpec contains the syntax that is specific to JSON_VALUE. Keeping
// it on FuncExpr preserves the existing expression traversal and cloning
// machinery while retaining the structured RETURNING/response contract.
type JsonValueSpec struct {
	Returning *JsonValueReturning
	OnEmpty   JsonValueResponse
	OnError   JsonValueResponse
}

// SemanticNormalized returns the clause representation used for expression
// identity. Within the clause-bearing contract, implicit responses are NULL.
// Keep that contract distinct from a bare legacy call, whose path validation,
// result width, and protocol requirements differ.
func (s JsonValueSpec) SemanticNormalized() JsonValueSpec {
	if s.Returning != nil && s.Returning.Charset != "" {
		returning := *s.Returning
		returning.Charset = strings.ToLower(returning.Charset)
		s.Returning = &returning
	}
	if s.Returning != nil || s.OnEmpty.IsExplicit() || s.OnError.IsExplicit() {
		if !s.OnEmpty.IsExplicit() {
			s.OnEmpty = JsonValueResponse{Mode: JsonValueNullResponse}
		}
		if !s.OnError.IsExplicit() {
			s.OnError = JsonValueResponse{Mode: JsonValueNullResponse}
		}
	}
	return s
}

type JsonValueReturning struct {
	Type    *T
	Charset string
}

func formatJsonValueExpr(ctx *FmtCtx, node *FuncExpr) {
	spec := node.JsonValue
	if ctx.jsonValueSemantics {
		normalized := spec.SemanticNormalized()
		spec = &normalized
	}
	ctx.WriteString("json_value(")
	if len(node.Exprs) > 0 && node.Exprs[0] != nil {
		node.Exprs[0].Format(ctx)
	}
	ctx.WriteString(", ")
	if len(node.Exprs) > 1 && node.Exprs[1] != nil {
		node.Exprs[1].Format(ctx)
	}
	// Omission is a VARCHAR(512) contract, not an explicit CHAR(512).
	// Preserve it when SQL is persisted or reparsed by CTAS/view planning.
	if spec.Returning != nil && spec.Returning.Type != nil {
		ctx.WriteString(" returning ")
		target := spec.Returning.Type.InternalType
		// mysql_cast_type represents CHAR without a length as VARCHAR. Keep
		// that internal type, but emit the spelling accepted by RETURNING.
		if strings.EqualFold(target.FamilyString, "varchar") && target.DisplayWith == -1 {
			target.FamilyString = "char"
		}
		if target.Oid == uint32(defines.MYSQL_TYPE_LONGLONG) {
			if target.Unsigned {
				ctx.WriteString("unsigned")
			} else {
				ctx.WriteString("signed")
			}
		} else {
			target.Format(ctx)
		}
		if spec.Returning.Charset != "" {
			ctx.WriteString(" character set ")
			ctx.WriteString(spec.Returning.Charset)
		}
	}
	formatJsonValueResponse(ctx, spec.OnEmpty, "empty")
	formatJsonValueResponse(ctx, spec.OnError, "error")
	ctx.WriteByte(')')
}

func formatJsonValueResponse(ctx *FmtCtx, response JsonValueResponse, clause string) {
	if !response.IsExplicit() {
		return
	}
	ctx.WriteByte(' ')
	switch response.Mode {
	case JsonValueNullResponse:
		ctx.WriteString("null on ")
	case JsonValueErrorResponse:
		ctx.WriteString("error on ")
	case JsonValueDefaultResponse:
		ctx.WriteString("default ")
		if response.Default != nil {
			formatJsonValueDefault(ctx, response.Default)
		}
		ctx.WriteString(" on ")
	default:
		return
	}
	ctx.WriteString(strings.ToLower(clause))
}

// NewJsonValueTemporalDefault preserves the temporal literal's type and
// reuses FuncExpr traversal for its string payload.
func NewJsonValueTemporalDefault(name, value string) *FuncExpr {
	return &FuncExpr{
		Func:     FuncName2ResolvableFunctionReference(NewUnresolvedColName(name)),
		FuncName: NewCStr(name, 1),
		Exprs:    Exprs{NewNumVal(value, value, false, P_char)},
	}
}

// formatJsonValueDefault emits a literal even when the surrounding formatter
// uses unquoted strings for expression headings.
func formatJsonValueDefault(ctx *FmtCtx, expr Expr) {
	if temporal, ok := expr.(*FuncExpr); ok {
		ctx.WriteString(strings.ToLower(temporal.FuncName.Origin()))
		ctx.WriteByte(' ')
		expr = temporal.Exprs[0]
	}
	quoteString, singleQuoteString, viewDefinition := ctx.quoteString, ctx.singleQuoteString, ctx.viewDefinition
	ctx.quoteString, ctx.singleQuoteString = false, true
	// DEFAULT requires a literal. For SQL persisted across SQL modes, use
	// the existing introducer form of NumVal's mode-independent formatter.
	if _, ok := expr.(*NumVal); ok && ctx.ModeIndependentStringLiterals() {
		ctx.viewDefinition = true
	}
	expr.Format(ctx)
	ctx.quoteString, ctx.singleQuoteString, ctx.viewDefinition = quoteString, singleQuoteString, viewDefinition
}

func (r JsonValueResponse) IsExplicit() bool {
	return r.Mode != JsonValueImplicitResponse
}
