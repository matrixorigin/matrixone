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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// PreparedIntegerEqualities records only the decisions made for bare markers
// opposite integer columns. A prepared plan never retains the parameter values.
type PreparedIntegerEqualities []integerEquality

type integerEquality struct {
	slot   int
	target types.T
	domain equalityDomain
}

type equalityDomain uint8

const (
	ordinaryKey equalityDomain = iota
	decimalKey
	impossibleKey
)

// Changed lets the same compiled point lookup serve all keys in a domain.
func (keys PreparedIntegerEqualities) Changed(proc *process.Process) bool {
	for _, key := range keys {
		if key.classify(proc) != key.domain {
			return true
		}
	}
	return false
}

func (key integerEquality) classify(proc *process.Process) equalityDomain {
	if proc == nil || proc.GetPrepareParamKind(key.slot) != vector.PrepareParamDecimal {
		return ordinaryKey
	}
	raw, err := proc.GetPrepareParamsAt(key.slot)
	if err != nil || raw == nil {
		return ordinaryKey
	}
	// SQL DECIMAL and wire NEWDECIMAL use fixed-point text. Prove an exact
	// integer before any scale reduction. Leave malformed input to CAST.
	digits := string(raw)
	negative := strings.HasPrefix(digits, "-")
	if negative || strings.HasPrefix(digits, "+") {
		digits = digits[1:]
	}
	whole, frac, _ := strings.Cut(digits, ".")
	if len(whole)+len(frac) == 0 || strings.Trim(whole, "0123456789") != "" || strings.Trim(frac, "0123456789") != "" {
		return ordinaryKey
	}
	if strings.Trim(frac, "0") != "" {
		return impossibleKey
	}
	if strings.Trim(whole, "0") == "" {
		return decimalKey
	}
	width, signed, _ := integerTypeWidth(key.target)
	if signed {
		if negative {
			whole = "-" + whole
		}
		_, err = strconv.ParseInt(whole, 10, width)
	} else if negative {
		return impossibleKey
	} else {
		_, err = strconv.ParseUint(whole, 10, width)
	}
	if err != nil {
		return impossibleKey
	}
	return decimalKey
}

type integerEqualityContextKey struct{}
type integerEqualityBinding struct {
	params tree.ParameterRange
	proc   *process.Process
	keys   *PreparedIntegerEqualities
}

// WithPreparedIntegerEqualities scopes the binding to one plan build. Use
// parser ordinals, including markers later removed by constant folding.
func WithPreparedIntegerEqualities(ctx context.Context, params *tree.ParameterRange, proc *process.Process, keys *PreparedIntegerEqualities) context.Context {
	if params == nil || params.Count == 0 {
		return ctx
	}
	return context.WithValue(ctx, integerEqualityContextKey{}, integerEqualityBinding{*params, proc, keys})
}

func classifyIntegerEquality(ctx context.Context, args []*Expr) (equalityDomain, *Expr, *Expr) {
	col, param := args[0], args[1]
	if col.GetP() != nil {
		col, param = param, col
	}
	target := types.T(col.Typ.Id)
	if col.GetCol() == nil || param.GetP() == nil || !target.IsInteger() {
		return ordinaryKey, nil, nil
	}
	b, ok := ctx.Value(integerEqualityContextKey{}).(integerEqualityBinding)
	if !ok {
		return ordinaryKey, nil, nil
	}
	key := integerEquality{slot: int(param.GetP().Pos) - b.params.First, target: target}
	if key.slot < 0 || key.slot >= b.params.Count {
		return ordinaryKey, nil, nil
	}
	key.domain = key.classify(b.proc)
	if b.keys != nil {
		*b.keys = append(*b.keys, key)
	}
	return key.domain, col, param
}

func bindDecimalKey(ctx context.Context, col, param *Expr) (*Expr, error) {
	// Convert the constant only. Scale zero is lossless by construction,
	// including for the full unsigned BIGINT range.
	bound, err := appendCastBeforeExpr(ctx, param, Type{Id: int32(types.T_decimal256), Width: 76})
	if err != nil {
		return nil, err
	}
	bound, err = appendCastBeforeExpr(ctx, bound, col.Typ)
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{col, bound})
}

// An impossible key has no integer match, but NULL must still yield UNKNOWN.
// Specialize only the executable expression. The comparison's descriptor and
// ONLY_FULL_GROUP_BY proof belong to the equality bound with the marker.
func bindImpossibleKey(ctx context.Context, bindCtx *BindContext, equality, col *Expr) (*Expr, error) {
	// IS NULL AND NULL is FALSE for a present key and UNKNOWN for an
	// absent one. The typed NULL keeps that contract visible even when
	// projection remapping recomputes nullability from NOT NULL inputs.
	missing, err := BindFuncExprImplByPlanExpr(ctx, "isnull", []*Expr{col})
	if err != nil {
		return nil, err
	}
	predicate, err := BindFuncExprImplByPlanExpr(ctx, "and", []*Expr{missing, makeTypedNull(equality.Typ)})
	if err != nil {
		return nil, err
	}
	if bindCtx != nil {
		if _, where := bindCtx.binder.(*WhereBinder); where {
			if bindCtx.logicalEqualities == nil {
				bindCtx.logicalEqualities = make(map[*Expr]*Expr)
			}
			bindCtx.logicalEqualities[predicate] = equality
		}
	}
	return predicate, nil
}
