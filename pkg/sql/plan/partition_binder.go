// Copyright 2021-2024 Matrix Origin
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
	"fmt"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func NewPartitionBinder(builder *QueryBuilder, ctx *BindContext) *PartitionBinder {
	p := &PartitionBinder{}
	p.sysCtx = builder.GetContext()
	p.builder = builder
	p.ctx = ctx
	p.impl = p
	return p
}

func (p *PartitionBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	return p.baseBindExpr(astExpr, depth, isRoot)
}

func (p *PartitionBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	return p.baseBindColRef(astExpr, depth, isRoot)
}

func (p *PartitionBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(p.GetContext(), "cannot bind agregate functions '%s'", funcName)
}

func (p *PartitionBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(p.GetContext(), "cannot bind window functions '%s'", funcName)
}

func (p *PartitionBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewNYI(p.GetContext(), "subquery in JOIN condition")
}

func (p *PartitionBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(p.GetContext(), "cannot bind time window functions '%s'", funcName)
}

func (p *PartitionBinder) buildPartitionDefs(ctx context.Context, option *tree.PartitionOption) (*plan.Partition, error) {
	switch option.PartBy.PType.(type) {
	case *tree.HashType, *tree.KeyType:
		if option.PartBy.Num == 0 {
			option.PartBy.Num = uint64(max(1, len(option.Partitions)))
		}
		if option.PartBy.Num > 8192 {
			return nil, moerr.NewErrTooManyPartitions(ctx)
		}
		if len(option.Partitions) > 0 && uint64(len(option.Partitions)) != option.PartBy.Num {
			return nil, moerr.NewInvalidInput(ctx, "partition count does not match definitions")
		}
	}
	var defs []*plan.PartitionDef
	switch method := option.PartBy.PType.(type) {
	case *tree.HashType:
		num := option.PartBy.Num
		defs = make([]*plan.PartitionDef, int(num))
		for i := uint64(0); i < num; i++ {
			expr, err := p.constructHashExpression(
				ctx,
				num,
				method,
				i,
			)
			if err != nil {
				return nil, err
			}
			defs[i] = &plan.PartitionDef{Def: expr}
		}
	case *tree.KeyType:
		num := option.PartBy.Num
		defs = make([]*plan.PartitionDef, int(num))
		for i := uint64(0); i < num; i++ {
			expr, err := p.constructKeyExpression(
				ctx,
				num,
				method,
				i,
			)
			if err != nil {
				return nil, err
			}
			defs[i] = &plan.PartitionDef{Def: expr}
		}
	case *tree.RangeType:
		defs = make([]*plan.PartitionDef, len(option.Partitions))
		var expr tree.Expr
		if len(method.ColumnList) == 0 {
			expr = method.Expr
		} else {
			expr = method.ColumnList[0]
		}
		for i := range option.Partitions {
			expr, err := p.constructRangeExpression(
				ctx,
				option,
				expr,
				i,
			)
			if err != nil {
				return nil, err
			}
			defs[i] = &plan.PartitionDef{Def: expr}
		}
	case *tree.ListType:
		defs = make([]*plan.PartitionDef, len(option.Partitions))
		var expr tree.Expr
		if len(method.ColumnList) == 0 {
			expr = method.Expr
		} else {
			expr = method.ColumnList[0]
		}
		for i := range option.Partitions {
			expr, err := p.constructListExpression(
				ctx,
				option,
				expr,
				i,
			)
			if err != nil {
				return nil, err
			}
			defs[i] = &plan.PartitionDef{Def: expr}
		}
	}
	return &plan.Partition{PartitionDefs: defs}, nil
}

// Boundary comparisons run on an empty constant-fold batch. Reject a
// column reference or runtime value before invoking the executor.
func (p *PartitionBinder) validatePartitionConstant(ctx context.Context, value tree.Expr) error {
	bound, err := p.BindExpr(value, 0, false)
	if err != nil {
		return err
	}
	if !isPartitionConstant(bound) {
		return moerr.NewPartitionConstDomain(ctx)
	}
	return nil
}

// A literal CASE has no row dependencies even though the optimizer must
// preserve its branch semantics. Evaluate the complete expression, never
// fold individual branches or accept parameters, variables or volatile calls.
func isPartitionConstant(expr *plan.Expr) bool {
	switch e := expr.GetExpr().(type) {
	case *plan.Expr_Lit, *plan.Expr_T, *plan.Expr_Vec:
		return true
	case *plan.Expr_List:
		return !slices.ContainsFunc(e.List.List, func(arg *plan.Expr) bool { return !isPartitionConstant(arg) })
	case *plan.Expr_F:
		id := e.F.Func.GetObj()
		f, ok := function.GetFunctionByIdWithoutError(id)
		fid, _ := function.DecodeOverloadID(id)
		if !ok || f.IsRealTimeRelated() || (fid != function.CASE && f.CannotFold()) || function.MayWarnOnIntegerCast(e.F) {
			return false
		}
		for _, arg := range e.F.Args {
			if !isPartitionConstant(arg) {
				return false
			}
		}
		return true
	}
	return false
}

func (p *PartitionBinder) constructRangeExpression(
	ctx context.Context,
	option *tree.PartitionOption,
	column tree.Expr,
	position int,
) (*plan.Expr, error) {

	var condition1, condition2, expr tree.Expr
	valuesLessThan, ok := option.Partitions[position].Values.(*tree.ValuesLessThan)
	if !ok || len(valuesLessThan.ValueList) == 0 {
		return nil, moerr.NewPartitionsMustBeDefined(ctx, "RANGE")
	}
	if len(valuesLessThan.ValueList) > 1 {
		return nil, moerr.NewInternalError(ctx, "RANGE PARTITIONING can only have one parameter")
	}
	condition1 = valuesLessThan.ValueList[0]

	if position > 0 {
		valuesLessThan, ok := option.Partitions[position-1].Values.(*tree.ValuesLessThan)
		if !ok || len(valuesLessThan.ValueList) != 1 {
			return nil, moerr.NewInternalError(ctx, "RANGE PARTITIONING can only have one parameter")
		}
		condition2 = valuesLessThan.ValueList[0]
	}

	_, isMaxValue := condition1.(*tree.MaxValue)
	if !isMaxValue {
		if err := p.validatePartitionConstant(ctx, condition1); err != nil {
			return nil, err
		}
	}

	// Validate ordering and MAXVALUE position
	// - MAXVALUE must be the last partition
	// - values must be strictly increasing: prev < curr
	if isMaxValue && position != len(option.Partitions)-1 {
		err := moerr.NewErrPartitionMaxvalue(ctx)
		err.SetDetail("MAXVALUE must be the last RANGE partition")
		return nil, err
	}
	if position > 0 {
		if _, prevIsMax := condition2.(*tree.MaxValue); prevIsMax {
			return nil, moerr.NewErrPartitionMaxvalue(ctx)
		}
		// The predecessor may have been retained across DROP without
		// rebinding. Older catalogs could persist a column as a bound.
		if err := p.validatePartitionConstant(ctx, condition2); err != nil {
			return nil, err
		}
		if !isMaxValue {
			// check strictly increasing: condition2 < condition1
			lt := tree.NewComparisonExpr(tree.LESS_THAN, condition2, condition1)
			boundExpr, err := p.BindExpr(lt, 0, false)
			if err != nil {
				return nil, err
			}

			exec, err := colexec.NewExpressionExecutor(p.builder.compCtx.GetProcess(), boundExpr)
			if err != nil {
				return nil, err
			}
			defer exec.Free()
			vec, err := exec.Eval(p.builder.compCtx.GetProcess(), []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			if err != nil {
				return nil, err
			}
			bs := vector.MustFixedColWithTypeCheck[bool](vec)
			// constant expression, expect single row true
			if len(bs) == 0 || !bs[0] {
				return nil, moerr.NewErrRangeNotIncreasing(ctx)
			}
		}
	}

	// col < v0
	// v0 <= col < v1
	// v1 <= col < v2
	// v2 <= col (for MAXVALUE partition)
	switch {
	case position == 0 && isMaxValue:
		// Dropping every finite bound leaves a single catch-all partition.
		// Retain the column dependency for projected DML and evaluate one
		// result per input row, including NULL.
		expr = tree.NewOrExpr(tree.NewIsNullExpr(column), tree.NewIsNotNullExpr(column))
	case position == 0:
		expr = tree.NewComparisonExpr(tree.LESS_THAN, column, condition1)
	case isMaxValue:
		expr = tree.NewComparisonExpr(tree.GREAT_THAN_EQUAL, column, condition2)
	default:
		left := tree.NewComparisonExpr(tree.GREAT_THAN_EQUAL, column, condition2)
		right := tree.NewComparisonExpr(tree.LESS_THAN, column, condition1)
		expr = tree.NewAndExpr(left, right)
	}

	planExpr, err := p.BindExpr(expr, 0, false)
	if err != nil {
		return nil, err
	}
	return planExpr, nil
}

func (p *PartitionBinder) constructListExpression(
	ctx context.Context,
	option *tree.PartitionOption,
	column tree.Expr,
	position int,
) (*plan.Expr, error) {

	valuesIn, ok := option.Partitions[position].Values.(*tree.ValuesIn)
	if !ok || len(valuesIn.ValueList) == 0 {
		return nil, moerr.NewInvalidInput(ctx, "LIST PARTITIONING must have at least one value")
	}

	for _, value := range valuesIn.ValueList {
		if _, ok := value.(*tree.MaxValue); ok {
			return nil, moerr.NewErrMaxvalueInValuesIn(ctx)
		}
		if err := p.validatePartitionConstant(ctx, value); err != nil {
			return nil, err
		}
	}
	// helper to evaluate constant equality between two value expressions
	constEqual := func(a, b tree.Expr) (bool, error) {
		eq := tree.NewComparisonExpr(tree.NULL_SAFE_EQUAL, a, b)
		bound, err := p.BindExpr(eq, 0, false)
		if err != nil {
			return false, err
		}
		exec, err := colexec.NewExpressionExecutor(p.builder.compCtx.GetProcess(), bound)
		if err != nil {
			return false, err
		}
		defer exec.Free()
		vec, err := exec.Eval(p.builder.compCtx.GetProcess(), []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		if err != nil {
			return false, err
		}
		bs := vector.MustFixedColWithTypeCheck[bool](vec)
		if len(bs) == 0 {
			return false, nil
		}
		return bs[0], nil
	}

	// 1) ensure no duplicates within the same partition's value list
	for i := 0; i < len(valuesIn.ValueList); i++ {
		for j := 0; j < i; j++ {
			eq, err := constEqual(valuesIn.ValueList[i], valuesIn.ValueList[j])
			if err != nil {
				return nil, err
			}
			if eq {
				err := moerr.NewMultipleDefConstInListPart(ctx)
				err.SetDetail("duplicate values within the same LIST partition are not allowed")
				return nil, err
			}
		}
	}

	// 2) ensure no overlapping values with previous partitions
	for prev := 0; prev < position; prev++ {
		prevValuesIn, ok := option.Partitions[prev].Values.(*tree.ValuesIn)
		if !ok {
			return nil, moerr.NewPartitionsMustBeDefined(ctx, "LIST")
		}
		for _, pv := range prevValuesIn.ValueList {
			for _, cv := range valuesIn.ValueList {
				eq, err := constEqual(pv, cv)
				if err != nil {
					return nil, err
				}
				if eq {
					err := moerr.NewMultipleDefConstInListPart(ctx)
					err.SetDetail("LIST PARTITIONING values must be unique across partitions")
					return nil, err
				}
			}
		}
	}

	// 3) build expression: expr IN (...)
	expr := tree.NewComparisonExpr(tree.IN, column, tree.NewTuple(valuesIn.ValueList))
	planExpr, err := p.BindExpr(expr, 0, false)
	if err != nil {
		return nil, err
	}
	return planExpr, nil
}

func (p *PartitionBinder) constructHashExpression(
	_ context.Context,
	num uint64,
	hashType *tree.HashType,
	position uint64,
) (*plan.Expr, error) {

	var expr tree.Expr
	// 1) hash(column)
	// function name should be provided as unresolved column name token
	hashName := tree.NewUnresolvedColName("hash_partition")
	expr = &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(hashName),
		Exprs: tree.Exprs{hashType.Expr},
	}
	// 2) hash(column) % num
	name := tree.NewUnresolvedColName("%")
	// hash() returns uint64, keep modulo constant as uint64 to avoid cross-type issues
	arg2 := tree.NewNumVal(num, fmt.Sprintf("%d", num), false, tree.P_uint64)
	expr = &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(name),
		Exprs: tree.Exprs{expr, arg2},
	}
	// 3) hash(column) % num = position
	name = tree.NewUnresolvedColName("=")
	arg2 = tree.NewNumVal(position, fmt.Sprintf("%d", position), false, tree.P_uint64)
	expr = &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(name),
		Exprs: tree.Exprs{expr, arg2},
	}

	planExpr, err := p.BindExpr(expr, 0, false)
	if err != nil {
		return nil, err
	}
	return planExpr, nil
}

func (p *PartitionBinder) constructKeyExpression(
	_ context.Context,
	num uint64,
	keyType *tree.KeyType,
	position uint64,
) (*plan.Expr, error) {

	var expr tree.Expr
	// 1) hash(column)
	// function name should be provided as unresolved column name token
	hashName := tree.NewUnresolvedColName("hash_partition")
	expr = &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(hashName),
		Exprs: tree.Exprs{keyType.ColumnList[0]},
	}
	// 2) hash(column) % num
	name := tree.NewUnresolvedColName("%")
	// hash() returns uint64, keep modulo constant as uint64 to avoid cross-type issues
	arg2 := tree.NewNumVal(num, fmt.Sprintf("%d", num), false, tree.P_uint64)
	expr = &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(name),
		Exprs: tree.Exprs{expr, arg2},
	}
	// 3) hash(column) % num = position
	name = tree.NewUnresolvedColName("=")
	arg2 = tree.NewNumVal(position, fmt.Sprintf("%d", position), false, tree.P_uint64)
	expr = &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(name),
		Exprs: tree.Exprs{expr, arg2},
	}

	planExpr, err := p.BindExpr(expr, 0, false)
	if err != nil {
		return nil, err
	}
	return planExpr, nil
}

// PartitionColumnPositions returns distinct table ordinals in first-use order.
// The planner and both partition writers use this order for PartitionCols,
// independent of how the optimizer packs the input batch.
func PartitionColumnPositions(expr *plan.Expr) []int32 {
	var positions []int32
	_ = visitPlanExprTree(expr, func(e *plan.Expr) error {
		if col := e.GetCol(); col != nil && !slices.Contains(positions, col.ColPos) {
			positions = append(positions, col.ColPos)
		}
		return nil
	})
	return positions
}

func partitionColumns(table *plan.TableDef) []int32 {
	defs := table.GetPartition().GetPartitionDefs()
	if len(defs) == 0 {
		return nil
	}
	// The binder uses the same partition key for every predicate.
	return PartitionColumnPositions(defs[0].Def)
}
