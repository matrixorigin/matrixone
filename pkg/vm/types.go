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

package vm

import (
	"bytes"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type OpType int

const (
	Top OpType = iota
	Limit
	Order
	Group
	Window
	TimeWin
	Fill
	Output
	Offset
	Product
	Filter
	Dispatch
	Connector
	Projection

	HashJoin
	LoopJoin
	IndexJoin
	DedupJoin
	RightDedupJoin

	HashBuild
	IndexBuild

	Merge
	MergeTop
	MergeLimit
	MergeOrder
	MergeGroup
	MergeOffset
	MergeRecursive
	MergeCTE
	Partition

	Deletion
	Insert
	External
	_ // reserved: former Source opcode; keep later wire values stable
	MultiUpdate
	PartitionInsert
	PartitionDelete
	PartitionMultiUpdate

	Minus
	Intersect
	IntersectAll
	UnionAll

	TableFunction
	TableScan
	ValueScan
	// MergeBlock is used to recieve S3 block metLoc Info, and write
	// them to S3
	MergeBlock
	// MergeDelete is used to recieve S3 Blcok Delete Info from remote Cn
	MergeDelete
	FuzzyFilter
	PreInsert
	PreInsertUnique
	PreInsertSecondaryIndex
	// LastInstructionOp is not a true operator and must set at last.
	// It was used by unit testing to ensure that
	// all functions related to instructions can reach 100% coverage.
	LastInstructionOp

	// LockOp is used to add locks to lockservice for pessimistic transactions.
	// Operator that encounters a write conflict will block until the previous
	// transaction has released the lock
	LockOp

	Shuffle
	_ // reserved: former ShuffleV2 opcode; keep later wire values stable

	Sample
	ProductL2
	Mock
	Apply
	PostDml
	IcebergWrite
	TableClone
	MongoScan
	// ShuffleStable is a wire-only capability marker. New decoders rebuild the
	// ordinary Shuffle operator from it; older decoders reject the unknown
	// opcode before execution instead of silently using legacy key ownership.
	// Keep its numeric value stable and append future opcodes after it.
	ShuffleStable
	// PreInsertAutoIDCache is a wire-only marker for the opt-in table policy.
	// Old decoders reject it rather than silently discarding AutoIdCache.
	PreInsertAutoIDCache
	_ // reserved: was AdaptiveTop (coordinator-local); keeps the values after it
	// MinusAll is appended to preserve all existing remote operator wire values.
	MinusAll
	// VectorQuery and its materialized source are coordinator-local only.
	VectorQuery
	// Dependent owns coordinator-local parameter programs and continuations.
	Dependent
	// MembershipCollect collects the membership keys of one build pipeline for its local
	// hash build; it is never encoded for a remote CN.
	MembershipCollect
	// LookupJoin joins the rounds of a recursive CTE with a table by key; it runs on the
	// coordinator and is never encoded for a remote CN.
	LookupJoin
	// OpTypeEnd is the exclusive upper bound for executable operator types.
	// New operator types must be added before it.
	OpTypeEnd
)

var OperatorToStrMap map[OpType]string
var StrToOperatorMap map[string]OpType
var MinorOpMap map[string]bool
var MajorOpMap map[string]bool

func init() {
	// Initialize OperatorToStrMap
	OperatorToStrMap = map[OpType]string{
		Top:                     "Top",
		Limit:                   "Limit",
		Order:                   "Order",
		Group:                   "Group",
		Window:                  "Window",
		TimeWin:                 "TimeWin",
		Fill:                    "Fill",
		Output:                  "Output",
		Offset:                  "Offset",
		Product:                 "Product",
		Filter:                  "Filter",
		Dispatch:                "Dispatch",
		Connector:               "Connector",
		Projection:              "Projection",
		HashJoin:                "HashJoin",
		LoopJoin:                "LoopJoin",
		IndexJoin:               "IndexJoin",
		DedupJoin:               "DedupJoin",
		RightDedupJoin:          "RightDedupJoin",
		IndexBuild:              "IndexBuild",
		Merge:                   "Merge",
		MergeTop:                "MergeTop",
		MergeLimit:              "MergeLimit",
		MergeOrder:              "MergeOrder",
		MergeGroup:              "MergeGroup",
		MergeOffset:             "MergeOffset",
		MergeRecursive:          "MergeRecursive",
		MergeCTE:                "MergeCTE",
		Partition:               "Partition",
		Deletion:                "Deletion",
		Insert:                  "Insert",
		External:                "External",
		MultiUpdate:             "MultiUpdate",
		PartitionInsert:         "PartitionInsert",
		PartitionDelete:         "PartitionDelete",
		PartitionMultiUpdate:    "PartitionMultiUpdate",
		Minus:                   "Minus",
		Intersect:               "Intersect",
		IntersectAll:            "IntersectAll",
		UnionAll:                "UnionAll",
		HashBuild:               "HashBuild",
		TableFunction:           "TableFunction",
		TableScan:               "TableScan",
		ValueScan:               "ValueScan",
		MergeBlock:              "MergeBlock",
		MergeDelete:             "MergeDelete",
		FuzzyFilter:             "FuzzyFilter",
		PreInsert:               "PreInsert",
		PreInsertUnique:         "PreInsertUnique",
		PreInsertSecondaryIndex: "PreInsertSecondaryIndex",
		LastInstructionOp:       "LastInstructionOp",
		LockOp:                  "LockOp",
		Shuffle:                 "Shuffle",
		Sample:                  "Sample",
		ProductL2:               "ProductL2",
		Mock:                    "Mock",
		Apply:                   "Apply",
		PostDml:                 "PostDml",
		IcebergWrite:            "IcebergWrite",
		TableClone:              "TableClone",
		MongoScan:               "MongoScan",
		ShuffleStable:           "ShuffleStable",
		PreInsertAutoIDCache:    "PreInsertAutoIDCache",
		VectorQuery:             "VectorQuery",
		Dependent:               "Dependent",
		MembershipCollect:       "MembershipCollect",
		LookupJoin:              "LookupJoin",
		MinusAll:                "MinusAll",
	}

	// Initialize StrToOperatorMap
	StrToOperatorMap = make(map[string]OpType)
	for op, str := range OperatorToStrMap {
		StrToOperatorMap[str] = op
	}

	// Initialize MinorOpMap (small impact on time consumption)
	MinorOpMap = map[string]bool{
		OperatorToStrMap[HashBuild]:  true,
		OperatorToStrMap[IndexBuild]: true,
		OperatorToStrMap[Filter]:     true,
		OperatorToStrMap[MergeGroup]: true,
		OperatorToStrMap[MergeOrder]: true,
	}

	// Initialize MajorOpMap (large impact on time consumption)
	MajorOpMap = map[string]bool{
		OperatorToStrMap[TableScan]: true,
		OperatorToStrMap[External]:  true,
		OperatorToStrMap[MongoScan]: true,
		OperatorToStrMap[Order]:     true,
		OperatorToStrMap[Window]:    true,
		OperatorToStrMap[Group]:     true,
		OperatorToStrMap[HashJoin]:  true,
		OperatorToStrMap[LoopJoin]:  true,
		OperatorToStrMap[Product]:   true,
		OperatorToStrMap[ProductL2]: true,
	}
}

func (op OpType) String() string {
	str := OperatorToStrMap[op]
	if str == "" {
		str = "Unknown"
	}

	return str
}

type Operator interface {
	// Free release all the memory allocated from mPool in an operator.
	// pipelineFailed marks the process status of the pipeline when the method is called.
	Free(proc *process.Process, pipelineFailed bool, err error)

	// Reset clean all the memory that can be reused.
	Reset(proc *process.Process, pipelineFailed bool, err error)

	// String returns the string representation of an operator.
	String(buf *bytes.Buffer)

	// OpType returns the OpType of an operator.
	OpType() OpType

	//Prepare prepares an operator for execution.
	Prepare(proc *process.Process) error

	//Call calls an operator.
	Call(proc *process.Process) (CallResult, error)

	//Release an operator
	Release()

	// OperatorBase methods
	SetInfo(info *OperatorInfo)
	AppendChild(child Operator)

	GetOperatorBase() *OperatorBase
	ExecProjection(proc *process.Process, input *batch.Batch) (*batch.Batch, error)
}

// RejectAllInputPruner reports whether a parent that rejects every row may
// return an empty result without calling this operator subtree. Prepare, Reset,
// and Free still run normally; unknown operators must retain legacy behavior.
type RejectAllInputPruner interface {
	CanPruneInputForRejectAll() bool
}

func CanPruneInputForRejectAll(op Operator) bool {
	pruner, ok := op.(RejectAllInputPruner)
	return ok && pruner.CanPruneInputForRejectAll()
}

type OperatorBase struct {
	OperatorInfo
	OpAnalyzer process.Analyzer
	Children   []Operator
}

// ExecProjection returns the input unchanged for operators without projection work.
// Operators with projection work override this default.
func (o *OperatorBase) ExecProjection(_ *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (o *OperatorBase) SetInfo(info *OperatorInfo) {
	o.OperatorInfo = *info
}

func (o *OperatorBase) NumChildren() int {
	return len(o.Children)
}

func (o *OperatorBase) AppendChild(child Operator) {
	o.Children = append(o.Children, child)
}

func (o *OperatorBase) ResetChildren() {
	o.Children = o.Children[:0]
}

func (o *OperatorBase) SetChild(child Operator, idx int) {
	o.Children[idx] = child
}

func (o *OperatorBase) SetChildren(children []Operator) {
	o.Children = children
}

func (o *OperatorBase) GetChildren(idx int) Operator {
	return o.Children[idx]
}

// GetChild returns a child only when the operator tree contains the requested
// edge. Remote pipeline recovery can reject an incomplete operator tree with a
// normal execution error instead of letting a direct slice access panic.
func GetChild(op Operator, idx int) (Operator, error) {
	if op == nil {
		return nil, moerr.NewInternalErrorNoCtx("cannot get a child from a nil operator")
	}
	base := op.GetOperatorBase()
	if idx < 0 || idx >= base.NumChildren() {
		return nil, moerr.NewInternalErrorNoCtxf(
			"operator %v is missing child %d (has %d children)",
			op.OpType(), idx, base.NumChildren())
	}
	child := base.GetChildren(idx)
	if child == nil {
		return nil, moerr.NewInternalErrorNoCtxf(
			"operator %v has a nil child at index %d", op.OpType(), idx)
	}
	return child, nil
}

func (o *OperatorBase) GetCnAddr() string {
	return o.CnAddr
}

func (o *OperatorBase) SetCnAddr(cnAddr string) {
	o.CnAddr = cnAddr
}

func (o *OperatorBase) GetOperatorID() int32 {
	return o.OperatorID
}

func (o *OperatorBase) SetOperatorID(operatorID int32) {
	o.OperatorID = operatorID
}

func (o *OperatorBase) GetParalleID() int32 {
	return o.ParallelID
}

func (o *OperatorBase) SetParalleID(paralledID int32) {
	o.ParallelID = paralledID
}

func (o *OperatorBase) GetMaxParallel() int32 {
	return o.MaxParallel
}

func (o *OperatorBase) SetMaxParallel(maxParallel int32) {
	o.MaxParallel = maxParallel
}

func (o *OperatorBase) GetIdx() int {
	return o.Idx
}

func (o *OperatorBase) SetIdx(idx int) {
	o.Idx = idx
}

func (o *OperatorBase) GetIsFirst() bool {
	return o.IsFirst
}

func (o *OperatorBase) SetIsFirst(isFirst bool) {
	o.IsFirst = isFirst
}

func (o *OperatorBase) GetIsLast() bool {
	return o.IsLast
}

func (o *OperatorBase) SetIsLast(isLast bool) {
	o.IsLast = isLast
}

func (o *OperatorBase) SetAnalyzeControl(nodeIdx int, isFirst bool) {
	o.Idx = nodeIdx
	o.IsFirst = isFirst
}

var CancelResult = CallResult{
	Status: ExecStop,
}

func CancelCheck(proc *process.Process) (error, bool) {
	select {
	case <-proc.Ctx.Done():
		return proc.Ctx.Err(), true
	default:
		return nil, false
	}
}

func Exec(op Operator, proc *process.Process) (CallResult, error) {
	if err, isCancel := CancelCheck(proc); isCancel {
		return CancelResult, err
	}
	analyzer := op.GetOperatorBase().OpAnalyzer
	analyzer.Start()
	defer analyzer.Stop()
	result, err := op.Call(proc)
	if err != nil {
		return result, err
	}
	if result.Status == ExecYield {
		return result, nil
	}
	result.Batch, err = op.ExecProjection(proc, result.Batch)
	analyzer.Output(result.Batch)
	return result, err
}

func ChildrenCall(op Operator, proc *process.Process, anal process.Analyzer) (CallResult, error) {
	beforeChildrenCall := time.Now()
	defer anal.ChildrenCallStop(beforeChildrenCall)
	result, err := Exec(op, proc)
	if err == nil {
		anal.Input(result.Batch)
	}
	return result, err
}

type ExecStatus int

const (
	ExecStop ExecStatus = iota
	ExecNext
	ExecHasMore
	// ExecYield is local to continuation-adapted kernels. No EOF or error has
	// occurred: the kernel has saved its state and needs another input batch.
	ExecYield
)

type CtrState int

const (
	Build CtrState = iota
	Eval
	EvalReset
	End
)

type CallResult struct {
	Status ExecStatus
	Batch  *batch.Batch
}

func NewCallResult() CallResult {
	return CallResult{
		Status: ExecNext,
	}
}

type OperatorInfo struct {
	Idx     int // plan node index to which the pipeline operator belongs
	IsFirst bool
	IsLast  bool

	CnAddr      string
	OperatorID  int32
	ParallelID  int32
	MaxParallel int32
}

func (info OperatorInfo) GetAddress() message.MessageAddress {
	return message.MessageAddress{
		CnAddr:     info.CnAddr,
		OperatorID: info.OperatorID,
		ParallelID: info.ParallelID,
	}
}

type ModificationArgument interface {
	GetAffectedRows() uint64
}

// AnalyzedNode is the statistics of one plan node that an operator executes
// itself, outside its Children.
type AnalyzedNode struct {
	Idx      int // plan node index
	IsFirst  bool
	IsLast   bool
	Analyzer process.Analyzer
}

// PrivateAnalysis is implemented by an operator that executes plan nodes
// outside its Children. EXPLAIN ANALYZE publishes their statistics as if those
// nodes were the operator's children.
type PrivateAnalysis interface {
	AnalyzedNodes() []AnalyzedNode
}

// doHandleAllOp function uses post traversal to recursively process nodes in the operand tree.
// In post traversal, all child nodes are recursively processed first, and then the current node is processed.
func doHandleAllOp(parentOp Operator, op Operator, opHandle func(parentOp Operator, op Operator) error) (err error) {
	if op == nil {
		return nil
	}
	numChildren := op.GetOperatorBase().NumChildren()

	for i := range numChildren {
		if err = doHandleAllOp(op, op.GetOperatorBase().GetChildren(i), opHandle); err != nil {
			return err
		}
	}
	return opHandle(parentOp, op)
}

func HandleAllOp(rootOp Operator, opHandle func(parentOp Operator, op Operator) error) (err error) {
	return doHandleAllOp(nil, rootOp, opHandle)
}

func HandleLeafOp(parentOp Operator, op Operator, opHandle func(leafOpParent Operator, leafOp Operator) error) (err error) {
	if op == nil {
		return nil
	}
	numChildren := op.GetOperatorBase().NumChildren()
	if numChildren == 0 {
		return opHandle(parentOp, op)
	}
	for i := range numChildren {
		if err := HandleLeafOp(op, op.GetOperatorBase().GetChildren(i), opHandle); err != nil {
			return err
		}
	}
	return nil
}

// suppose that the op tree is like a list, only one leaf child
func GetLeafOp(op Operator) Operator {
	if op == nil {
		return nil
	}
	if op.GetOperatorBase().NumChildren() == 0 {
		return op
	}
	return GetLeafOp(op.GetOperatorBase().GetChildren(0))
}

// suppose that the op tree is like a list, only one leaf child
func GetLeafOpParent(parentOp Operator, op Operator) Operator {
	if op == nil {
		return nil
	}
	if op.GetOperatorBase().NumChildren() == 0 {
		return parentOp
	}
	return GetLeafOpParent(op, op.GetOperatorBase().GetChildren(0))
}
