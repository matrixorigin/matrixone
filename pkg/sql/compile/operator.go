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

package compile

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	icebergapi "github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/apply"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dedupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/deletion"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/externalwrite"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/fill"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/filter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/fuzzyfilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/icebergwrite"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/indexbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/indexjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/insert"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersect"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/intersectall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/loopjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/membershipcollect"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergeblock"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergecte"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergeorder"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergerecursive"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergetop"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/minus"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/minusall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mongoscan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/multi_update"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/offset"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/order"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/output"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/postdml"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/preinsert"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/preinsertsecondaryindex"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/preinsertunique"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/product"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/productl2"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/rightdedupjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/sample"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_clone"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/timewin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/top"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/unionall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/stage/stageutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const loadMergeReceiverChannelBufferSize = 1

var constBat *batch.Batch

func init() {
	constBat = batch.NewWithSize(0)
	constBat.SetRowCount(1)
}

func mergeReceiverChannelBufferSize(s *Scope) int {
	if s != nil && s.Proc != nil && s.Proc.Base.LoadTag {
		return loadMergeReceiverChannelBufferSize
	}
	if s == nil || s.NodeInfo.Mcpu < 1 {
		return 1
	}
	return s.NodeInfo.Mcpu
}

type operatorDupContext struct {
	shufflePools       map[*shuffle.Shuffle]*shuffle.ShufflePool
	hashJoinMailboxes  map[*hashjoin.HashJoin]*hashjoin.BitmapMailbox
	hashJoinFacts      map[*hashjoin.HashJoin]*hashjoin.ListFacts
	loopJoinMailboxes  map[*loopjoin.LoopJoin]*hashjoin.BitmapMailbox
	dedupJoinMailboxes map[*dedupjoin.DedupJoin]*dedupjoin.WorkerJoinMailbox
	windowTotals       map[*window.Window]*window.TotalExchange
}

func newOperatorDupContext() *operatorDupContext {
	return &operatorDupContext{
		shufflePools:       make(map[*shuffle.Shuffle]*shuffle.ShufflePool),
		hashJoinMailboxes:  make(map[*hashjoin.HashJoin]*hashjoin.BitmapMailbox),
		hashJoinFacts:      make(map[*hashjoin.HashJoin]*hashjoin.ListFacts),
		loopJoinMailboxes:  make(map[*loopjoin.LoopJoin]*hashjoin.BitmapMailbox),
		dedupJoinMailboxes: make(map[*dedupjoin.DedupJoin]*dedupjoin.WorkerJoinMailbox),
		windowTotals:       make(map[*window.Window]*window.TotalExchange),
	}
}

func dupOperatorRecursivelyWithContext(sourceOp vm.Operator, index int, maxParallel int, dupCtx *operatorDupContext) vm.Operator {
	op := dupOperatorWithContext(sourceOp, index, maxParallel, dupCtx)
	opBase := op.GetOperatorBase()
	numChildren := sourceOp.GetOperatorBase().NumChildren()
	for i := 0; i < numChildren; i++ {
		child := sourceOp.GetOperatorBase().GetChildren(i)
		opBase.AppendChild(dupOperatorRecursivelyWithContext(child, index, maxParallel, dupCtx))
	}
	return op
}

func dupOperator(sourceOp vm.Operator, index int, maxParallel int) vm.Operator {
	return dupOperatorWithContext(sourceOp, index, maxParallel, newOperatorDupContext())
}

func dupOperatorWithContext(sourceOp vm.Operator, index int, maxParallel int, dupCtx *operatorDupContext) vm.Operator {
	srcOpBase := sourceOp.GetOperatorBase()
	info := vm.OperatorInfo{
		Idx:         srcOpBase.Idx,
		IsFirst:     srcOpBase.IsFirst,
		IsLast:      srcOpBase.IsLast,
		CnAddr:      srcOpBase.CnAddr,
		OperatorID:  srcOpBase.OperatorID,
		MaxParallel: int32(maxParallel),
		ParallelID:  int32(index),
	}
	switch sourceOp.OpType() {
	case vm.HashBuild:
		t := sourceOp.(*hashbuild.HashBuild)
		op := hashbuild.NewArgument()
		op.NeedHashMap = t.NeedHashMap
		op.HashOnPK = t.HashOnPK
		op.NeedBatches = t.NeedBatches
		op.NeedAllocateSels = t.NeedAllocateSels
		op.MembershipProbe = t.MembershipProbe
		op.IsShuffle = t.IsShuffle
		op.Conditions = t.Conditions
		op.OwnsConstantFilterDiagnostics = t.OwnsConstantFilterDiagnostics
		op.JoinDiagnostic = t.JoinDiagnostic
		op.JoinMapTag = t.JoinMapTag
		op.JoinMapRefCnt = t.JoinMapRefCnt
		op.NullAwareOuter = t.NullAwareOuter
		if t.IsShuffle && t.ShuffleIdx == -1 {
			op.ShuffleIdx = int32(index)
		} else {
			op.ShuffleIdx = t.ShuffleIdx
		}
		op.RuntimeFilterSpec = t.RuntimeFilterSpec
		op.OptionalRuntimeFilterMaxKeyBytes = t.OptionalRuntimeFilterMaxKeyBytes
		op.SpillThreshold = t.SpillThreshold
		op.IsDedup = t.IsDedup
		op.LocalDedupSpill = t.LocalDedupSpill
		op.LocalSpillKeyFilter = t.LocalSpillKeyFilter
		op.DedupBuildKeepLast = t.DedupBuildKeepLast
		op.OnDuplicateAction = t.OnDuplicateAction
		op.DedupColTypes = t.DedupColTypes
		op.DedupKeyExprs = t.DedupKeyExprs
		op.DedupColName = t.DedupColName
		op.AuxiliaryRowIdColIdx = t.AuxiliaryRowIdColIdx
		op.DelColIdx = t.DelColIdx
		op.DedupDeleteMarkerColIdx = t.DedupDeleteMarkerColIdx
		op.DedupDeleteKeepColIdxList = t.DedupDeleteKeepColIdxList
		op.TrackNullKeys = t.TrackNullKeys
		op.LocalDomain, op.LocalDomainID, op.LocalDomainSources = t.LocalDomain, t.LocalDomainID, t.LocalDomainSources
		op.MarkWitnessCond = t.MarkWitnessCond
		op.SetInfo(&info)
		return op

	case vm.Group:
		t := sourceOp.(*group.Group)
		op := group.NewArgument()
		op.NeedEval = t.NeedEval
		op.MembershipThreshold, op.MembershipKeyIndex = t.MembershipThreshold, t.MembershipKeyIndex
		op.SpillMem = t.SpillMem
		op.LocalAutoSpillShares = t.LocalAutoSpillShares
		op.GroupingFlag = t.GroupingFlag
		op.DynamicGrouping = t.DynamicGrouping
		op.SortRollup = t.SortRollup
		op.GroupBy = t.GroupBy
		op.GroupByHashKey = t.GroupByHashKey
		op.Aggs = t.Aggs
		op.ProjectList = t.ProjectList
		op.SetInfo(&info)
		return op
	case vm.Sample:
		t := sourceOp.(*sample.Sample)
		op := t.SampleDup()
		op.SetInfo(&info)
		return op
	case vm.HashJoin:
		t := sourceOp.(*hashjoin.HashJoin)
		op := hashjoin.NewArgument()
		op.ExistenceOnly = t.ExistenceOnly
		op.JoinType = t.JoinType
		op.IsRightJoin = t.IsRightJoin
		op.NullAwareOuter = t.NullAwareOuter
		op.NullAwareList = t.NullAwareList
		op.NonEqCond = t.NonEqCond
		op.OwnsConstantFilterDiagnostics = t.OwnsConstantFilterDiagnostics
		op.JoinDiagnostic = t.JoinDiagnostic
		op.ResultCols = t.ResultCols
		op.LeftTypes = t.LeftTypes
		op.RightTypes = t.RightTypes
		op.EqConds = t.EqConds
		op.RuntimeFilterSpecs = t.RuntimeFilterSpecs
		op.JoinMapTag = t.JoinMapTag
		op.HashOnPK = t.HashOnPK
		op.CanSkipProbe = t.CanSkipProbe
		op.EmitCompressedRowCount = t.EmitCompressedRowCount
		op.IsShuffle = t.IsShuffle
		op.AsofRightCol = t.AsofRightCol
		op.AsofBuildLeft = t.AsofBuildLeft
		if !t.IsShuffle {
			mailbox := dupCtx.hashJoinMailboxes[t]
			if mailbox == nil {
				mailbox = hashjoin.NewBitmapMailbox(maxParallel)
				dupCtx.hashJoinMailboxes[t] = mailbox
			}
			op.Mailbox = mailbox
			op.NumCPU = uint64(maxParallel)
			op.IsMerger = (index == 0)
		}
		if t.ShuffleIdx == -1 {
			op.ShuffleIdx = int32(index)
		}
		if t.IsShuffle && t.NullAwareOuter && t.ShuffleIdx == -1 {
			// The copies are the buckets of one local shuffle join: they share
			// "the list has a row".
			facts := dupCtx.hashJoinFacts[t]
			if facts == nil {
				facts = hashjoin.NewListFacts(maxParallel)
				dupCtx.hashJoinFacts[t] = facts
			}
			op.Facts = facts
		} else if t.Facts != nil {
			op.Facts = t.Facts // a bucket of the layout that crosses pipelines
		}
		op.SpillThreshold = t.SpillThreshold
		op.SetInfo(&info)
		return op

	case vm.LoopJoin:
		t := sourceOp.(*loopjoin.LoopJoin)
		op := loopjoin.NewArgument()
		op.ResultCols = t.ResultCols
		op.LeftTypes = t.LeftTypes
		op.RightTypes = t.RightTypes
		op.NonEqCond = t.NonEqCond
		op.OwnsConstantFilterDiagnostics = t.OwnsConstantFilterDiagnostics
		op.JoinMapTag = t.JoinMapTag
		op.JoinType = t.JoinType
		op.NullAware = t.NullAware
		if t.JoinType == plan.Node_OUTER && maxParallel > 1 {
			mailbox := dupCtx.loopJoinMailboxes[t]
			if mailbox == nil {
				mailbox = hashjoin.NewBitmapMailbox(maxParallel)
				dupCtx.loopJoinMailboxes[t] = mailbox
			}
			op.Mailbox = mailbox
			op.NumCPU = uint64(maxParallel)
			op.IsMerger = (index == 0)
		}
		op.MarkPos = t.MarkPos
		op.SetInfo(&info)
		return op

	case vm.IndexJoin:
		t := sourceOp.(*indexjoin.IndexJoin)
		op := indexjoin.NewArgument()
		op.ResultCols = t.ResultCols
		op.RuntimeFilterSpecs = t.RuntimeFilterSpecs
		op.SetInfo(&info)
		return op

	case vm.Limit:
		t := sourceOp.(*limit.Limit)
		op := limit.NewArgument()
		op.LimitExpr = t.LimitExpr
		op.WithFoundRows(t.IsFoundRowsOwner())
		op.WithFoundRowsDrain(t.DrainsForFoundRows())
		op.SetInfo(&info)
		return op

	case vm.Offset:
		t := sourceOp.(*offset.Offset)
		op := offset.NewArgument()
		op.OffsetExpr = t.OffsetExpr
		op.WithFoundRows(t.IsFoundRowsOwner())
		op.SetInfo(&info)
		return op
	case vm.Order:
		t := sourceOp.(*order.Order)
		op := order.NewArgument()
		op.OrderBySpec = t.OrderBySpec
		op.ScanCutoffLimit = t.ScanCutoffLimit
		op.ScanCutoffTag = t.ScanCutoffTag
		op.ScanCutoff = t.ScanCutoff
		op.SetInfo(&info)
		return op
	case vm.Product:
		t := sourceOp.(*product.Product)
		op := product.NewArgument()
		op.Result = t.Result
		op.IsShuffle = t.IsShuffle
		op.JoinMapTag = t.JoinMapTag
		op.SetInfo(&info)
		return op
	case vm.ProductL2:
		t := sourceOp.(*productl2.Productl2)
		op := productl2.NewArgument()
		op.Result = t.Result
		op.OnExpr = t.OnExpr
		op.JoinMapTag = t.JoinMapTag
		op.VectorOpType = t.VectorOpType
		op.Ignored = t.Ignored
		op.SetInfo(&info)
		return op
	case vm.Projection:
		t := sourceOp.(*projection.Projection)
		op := projection.NewArgument()
		op.ProjectList = t.ProjectList
		op.GroupingSetCount = t.GroupingSetCount
		op.ValuesWarningRow = t.ValuesWarningRow
		op.GroupingFlags = t.GroupingFlags
		op.SetInfo(&info)
		return op
	case vm.Filter:
		t := sourceOp.(*filter.Filter)
		op := filter.NewArgument()
		op.FilterExprs = t.FilterExprs
		op.RuntimeFilterExprs = t.RuntimeFilterExprs
		op.IsAssert = t.IsAssert
		op.OnRowsRemoved = t.OnRowsRemoved
		op.OwnsConstantCastWarnings = t.OwnsConstantCastWarnings
		op.SetInfo(&info)
		return op
	case vm.Top:
		t := sourceOp.(*top.Top)
		op := top.NewArgument()
		op.Limit = t.Limit
		op.OrderedOutput = t.OrderedOutput
		if t.TopValueTag > 0 {
			op.TopValueTag = t.TopValueTag + int32(index)<<16
		}
		op.Fs = t.Fs
		op.SetInfo(&info)
		return op
	case vm.Partition:
		t := sourceOp.(*partition.Partition)
		op := partition.NewArgument()
		op.OrderBySpecs = t.OrderBySpecs
		op.Limit = t.Limit
		op.PartitionByCount = t.PartitionByCount
		op.BatchRank = t.BatchRank
		op.PreReduce = t.PreReduce
		op.WithTies = t.WithTies
		op.Algorithm = t.Algorithm
		op.SpillMem = t.SpillMem
		op.SetInfo(&info)
		return op
	case vm.Window:
		t := sourceOp.(*window.Window)
		op := window.NewArgument()
		op.WinSpecList = t.WinSpecList
		op.Fs = t.Fs
		op.Aggs = t.Aggs
		op.PartitionTopN = t.PartitionTopN
		op.SpillThreshold = t.SpillThreshold
		if t.SharedTotal {
			op.SharedTotal = true
			if dupCtx.windowTotals[t] == nil {
				dupCtx.windowTotals[t] = window.NewTotalExchange(maxParallel)
			}
			op.Total = dupCtx.windowTotals[t]
		}
		op.SetInfo(&info)
		return op
	case vm.MergeTop:
		t := sourceOp.(*mergetop.MergeTop)
		op := mergetop.NewArgument()
		op.Limit = t.Limit
		op.Fs = t.Fs
		op.OrderedStreams = t.OrderedStreams
		op.SetInfo(&info)
		return op
	case vm.MergeOrder:
		t := sourceOp.(*mergeorder.MergeOrder)
		op := mergeorder.NewArgument()
		op.OrderBySpecs = t.OrderBySpecs
		op.SpillThreshold = t.SpillThreshold
		op.SetInfo(&info)
		return op
	case vm.Intersect:
		t := sourceOp.(*intersect.Intersect)
		op := intersect.NewArgument()
		op.SharedProbe = t.SharedProbe
		op.KeyExprs = t.KeyExprs
		op.SetInfo(&info)
		return op
	case vm.Minus: // 2
		t := sourceOp.(*minus.Minus)
		op := minus.NewArgument()
		op.KeyExprs = t.KeyExprs
		op.SetInfo(&info)
		return op
	case vm.MinusAll:
		t := sourceOp.(*minusall.MinusAll)
		op := minusall.NewArgument()
		op.KeyExprs = t.KeyExprs
		op.SetInfo(&info)
		return op
	case vm.IntersectAll:
		t := sourceOp.(*intersectall.IntersectAll)
		op := intersectall.NewArgument()
		op.KeyExprs = t.KeyExprs
		op.SetInfo(&info)
		return op
	case vm.Merge:
		t := sourceOp.(*merge.Merge)
		op := merge.NewArgument()
		op.SinkScan = t.SinkScan
		op.Partial = t.Partial
		op.StartIDX = t.StartIDX
		op.EndIDX = t.EndIDX
		op.MaterializedSource = t.MaterializedSource
		op.MaterializedReaderID = t.MaterializedReaderID
		op.ReplaceWinners = t.ReplaceWinners
		op.SetInfo(&info)
		return op
	case vm.MergeRecursive:
		op := mergerecursive.NewArgument()
		op.SetInfo(&info)
		return op
	case vm.MergeCTE:
		t := sourceOp.(*mergecte.MergeCTE)
		op := mergecte.NewArgument().WithNodeCnt(t.NodeCnt).WithDistinct(t.Distinct).WithDedupKeys(t.DedupKeys).
			WithWorkers(t.Workers)
		op.FirstVisitKeys, op.FirstVisitBound = t.FirstVisitKeys, t.FirstVisitBound
		op.SetInfo(&info)
		return op
	case vm.TableFunction:
		t := sourceOp.(*table_function.TableFunction)
		op := table_function.NewArgument()
		op.FuncName = t.FuncName
		op.Args = t.Args
		op.OffsetTotal = t.OffsetTotal
		op.Rets = t.Rets
		op.CanOpt = t.CanOpt
		op.Attrs = t.Attrs
		op.Params = t.Params
		op.IsSingle = t.IsSingle
		op.IndexMaintenance = t.IndexMaintenance.Clone()
		op.Limit = t.Limit
		op.SetInfo(&info)
		if op.FuncName == "generate_series" {
			op.GenerateSeriesCtrNumState(t.OffsetTotal[index][0], t.OffsetTotal[index][1], t.GetGenerateSeriesCtrNumStateStep(), t.OffsetTotal[index][0])
		}
		return op
	case vm.External:
		t := sourceOp.(*external.External)
		op := external.NewArgument().WithEs(
			&external.ExternalParam{
				ExParamConst: external.ExParamConst{
					Attrs:                  t.Es.Attrs,
					Cols:                   t.Es.Cols,
					ColumnListLen:          t.Es.ColumnListLen,
					Idx:                    index,
					CreateSql:              t.Es.CreateSql,
					FileList:               t.Es.FileList,
					FileSize:               t.Es.FileSize,
					FileOffsetTotal:        t.Es.FileOffsetTotal,
					ParquetRowGroupShards:  t.Es.ParquetRowGroupShards,
					ParquetWholeFileFanout: t.Es.ParquetWholeFileFanout,
					Extern:                 t.Es.Extern,
					StrictSqlMode:          t.Es.StrictSqlMode,
					ParallelLoad:           t.Es.ParallelLoad,
					LoadEmptyNumericAsZero: t.Es.LoadEmptyNumericAsZero,
				},
				ExParam: external.ExParam{
					Filter: &external.FilterParam{
						FilterExpr: t.Es.Filter.FilterExpr,
					},
					Fileparam: &external.ExFileparam{
						End:       t.Es.Fileparam.End,
						FileCnt:   t.Es.Fileparam.FileCnt,
						FileFin:   t.Es.Fileparam.FileFin,
						FileIndex: t.Es.Fileparam.FileIndex,
					},
				},
			},
		)
		op.HiveRuntimeProbe, op.HiveRuntimeEnabled = t.HiveRuntimeProbe, t.HiveRuntimeEnabled
		op.ProjectList = t.ProjectList
		op.SetInfo(&info)
		return op
	case vm.MongoScan:
		t := sourceOp.(*mongoscan.MongoScan)
		op := mongoscan.NewArgument().WithScan(proto.Clone(t.Scan).(*plan.MongoScan))
		op.ProjectList = t.ProjectList
		op.SetInfo(&info)
		return op
	case vm.Connector:
		srcConn := sourceOp.(*connector.Connector)
		op := connector.NewArgument()
		op.Reg = srcConn.Reg
		op.MergeSmallBatches = srcConn.MergeSmallBatches
		op.PreserveQueuedPrefixOnError = srcConn.PreserveQueuedPrefixOnError
		op.WaitForConsumer = srcConn.WaitForConsumer
		op.SetInfo(&info)
		return op
	case vm.Shuffle:
		sourceArg := sourceOp.(*shuffle.Shuffle)
		pool := dupCtx.shufflePools[sourceArg]
		if pool == nil {
			if sourceArg.OwnedOutput {
				pool = shuffle.NewOwnedShufflePool(sourceArg.BucketNum, int32(maxParallel), sourceArg.OwnedColumnCount)
			} else {
				pool = shuffle.NewShufflePool(sourceArg.BucketNum, int32(maxParallel), sourceArg.DrainAllBuckets)
			}
			dupCtx.shufflePools[sourceArg] = pool
		}
		op := shuffle.NewArgument()
		op.SetShufflePool(pool)
		op.ShuffleType = sourceArg.ShuffleType
		op.ShuffleColIdx = sourceArg.ShuffleColIdx
		op.ShuffleColMax = sourceArg.ShuffleColMax
		op.ShuffleColMin = sourceArg.ShuffleColMin
		op.BucketNum = sourceArg.BucketNum
		op.ShuffleRangeInt64 = sourceArg.ShuffleRangeInt64
		op.ShuffleRangeUint64 = sourceArg.ShuffleRangeUint64
		op.ShuffleExpr = sourceArg.ShuffleExpr
		op.RuntimeFilterSpec = plan2.DeepCopyRuntimeFilterSpec(sourceArg.RuntimeFilterSpec)
		op.CurrentShuffleIdx = int32(index)
		op.DrainAllBuckets = sourceArg.DrainAllBuckets
		op.CopyNullKey = sourceArg.CopyNullKey
		op.SendRowMark = sourceArg.SendRowMark
		op.OwnedOutput = sourceArg.OwnedOutput
		op.OwnedColumnCount = sourceArg.OwnedColumnCount
		op.StringHashKey = sourceArg.StringHashKey
		op.GroupInputCols = sourceArg.GroupInputCols
		op.ShuffleKeyColumns = append([]int32(nil), sourceArg.ShuffleKeyColumns...)
		op.SetInfo(&info)
		return op
	case vm.Dispatch:
		sourceArg := sourceOp.(*dispatch.Dispatch)
		op := dispatch.NewArgument()
		op.IsSink = sourceArg.IsSink
		op.RecSink = sourceArg.RecSink
		op.RecCTE = sourceArg.RecCTE
		op.ShuffleType = sourceArg.ShuffleType
		op.ShuffleRegIdxLocal = sourceArg.ShuffleRegIdxLocal
		op.ShuffleRegIdxRemote = sourceArg.ShuffleRegIdxRemote
		op.FuncId = sourceArg.FuncId
		op.MaterializedSource = sourceArg.MaterializedSource
		op.KeyFilterSpecs = sourceArg.KeyFilterSpecs
		op.PreserveQueuedPrefixOnError = sourceArg.PreserveQueuedPrefixOnError
		op.LocalRegs = make([]*process.WaitRegister, len(sourceArg.LocalRegs))
		op.RemoteRegs = make([]colexec.ReceiveInfo, len(sourceArg.RemoteRegs))
		for j := range op.LocalRegs {
			op.LocalRegs[j] = sourceArg.LocalRegs[j]
		}
		for j := range op.RemoteRegs {
			op.RemoteRegs[j] = sourceArg.RemoteRegs[j]
		}
		op.SetInfo(&info)
		return op
	case vm.Insert:
		t := sourceOp.(*insert.Insert)
		op := insert.NewArgument()
		op.InsertCtx = t.InsertCtx
		op.ToWriteS3 = t.ToWriteS3
		// External-write inserts must stay external when a scope is parallelized;
		// each duplicated instance opens its own writer/file in Prepare.
		op.ToExternal = t.ToExternal
		op.SetInfo(&info)
		return op
	case vm.IcebergWrite:
		t := sourceOp.(*icebergwrite.IcebergWrite)
		op := icebergwrite.NewArgument(t.Request).WithCoordinatorFactory(t.Factory)
		// Factory coordinators are execution state. A parallel clone must create
		// its own scope from the factory instead of copying a possibly-open or
		// terminal coordinator from the source operator.
		if t.Factory == nil {
			op.WithCoordinator(t.Coordinator)
		}
		op.SetInfo(&info)
		return op
	case vm.PartitionInsert:
		t := sourceOp.(*insert.PartitionInsert)
		op := insert.NewPartitionInsertFrom(t)
		op.SetInfo(&info)
		return op
	case vm.PartitionDelete:
		t := sourceOp.(*deletion.PartitionDelete)
		op := deletion.NewPartitionDeleteFrom(t)
		op.SetInfo(&info)
		return op
	case vm.PartitionMultiUpdate:
		t := sourceOp.(*multi_update.PartitionMultiUpdate)
		op := multi_update.NewPartitionMultiUpdateFrom(t)
		op.SetInfo(&info)
		return op
	case vm.PreInsert:
		t := sourceOp.(*preinsert.PreInsert)
		op := preinsert.NewArgument()
		op.SchemaName = t.SchemaName
		op.TableDef = t.TableDef
		op.Attrs = t.Attrs
		op.IsOldUpdate = t.IsOldUpdate
		op.IsNewUpdate = t.IsNewUpdate
		op.HasAutoCol = t.HasAutoCol
		op.EstimatedRowCount = t.EstimatedRowCount
		op.CompPkeyExpr = t.CompPkeyExpr
		op.ClusterByExpr = t.ClusterByExpr
		op.ColOffset = t.ColOffset
		op.RejectZeroTemporal = t.RejectZeroTemporal
		op.TrackAutoIncrementGenerated = t.TrackAutoIncrementGenerated
		op.AutoIncrementGeneratedColumn = t.AutoIncrementGeneratedColumn
		op.TrackODKUResult = t.TrackODKUResult
		op.ValidatePartition = t.ValidatePartition
		op.ODKUOrdinalColumn = t.ODKUOrdinalColumn
		op.ODKUAutoIncrementColumn = t.ODKUAutoIncrementColumn
		op.HasTargetSelector = t.HasTargetSelector
		op.TargetRowNumberCol = t.TargetRowNumberCol
		op.TargetActiveCol = t.TargetActiveCol
		op.TargetRowIDCol = t.TargetRowIDCol
		op.SetInfo(&info)
		return op
	case vm.Deletion:
		t := sourceOp.(*deletion.Deletion)
		op := deletion.NewArgument()
		op.IBucket = t.IBucket
		op.Nbucket = t.Nbucket
		op.DeleteCtx = t.DeleteCtx
		op.RemoteDelete = t.RemoteDelete
		op.SegmentMap = t.SegmentMap
		op.SetInfo(&info)
		return op
	case vm.LockOp:
		t := sourceOp.(*lockop.LockOp)
		op := lockop.NewArgument()
		op.CopyTargetsFrom(t)
		op.SetChildren(nil) // make sure res.arg.children is nil
		op.SetInfo(&info)
		return op
	case vm.FuzzyFilter:
		t := sourceOp.(*fuzzyfilter.FuzzyFilter)
		op := fuzzyfilter.NewArgument()
		op.N = t.N
		op.PkName = t.PkName
		op.PkTyp = t.PkTyp
		op.BuildIdx = t.BuildIdx
		op.IfInsertFromUnique = t.IfInsertFromUnique
		op.RuntimeFilterSpec = plan2.DeepCopyRuntimeFilterSpec(t.RuntimeFilterSpec)
		op.SetInfo(&info)
		return op
	case vm.TableScan:
		t := sourceOp.(*table_scan.TableScan)
		op := table_scan.NewArgument().WithTypes(t.Types)
		op.ProjectList = t.ProjectList
		op.FilterExprs = t.FilterExprs
		op.RuntimeFilterExprs = t.RuntimeFilterExprs
		op.LocalDomainBuilds = t.LocalDomainBuilds
		op.LocalDomainProbes = t.LocalDomainProbes
		op.ReadPolicy = t.ReadPolicy
		op.PreferSmallExtentReads = t.PreferSmallExtentReads
		op.DictOutput = t.DictOutput
		op.GroupHaving = t.GroupHaving
		op.SetInfo(&info)
		return op
	case vm.ValueScan:
		t := sourceOp.(*value_scan.ValueScan)
		op := value_scan.NewArgument()
		op.ProjectList = t.ProjectList
		op.SetInfo(&info)
		return op
	case vm.Output:
		// Every copy calls the same Func, so only a parallel pipeline whose
		// Func is safe for concurrent use may place Output below duplication.
		t := sourceOp.(*output.Output)
		op := output.NewArgument().WithData(t.Data).WithFunc(t.Func).WithBlock(t.Blocking())
		op.SetInfo(&info)
		return op
	case vm.UnionAll:
		t := sourceOp.(*unionall.UnionAll)
		if t.SequentialBranches != 0 {
			panic("cannot duplicate a sequential UNION ALL scheduler")
		}
		op := unionall.NewArgument()
		op.SetInfo(&info)
		return op
	case vm.Apply:
		t := sourceOp.(*apply.Apply)
		op := apply.NewArgument()
		op.ApplyType = t.ApplyType
		op.Conditions = t.Conditions
		op.Result = t.Result
		op.Typs = t.Typs
		op.IndexSearchScan = plan2.DeepCopyIndexSearchScan(t.IndexSearchScan)
		op.VectorAttrs = slices.Clone(t.VectorAttrs)
		op.MembershipSpec = t.MembershipSpec
		op.TxnOffset = t.TxnOffset
		if t.TableFunction != nil {
			op.TableFunction = table_function.NewArgument()
			op.TableFunction.FuncName = t.TableFunction.FuncName
			op.TableFunction.Args = t.TableFunction.Args
			op.TableFunction.Rets = t.TableFunction.Rets
			op.TableFunction.Attrs = t.TableFunction.Attrs
			op.TableFunction.Params = t.TableFunction.Params
			op.TableFunction.IsSingle = t.TableFunction.IsSingle
			op.TableFunction.IndexMaintenance = t.TableFunction.IndexMaintenance.Clone()
			op.TableFunction.Limit = t.TableFunction.Limit
			op.TableFunction.SetInfo(&info)
		}
		op.SetInfo(&info)
		return op
	case vm.MultiUpdate:
		t := sourceOp.(*multi_update.MultiUpdate)
		op := multi_update.NewArgument()
		op.MultiUpdateCtx = t.MultiUpdateCtx
		op.Action = t.Action
		op.IsRemote = t.IsRemote
		op.IsOnduplicateKeyUpdate = t.IsOnduplicateKeyUpdate
		op.CountDeleteAffectRows = t.CountDeleteAffectRows
		op.RejectZeroTemporal = t.RejectZeroTemporal
		op.Engine = t.Engine
		op.SetInfo(&info)
		return op
	case vm.DedupJoin:
		t := sourceOp.(*dedupjoin.DedupJoin)
		op := dedupjoin.NewArgument()
		mailbox := dupCtx.dedupJoinMailboxes[t]
		if mailbox == nil {
			mailbox = dedupjoin.NewWorkerJoinMailbox(maxParallel)
			dupCtx.dedupJoinMailboxes[t] = mailbox
		}
		op.Mailbox = mailbox
		op.NumCPU = uint64(maxParallel)
		op.IsMerger = (index == 0)
		op.Result = t.Result
		op.LeftTypes = t.LeftTypes
		op.RightTypes = t.RightTypes
		op.Conditions = t.Conditions
		op.IsShuffle = t.IsShuffle
		op.ShuffleIdx = t.ShuffleIdx
		if t.ShuffleIdx == -1 {
			op.ShuffleIdx = int32(index)
		}
		op.RuntimeFilterSpecs = t.RuntimeFilterSpecs
		op.JoinMapTag = t.JoinMapTag
		op.OnDuplicateAction = t.OnDuplicateAction
		op.DedupBuildKeepLast = t.DedupBuildKeepLast
		op.DedupColName = t.DedupColName
		op.DedupColTypes = t.DedupColTypes
		op.DedupKeyExprs = t.DedupKeyExprs
		op.AuxiliaryRowIdColIdx = t.AuxiliaryRowIdColIdx
		op.UpdateRowChecks = t.UpdateRowChecks
		op.Parents = t.Parents
		op.CheckInsertFK = t.CheckInsertFK
		op.UpdateColIdxList = t.UpdateColIdxList
		op.UpdateColExprList = t.UpdateColExprList
		op.HasODKUAffectedRows = t.HasODKUAffectedRows
		op.AffectedRowsResultPos = t.AffectedRowsResultPos
		op.PhysicalChangedResultPos = t.PhysicalChangedResultPos
		op.UpdateCheckColIdxList = t.UpdateCheckColIdxList
		op.CountFoundRows = t.CountFoundRows
		op.EmitActionRows = t.EmitActionRows
		op.ActionFinalResultPos = t.ActionFinalResultPos
		op.ODKUResultTracking = t.ODKUResultTracking
		op.ODKUTargetAutoIncrementCol = t.ODKUTargetAutoIncrementCol
		op.ODKUGeneratedCol = t.ODKUGeneratedCol
		op.ODKUOrdinalCol = t.ODKUOrdinalCol
		op.ODKUGeneratedAutoIncrementCol = t.ODKUGeneratedAutoIncrementCol
		op.ForeignKeyChecks = make([]dedupjoin.ODKUForeignKeyCheck, len(t.ForeignKeyChecks))
		for i, check := range t.ForeignKeyChecks {
			op.ForeignKeyChecks[i] = dedupjoin.ODKUForeignKeyCheck{
				ColIdxList:           slices.Clone(check.ColIdxList),
				EligibilityResultPos: check.EligibilityResultPos,
			}
		}
		op.DelColIdx = t.DelColIdx
		op.DedupDeleteMarkerColIdx = t.DedupDeleteMarkerColIdx
		op.DedupDeleteKeepColIdxList = t.DedupDeleteKeepColIdxList
		op.SpillThreshold = t.SpillThreshold
		op.OldColCapturePlaceholderIdxList = t.OldColCapturePlaceholderIdxList
		op.OldColCaptureProbeIdxList = t.OldColCaptureProbeIdxList
		op.SetInfo(&info)
		return op
	case vm.RightDedupJoin:
		t := sourceOp.(*rightdedupjoin.RightDedupJoin)
		op := rightdedupjoin.NewArgument()
		op.Result = t.Result
		op.LeftTypes = t.LeftTypes
		op.RightTypes = t.RightTypes
		op.Conditions = t.Conditions
		op.IsShuffle = t.IsShuffle
		op.ShuffleIdx = t.ShuffleIdx
		if t.ShuffleIdx == -1 {
			op.ShuffleIdx = int32(index)
		}
		op.RuntimeFilterSpecs = t.RuntimeFilterSpecs
		op.JoinMapTag = t.JoinMapTag
		op.OnDuplicateAction = t.OnDuplicateAction
		op.InputKeysUnique = t.InputKeysUnique
		op.DedupColName = t.DedupColName
		op.DedupColTypes = t.DedupColTypes
		op.DedupKeyExprs = t.DedupKeyExprs
		op.UpdateColIdxList = t.UpdateColIdxList
		op.UpdateColExprList = t.UpdateColExprList
		op.DelColIdx = t.DelColIdx
		op.SpillThreshold = t.SpillThreshold
		op.SetInfo(&info)
		return op
	case vm.PostDml:
		t := sourceOp.(*postdml.PostDml)
		op := postdml.NewArgument()
		op.PostDmlCtx = t.PostDmlCtx
		op.SetInfo(&info)
		return op
	case vm.MembershipCollect:
		t := sourceOp.(*membershipcollect.MembershipCollect)
		op := membershipcollect.NewArgument(t.KeyCol, t.KeyType, t.Required, t.Group)
		op.SetInfo(&info)
		return op
	}
	panic(fmt.Sprintf("unexpected instruction type '%d' to dup", sourceOp.OpType()))
}

func constructRestrict(node *plan.Node, filterExprs []*plan.Expr) *filter.Filter {
	op := filter.NewArgument()
	op.FilterExprs = filterExprs
	op.IsEnd = node.IsEnd
	op.IsAssert = node.NodeType == plan.Node_ASSERT && isAssertExpressionList(filterExprs)
	if node.ExtraOptions == plan2.ReplaceWinnersOption {
		op.OnRowsRemoved = (*process.Process).RecordReplaceDisplacements
	}
	return op
}

func isAssertExpressionList(exprs []*plan.Expr) bool {
	if len(exprs) == 0 {
		return false
	}
	for _, expr := range exprs {
		function := expr.GetF()
		switch function.GetFunc().GetObjName() {
		case "_check_constraint_assert", "_not_null_assert":
		default:
			return false
		}
	}
	return true
}

func constructDeletion(
	proc *process.Process,
	node *plan.Node,
	eng engine.Engine,
) (vm.Operator, error) {
	oldCtx := node.DeleteCtx
	delCtx := &deletion.DeleteCtx{
		Ref:             oldCtx.Ref,
		RowIdIdx:        int(oldCtx.RowIdIdx),
		CanTruncate:     oldCtx.CanTruncate,
		AddAffectedRows: oldCtx.AddAffectedRows,
		PrimaryKeyIdx:   int(oldCtx.PrimaryKeyIdx),
		Engine:          eng,
	}

	op := deletion.NewArgument()
	op.DeleteCtx = delCtx

	ps := proc.GetPartitionService()
	if !ps.Enabled() || !features.IsPartitioned(oldCtx.TableDef.FeatureFlag) {
		return op, nil
	}
	return deletion.NewPartitionDelete(op, oldCtx.TableDef.TblId), nil
}

func constructFuzzyFilter(node, tableScan, sinkScan *plan.Node) *fuzzyfilter.FuzzyFilter {
	pkName := node.TableDef.Pkey.PkeyColName
	var pkTyp plan.Type
	if pkName == catalog.CPrimaryKeyColName {
		pkTyp = node.TableDef.Pkey.CompPkeyCol.Typ
	} else {
		cols := node.TableDef.Cols
		for _, c := range cols {
			if c.Name == pkName {
				pkTyp = c.Typ
			}
		}
	}
	// The fuzzy-filter children may project a key identity expression whose
	// type differs from the stored column. FLOAT/DOUBLE primary keys use
	// serial(...) bytes, and the operator must allocate/hash that actual type.
	if len(sinkScan.ProjectList) > 0 {
		pkTyp = sinkScan.ProjectList[0].Typ
	} else if len(tableScan.ProjectList) > 0 {
		pkTyp = tableScan.ProjectList[0].Typ
	}

	op := fuzzyfilter.NewArgument()
	op.PkName = pkName
	op.PkTyp = pkTyp
	op.IfInsertFromUnique = node.IfInsertFromUnique

	costRatio := tableScan.Stats.Cost / sinkScan.Stats.Cost
	buildOnTable := node.FuzzyBuildSide ==
		plan.Node_FUZZY_BUILD_SIDE_TABLE ||
		(node.FuzzyBuildSide ==
			plan.Node_FUZZY_BUILD_SIDE_UNSPECIFIED &&
			!math.IsNaN(costRatio) &&
			costRatio < 0.3)
	if buildOnTable {
		// build on tableScan, because the existing data is significantly less than the data to be inserted
		// this will happend
		op.BuildIdx = 0
		if op.IfInsertFromUnique {
			// probe on sinkScan with test
			op.N = tableScan.Stats.Cost
		} else {
			// probe on sinkScan with test and add
			op.N = sinkScan.Stats.Cost + tableScan.Stats.Cost
		}
	} else {
		// build on sinkScan, as tableScan can guarantee uniqueness, probe on tableScan with test
		op.BuildIdx = 1
		op.N = sinkScan.Stats.Cost
	}

	// currently can not build runtime filter on table scan and probe it on sink scan
	// so only use runtime filter when build on sink scan
	if op.BuildIdx == 1 {
		if len(node.RuntimeFilterBuildList) > 0 {
			op.RuntimeFilterSpec = node.RuntimeFilterBuildList[0]
		}
	} else {
		tableScan.RuntimeFilterProbeList = nil
		node.RuntimeFilterBuildList = nil
	}
	return op
}

func constructPreInsert(nodes []*plan.Node, node *plan.Node, eng engine.Engine, proc *process.Process) (*preinsert.PreInsert, error) {
	preCtx := node.PreInsertCtx
	if err := incrservice.CheckAutoIDCache(proc.Ctx, proc.GetService(), preCtx.TableDef.GetAutoIdCache()); err != nil {
		return nil, err
	}
	schemaName := preCtx.Ref.SchemaName
	var err error

	//var attrs []string
	attrs := make([]string, 0)
	ctx := proc.GetTopContext()
	writeMVState := plan2.CanWriteMaterializedViewHiddenColumns(ctx, preCtx.TableDef)
	for _, col := range preCtx.TableDef.Cols {
		// Hidden generated values (functional index backing columns) have
		// already been materialized in the input, unlike synthesized keys.
		if col.Hidden && col.Name != catalog.FakePrimaryKeyColName &&
			!((writeMVState && col.Name != catalog.Row_ID) || col.GeneratedCol != nil) {
			continue
		}
		attrs = append(attrs, col.GetOriginCaseName())
	}

	txnOp, ctx := scanSnapshotTxn(proc.GetTopContext(), proc.GetTxnOperator(), node.ScanSnapshot)

	if preCtx.Ref.SchemaName != "" {
		_, err := eng.Database(ctx, preCtx.Ref.SchemaName, txnOp)
		if err != nil {
			return nil, err
		}

	}

	op := preinsert.NewArgument()
	op.HasAutoCol = preCtx.HasAutoCol
	op.SchemaName = schemaName
	op.TableDef = preCtx.TableDef
	op.Attrs = attrs
	op.IsOldUpdate = preCtx.IsOldUpdate
	op.IsNewUpdate = preCtx.IsNewUpdate
	op.EstimatedRowCount = 0
	if preCtx.HasAutoCol && nodes[node.Children[0]].Stats != nil {
		op.EstimatedRowCount = plan.EstimatedRowsInt64(nodes[node.Children[0]].Stats.Outcnt)
	}
	op.CompPkeyExpr = preCtx.CompPkeyExpr
	op.ClusterByExpr = preCtx.ClusterByExpr
	op.ColOffset = preCtx.ColOffset
	op.TrackAutoIncrementGenerated = preCtx.TrackAutoIncrementGenerated
	op.AutoIncrementGeneratedColumn = preCtx.AutoIncrementGeneratedColumn
	op.TrackODKUResult = preCtx.TrackOdkuResult
	op.ValidatePartition = node.ExtraOptions == plan2.ValidatePartitionOption
	op.ODKUOrdinalColumn = preCtx.OdkuOrdinalColumn
	op.ODKUAutoIncrementColumn = preCtx.OdkuAutoIncrementColumn
	op.HasTargetSelector = preCtx.HasTargetSelector
	op.TargetRowNumberCol = preCtx.TargetRowNumberCol
	op.TargetActiveCol = preCtx.TargetActiveCol
	op.TargetRowIDCol = preCtx.TargetRowIdCol
	op.RejectZeroTemporal, err = util.RejectZeroTemporalWritePolicy(proc)
	if err != nil {
		return nil, err
	}

	return op, nil
}

func constructPreInsertUk(node *plan.Node) *preinsertunique.PreInsertUnique {
	preCtx := node.PreInsertUkCtx
	op := preinsertunique.NewArgument()
	op.PreInsertCtx = preCtx
	return op
}

func constructPreInsertSk(node *plan.Node) *preinsertsecondaryindex.PreInsertSecIdx {
	op := preinsertsecondaryindex.NewArgument()
	op.PreInsertCtx = node.PreInsertSkCtx
	return op
}

func constructMergeblock(eng engine.Engine, node *plan.Node) *mergeblock.MergeBlock {
	return mergeblock.NewArgument().
		WithEngine(eng).
		WithObjectRef(node.InsertCtx.Ref).
		WithAddAffectedRows(node.InsertCtx.AddAffectedRows)
}

func constructLockOp(node *plan.Node, eng engine.Engine) (*lockop.LockOp, error) {
	arg := lockop.NewArgumentByEngine(eng)
	for _, target := range node.LockTargets {
		partitionColPos := int32(-1)
		if target.HasPartitionCol {
			partitionColPos = target.PartitionColIdxInBat
		}
		typ := plan2.MakeTypeByPlan2Type(target.PrimaryColTyp)
		arg.AddLockTargetWithPolicy(target.GetTableId(), target.GetObjRef(), target.GetMode(), target.GetPrimaryColIdxInBat(), typ, partitionColPos, target.GetRefreshTsIdxInBat(), target.GetLockRows(), target.GetLockTableAtTheEnd(), target.GetNoWait(), target.GetSkipLocked())
	}
	for _, target := range node.LockTargets {
		if target.LockTable {
			arg.LockTableWithMode(target.TableId, target.Mode, false)
		}
	}
	return arg, nil
}

func constructMultiUpdate(
	node *plan.Node,
	eng engine.Engine,
	proc *process.Process,
	action multi_update.UpdateAction,
	isRemote bool,
) (vm.Operator, error) {
	var err error
	arg := multi_update.NewArgument()
	arg.Engine = eng
	arg.IsRemote = isRemote
	arg.RejectZeroTemporal, err = util.RejectZeroTemporalWritePolicy(proc)
	if err != nil {
		return nil, err
	}

	for _, updateCtx := range node.UpdateCtxList {
		if updateCtx.CountDeleteAffectRows {
			arg.CountDeleteAffectRows = true
			break
		}
	}

	arg.MultiUpdateCtx = make([]*multi_update.MultiUpdateCtx, len(node.UpdateCtxList))
	for i, updateCtx := range node.UpdateCtxList {
		insertCols := make([]int, len(updateCtx.InsertCols))
		for j, col := range updateCtx.InsertCols {
			insertCols[j] = int(col.ColPos)
		}

		deleteCols := make([]int, len(updateCtx.DeleteCols))
		for j, col := range updateCtx.DeleteCols {
			deleteCols[j] = int(col.ColPos)
		}

		partitionCols := make([]int, len(updateCtx.PartitionCols))
		for j, col := range updateCtx.PartitionCols {
			partitionCols[j] = int(col.ColPos)
		}
		affectedRowsCols := make([]int, len(updateCtx.AffectedRowsCols))
		for j, col := range updateCtx.AffectedRowsCols {
			affectedRowsCols[j] = int(col.ColPos)
		}

		arg.MultiUpdateCtx[i] = &multi_update.MultiUpdateCtx{
			ObjRef:             updateCtx.ObjRef,
			TableDef:           updateCtx.TableDef,
			InsertCols:         insertCols,
			DeleteCols:         deleteCols,
			PartitionCols:      partitionCols,
			SkipInsertOnNullPk: updateCtx.SkipInsertOnNullPk,
			InsertPkColIdx:     int(updateCtx.InsertPkColIdx),
			IgnoreAffectedRows: updateCtx.IgnoreAffectedRows,
			DedupByTargetRowID: updateCtx.DedupByTargetRowId,
			TargetUpdateCtxIdx: int(updateCtx.TargetUpdateCtxIdx),
			TargetTableID:      updateCtx.TableDef.TblId,
			AffectedRowsCols:   affectedRowsCols,
		}
		if updateCtx.ChangedRowsCol != nil {
			changedRowsCol := int(updateCtx.ChangedRowsCol.ColPos)
			arg.MultiUpdateCtx[i].ChangedRowsCol = &changedRowsCol
		}
		if updateCtx.AffectedRowsWeightCol != nil {
			col := int(updateCtx.AffectedRowsWeightCol.ColPos)
			arg.MultiUpdateCtx[i].AffectedRowsWeightCol = &col
		}
		if updateCtx.PhysicalChangedRowsCol != nil {
			col := int(updateCtx.PhysicalChangedRowsCol.ColPos)
			arg.MultiUpdateCtx[i].PhysicalChangedRowsCol = &col
		}
	}
	arg.Action = action

	ps := proc.GetPartitionService()
	if !ps.Enabled() {
		return arg, nil
	}
	if !hasPartitionedUpdateTarget(node.UpdateCtxList) {
		return arg, nil
	}

	return multi_update.NewPartitionMultiUpdate(arg), nil
}

func hasPartitionedUpdateTarget(contexts []*plan.UpdateCtx) bool {
	for _, updateCtx := range contexts {
		if !features.IsIndexTable(updateCtx.TableDef.FeatureFlag) &&
			features.IsPartitioned(updateCtx.TableDef.FeatureFlag) {
			return true
		}
	}
	return false
}

func isPartitionIndexInsert(node *plan.Node) bool {
	// Recursive FK actions can preserve extra projection columns on ordinary
	// indexes. Only the planner knows whether those columns are routing keys.
	return node.GetInsertCtx().GetPartitionIndexRouting()
}

func constructInsert(
	proc *process.Process,
	node *plan.Node,
	eng engine.Engine,
	toS3 bool,
) (vm.Operator, error) {
	oldCtx := node.InsertCtx
	var attrs []string
	for _, col := range oldCtx.TableDef.Cols {
		if col.Name != catalog.Row_ID {
			attrs = append(attrs, col.GetOriginCaseName())
		}
	}
	newCtx := &insert.InsertCtx{
		Ref:             oldCtx.Ref,
		AddAffectedRows: oldCtx.AddAffectedRows,
		Engine:          eng,
		Attrs:           attrs,
		TableDef:        oldCtx.TableDef,
	}
	arg := insert.NewArgument()
	arg.InsertCtx = newCtx
	arg.ToWriteS3 = toS3

	ps := proc.GetPartitionService()
	if ps.Enabled() && isPartitionIndexInsert(node) {
		return insert.NewPartitionIndexInsert(arg, oldCtx.TableDef.TblId, int32(len(oldCtx.TableDef.Cols))), nil
	}
	if !ps.Enabled() || !features.IsPartitioned(oldCtx.TableDef.FeatureFlag) {
		return arg, nil
	}

	return insert.NewPartitionInsert(arg, oldCtx.TableDef.TblId), nil
}

func isIcebergAppendInsert(ctx context.Context, node *plan.Node) (bool, error) {
	if node == nil || node.InsertCtx == nil || node.InsertCtx.TableDef == nil {
		return false, nil
	}
	return plan2.IsIcebergTableDef(ctx, node.InsertCtx.TableDef)
}

func constructIcebergInsert(proc *process.Process, node *plan.Node) (vm.Operator, error) {
	if node == nil || node.InsertCtx == nil || node.InsertCtx.TableDef == nil {
		return nil, moerr.NewInvalidInput(proc.Ctx, "Iceberg append insert requires insert context")
	}
	oldCtx := node.InsertCtx
	env, found, err := sqliceberg.ParseCreateSQLEnvelope(proc.Ctx, oldCtx.TableDef.Createsql)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, moerr.NewInvalidInput(proc.Ctx, "Iceberg append insert requires Iceberg table mapping metadata")
	}
	attrs := make([]string, 0, len(oldCtx.TableDef.Cols))
	dataFilePathColumnIndex := int32(-1)
	rowOrdinalColumnIndex := int32(-1)
	mergeActionColumnIndex := int32(-1)
	for _, col := range oldCtx.TableDef.Cols {
		isIcebergDMLMetadata := false
		switch col.Name {
		case icebergapi.DMLDataFilePathColumnName:
			dataFilePathColumnIndex = int32(len(attrs))
			isIcebergDMLMetadata = true
		case icebergapi.DMLRowOrdinalColumnName:
			rowOrdinalColumnIndex = int32(len(attrs))
			isIcebergDMLMetadata = true
		case icebergapi.DMLMergeActionColumnName:
			mergeActionColumnIndex = int32(len(attrs))
			isIcebergDMLMetadata = true
		}
		if isIcebergDMLMetadata {
			attrs = append(attrs, col.GetOriginCaseName())
			continue
		}
		if col.Name == catalog.Row_ID || col.Hidden || col.Name == catalog.ExternalFilePath {
			continue
		}
		attrs = append(attrs, col.GetOriginCaseName())
	}
	planExtra, err := icebergapi.DecodeDMLPlanExtraOptions(node.ExtraOptions)
	if err != nil {
		return nil, moerr.NewInvalidInput(proc.Ctx, "invalid Iceberg DML plan options: "+err.Error())
	}
	operation := icebergwrite.OperationAppend
	switch planExtra.Kind {
	case icebergapi.DMLDeletePlanExtraOptions:
		operation = icebergwrite.OperationDelete
	case icebergapi.DMLUpdatePlanExtraOptions:
		operation = icebergwrite.OperationUpdate
	case icebergapi.DMLMergePlanExtraOptions:
		operation = icebergwrite.OperationMerge
	case icebergapi.DMLOverwritePlanExtraOptions:
		operation = icebergwrite.OperationOverwrite
	}
	var accountID uint32
	var roleID, userID uint64
	if proc != nil {
		if id, err := defines.GetAccountId(proc.Ctx); err == nil {
			accountID = id
		}
		roleID = uint64(defines.GetRoleId(proc.Ctx))
		userID = uint64(defines.GetUserId(proc.Ctx))
	}
	statementID := icebergWriteStatementID(proc)
	arg := icebergwrite.NewArgument(icebergwrite.AppendRequest{
		Ref:             oldCtx.Ref,
		AddAffectedRows: oldCtx.AddAffectedRows,
		Attrs:           attrs,
		TableDef:        oldCtx.TableDef,
		AccountID:       accountID,
		RoleID:          roleID,
		UserID:          userID,
		StatementID:     statementID,
		IdempotencyKey:  statementID,
		CatalogName:     env.Catalog,
		Namespace:       env.Namespace,
		Table:           env.Table,
		DefaultRef:      env.DefaultRef,
		ReadMode:        env.ReadMode,
		WriteMode:       env.WriteMode,
		Operation:       operation,
		DMLScan: icebergwrite.DMLScanMetadata{
			OverwriteScope:     planExtra.OverwriteScope,
			OverwritePartition: planExtra.OverwritePartition,
		},

		DataFilePathColumnIndex: dataFilePathColumnIndex,
		RowOrdinalColumnIndex:   rowOrdinalColumnIndex,
		MergeActionColumnIndex:  mergeActionColumnIndex,
	})
	factory, err := icebergAppendCoordinatorFactoryForCompile(proc.Ctx, proc)
	if err != nil {
		return nil, err
	}
	return arg.WithCoordinatorFactory(factory), nil
}

func icebergWriteStatementID(proc *process.Process) string {
	if proc == nil {
		return ""
	}
	if profile := proc.GetStmtProfile(); profile != nil {
		if id := strings.TrimSpace(profile.GetStmtId().String()); id != "" && strings.Trim(id, "0-") != "" {
			return id
		}
	}
	return strings.TrimSpace(proc.QueryId())
}

// isExternalWriteInsert reports whether an INSERT node targets a writable
// external table (TableType == external and a WRITE_FILE_PATTERN is set).
func isExternalWriteInsert(node *plan.Node) bool {
	if node.InsertCtx == nil || node.InsertCtx.TableDef == nil {
		return false
	}
	td := node.InsertCtx.TableDef
	if td.TableType != catalog.SystemExternalRel {
		return false
	}
	param := &tree.ExternParam{}
	if err := json.Unmarshal([]byte(td.Createsql), param); err != nil {
		return false
	}
	_, ok := plan2.GetWriteFilePattern(param)
	return ok
}

// externalInsertStmtTime resolves the statement-start timestamp that
// WRITE_FILE_PATTERN time directives are evaluated against, so that every
// parallel pipeline / CN resolves the same path. Preference order: the
// frontend's per-statement defines.StartTS on the context, then the Compile's
// startAt (set on every construction path, including the internal SQL
// executor), then the wall clock as a last resort.
func externalInsertStmtTime(proc *process.Process, startAt time.Time) time.Time {
	if proc != nil && proc.Ctx != nil {
		if v := proc.Ctx.Value(defines.StartTS{}); v != nil {
			if t, ok := v.(time.Time); ok {
				return t
			}
		}
	}
	if !startAt.IsZero() {
		return startAt
	}
	return time.Now()
}

// constructExternalInsert builds an INSERT operator that writes into a writable
// external table's backing files. Each parallel instance owns one writer/file.
// stmtAt is the statement-start timestamp (externalInsertStmtTime), resolved
// once per statement by the caller so all scopes share it.
func constructExternalInsert(
	proc *process.Process,
	node *plan.Node,
	eng engine.Engine,
	stmtAt time.Time,
) (vm.Operator, error) {
	oldCtx := node.InsertCtx
	return buildExternalInsertArg(proc.Ctx, oldCtx.Ref, oldCtx.TableDef, oldCtx.AddAffectedRows, eng, stmtAt)
}

// externalInsertTargetIsLocalFile reports whether WRITE_FILE_PATTERN resolves
// through a stage backed by file://. Such paths are local to the CN that writes
// them, so remote CN writers would make files invisible to the coordinator's
// follow-up external-table scan.
func externalInsertTargetIsLocalFile(proc *process.Process, node *plan.Node, stmtAt time.Time) (bool, error) {
	if node == nil || node.InsertCtx == nil || node.InsertCtx.TableDef == nil {
		return false, nil
	}
	param := &tree.ExternParam{}
	if err := json.Unmarshal([]byte(node.InsertCtx.TableDef.Createsql), param); err != nil {
		return false, err
	}
	pattern, ok := plan2.GetWriteFilePattern(param)
	if !ok {
		return false, nil
	}
	expanded, err := externalwrite.ExpandFilePattern(pattern, stmtAt)
	if err != nil {
		return false, err
	}
	sdef, err := stageutil.UrlToStageDef(expanded, proc)
	if err != nil {
		return false, err
	}
	return sdef.Url.Scheme == stage.FILE_PROTOCOL, nil
}

// buildExternalInsertArg builds the external-write insert operator from the
// target's TableDef, whose Createsql stores the ExternParam (pattern, format,
// FIELDS/LINES). Shared by local compile and remote-run decode; everything but
// the statement-start timestamp is rebuilt from the TableDef. The writer's
// session time zone is resolved later, in the operator's Prepare.
func buildExternalInsertArg(
	ctx context.Context,
	ref *plan.ObjectRef,
	tableDef *plan.TableDef,
	addAffectedRows bool,
	eng engine.Engine,
	stmtAt time.Time,
) (*insert.Insert, error) {
	param := &tree.ExternParam{}
	if err := json.Unmarshal([]byte(tableDef.Createsql), param); err != nil {
		return nil, err
	}
	pattern, ok := plan2.GetWriteFilePattern(param)
	if !ok {
		return nil, moerr.NewNotSupportedf(ctx, "insert into read-only external table %s", tableDef.Name)
	}

	attrs := make([]string, 0, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		// Skip Row_ID and any hidden/synthetic columns (e.g. __mo_filepath that
		// the resolver attaches to external tables) — only the declared columns
		// are written to the output file.
		if col.Name == catalog.Row_ID || col.Hidden || col.Name == catalog.ExternalFilePath {
			continue
		}
		attrs = append(attrs, col.GetOriginCaseName())
	}

	// Format is stored in the option list; param.Format is only materialized by
	// the read-side init, which we do not run here.
	format := strings.ToLower(param.Format)
	if format == "" {
		for i := 0; i+1 < len(param.Option); i += 2 {
			if strings.ToLower(param.Option[i]) == "format" {
				format = strings.ToLower(param.Option[i+1])
				break
			}
		}
	}
	cfg := externalwrite.WriterConfig{
		Pattern: pattern,
		Format:  format,
		Attrs:   attrs,
		Stmt:    stmtAt,
	}
	// The reader skips lines whose raw prefix matches the COMMENT marker; the
	// writer uses it to enclose the first field of any row that would otherwise
	// collide, so a row written here always reads back.
	if c := plan2.GetCSVComment(param); c != "" {
		cfg.Comment = []byte(c)
	}
	if cfg.Format == "" {
		cfg.Format = externalwrite.FormatCSV
	}
	// CSV delimiters from the external table's FIELDS/LINES config, if present.
	if param.Tail != nil {
		if f := param.Tail.Fields; f != nil {
			if f.Terminated != nil {
				cfg.FieldTerminator = []byte(f.Terminated.Value)
			}
			if f.EnclosedBy != nil {
				cfg.EnclosedBy = f.EnclosedBy.Value
			}
			// Mirror the reader: nil -> default '\\', explicit '' -> escaping
			// disabled, anything else -> that character.
			if f.EscapedBy != nil {
				if f.EscapedBy.Value == 0 {
					cfg.NoEscape = true
				} else {
					cfg.EscapedBy = f.EscapedBy.Value
				}
			}
		}
		if l := param.Tail.Lines; l != nil {
			if l.TerminatedBy != nil {
				cfg.LineTerminator = []byte(l.TerminatedBy.Value)
			}
			// The reader strips (and requires) this prefix per line; emit it so
			// the table can read back its own files.
			if l.StartingBy != "" {
				cfg.LineStartingBy = []byte(l.StartingBy)
			}
		}
	}

	newCtx := &insert.InsertCtx{
		Ref:             ref,
		AddAffectedRows: addAffectedRows,
		Engine:          eng,
		Attrs:           attrs,
		TableDef:        tableDef,
		ExternalConfig:  cfg,
	}
	arg := insert.NewArgument()
	arg.InsertCtx = newCtx
	arg.ToExternal = true
	return arg, nil
}

func constructProjection(node *plan.Node) *projection.Projection {
	arg := projection.NewArgument()
	arg.ProjectList = node.ProjectList
	arg.ValuesWarningRow = node.ValuesWarningRow()
	if count, ok := plan2.DecodeGroupingSetExpandOption(node.ExtraOptions); ok {
		arg.GroupingSetCount = count
		arg.GroupingFlags = node.GroupingFlag
	}
	return arg
}

func constructExternal(node *plan.Node, param *tree.ExternParam, ctx context.Context, fileList []string, FileSize []int64, fileOffset []*pipeline.FileOffset, strictSqlMode bool, arrowScope pipeline.ArrowExecutionScope, arrowRuntime ...*arrowCompileRuntime) *external.External {
	attrs := buildExternalAttrs(node)
	if param != nil && param.Format == tree.ARROW {
		attrs = buildArrowExternalAttrs(node)
	}
	op := external.NewArgument().WithEs(
		&external.ExternalParam{
			ExParamConst: external.ExParamConst{
				ArrowExecutionScope:   arrowScope,
				ArrowForceMaterialize: param.ArrowForceMaterialize,
				Attrs:                 attrs,
				Cols:                  node.TableDef.Cols,
				ColumnListLen:         externalColumnListLen(node),
				Extern:                param,
				FileOffsetTotal:       fileOffset,
				CreateSql:             node.TableDef.Createsql,
				Ctx:                   ctx,
				FileList:              fileList,
				FileSize:              FileSize,
				ClusterTable:          node.GetClusterTable(),
				StrictSqlMode:         strictSqlMode,
				DatastreamScan:        node.ExternScan.GetDatastreamScan(),
				ForeignScan:           node.ExternScan.GetForeignScan(),
				KafkaScan:             node.ExternScan.GetKafkaScan(),
				LoadEmptyNumericAsZero: param.ExternType == int32(plan.ExternType_LOAD) &&
					(param.Parallel || param.ParallelLoadRequested),
			},
			ExParam: external.ExParam{
				Fileparam: new(external.ExFileparam),
				Filter: &external.FilterParam{
					FilterExpr: colexec.RewriteFilterExprList(node.FilterList),
				},
			},
		},
	)
	if param.HivePartitioning && len(node.RuntimeFilterProbeList) == 1 {
		op.HiveRuntimeProbe = node.RuntimeFilterProbeList[0]
	}
	if len(arrowRuntime) > 0 && arrowRuntime[0] != nil {
		op.Es.ArrowObjectIdentities = arrowRuntime[0].identitiesFor(fileList)
		op.Es.ArrowRecordBatchShards = arrowRuntime[0].shardsFor(fileList)
		op.Es.ArrowSchemaFingerprint = append([]byte(nil), arrowRuntime[0].schemaFingerprint...)
		op.Es.ArrowConversionPlanVersion = arrowRuntime[0].conversionPlanVersion
	}
	return op
}

// buildArrowExternalAttrs uses the LOAD binder's positive source-column map.
// Generated/default/hidden target columns remain owned by the ordinary
// projection/insert pipeline and must never be invented by the Arrow decoder.
func buildArrowExternalAttrs(node *plan.Node) []plan.ExternAttr {
	if node == nil || node.TableDef == nil || node.ExternScan == nil {
		return nil
	}
	mapping := node.ExternScan.TbColToDataCol
	attrs := make([]plan.ExternAttr, 0, len(mapping))
	for i, col := range node.TableDef.Cols {
		if col == nil || col.Hidden || col.GeneratedCol != nil {
			continue
		}
		fieldIndex, ok := mapping[col.Name]
		if !ok || fieldIndex < 0 {
			continue
		}
		attrs = append(attrs, plan.ExternAttr{
			ColName:       col.Name,
			ColIndex:      int32(i),
			ColFieldIndex: fieldIndex,
		})
	}
	return attrs
}

func buildExternalAttrs(node *plan.Node) []plan.ExternAttr {
	if node == nil || node.TableDef == nil {
		return nil
	}
	var tbColToDataCol map[string]int32
	if node.ExternScan != nil {
		tbColToDataCol = node.ExternScan.TbColToDataCol
	}
	attrs := make([]plan.ExternAttr, 0, len(node.TableDef.Cols))
	for i, col := range node.TableDef.Cols {
		if !col.Hidden {
			attrs = append(attrs, plan.ExternAttr{
				ColName:       col.Name,
				ColIndex:      int32(i),
				ColFieldIndex: tbColToDataCol[col.Name],
			})
		}
	}
	return attrs
}

func externalColumnListLen(node *plan.Node) int32 {
	if node == nil || node.ExternScan == nil {
		return 0
	}
	return int32(len(node.ExternScan.TbColToDataCol))
}

func constructTableFunction(node *plan.Node, qry *plan.Query) *table_function.TableFunction {
	attrs := make([]string, len(node.TableDef.Cols))
	for j, col := range node.TableDef.Cols {
		attrs[j] = col.GetOriginCaseName()
	}
	arg := table_function.NewArgument()
	arg.Attrs = attrs
	arg.Rets = node.TableDef.Cols
	arg.Args = node.TblFuncExprList
	arg.FuncName = node.TableDef.TblFunc.Name
	arg.Params = node.TableDef.TblFunc.Param
	arg.IsSingle = node.TableDef.TblFunc.IsSingle
	arg.ScanSnapshot = node.ScanSnapshot
	arg.Limit = node.Limit
	return arg
}

func constructTop(node *plan.Node, topN *plan.Expr) *top.Top {
	arg := top.NewArgument()
	arg.Fs = node.OrderBy
	arg.Limit = topN
	if len(node.SendMsgList) > 0 && node.SendMsgList[0].MsgType == int32(message.MsgTopValue) {
		arg.TopValueTag = node.SendMsgList[0].MsgTag
	}
	return arg
}

// For a matched INNER row, both sides of a direct same-type integer
// equality have the same representation. Project it from the probe batch
// so the build need not retain or gather a key-only payload. Never apply
// this to matched strings (collation, padding) or an unmatched row.
func projectMatchedIntegerKeys(arg *hashjoin.HashJoin) {
	if !arg.IsInner() || !arg.HashOnPK || arg.NonEqCond != nil || arg.OwnsConstantFilterDiagnostics || arg.JoinDiagnostic != nil || arg.IsRightJoin || len(arg.EqConds) != 2 {
		return
	}
	for i, l := range arg.EqConds[0] {
		r := arg.EqConds[1][i]
		lc, rc := l.GetCol(), r.GetCol()
		if lc == nil || rc == nil || lc.RelPos != 0 || rc.RelPos != 1 || l.Typ.Id != r.Typ.Id || !types.T(l.Typ.Id).IsInteger() || lc.ColPos < 0 || rc.ColPos < 0 ||
			int(lc.ColPos) >= len(arg.LeftTypes) || int(rc.ColPos) >= len(arg.RightTypes) {
			continue
		}
		left, right := arg.LeftTypes[lc.ColPos], arg.RightTypes[rc.ColPos]
		if left.Oid != types.T(l.Typ.Id) || !left.Eq(right) {
			continue
		}
		for j, col := range arg.ResultCols {
			if col.Rel == 1 && col.Pos == rc.ColPos {
				arg.ResultCols[j] = colexec.NewResultPos(0, lc.ColPos)
			}
		}
	}
}

func constructHashJoin(node, left *plan.Node, left_types, right_types []types.Type, proc *process.Process) *hashjoin.HashJoin {
	result := make([]colexec.ResultPos, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		result[i].Rel, result[i].Pos = constructJoinResult(expr, proc)
	}
	conditions := node.OnList
	mixedAsof := isMixedJSONNumericAsof(node)
	if mixedAsof {
		conditions = colexec.SplitAndExprs(conditions)
	}
	nonEqCond, eqConds := extraJoinConditions(conditions)
	arg := hashjoin.NewArgument()
	arg.JoinType = node.JoinType
	arg.IsRightJoin = node.IsRightJoin
	if isNullAwareAnti(node) {
		arg.NullAwareOuter, arg.NullAwareList = node.NullAwareOuter, node.NullAwareList
	}
	arg.LeftTypes = left_types
	arg.RightTypes = right_types
	arg.ResultCols = result
	arg.NonEqCond = nonEqCond
	arg.OwnsConstantFilterDiagnostics = containsStatementInvariantDiagnosticInList(proc, node.OnList)
	if arg.OwnsConstantFilterDiagnostics {
		arg.JoinDiagnostic = new(colexec.DeferredJoinDiagnostic)
	}
	arg.EqConds = constructJoinConditions(eqConds, proc)
	arg.RuntimeFilterSpecs = node.RuntimeFilterBuildList
	arg.HashOnPK = node.Stats.HashmapStats != nil && node.Stats.HashmapStats.HashOnPK
	projectMatchedIntegerKeys(arg)
	// ASOF groups rows by equality keys only.  A table primary key may also
	// contain the temporal column, so it does not prove that an equality-key
	// group contains a single row.
	if node.JoinType == plan.Node_ASOF || node.JoinType == plan.Node_ASOF_LEFT {
		arg.HashOnPK = false
	}
	arg.CanSkipProbe = node.JoinType == plan.Node_SEMI && !node.IsRightJoin && left.NodeType == plan.Node_TABLE_SCAN &&
		runtimeFiltersCoverJoinKeys(node.RuntimeFilterBuildList, len(eqConds))
	arg.EmitCompressedRowCount = node.EmitCompressedRowCount
	arg.IsShuffle = node.Stats.HashmapStats != nil && node.Stats.HashmapStats.Shuffle
	arg.SpillThreshold = node.SpillMem
	arg.AsofRightCol = node.AsofRightCol
	if mixedAsof {
		arg.IsShuffle = false
		arg.RuntimeFilterSpecs = nil
		if len(arg.EqConds[0]) == 0 {
			// This is only physical coarse grouping. Preserve the logical ON
			// and evaluate every mixed equality before choosing a predecessor.
			constant := func() *plan.Expr {
				return &plan.Expr{
					Typ:  plan.Type{Id: int32(types.T_int64), NotNullable: true},
					Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}},
				}
			}
			arg.EqConds = [][]*plan.Expr{{constant()}, {constant()}}
		}
	}

	for i := range node.SendMsgList {
		if node.SendMsgList[i].MsgType == int32(message.MsgJoinMap) {
			arg.JoinMapTag = node.SendMsgList[i].MsgTag
		}
	}
	if arg.JoinMapTag <= 0 {
		panic("wrong joinmap tag!")
	}
	return arg
}

// constructBroadcastHashMarkJoin normalizes the operator's private key
// metadata after broadcast eligibility has been proved from the materialized
// inputs. Planner condition types also carry the stronger shuffle-only proof,
// so safe arithmetic and casts can be marked nullable there even though the
// broadcast hash MARK contract accepts them. Clone before normalization to
// avoid mutating a reusable plan.
func constructBroadcastHashMarkJoin(
	node, left, right *plan.Node,
	leftTypes, rightTypes []types.Type,
	proc *process.Process,
) *hashjoin.HashJoin {
	arg := constructHashJoin(node, left, leftTypes, rightTypes, proc)
	if canUseHashExistenceJoinWithInputs(node, left, right) {
		arg.ExistenceOnly = true
		arg.HashOnPK = false
		arg.IsShuffle = false
		return arg
	}
	if len(arg.EqConds[0]) <= 1 {
		return arg
	}
	for side := range arg.EqConds {
		for i, key := range arg.EqConds[side] {
			key = plan2.DeepCopyExpr(key)
			key.Typ.NotNullable = true
			arg.EqConds[side][i] = key
		}
	}
	return arg
}

// labelAssignments gives each assignment to an ENUM or SET column the labels of
// the column, by which the dedup join checks the number. The type of the
// expression itself can lack them, or can have those of the column that it reads.
// Without check they get no labels, so that nothing is checked, also on another CN.
func labelAssignments(exprs []*plan.Expr, cols []int32, targets []*plan.Expr, check bool) []*plan.Expr {
	labeled := exprs
	for i, col := range cols {
		if i >= len(exprs) || int(col) >= len(targets) {
			break // reported by DedupJoin.Prepare
		}
		target := targets[col].Typ
		if !check {
			target.Enumvalues = ""
		}
		oid := types.T(target.Id)
		if oid != types.T_uint64 && oid != types.T_enum ||
			exprs[i].Typ.Enumvalues == target.Enumvalues && exprs[i].Typ.GetEnumEncoding() == target.GetEnumEncoding() {
			continue
		}
		if &labeled[0] == &exprs[0] {
			labeled = slices.Clone(exprs)
		}
		expr := *exprs[i]
		expr.Typ.Enumvalues = target.Enumvalues
		if oid == types.T_enum {
			expr.Typ.Charset = target.Charset // the encoding of the labels
		}
		labeled[i] = &expr
	}
	return labeled
}

// Publish logical rows only for the successful attempt. Read the DML summary
// once, outside Run, after all local and remote pipelines have finished.
func (c *Compile) statementAffectedRows(ctx context.Context) (uint64, error) {
	summary := c.proc.GetODKUResultSummary()
	if summary.UnknownEnumNumber != 0 {
		return 0, moerr.NewEnumSetValueTruncated(ctx, fmt.Sprintf("Data truncated for ENUM value: '%d'", summary.UnknownEnumNumber))
	}
	if summary.UnknownSetNumber != 0 {
		return 0, moerr.NewEnumSetValueTruncated(ctx, fmt.Sprintf("Data truncated for SET value: '%d'", summary.UnknownSetNumber))
	}
	return c.getAffectedRows() + 2*summary.ReplaceDisplacements, nil
}

func constructDedupJoin(node, left *plan.Node, leftTypes, rightTypes []types.Type, proc *process.Process) *dedupjoin.DedupJoin {
	result := make([]colexec.ResultPos, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		result[i].Rel, result[i].Pos = constructJoinResult(expr, proc)
	}
	cond, conds := extraJoinConditions(node.OnList)
	if cond != nil {
		panic("dedupjoin should not have non-equi join condition")
	}
	arg := dedupjoin.NewArgument()
	arg.LeftTypes = leftTypes
	arg.RightTypes = rightTypes
	arg.Result = result
	arg.Conditions = constructJoinConditions(conds, proc)
	arg.RuntimeFilterSpecs = node.RuntimeFilterBuildList
	arg.OnDuplicateAction = node.OnDuplicateAction
	arg.DedupColName = node.DedupColName
	arg.DedupColTypes = node.DedupColTypes
	arg.DedupKeyExprs = node.DedupKeyExprs
	arg.DelColIdx = -1
	arg.DedupDeleteMarkerColIdx = -1
	arg.ODKUTargetAutoIncrementCol = -1
	arg.ODKUGeneratedCol = -1
	arg.ODKUOrdinalCol = -1
	arg.ODKUGeneratedAutoIncrementCol = -1
	if node.DedupJoinCtx != nil {
		arg.DedupBuildKeepLast = node.DedupJoinCtx.DedupBuildKeepLast
		arg.UpdateRowChecks = node.DedupJoinCtx.UpdateRowChecks
		arg.CheckInsertFK = node.DedupJoinCtx.CheckInsertFk
		arg.UpdateColIdxList = node.DedupJoinCtx.UpdateColIdxList
		arg.UpdateColExprList = labelAssignments(
			node.DedupJoinCtx.UpdateColExprList, node.DedupJoinCtx.UpdateColIdxList, left.ProjectList, node.DedupJoinCtx.CheckLabels)
		if node.DedupJoinCtx.AuxiliaryRowIdCol != nil {
			arg.AuxiliaryRowIdColIdx = node.DedupJoinCtx.AuxiliaryRowIdCol.ColPos + 1
		}
		if node.DedupJoinCtx.AffectedRowsCol != nil && node.DedupJoinCtx.PhysicalChangedRowsCol != nil {
			arg.HasODKUAffectedRows = true
			arg.AffectedRowsResultPos = findJoinResultPos(result, node.DedupJoinCtx.AffectedRowsCol)
			arg.PhysicalChangedResultPos = findJoinResultPos(result, node.DedupJoinCtx.PhysicalChangedRowsCol)
			arg.UpdateCheckColIdxList = node.DedupJoinCtx.UpdateCheckColIdxList
			arg.CountFoundRows = node.DedupJoinCtx.CountFoundRows
		}
		arg.EmitActionRows = node.DedupJoinCtx.EmitActionRows
		if arg.EmitActionRows {
			arg.ActionFinalResultPos = findJoinResultPos(result, node.DedupJoinCtx.ActionFinalCol)
		}
		arg.ForeignKeyChecks = make([]dedupjoin.ODKUForeignKeyCheck, len(node.DedupJoinCtx.ForeignKeyChecks))
		for i, check := range node.DedupJoinCtx.ForeignKeyChecks {
			arg.ForeignKeyChecks[i] = dedupjoin.ODKUForeignKeyCheck{
				ColIdxList:           slices.Clone(check.ColIdxList),
				EligibilityResultPos: findJoinResultPos(result, check.EligibilityCol),
			}
		}
		if node.DedupJoinCtx.OdkuTargetAutoIncrementCol != nil &&
			node.DedupJoinCtx.OdkuGeneratedCol != nil &&
			node.DedupJoinCtx.OdkuOrdinalCol != nil {
			arg.ODKUResultTracking = true
			arg.ODKUTargetAutoIncrementCol = node.DedupJoinCtx.OdkuTargetAutoIncrementCol.ColPos
			arg.ODKUGeneratedCol = node.DedupJoinCtx.OdkuGeneratedCol.ColPos
			arg.ODKUOrdinalCol = node.DedupJoinCtx.OdkuOrdinalCol.ColPos
			if node.DedupJoinCtx.OdkuGeneratedAutoIncrementCol != nil {
				arg.ODKUGeneratedAutoIncrementCol = node.DedupJoinCtx.OdkuGeneratedAutoIncrementCol.ColPos
			} else {
				arg.ODKUResultTracking = false
			}
		}
		// OldColList identifies the row being updated.  Both FAIL and IGNORE
		// must exclude that row from duplicate detection: an UPDATE that keeps
		// a primary/unique key unchanged is not a duplicate of itself.
		if (node.OnDuplicateAction == plan.Node_FAIL || node.OnDuplicateAction == plan.Node_IGNORE) && len(node.DedupJoinCtx.OldColList) > 0 {
			arg.DelColIdx = node.DedupJoinCtx.OldColList[0].ColPos
			if len(node.DedupJoinCtx.OldColList) > 1 {
				arg.DedupDeleteMarkerColIdx = node.DedupJoinCtx.OldColList[1].ColPos
				arg.DedupDeleteKeepColIdxList = dedupDeleteKeepColIdxList(node)
			}
		}
		if len(node.DedupJoinCtx.OldColCaptureList) > 0 {
			arg.OldColCapturePlaceholderIdxList = make([]int32, len(node.DedupJoinCtx.OldColCaptureList))
			arg.OldColCaptureProbeIdxList = make([]int32, len(node.DedupJoinCtx.OldColCaptureList))
			for i, capture := range node.DedupJoinCtx.OldColCaptureList {
				arg.OldColCapturePlaceholderIdxList[i] = capture.BuildPlaceholder.ColPos
				arg.OldColCaptureProbeIdxList[i] = capture.ProbeSource.ColPos
			}
		}
	}
	arg.SpillThreshold = node.SpillMem
	arg.IsShuffle = node.Stats.HashmapStats != nil && node.Stats.HashmapStats.Shuffle
	for i := range node.SendMsgList {
		if node.SendMsgList[i].MsgType == int32(message.MsgJoinMap) {
			arg.JoinMapTag = node.SendMsgList[i].MsgTag
		}
	}
	if arg.JoinMapTag <= 0 {
		panic("wrong joinmap tag!")
	}
	return arg
}

func findJoinResultPos(result []colexec.ResultPos, col *plan.ColRef) int32 {
	if col == nil {
		return -1
	}
	for i, pos := range result {
		if pos.Rel == col.RelPos && pos.Pos == col.ColPos {
			return int32(i)
		}
	}
	return -1
}

func dedupDeleteKeepColIdxList(node *plan.Node) []int32 {
	if node.DedupJoinCtx == nil {
		return nil
	}

	seen := make(map[int32]struct{}, len(node.DedupJoinCtx.OldColList))
	keepCols := make([]int32, 0, len(node.DedupJoinCtx.OldColList))
	for _, col := range node.DedupJoinCtx.OldColList {
		if _, ok := seen[col.ColPos]; ok {
			continue
		}
		seen[col.ColPos] = struct{}{}
		keepCols = append(keepCols, col.ColPos)
	}
	return keepCols
}

func constructRightDedupJoin(node *plan.Node, leftTypes, rightTypes []types.Type, proc *process.Process) *rightdedupjoin.RightDedupJoin {
	result := make([]colexec.ResultPos, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		result[i].Rel, result[i].Pos = constructJoinResult(expr, proc)
	}
	cond, conds := extraJoinConditions(node.OnList)
	if cond != nil {
		panic("dedupjoin should not have non-equi join condition")
	}
	arg := rightdedupjoin.NewArgument()
	arg.LeftTypes = leftTypes
	arg.RightTypes = rightTypes
	arg.Result = result
	arg.Conditions = constructJoinConditions(conds, proc)
	arg.RuntimeFilterSpecs = node.RuntimeFilterBuildList
	arg.OnDuplicateAction = node.OnDuplicateAction
	arg.InputKeysUnique = node.DedupInputKeysUnique
	arg.DedupColName = node.DedupColName
	arg.DedupColTypes = node.DedupColTypes
	arg.DedupKeyExprs = node.DedupKeyExprs
	arg.DelColIdx = -1
	if node.DedupJoinCtx != nil {
		arg.UpdateColIdxList = node.DedupJoinCtx.UpdateColIdxList
		arg.UpdateColExprList = node.DedupJoinCtx.UpdateColExprList
		// See constructDedupJoin: UPDATE IGNORE also needs to exclude the
		// target row's old key from duplicate detection.
		if (node.OnDuplicateAction == plan.Node_FAIL || node.OnDuplicateAction == plan.Node_IGNORE) && len(node.DedupJoinCtx.OldColList) > 0 {
			arg.DelColIdx = node.DedupJoinCtx.OldColList[0].ColPos
		}
	}
	arg.SpillThreshold = node.SpillMem
	arg.IsShuffle = node.Stats.HashmapStats != nil && node.Stats.HashmapStats.Shuffle
	for i := range node.SendMsgList {
		if node.SendMsgList[i].MsgType == int32(message.MsgJoinMap) {
			arg.JoinMapTag = node.SendMsgList[i].MsgTag
		}
	}
	if arg.JoinMapTag <= 0 {
		panic("wrong joinmap tag!")
	}
	return arg
}

func constructProduct(node *plan.Node, typs []types.Type, proc *process.Process) *product.Product {
	result := make([]colexec.ResultPos, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		result[i].Rel, result[i].Pos = constructJoinResult(expr, proc)
	}
	arg := product.NewArgument()
	arg.Result = result
	for i := range node.SendMsgList {
		if node.SendMsgList[i].MsgType == int32(message.MsgJoinMap) {
			arg.JoinMapTag = node.SendMsgList[i].MsgTag
		}
	}
	if arg.JoinMapTag <= 0 {
		panic("wrong joinmap tag!")
	}
	return arg
}

func constructOrder(node *plan.Node) *order.Order {
	arg := order.NewArgument()
	arg.OrderBySpec = node.OrderBy
	return arg
}

func constructUnionAll(_ *plan.Node) *unionall.UnionAll {
	arg := unionall.NewArgument()
	return arg
}

func constructFill(node *plan.Node) *fill.Fill {
	arg := fill.NewArgument()
	// AggList is pruned in lockstep with the child TIME_WINDOW's aggregates,
	// so this stays aligned with the prefix that child projects.
	arg.ColLen = len(node.AggList)
	arg.FillType = node.FillType
	arg.FillVal = node.FillVal
	arg.PartitionColIdx = node.TimeWindowPartitionColPos
	return arg
}

func constructTimeWindow(_ context.Context, node *plan.Node, proc *process.Process) *timewin.TimeWin {
	// The planner addresses this operator's output through the same layout,
	// so derive both from BuildTimeWindowLayout rather than re-deriving here.
	layout := plan2.BuildTimeWindowLayout(node)
	aggregationExpressions := make([]aggexec.AggFuncExecExpression, 0, len(layout.AggIdx))
	typs := make([]types.Type, 0, len(layout.AggIdx))
	for _, aggIdx := range layout.AggIdx {
		f := node.AggList[aggIdx].Expr.(*plan.Expr_F)
		isDistinct := (uint64(f.F.Func.Obj) & function.Distinct) != 0
		functionID := int64(uint64(f.F.Func.Obj) & function.DistinctMask)
		// Every slot the layout hands out must get an aggregate, or the
		// operator's columns stop matching the positions the planner projects.
		e := f.F.Args[0]
		args, cfg := constructAggregateConfig(f.F, proc)
		aggregationExpressions = append(
			aggregationExpressions,
			aggexec.MakeAggFunctionExpression(functionID, isDistinct, args, cfg))
		typs = append(typs, types.MustTypeFromPlan(
			e.Typ,
		))
	}
	wStart := layout.WStartSlot != plan2.TimeWindowSlotNone
	wEnd := layout.WEndSlot != plan2.TimeWindowSlotNone

	arg := timewin.NewArgument()
	err := arg.MakeIntervalAndSliding(node.Interval, node.Sliding)
	if err != nil {
		panic(err)
	}
	arg.Types = typs
	arg.Aggs = aggregationExpressions
	arg.Ts = node.GroupBy[0]
	arg.PartitionBy = node.TimeWindowPartitionBy
	arg.GapFill = node.GapFillMode == plan.Node_GAP_FILL_PARTITION
	arg.GapFillStart = node.GapFillStart
	arg.GapFillEnd = node.GapFillEnd
	// A tumbling window normally uses the interval fast path (EndExpr != nil),
	// which forwards only groups already produced by the child aggregate. That
	// path cannot synthesize absent buckets. GAPFILL therefore uses the general
	// sliding-window state machine with a slide equal to the interval; its
	// explicit left/right bounds still produce the same tumbling windows.
	if arg.GapFill && node.Sliding == nil {
		arg.Sliding = arg.Interval
	}
	arg.WStart = wStart
	arg.WEnd = wEnd
	// The operator evaluates the window-end expression against a batch holding
	// only the timestamp, so its column reference has to name slot 0. The
	// planner leaves it pointing at the timestamp's GROUP BY position, which is
	// 0 only while the window key is the sole grouping key. Copy before
	// rewriting: the plan may be reused.
	if node.WEnd != nil && !arg.GapFill {
		endExpr := plan2.DeepCopyExpr(node.WEnd)
		resetTimeWindowTsColRef(endExpr)
		arg.EndExpr = endExpr
	}
	arg.TsType = plan2.TimeWindowBoundaryType(node.Timestamp.Typ)
	return arg
}

// resetTimeWindowTsColRef points every column reference in a time-window
// helper expression at slot 0, the single timestamp column the operator feeds
// it. The expression is derived from the window's timestamp, so it can hold no
// other column.
func resetTimeWindowTsColRef(expr *plan.Expr) {
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		e.Col.RelPos = 0
		e.Col.ColPos = 0
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			resetTimeWindowTsColRef(arg)
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			resetTimeWindowTsColRef(item)
		}
	}
}

func constructWindow(_ context.Context, node *plan.Node, proc *process.Process) *window.Window {
	aggregationExpressions := make([]aggexec.AggFuncExecExpression, len(node.WinSpecList))

	for i, expr := range node.WinSpecList {
		f := expr.Expr.(*plan.Expr_W).W.WindowFunc.Expr.(*plan.Expr_F)
		isDistinct := (uint64(f.F.Func.Obj) & function.Distinct) != 0
		functionID := int64(uint64(f.F.Func.Obj) & function.DistinctMask)

		args, cfg := constructAggregateConfig(f.F, proc)
		aggregationExpressions[i] = aggexec.MakeAggFunctionExpression(
			functionID, isDistinct, args, cfg)
	}
	arg := window.NewArgument()
	arg.Aggs = aggregationExpressions
	arg.WinSpecList = node.WinSpecList
	arg.SpillThreshold = node.SpillMem
	return arg
}

func constructOffset(node *plan.Node) *offset.Offset {
	arg := offset.NewArgument().WithOffset(node.Offset)
	return arg
}

func constructLimit(node *plan.Node) *limit.Limit {
	arg := limit.NewArgument().WithLimit(node.Limit)
	return arg
}

func constructSample(node *plan.Node, outputRowCount bool) *sample.Sample {
	if node.SampleFunc.Rows != plan2.NotSampleByRows {
		return sample.NewSampleByRows(int(node.SampleFunc.Rows), node.AggList, node.GroupBy, node.SampleFunc.UsingRow, outputRowCount)
	}
	if node.SampleFunc.Percent != plan2.NotSampleByPercents {
		return sample.NewSampleByPercent(node.SampleFunc.Percent, node.AggList, node.GroupBy)
	}
	panic("only support sample by rows / percent now.")
}

func constructGroup(_ context.Context, node, childNode *plan.Node, needEval bool, shuffleDop int, proc *process.Process) *group.Group {
	aggregationExpressions := make([]aggexec.AggFuncExecExpression, len(node.AggList))
	for i, expr := range node.AggList {
		if f, ok := expr.Expr.(*plan.Expr_F); ok {
			isDistinct := (uint64(f.F.Func.Obj) & function.Distinct) != 0
			functionID := int64(uint64(f.F.Func.Obj) & function.DistinctMask)

			args, cfg := constructAggregateConfig(f.F, proc)

			aggregationExpressions[i] = aggexec.MakeAggFunctionExpression(
				functionID, isDistinct, args, cfg)
		}
	}

	typs := make([]types.Type, len(childNode.ProjectList))
	for i, e := range childNode.ProjectList {
		typs[i] = types.MustTypeFromPlan(
			e.Typ,
		)
	}

	arg := group.NewArgument()
	arg.Aggs = aggregationExpressions
	arg.NeedEval = needEval
	arg.SpillMem = node.SpillMem
	arg.GroupingFlag = node.GroupingFlag
	_, arg.DynamicGrouping = plan2.DecodeGroupingSetExpandOption(childNode.ExtraOptions)
	arg.SortRollup = plan2.IsSortRollupOption(node.ExtraOptions)
	if needEval && shuffleDop > 0 {
		arg.MembershipThreshold, arg.MembershipKeyIndex = plan2.RawGroupMembershipThreshold(node)
	}
	arg.GroupBy = node.GroupBy
	arg.GroupByHashKey = node.GroupByHashKey
	return arg
}

// preflightPercentileConfigs evaluates runtime percentile arguments
// before the aggregate's child scopes are compiled. constructGroup follows the
// operator-construction convention of panicking on errors; using that path for
// a user-supplied prepared-statement value both decorates the client error with
// a panic stack and strands the scopes that were already constructed.
func preflightPercentileConfigs(node *plan.Node, proc *process.Process) error {
	for _, expr := range node.AggList {
		f := expr.GetF()
		if f == nil {
			continue
		}
		var configExpr *plan.Expr
		switch cfg := f.GetAggConfig().GetKind().(type) {
		case *plan.AggregateConfig_Percentile:
			configExpr = cfg.Percentile.Fraction
		case *plan.AggregateConfig_QuantileExactWeighted:
			configExpr = cfg.QuantileExactWeighted.Level
		}
		if configExpr == nil || !expressionContainsParam(configExpr) {
			continue
		}
		if _, _, err := constructAggregateConfigWithError(f, proc); err != nil {
			return err
		}
	}
	return nil
}

func expressionContainsParam(expr *plan.Expr) bool {
	found := false
	_ = plan.VisitExprTree(expr, func(current *plan.Expr) error {
		if current.GetP() != nil {
			found = true
		}
		return nil
	})
	return found
}

func constructAggregateConfig(f *plan.Function, proc *process.Process) ([]*plan.Expr, []byte) {
	args, config, err := constructAggregateConfigWithError(f, proc)
	if err != nil {
		panic(err)
	}
	return args, config
}

// constructAggregateConfigWithError is the error-bearing configuration
// boundary used by SQL compilation. Invalid user configuration is expected
// input, so it must leave the compile path as an error instead of entering
// Compile's panic recovery (which adds internal stack frames and source
// paths). The legacy wrapper above remains for callers that have no error
// channel, but the query compiler validates before constructing operators.
func constructAggregateConfigWithError(
	f *plan.Function,
	proc *process.Process,
) ([]*plan.Expr, []byte, error) {
	if f == nil || f.Func == nil {
		return nil, nil, moerr.NewInternalErrorNoCtx(
			"aggregate function configuration is nil")
	}
	args := f.Args
	switch cfg := f.GetAggConfig().GetKind().(type) {
	case nil:
		return args, nil, nil

	case *plan.AggregateConfig_GroupConcat:
		value, err := resolveVariableOrDefault(proc, "group_concat_max_len", true, false)
		if err != nil {
			return nil, nil, err
		}
		maxLen, ok := groupConcatMaxLenAsUint64(value)
		if !ok {
			return nil, nil, moerr.NewInternalErrorNoCtxf(
				"group_concat_max_len has invalid value %v", value)
		}
		gc := cfg.GroupConcat
		if gc.ConcatArgCount == 0 {
			return args, aggexec.EncodeGroupConcatConfig(gc.Separator, maxLen), nil
		}
		flags := make([]byte, len(gc.Order))
		indexes := make([]uint32, len(gc.Order))
		for i, key := range gc.Order {
			flags[i], indexes[i] = byte(key.Flag), key.ArgIndex
		}
		payload := aggexec.EncodeGroupConcatOrderPayload(int(gc.ConcatArgCount), flags, indexes, gc.Separator)
		return args, aggexec.EncodeGroupConcatOrderedConfig(payload, maxLen), nil

	case *plan.AggregateConfig_Percentile:
		if fid, _ := function.DecodeOverloadID(int64(uint64(f.Func.Obj) & function.DistinctMask)); fid == function.APPROX_PERCENTILE {
			return constructApproxPercentileConfig(f, cfg.Percentile, proc)
		}
		return constructOrderedPercentileConfig(f, cfg.Percentile, proc)

	case *plan.AggregateConfig_QuantileExactWeighted:
		return constructQuantileExactWeightedConfig(f, cfg.QuantileExactWeighted.Level, proc)

	case *plan.AggregateConfig_VectorMatmul:
		return constructVectorMatmulConfig(f, cfg.VectorMatmul, proc)

	case *plan.AggregateConfig_Ewm:
		return constructEwmConfig(f, cfg.Ewm.Args, proc)

	case *plan.AggregateConfig_Uda:
		// The call: the operator's udaexec.Program runs it.
		config, err := cfg.Uda.Marshal()
		return args, config, err
	}
	return nil, nil, moerr.NewInternalErrorNoCtxf(
		"unknown configuration of aggregate %s", f.Func.ObjName)
}

func constructVectorMatmulConfig(
	f *plan.Function, cfg *plan.VectorMatmulConfig, proc *process.Process,
) ([]*plan.Expr, []byte, error) {
	if len(f.Args) != 2 {
		return nil, nil, moerr.NewInvalidInputNoCtxf(
			"vector_matmul requires 4 or 5 arguments, got %d", len(f.Args)+2)
	}
	exprs := []*plan.Expr{cfg.Topk, cfg.Queries}
	if cfg.Options != nil {
		exprs = append(exprs, cfg.Options)
	}
	for _, expr := range exprs {
		if expr == nil || !plan2.IsVectorMatmulConfigExpr(expr) {
			return nil, nil, moerr.NewInvalidInputNoCtx(
				"topk, queries and options arguments of vector_matmul must be non-null constants, parameters or variables")
		}
	}
	topk, err := evaluateAggregateConfigInt64(proc, cfg.Topk)
	if err != nil {
		return nil, nil, err
	}
	queries, queriesOid, isNull, err := evaluateAggregateConfigNullable(proc, cfg.Queries)
	if err != nil {
		return nil, nil, err
	}
	if isNull {
		return nil, nil, moerr.NewInvalidInputNoCtx("vector_matmul: queries must not be NULL")
	}
	options := ""
	if cfg.Options != nil {
		// an omitted options argument selects the defaults; a supplied one is a JSON object
		if options, _, isNull, err = evaluateAggregateConfigNullable(proc, cfg.Options); err != nil {
			return nil, nil, err
		}
		if isNull || options == "" {
			return nil, nil, moerr.NewInvalidInputNoCtx("vector_matmul: options must be a JSON object")
		}
	}
	gpu := gpumode.EffectiveGpuMode(proc.GetResolveVariableFunc())
	if queriesOid == types.T_blob {
		// a BLOB holds the queries as little-endian float32 values
		return f.Args, aggexec.EncodeVectorMatmulBinaryConfig(topk, []byte(queries), options, gpu), nil
	}
	return f.Args, aggexec.EncodeVectorMatmulConfig(topk, queries, options, gpu), nil
}

// constructEwmConfig is the ewm window statistics' per-execution
// configuration boundary (§9): it evaluates the decay and policy
// constants against the current compilation's proc (marker parameters
// resolve here, which is why marker-parameterized ewm statements are
// excluded from both prepare caches), validates the resolved values with
// the §7 error families, and encodes the configuration ONCE into the
// aggregate expression's extraConfig bytes. The value arguments remain
// as the expression's arguments; everything after them is consumed
// here.
func constructEwmConfig(
	f *plan.Function,
	configArgs []*plan.Expr,
	proc *process.Process,
) ([]*plan.Expr, []byte, error) {
	valueArgs := len(f.Args)
	args := make([]*plan.Expr, 0, valueArgs+len(configArgs))
	args = append(append(args, f.Args...), configArgs...)
	if len(args) < valueArgs+1 {
		return nil, nil, moerr.NewInvalidInputNoCtx(
			"invalid argument: ewm statistics require a declared decay (alpha or 'halflife' half-life)")
	}
	cfg := aggexec.EwmConfig{Adjust: true}
	decay, err := ewmEvaluateConstantArg(proc, args[valueArgs])
	if err != nil {
		return nil, nil, err
	}
	next := valueArgs + 1
	switch {
	case decay.isString:
		if decay.str != plan2.NameEwmHalfLifeTag {
			// A prepared marker may resolve to the text form of a numeric
			// value. A quoted string literal never reaches this branch: the
			// binder rejects unknown decay tags at planning time (§7).
			v, perr := strconv.ParseFloat(strings.TrimSpace(decay.str), 64)
			if perr != nil || !isFiniteFloat(v) || v <= 0.0 || v > 1.0 {
				return nil, nil, moerr.NewInvalidInputNoCtx(
					"invalid argument: ewm statistics require a declared decay (alpha or 'halflife' half-life)")
			}
			cfg.Mode = aggexec.EwmModeRow
			cfg.Alpha = v
			break
		}
		if len(args) < valueArgs+2 {
			return nil, nil, moerr.NewInvalidInputNoCtx(
				"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
		}
		hArg, err := ewmEvaluateConstantArg(proc, args[valueArgs+1])
		if err != nil {
			return nil, nil, err
		}
		// The §7 signature tables the half-life as a numeric constant: the
		// bind-time literal rows reject a boolean there (the window
		// binder's literal validator), and a decay that resolves to the
		// tag per execution — a deferred conditional such as
		// CASE WHEN ? > 0 THEN 'halflife' ELSE 'x' END — must not widen
		// that rule with the shared evaluator's boolean-as-0/1 view, or a
		// `TRUE` behind the tag would silently become HalfLife=1. The
		// isBool bit keeps the resolved domain visible before the
		// collapse; string-typed prepared markers keep the numeric-text
		// parse below, and booleans behind a NON-tag decay remain the
		// adjust/ignoreNA policies they always were.
		if hArg.isBool {
			return nil, nil, moerr.NewInvalidInputNoCtx(
				"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
		}
		if hArg.isString {
			// h prepared markers resolve to text like decay markers do.
			v, perr := strconv.ParseFloat(strings.TrimSpace(hArg.str), 64)
			hArg.isString = false
			if perr != nil {
				return nil, nil, moerr.NewInvalidInputNoCtx(
					"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
			}
			hArg.num = v
		}
		if !isFiniteFloat(hArg.num) || hArg.num <= 0.0 {
			return nil, nil, moerr.NewInvalidInputNoCtx(
				"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
		}
		cfg.Mode = aggexec.EwmModeTime
		cfg.HalfLife = hArg.num
		next = valueArgs + 2
	case decay.isNull:
		return nil, nil, moerr.NewInvalidInputNoCtx(
			"invalid argument: ewm statistics require a declared decay (alpha or 'halflife' half-life)")
	default:
		if !isFiniteFloat(decay.num) || decay.num <= 0.0 || decay.num > 1.0 {
			return nil, nil, moerr.NewInvalidInputNoCtx(
				"invalid argument: ewm statistics require alpha in (0,1]")
		}
		cfg.Mode = aggexec.EwmModeRow
		cfg.Alpha = decay.num
	}
	if next < len(args) {
		adj, err := ewmEvaluateConstantArg(proc, args[next])
		if err != nil {
			return nil, nil, err
		}
		adjust, perr := ewmBoolPolicy(adj)
		if perr != nil {
			return nil, nil, perr
		}
		cfg.Adjust = adjust
		next++
	}
	if next < len(args) {
		ina, err := ewmEvaluateConstantArg(proc, args[next])
		if err != nil {
			return nil, nil, err
		}
		ignoreNA, perr := ewmBoolPolicy(ina)
		if perr != nil {
			return nil, nil, perr
		}
		cfg.IgnoreNA = ignoreNA
		next++
	}
	if next < len(args) {
		// §4 declares minPeriods a constant integer >= 0 with NO upper
		// limit: the threshold is read in its original numeric domain by
		// ewmResolveMinPeriods — exact integer domains, integrality judged
		// before any lossy float64 conversion — so a DECIMAL 0.99999999
		// …99 whose float64 view IS 1.0 still rejects as the §7 fractional
		// policy value, and every nonnegative integer threshold travels
		// the configuration without the removed int32 cap.
		mp, err := ewmResolveMinPeriods(proc, args[next])
		if err != nil {
			return nil, nil, err
		}
		cfg.MinPeriods = mp
		next++
	}
	if next < len(args) {
		return nil, nil, moerr.NewInvalidInputNoCtx(
			"invalid argument: ewm statistics require a declared decay (alpha or 'halflife' half-life)")
	}
	return args[:valueArgs], aggexec.EncodeEwmConfig(cfg), nil
}

// ewmEvaluatedArg carries one evaluated decay/policy constant: the
// string view (the 'halflife' tag), the numeric view (booleans arrive as
// 0/1) and the NULL bit. isBool keeps the resolved value's own domain
// visible before that boolean/numeric collapse, so slots with a
// numeric-only contract can reject a genuine boolean.
type ewmEvaluatedArg struct {
	isString bool
	str      string
	num      float64
	isNull   bool
	isBool   bool
}

// ewmEvaluateConstantVector materializes one semantically constant decay
// or policy argument through the same per-execution evaluation path as the
// percentile configuration: fold, evaluate against the current proc, and
// hand the scalar's vector back. The caller reads the value in its
// ORIGINAL domain (keep the type's scale/width semantics intact).
func ewmEvaluateConstantVector(
	proc *process.Process, expr *plan.Expr,
) (*vector.Vector, func(), error) {
	if expr == nil {
		return nil, nil, moerr.NewInvalidInputNoCtx(
			"ewm statistics require constant decay and policy arguments")
	}
	expr, err := normalizeAggregateConfigExpr(proc, expr)
	if err != nil {
		return nil, nil, err
	}
	return colexec.GetReadonlyResultFromNoColumnExpression(proc, expr)
}

// ewmEvaluateConstantArg reads one evaluated decay/policy constant into
// its float64 / string / NULL views for the decay, half-life and boolean
// policy positions (those positions are defined over the comparable
// float domain by §4/§7).
func ewmEvaluateConstantArg(
	proc *process.Process, expr *plan.Expr,
) (ewmEvaluatedArg, error) {
	var out ewmEvaluatedArg
	vec, free, err := ewmEvaluateConstantVector(proc, expr)
	if err != nil {
		return out, err
	}
	defer free()
	if vec == nil || vec.Length() == 0 || vec.IsConstNull() || vec.IsNull(0) {
		out.isNull = true
		return out, nil
	}
	switch vec.GetType().Oid {
	case types.T_bool:
		out.isBool = true
		out.num = 0.0
		if vector.MustFixedColWithTypeCheck[bool](vec)[0] {
			out.num = 1.0
		}
	case types.T_int8:
		out.num = float64(vector.MustFixedColWithTypeCheck[int8](vec)[0])
	case types.T_int16:
		out.num = float64(vector.MustFixedColWithTypeCheck[int16](vec)[0])
	case types.T_int32:
		out.num = float64(vector.MustFixedColWithTypeCheck[int32](vec)[0])
	case types.T_int64:
		out.num = float64(vector.MustFixedColWithTypeCheck[int64](vec)[0])
	case types.T_uint8:
		out.num = float64(vector.MustFixedColWithTypeCheck[uint8](vec)[0])
	case types.T_uint16:
		out.num = float64(vector.MustFixedColWithTypeCheck[uint16](vec)[0])
	case types.T_uint32:
		out.num = float64(vector.MustFixedColWithTypeCheck[uint32](vec)[0])
	case types.T_uint64:
		out.num = float64(vector.MustFixedColWithTypeCheck[uint64](vec)[0])
	case types.T_float32:
		out.num = float64(vector.MustFixedColWithTypeCheck[float32](vec)[0])
	case types.T_float64:
		out.num = vector.MustFixedColWithTypeCheck[float64](vec)[0]
	case types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
		v, _ := vector.GetLowPrecisionFloatAt(vec, 0)
		out.num = float64(v)
	case types.T_decimal64:
		out.num = types.Decimal64ToFloat64(
			vector.MustFixedColWithTypeCheck[types.Decimal64](vec)[0], vec.GetType().Scale)
	case types.T_decimal128:
		out.num = types.Decimal128ToFloat64(
			vector.MustFixedColWithTypeCheck[types.Decimal128](vec)[0], vec.GetType().Scale)
	case types.T_decimal256:
		out.num = types.Decimal256ToFloat64(
			vector.MustFixedColWithTypeCheck[types.Decimal256](vec)[0], vec.GetType().Scale)
	case types.T_char, types.T_varchar, types.T_text:
		out.isString = true
		out.str = vec.GetStringAt(0)
	default:
		return out, moerr.NewInvalidInputNoCtx(
			"ewm statistics require constant decay and policy arguments")
	}
	return out, nil
}

// isFiniteFloat keeps the resolved-value finiteness guards of §7
// expressed once (NaN and +-Inf policy values never saturate silently).
func isFiniteFloat(v float64) bool {
	return v == v && !math.IsInf(v, 0)
}

// ewmBoolPolicy resolves one constant adjust/ignoreNA position: NULL,
// string-typed and NON-FINITE numeric values (NaN and the infinities,
// reachable through a constant expression like CAST('NaN' AS DOUBLE))
// are rejected with the policy family — they never saturate or
// silently convert to a policy value (§7's finiteness guards).
func ewmBoolPolicy(v ewmEvaluatedArg) (bool, error) {
	if v.isNull || v.isString || !isFiniteFloat(v.num) {
		return false, moerr.NewInvalidInputNoCtx(
			"invalid argument: ewm statistics require constant adjust and ignoreNA booleans")
	}
	return v.num != 0.0, nil
}

// ewmMinPeriodsFamily is the §7 family of the minPeriods position.
const ewmMinPeriodsFamily = "invalid argument: ewm statistics require minPeriods to be a constant integer >= 0"

// ewmResolveMinPeriods reads one minPeriods constant in its ORIGINAL
// numeric domain (§4: a constant integer >= 0 with no upper limit).
// Integrality is judged before any lossy float64 view: every integer
// domain carries its exact threshold (an int64 value that is not
// float64-exact still configures its own integer), while a DECIMAL
// fraction whose float64 view rounds to an integral — 0.999999999999999999
// at DECIMAL(18,18) converts to exactly 1.0 —still rejects with the §7
// family instead of silently encoding the rounded integer. Thresholds
// beyond the int64 axis saturate to math.MaxInt64, observationally exact
// because the §5 C-gate counts one partition's rows and can never reach
// it.
func ewmResolveMinPeriods(
	proc *process.Process, expr *plan.Expr,
) (int64, error) {
	vec, free, err := ewmEvaluateConstantVector(proc, expr)
	if err != nil {
		return 0, err
	}
	defer free()
	if vec == nil || vec.Length() == 0 || vec.IsConstNull() || vec.IsNull(0) {
		return 0, moerr.NewInvalidInputNoCtx(ewmMinPeriodsFamily)
	}
	family := func() error { return moerr.NewInvalidInputNoCtx(ewmMinPeriodsFamily) }
	switch vec.GetType().Oid {
	case types.T_bool:
		if vector.MustFixedColWithTypeCheck[bool](vec)[0] {
			return 1, nil
		}
		return 0, nil
	case types.T_int8:
		return ewmIntPeriodsThreshold(
			int64(vector.MustFixedColWithTypeCheck[int8](vec)[0]), family)
	case types.T_int16:
		return ewmIntPeriodsThreshold(
			int64(vector.MustFixedColWithTypeCheck[int16](vec)[0]), family)
	case types.T_int32:
		return ewmIntPeriodsThreshold(
			int64(vector.MustFixedColWithTypeCheck[int32](vec)[0]), family)
	case types.T_int64:
		return ewmIntPeriodsThreshold(
			vector.MustFixedColWithTypeCheck[int64](vec)[0], family)
	case types.T_uint8:
		return ewmIntPeriodsThreshold(
			int64(vector.MustFixedColWithTypeCheck[uint8](vec)[0]), family)
	case types.T_uint16:
		return ewmIntPeriodsThreshold(
			int64(vector.MustFixedColWithTypeCheck[uint16](vec)[0]), family)
	case types.T_uint32:
		return ewmIntPeriodsThreshold(
			int64(vector.MustFixedColWithTypeCheck[uint32](vec)[0]), family)
	case types.T_uint64:
		v := vector.MustFixedColWithTypeCheck[uint64](vec)[0]
		if v > math.MaxInt64 {
			// a threshold beyond the int64 axis saturates to the
			// observationally unreachable maximum
			return math.MaxInt64, nil
		}
		return int64(v), nil
	case types.T_float32:
		return ewmFloatPeriodsThreshold(
			float64(vector.MustFixedColWithTypeCheck[float32](vec)[0]), family)
	case types.T_float64:
		return ewmFloatPeriodsThreshold(
			vector.MustFixedColWithTypeCheck[float64](vec)[0], family)
	case types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
		v, _ := vector.GetLowPrecisionFloatAt(vec, 0)
		return ewmFloatPeriodsThreshold(float64(v), family)
	case types.T_decimal64:
		v := vector.MustFixedColWithTypeCheck[types.Decimal64](vec)[0]
		return ewmDecimalPeriodsThreshold(
			big.NewInt(int64(v)), vec.GetType().Scale, family)
	case types.T_decimal128:
		v := vector.MustFixedColWithTypeCheck[types.Decimal128](vec)[0]
		return ewmDecimalPeriodsThreshold(
			ewmDecimal128Significand(v), vec.GetType().Scale, family)
	case types.T_decimal256:
		v := vector.MustFixedColWithTypeCheck[types.Decimal256](vec)[0]
		return ewmDecimalPeriodsThreshold(
			ewmDecimal256Significand(v), vec.GetType().Scale, family)
	case types.T_char, types.T_varchar, types.T_text:
		return 0, family()
	default:
		return 0, moerr.NewInvalidInputNoCtx(
			"ewm statistics require constant decay and policy arguments")
	}
}

// ewmIntPeriodsThreshold keeps the exact integer of the integer domains.
func ewmIntPeriodsThreshold(v int64, family func() error) (int64, error) {
	if v < 0 {
		return 0, family()
	}
	return v, nil
}

// ewmFloatPeriodsThreshold judges the float domains in their own width:
// an integral, finite, nonnegative constant becomes its threshold.
func ewmFloatPeriodsThreshold(num float64, family func() error) (int64, error) {
	if !isFiniteFloat(num) || num != math.Trunc(num) || num < 0.0 {
		return 0, family()
	}
	// float64(math.MaxInt64) == 2^63, just above the int64 axis, so >= is
	// the saturation cut: every integral double below it converts exactly
	if num >= float64(math.MaxInt64) {
		return math.MaxInt64, nil
	}
	return int64(num), nil
}

// ewmDecimalPeriodsThreshold reduces one decimal significand (
// value = sig / 10^scale) to its exact integer threshold: the fraction
// part must be zero and the whole number nonnegative (§4), and a
// threshold beyond the int64 axis saturates to the observationally
// unreachable maximum.
func ewmDecimalPeriodsThreshold(
	sig *big.Int, scale int32, family func() error,
) (int64, error) {
	if sig.Sign() < 0 {
		return 0, family()
	}
	if scale < 0 {
		// a negative scale is integral by definition (sig * 10^-scale)
		sig = new(big.Int).Mul(sig, pow10BigInt(-scale))
	} else if scale > 0 {
		pow := pow10BigInt(scale)
		if new(big.Int).Mod(sig, pow).Sign() != 0 {
			return 0, family()
		}
		sig = new(big.Int).Quo(sig, pow)
	}
	if sig.Cmp(big.NewInt(math.MaxInt64)) > 0 {
		return math.MaxInt64, nil
	}
	return sig.Int64(), nil
}

func pow10BigInt(scale int32) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
}

// ewmDecimal128Significand reads the 128-bit two's-complement significand.
func ewmDecimal128Significand(v types.Decimal128) *big.Int {
	hi := big.NewInt(int64(v.B64_127))
	hi.Lsh(hi, 64)
	lo := new(big.Int).SetUint64(uint64(v.B0_63))
	return hi.Or(hi, lo)
}

// ewmDecimal256Significand reads the 256-bit two's-complement significand.
func ewmDecimal256Significand(v types.Decimal256) *big.Int {
	hi := big.NewInt(int64(v.B192_255))
	hi.Lsh(hi, 192)
	b := new(big.Int).SetUint64(uint64(v.B128_191))
	b.Lsh(b, 128)
	hi.Or(hi, b)
	b = new(big.Int).SetUint64(uint64(v.B64_127))
	b.Lsh(b, 64)
	hi.Or(hi, b)
	lo := new(big.Int).SetUint64(uint64(v.B0_63))
	return hi.Or(hi, lo)
}

// validateAggregateConfigs checks only operator nodes whose aggregate
// configuration is consumed during physical construction. It intentionally
// runs before the child scopes are built so an invalid percentile cannot leave
// partially constructed pipelines behind before returning its user error.
func validateAggregateConfigs(node *plan.Node, proc *process.Process) error {
	if node == nil {
		return nil
	}
	validate := func(expr *plan.Expr) error {
		if expr == nil {
			return nil
		}
		f, ok := expr.Expr.(*plan.Expr_F)
		if !ok || f.F == nil || f.F.Func == nil {
			return nil
		}
		_, _, err := constructAggregateConfigWithError(f.F, proc)
		return err
	}
	for _, expr := range node.AggList {
		if err := validate(expr); err != nil {
			return err
		}
	}
	for _, expr := range node.WinSpecList {
		w, ok := expr.Expr.(*plan.Expr_W)
		if !ok || w.W == nil || w.W.WindowFunc == nil {
			continue
		}
		ef := w.W.WindowFunc.GetF()
		if ef == nil || ef.Func == nil {
			continue
		}
		_, config, err := constructAggregateConfigWithError(ef, proc)
		if err != nil {
			return err
		}
		if ef.GetAggConfig().GetEwm() == nil {
			continue
		}
		cfg, cerr := aggexec.DecodeEwmConfig(config)
		// A config that is absent or stale-decoded belongs to another
		// aggregate; only a decoded event-time ewm configuration reaches
		// the ORDER BY shape check.
		if cerr != nil || cfg.Mode != aggexec.EwmModeTime {
			continue
		}
		if err := validateEwmEventTimeOrder(w.W); err != nil {
			return err
		}
	}
	return nil
}

// validateEwmEventTimeOrder enforces the event-time ORDER BY shape (§7)
// at the per-execution configuration boundary: exactly one ascending
// expression whose key type is numeric or temporal. Literal-tag calls
// already passed these checks at binding; a prepared marker decay
// defers the mode verdict to here, so both spellings reach this point
// with the same catalog texts.
func validateEwmEventTimeOrder(w *plan.WindowSpec) error {
	if len(w.OrderBy) != 1 {
		return moerr.NewInvalidInputNoCtx(
			"invalid argument: event-time ewm statistics require exactly one ORDER BY expression")
	}
	flag := w.OrderBy[0].GetFlag()
	if flag&plan.OrderBySpec_DESC != 0 {
		return moerr.NewInvalidInputNoCtx(
			"invalid argument: event-time ewm statistics require ascending ORDER BY")
	}
	switch types.T(w.OrderBy[0].Expr.Typ.Id) {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_bf16, types.T_float16, types.T_float8, types.T_float4,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_timestamp, types.T_datetime, types.T_date:
	default:
		return moerr.NewInvalidInputNoCtx(
			"event-time ewm statistics require a numeric or temporal ORDER BY key")
	}
	return nil
}

func constructApproxPercentileConfig(
	f *plan.Function, cfg *plan.PercentileConfig, proc *process.Process,
) ([]*plan.Expr, []byte, error) {
	args := f.Args
	if len(args) != 1 || cfg.Fraction == nil {
		return nil, nil, moerr.NewInvalidInputNoCtx(
			"approx_percentile requires a value and percentile argument")
	}
	configExpr := cfg.Fraction
	if err := validateApproxPercentileExpr(configExpr); err != nil {
		return nil, nil, err
	}
	configExpr, err := normalizeAggregateConfigExpr(proc, configExpr)
	if err != nil {
		return nil, nil, err
	}
	vec, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, configExpr)
	if err != nil {
		return nil, nil, err
	}
	defer free()
	config, err := getEvaluatedPercentileConfigNamed(vec, f.Func.ObjName)
	if err != nil {
		return nil, nil, err
	}
	// Preserve the v76 executor's explicit direction, including SQL NaN ordering,
	// while evaluating a prepared percentile exactly once for this execution.
	return args, aggexec.EncodeApproxPercentileConfig(config, cfg.Descending), nil
}

func constructOrderedPercentileConfig(
	f *plan.Function, cfg *plan.PercentileConfig, proc *process.Process,
) ([]*plan.Expr, []byte, error) {
	args := f.Args
	if len(args) != 1 || cfg.Fraction == nil {
		return nil, nil, moerr.NewInvalidInputNoCtxf(
			"%s requires a value and percentile argument", f.Func.ObjName)
	}
	configExpr := cfg.Fraction
	if err := validateOrderedPercentileExpr(configExpr, f.Func.ObjName); err != nil {
		return nil, nil, err
	}
	configExpr, err := normalizeAggregateConfigExpr(proc, configExpr)
	if err != nil {
		return nil, nil, err
	}
	vec, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, configExpr)
	if err != nil {
		return nil, nil, err
	}
	defer free()
	percentile, err := getEvaluatedPercentileConfigNamed(vec, f.Func.ObjName)
	if err != nil {
		return nil, nil, err
	}
	return args, aggexec.EncodeOrderedPercentileConfig(percentile, cfg.Descending), nil
}

// constructQuantileExactWeightedConfig strips the flat three-argument
// quantileExactWeighted signature down to its two data arguments
// [value, weight] in their original types, evaluating the third (level)
// argument exactly once as execution-invariant aggregate configuration
// through the shared validated percentile codec.
func constructQuantileExactWeightedConfig(
	f *plan.Function, level *plan.Expr, proc *process.Process,
) ([]*plan.Expr, []byte, error) {
	args := f.Args
	if len(args) != 2 || level == nil {
		return nil, nil, moerr.NewInvalidInputNoCtxf(
			"%s requires a value, a weight, and a level argument", f.Func.ObjName)
	}
	configExpr := level
	if err := validateQuantileExactWeightedExpr(configExpr, f.Func.ObjName); err != nil {
		return nil, nil, err
	}
	configExpr, err := normalizeAggregateConfigExpr(proc, configExpr)
	if err != nil {
		return nil, nil, err
	}
	vec, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, configExpr)
	if err != nil {
		return nil, nil, err
	}
	defer free()
	levelValue, err := getEvaluatedPercentileConfigNamed(vec, f.Func.ObjName)
	if err != nil {
		return nil, nil, err
	}
	return args, aggexec.EncodeQuantileExactWeightedConfig(levelValue), nil
}

func validateQuantileExactWeightedExpr(expr *plan.Expr, name string) error {
	if !isPercentileConfigExpr(expr) {
		return moerr.NewInvalidInputNoCtxf(
			"level argument of %s must be a constant or parameter", name)
	}
	return nil
}

// normalizeAggregateConfigExpr materializes a semantically constant function
// expression as a literal before a scalar aggregate configuration consumes it.
// Some internal plans (notably CTAS's INSERT ... SELECT) bypass the optional
// optimizer constant-fold pass.  Their expression executor can therefore
// return a one-row flat vector for a constant cast, although the plan still
// satisfies function.IsConstant.  Fold a private copy here so the configuration
// boundary does not depend on which planner path produced the expression.
func normalizeAggregateConfigExpr(proc *process.Process, expr *plan.Expr) (*plan.Expr, error) {
	if expr == nil || expr.GetF() == nil {
		return expr, nil
	}
	folded, err := plan2.ConstantFold(
		batch.EmptyForConstFoldBatch,
		plan2.DeepCopyExpr(expr),
		proc,
		false,
		true,
	)
	if err != nil {
		return nil, err
	}
	return folded, nil
}

// evaluateAggregateConfigNullable evaluates a string configuration argument and returns its
// value, its evaluated type and whether it is NULL.
func evaluateAggregateConfigNullable(proc *process.Process, expr *plan.Expr) (string, types.T, bool, error) {
	vec, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, expr)
	if err != nil {
		return "", 0, false, err
	}
	defer free()
	oid := vec.GetType().Oid
	if vec.Length() == 0 || vec.IsConstNull() || vec.IsNull(0) {
		return "", oid, true, nil
	}
	if oid == types.T_json {
		return types.DecodeJson(vec.GetBytesAt(0)).String(), oid, false, nil
	}
	return vec.GetStringAt(0), oid, false, nil
}

// evaluateAggregateConfigInt64 evaluates an int64 configuration argument; NULL is an error.
func evaluateAggregateConfigInt64(proc *process.Process, expr *plan.Expr) (int64, error) {
	vec, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, expr)
	if err != nil {
		return 0, err
	}
	defer free()
	if vec.Length() == 0 || vec.IsConstNull() || vec.IsNull(0) {
		return 0, moerr.NewInvalidInputNoCtx("aggregate integer configuration must not be NULL")
	}
	if vec.GetType().Oid != types.T_int64 {
		return 0, moerr.NewInvalidInputNoCtxf("aggregate integer configuration has type %s", vec.GetType().Oid)
	}
	return vector.GetFixedAtNoTypeCheck[int64](vec, 0), nil
}

func constructDispatchLocal(all bool, isSink, rec bool, recCTE bool, regs []*process.WaitRegister) *dispatch.Dispatch {
	arg := dispatch.NewArgument()
	arg.LocalRegs = regs
	arg.IsSink = isSink
	arg.RecSink = rec
	arg.RecCTE = recCTE
	if all {
		arg.FuncId = dispatch.SendToAllLocalFunc
	} else {
		arg.FuncId = dispatch.SendToAnyLocalFunc
	}
	return arg
}

// constructLocalDispatchFromScopes builds a dispatch whose receivers must all be
// on the source scope's execution node. Use it for local-only dispatch FuncIds;
// mixed local/remote registrations belong in constructDispatchLocalAndRemote.
func constructLocalDispatchFromScopes(idx int, target []*Scope, source *Scope) (*dispatch.Dispatch, error) {
	if source == nil {
		return nil, moerr.NewInternalErrorNoCtx("local dispatch source scope is nil")
	}
	if len(target) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("local dispatch requires at least one target scope")
	}
	for i, s := range target {
		if s == nil {
			return nil, moerr.NewInternalErrorNoCtxf("local dispatch target scope %d is nil", i)
		}
		if !sameExecutionNode(s.NodeInfo, source.NodeInfo) {
			return nil, moerr.NewInternalErrorNoCtxf(
				"local dispatch target scope %d is on a different CN, source id %q addr %q target id %q addr %q",
				i, source.NodeInfo.Id, source.NodeInfo.Addr, s.NodeInfo.Id, s.NodeInfo.Addr)
		}
		if s.Proc == nil {
			return nil, moerr.NewInternalErrorNoCtxf("local dispatch target scope %d has no process", i)
		}
		if idx < 0 || idx >= len(s.Proc.Reg.MergeReceivers) {
			return nil, moerr.NewInternalErrorNoCtxf(
				"local dispatch target scope %d has no merge receiver at index %d", i, idx)
		}
	}

	arg := dispatch.NewArgument()
	arg.LocalRegs = make([]*process.WaitRegister, 0, len(target))
	arg.RemoteRegs = make([]colexec.ReceiveInfo, 0)
	arg.ShuffleRegIdxLocal = make([]int, 0, len(target))
	arg.ShuffleRegIdxRemote = make([]int, 0)
	for i, s := range target {
		s.Proc.Reg.MergeReceivers[idx].SetNilBatchCntForReuse(source.NodeInfo.Mcpu)
		arg.LocalRegs = append(arg.LocalRegs, s.Proc.Reg.MergeReceivers[idx])
		arg.ShuffleRegIdxLocal = append(arg.ShuffleRegIdxLocal, i)
	}
	return arg, nil
}

// constructDispatchLocalAndRemote wires local and remote receivers. It may
// populate RemoteRegs, so callers must not assign local-only FuncIds unless
// hasRemote is false. Non-shuffle callers use hasRemote to choose SendToAllFunc
// vs SendToAllLocalFunc; shuffle callers may use ShuffleToAllFunc for either
// local-only or mixed registrations. For guaranteed local-only dispatch, prefer
// constructLocalDispatchFromScopes.
func constructDispatchLocalAndRemote(idx int, target []*Scope, source *Scope) (bool, *dispatch.Dispatch) {
	arg := dispatch.NewArgument()
	scopeLen := len(target)
	arg.LocalRegs = make([]*process.WaitRegister, 0, scopeLen)
	arg.RemoteRegs = make([]colexec.ReceiveInfo, 0, scopeLen)
	arg.ShuffleRegIdxLocal = make([]int, 0, len(target))
	arg.ShuffleRegIdxRemote = make([]int, 0, len(target))
	hasRemote := false

	for _, s := range target {
		if !sameExecutionNode(s.NodeInfo, source.NodeInfo) {
			hasRemote = true
			break
		}
	}
	if hasRemote && source.NodeInfo.Mcpu > 1 {
		panic("pipeline end with dispatch should have been merged in multi CN!")
	}

	for i, s := range target {
		if sameExecutionNode(s.NodeInfo, source.NodeInfo) {
			// Local reg.
			// Put them into arg.LocalRegs
			s.Proc.Reg.MergeReceivers[idx].SetNilBatchCntForReuse(source.NodeInfo.Mcpu)
			arg.LocalRegs = append(arg.LocalRegs, s.Proc.Reg.MergeReceivers[idx])
			arg.ShuffleRegIdxLocal = append(arg.ShuffleRegIdxLocal, i)
		} else {
			// Remote reg.
			// Generate uuid for them and put into arg.RemoteRegs & scope. receive info
			newUuid, _ := uuid.NewV7()

			arg.RemoteRegs = append(arg.RemoteRegs, colexec.ReceiveInfo{
				Uuid:     newUuid,
				NodeAddr: s.NodeInfo.Addr,
			})
			arg.ShuffleRegIdxRemote = append(arg.ShuffleRegIdxRemote, i)
			s.RemoteReceivRegInfos = append(s.RemoteReceivRegInfos, RemoteReceivRegInfo{
				Idx:      idx,
				Uuid:     newUuid,
				FromAddr: source.NodeInfo.Addr,
			})
		}
	}
	return hasRemote, arg
}

// isNullAwareListShuffle reports whether the shuffle of one input of a join
// carries the list of a null-aware ANTI join: the right input, or the left
// one after the planner made the join a RIGHT ANTI join.
func isNullAwareListShuffle(node *plan.Node, left bool) bool {
	return isNullAwareAnti(node) && left == node.IsRightJoin
}

func constructShuffleOperatorForJoin(bucketNum int32, node *plan.Node, left bool) *shuffle.Shuffle {
	arg := shuffle.NewArgument()
	arg.CopyNullKey = node.NullAwareList && isNullAwareListShuffle(node, left)
	var expr *plan.Expr
	cond := node.OnList[node.Stats.HashmapStats.ShuffleColIdx]
	switch condImpl := cond.Expr.(type) {
	case *plan.Expr_F:
		if left {
			expr = condImpl.F.Args[0]
		} else {
			expr = condImpl.F.Args[1]
		}
	}

	hashCol, typ := plan2.GetHashColumn(expr)
	if hashCol != nil {
		arg.ShuffleColIdx = hashCol.ColPos
	} else {
		// expression-based shuffle (e.g., serial_full)
		arg.ShuffleExpr = plan2.DeepCopyExpr(expr)
	}
	arg.ShuffleType = int32(node.Stats.HashmapStats.ShuffleType)
	arg.ShuffleColMin = node.Stats.HashmapStats.ShuffleColMin
	arg.ShuffleColMax = node.Stats.HashmapStats.ShuffleColMax
	arg.BucketNum = bucketNum
	arg.StringHashKey = isStringShuffleKeyType(typ)
	arg.ShuffleRangeInt64, arg.ShuffleRangeUint64 = routing.RangeBoundaries(types.T(typ), node.Stats, int(bucketNum))
	if left && len(node.RuntimeFilterProbeList) > 0 {
		arg.RuntimeFilterSpec = plan2.DeepCopyRuntimeFilterSpec(node.RuntimeFilterProbeList[0])
	}
	return arg
}

func constructShuffleArgForGroup(bucketNum int32, node *plan.Node) *shuffle.Shuffle {
	arg := shuffle.NewArgument()
	expr := node.GroupBy[node.Stats.HashmapStats.ShuffleColIdx]
	hashCol, typ := plan2.GetHashColumn(expr)
	if hashCol != nil {
		arg.ShuffleColIdx = hashCol.ColPos
	} else {
		arg.ShuffleExpr = plan2.DeepCopyExpr(expr)
	}
	arg.ShuffleType = int32(node.Stats.HashmapStats.ShuffleType)
	arg.ShuffleColMin = node.Stats.HashmapStats.ShuffleColMin
	arg.ShuffleColMax = node.Stats.HashmapStats.ShuffleColMax
	arg.BucketNum = bucketNum
	arg.StringHashKey = isStringShuffleKeyType(typ)
	arg.ShuffleRangeInt64, arg.ShuffleRangeUint64 = routing.RangeBoundaries(types.T(typ), node.Stats, int(bucketNum))
	return arg
}

func isStringShuffleKeyType(typ int32) bool {
	switch types.T(typ) {
	case types.T_char, types.T_varchar, types.T_text:
		return true
	default:
		return false
	}
}

func constructShuffleDispatch(
	idx int, target []*Scope, source *Scope, routing plan.ShuffleTypeForMultiCN, probe bool,
) *dispatch.Dispatch {
	_, arg := constructDispatchLocalAndRemote(idx, target, source)
	arg.FuncId = dispatch.ShuffleToAllFunc
	arg.ShuffleType = plan2.ShuffleToRegIndex
	if routing == plan.ShuffleTypeForMultiCN_Hybrid {
		if probe {
			arg.ShuffleType = plan2.ShuffleToLocalMatchedReg
		} else {
			arg.ShuffleType = plan2.ShuffleToMultiMatchedReg
		}
	}
	return arg
}

func constructDispatch(idx int, target []*Scope, source *Scope, node *plan.Node, left bool) *dispatch.Dispatch {
	if node.Stats.HashmapStats.Shuffle {
		return constructShuffleDispatch(idx, target, source, node.Stats.HashmapStats.ShuffleTypeForMultiCN, left)
	}
	hasRemote, arg := constructDispatchLocalAndRemote(idx, target, source)
	if hasRemote {
		arg.FuncId = dispatch.SendToAllFunc
	} else {
		arg.FuncId = dispatch.SendToAllLocalFunc
	}
	return arg
}

func constructMergeGroup(
	node *plan.Node,
	childNode *plan.Node,
	aggs []aggexec.AggFuncExecExpression,
	groupingAware bool,
) *group.MergeGroup {
	arg := group.NewArgumentMergeGroup()
	// here the node is a Group node, merge group is "generated" by the
	// group node and then merge them
	arg.SpillMem = node.SpillMem
	arg.Aggs = aggs
	arg.GroupByHashKey = node.GroupByHashKey
	arg.GroupingAware = groupingAware
	if groupingSetCount, ok := plan2.DecodeGroupingSetExpandOption(childNode.ExtraOptions); ok {
		groupCount := len(childNode.GroupingFlag) / groupingSetCount
		if groupCount > 0 && len(childNode.GroupingFlag) == groupingSetCount*groupCount &&
			len(node.GroupBy) == groupCount+1 {
			for set := 0; set < groupingSetCount; set++ {
				active := false
				for key := 0; key < groupCount; key++ {
					if childNode.GroupingFlag[set*groupCount+key] {
						active = true
						break
					}
				}
				if !active {
					arg.EmptyGroupingSetIDs = append(arg.EmptyGroupingSetIDs, int64(set))
				}
			}
		}
	} else if len(node.GroupingFlag) == len(node.GroupBy) && len(node.GroupBy) > 0 {
		arg.EmptyGroupingSet = true
		for _, active := range node.GroupingFlag {
			if active {
				arg.EmptyGroupingSet = false
				break
			}
		}
	}
	if arg.EmptyGroupingSet || len(arg.EmptyGroupingSetIDs) > 0 {
		arg.GroupByTypes = make([]types.Type, len(node.GroupBy))
		for i, expr := range node.GroupBy {
			arg.GroupByTypes[i] = types.MustTypeFromPlan(
				expr.Typ)
		}
	}
	return arg
}

func constructMergeTop(node *plan.Node, topN *plan.Expr) *mergetop.MergeTop {
	arg := mergetop.NewArgument()
	arg.Fs = node.OrderBy
	arg.Limit = topN
	return arg
}

func constructMergeOrder(node *plan.Node) *mergeorder.MergeOrder {
	arg := mergeorder.NewArgument()
	arg.OrderBySpecs = node.OrderBy
	arg.SpillThreshold = node.SpillMem
	return arg
}

func constructPartition(node *plan.Node) *partition.Partition {
	arg := partition.NewArgument()
	arg.OrderBySpecs = node.OrderBy
	arg.Limit = node.Limit
	arg.PartitionByCount = node.PartitionByCount
	arg.WithTies = node.PartitionTopNWithTies
	arg.Algorithm = node.PartitionAlgorithm
	arg.SpillMem = node.SpillMem
	return arg
}

func constructIndexJoin(node *plan.Node, proc *process.Process) *indexjoin.IndexJoin {
	result := make([]int32, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		rel, pos := constructJoinResult(expr, proc)
		if rel != 0 {
			panic(moerr.NewNYIf(proc.GetTopContext(), "loop semi result '%s'", expr))
		}
		result[i] = pos
	}
	arg := indexjoin.NewArgument()
	arg.ResultCols = result
	arg.RuntimeFilterSpecs = node.RuntimeFilterBuildList
	return arg
}

func constructProductL2(node *plan.Node, proc *process.Process) *productl2.Productl2 {
	result := make([]colexec.ResultPos, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		result[i].Rel, result[i].Pos = constructJoinResult(expr, proc)
	}
	arg := productl2.NewArgument()
	opt, _ := tree.ParseCentroidxOption(node.ExtraOptions)
	arg.VectorOpType = opt.OpType
	arg.Result = result
	arg.OnExpr = colexec.RewriteFilterExprList(node.OnList)
	for i := range node.SendMsgList {
		if node.SendMsgList[i].MsgType == int32(message.MsgJoinMap) {
			arg.JoinMapTag = node.SendMsgList[i].MsgTag
		}
	}
	if arg.JoinMapTag <= 0 {
		panic("wrong joinmap tag!")
	}
	return arg
}

func constructLoopJoin(node *plan.Node, leftTypes, rightTypes []types.Type, proc *process.Process) *loopjoin.LoopJoin {
	result := make([]colexec.ResultPos, len(node.ProjectList))
	for i, expr := range node.ProjectList {
		result[i].Rel, result[i].Pos = constructJoinResult(expr, proc)
	}
	arg := loopjoin.NewArgument()
	arg.ResultCols = result
	arg.LeftTypes = leftTypes
	arg.RightTypes = rightTypes
	arg.NonEqCond = colexec.RewriteFilterExprList(node.OnList)
	arg.OwnsConstantFilterDiagnostics = containsStatementInvariantDiagnosticInList(proc, node.OnList)
	arg.JoinType = node.JoinType
	arg.NullAware = isNullAwareAnti(node)
	for i := range node.SendMsgList {
		if node.SendMsgList[i].MsgType == int32(message.MsgJoinMap) {
			arg.JoinMapTag = node.SendMsgList[i].MsgTag
		}
	}
	if arg.JoinMapTag <= 0 {
		panic("wrong joinmap tag!")
	}
	return arg
}

// isNullAwareAnti reports an ANTI join that counts an UNKNOWN condition as a
// match. Only LoopJoin implements it, so such a join never takes a hash path.
func isNullAwareAnti(node *plan.Node) bool {
	return node.JoinType == plan.Node_ANTI && (node.NullAwareOuter || node.NullAwareList)
}

func constructJoinBuildOperator(
	c *Compile,
	op vm.Operator,
	mcpu int32,
	runtimeFilterBuildList []*plan.RuntimeFilterSpec,
) vm.Operator {
	switch op.OpType() {
	case vm.IndexJoin:
		indexJoin := op.(*indexjoin.IndexJoin)
		ret := indexbuild.NewArgument()
		if len(indexJoin.RuntimeFilterSpecs) > 0 {
			ret.RuntimeFilterSpec = indexJoin.RuntimeFilterSpecs[0]
		}
		ret.SetIdx(indexJoin.Idx)
		ret.SetIsFirst(true)
		return ret
	default:
		res := constructBroadcastHashBuild(op, c.proc, mcpu)
		if res.RuntimeFilterSpec == nil && len(runtimeFilterBuildList) > 0 {
			res.RuntimeFilterSpec = runtimeFilterBuildList[0]
		}
		res.SetIdx(op.GetOperatorBase().GetIdx())
		res.SetIsFirst(true)
		return res
	}
}

// If the join condition is table1.col = table2.col.
// for hash build operator, we only get table2's data, the origin relation index for right-condition is 1 but wrong.
//
// rewriteJoinExprToHashBuildExpr set the relation index to be 0 for resolving this problem.
func rewriteJoinExprToHashBuildExpr(src []*plan.Expr) []*plan.Expr {
	var doRelIndexRewrite func(expr *plan.Expr)
	doRelIndexRewrite = func(expr *plan.Expr) {
		switch t := expr.Expr.(type) {
		case *plan.Expr_F:
			for i := range t.F.Args {
				doRelIndexRewrite(t.F.Args[i])
			}
		case *plan.Expr_List:
			for i := range t.List.List {
				doRelIndexRewrite(t.List.List[i])
			}
		case *plan.Expr_Col:
			t.Col.RelPos = 0
		}
	}

	dst := make([]*plan.Expr, len(src))
	for i := range src {
		dst[i] = plan2.DeepCopyExpr(src[i])
		doRelIndexRewrite(dst[i])
	}
	return dst
}

func constructBroadcastHashBuild(op vm.Operator, proc *process.Process, mcpu int32) *hashbuild.HashBuild {
	ret := hashbuild.NewArgument()
	ret.IsShuffle = false

	switch op.OpType() {
	case vm.HashJoin:
		arg := op.(*hashjoin.HashJoin)
		ret.NeedHashMap = true
		buildConditions := arg.EqConds[1]
		if arg.AsofBuildLeft {
			buildConditions = arg.EqConds[0]
		}
		ret.Conditions = rewriteJoinExprToHashBuildExpr(buildConditions)
		ret.OwnsConstantFilterDiagnostics = arg.JoinDiagnostic != nil
		ret.JoinDiagnostic = arg.JoinDiagnostic

		ret.NeedBatches = arg.NeedBuildBatches()

		ret.HashOnPK = arg.HashOnPK
		ret.NeedAllocateSels = !arg.HashOnPK && !arg.IsMark() && !arg.ProbesBuildKeyOnly()
		ret.MembershipProbe = arg.IsLeftSemi() && arg.ProbesBuildKeyOnly() && !arg.AsofBuildLeft &&
			len(arg.EqConds[0]) == 1 && len(arg.EqConds[1]) == 1 &&
			arg.EqConds[0][0].Typ.Id == arg.EqConds[1][0].Typ.Id
		// A null-aware ANTI join tracks NULL keys of its list build.
		ret.TrackNullKeys = arg.IsMark() && !arg.ExistenceOnly || arg.NullAwareList && !arg.IsRightJoin
		ret.NullAwareOuter = arg.NullAwareOuter && arg.IsRightJoin
		if !arg.AsofBuildLeft && len(arg.RuntimeFilterSpecs) > 0 {
			ret.RuntimeFilterSpec = arg.RuntimeFilterSpecs[0]
		}
		ret.JoinMapTag = arg.JoinMapTag

	case vm.Product:
		arg := op.(*product.Product)
		ret.NeedHashMap = false
		ret.NeedBatches = true
		ret.NeedAllocateSels = true
		ret.JoinMapTag = arg.JoinMapTag
	case vm.ProductL2:
		arg := op.(*productl2.Productl2)
		ret.NeedHashMap = false
		ret.NeedBatches = true
		ret.NeedAllocateSels = true
		ret.JoinMapTag = arg.JoinMapTag
	case vm.LoopJoin:
		arg := op.(*loopjoin.LoopJoin)
		ret.NeedHashMap = false
		ret.NeedBatches = true
		ret.NeedAllocateSels = true
		ret.JoinMapTag = arg.JoinMapTag

	case vm.DedupJoin:
		arg := op.(*dedupjoin.DedupJoin)
		ret.NeedHashMap = true
		ret.Conditions = arg.Conditions[1]
		ret.NeedBatches = true
		ret.NeedAllocateSels = arg.OnDuplicateAction == plan.Node_UPDATE || arg.OnDuplicateAction == plan.Node_IGNORE
		ret.IsDedup = true
		ret.DedupBuildKeepLast = arg.DedupBuildKeepLast
		ret.OnDuplicateAction = arg.OnDuplicateAction
		ret.DedupColName = arg.DedupColName
		ret.DedupColTypes = arg.DedupColTypes
		ret.DedupKeyExprs = arg.DedupKeyExprs
		ret.AuxiliaryRowIdColIdx = arg.AuxiliaryRowIdColIdx
		ret.DelColIdx = arg.DelColIdx
		ret.DedupDeleteMarkerColIdx = arg.DedupDeleteMarkerColIdx
		ret.DedupDeleteKeepColIdxList = arg.DedupDeleteKeepColIdxList
		if len(arg.RuntimeFilterSpecs) > 0 {
			ret.RuntimeFilterSpec = arg.RuntimeFilterSpecs[0]
		}
		ret.JoinMapTag = arg.JoinMapTag

	case vm.RightDedupJoin:
		arg := op.(*rightdedupjoin.RightDedupJoin)
		ret.NeedHashMap = true
		ret.Conditions = arg.Conditions[1]
		ret.NeedBatches = false
		ret.NeedAllocateSels = false
		ret.IsDedup = false
		ret.OnDuplicateAction = arg.OnDuplicateAction
		ret.DedupColName = arg.DedupColName
		ret.DedupColTypes = arg.DedupColTypes
		ret.DedupKeyExprs = arg.DedupKeyExprs
		ret.DelColIdx = arg.DelColIdx
		if len(arg.RuntimeFilterSpecs) > 0 {
			ret.RuntimeFilterSpec = arg.RuntimeFilterSpecs[0]
		}
		ret.JoinMapTag = arg.JoinMapTag

	default:
		ret.Release()
		panic(moerr.NewInternalErrorf(proc.Ctx, "unsupport join type '%v'", op.OpType()))
	}
	ret.JoinMapRefCnt = mcpu
	return ret
}

func constructShuffleHashBuild(node *plan.Node, op vm.Operator, proc *process.Process) *hashbuild.HashBuild {
	ret := hashbuild.NewArgument()
	ret.NeedHashMap = true
	ret.IsShuffle = true
	ret.JoinMapRefCnt = 1
	ret.DelColIdx = -1
	ret.SpillThreshold = node.SpillMem

	switch op.OpType() {
	case vm.HashJoin:
		arg := op.(*hashjoin.HashJoin)
		buildConditions := arg.EqConds[1]
		if arg.AsofBuildLeft {
			buildConditions = arg.EqConds[0]
		}
		ret.Conditions = rewriteJoinExprToHashBuildExpr(buildConditions)
		ret.NeedBatches = arg.NeedBuildBatches()

		ret.HashOnPK = arg.HashOnPK
		ret.NeedAllocateSels = !arg.HashOnPK && !arg.IsMark() && !arg.ProbesBuildKeyOnly()
		ret.TrackNullKeys = arg.IsMark() || arg.NullAwareList && !arg.IsRightJoin
		ret.NullAwareOuter = arg.NullAwareOuter && arg.IsRightJoin
		if len(arg.RuntimeFilterSpecs) > 0 {
			ret.RuntimeFilterSpec = plan2.DeepCopyRuntimeFilterSpec(arg.RuntimeFilterSpecs[0])
		}
		ret.JoinMapTag = arg.JoinMapTag
		ret.ShuffleIdx = arg.ShuffleIdx

	case vm.DedupJoin:
		arg := op.(*dedupjoin.DedupJoin)
		ret.Conditions = arg.Conditions[1]
		ret.NeedBatches = true
		ret.NeedAllocateSels = arg.OnDuplicateAction == plan.Node_UPDATE || arg.OnDuplicateAction == plan.Node_IGNORE
		ret.IsDedup = true
		ret.DedupBuildKeepLast = arg.DedupBuildKeepLast
		ret.OnDuplicateAction = arg.OnDuplicateAction
		ret.DedupColName = arg.DedupColName
		ret.DedupColTypes = arg.DedupColTypes
		ret.DedupKeyExprs = arg.DedupKeyExprs
		ret.AuxiliaryRowIdColIdx = arg.AuxiliaryRowIdColIdx
		ret.DelColIdx = arg.DelColIdx
		ret.DedupDeleteMarkerColIdx = arg.DedupDeleteMarkerColIdx
		ret.DedupDeleteKeepColIdxList = arg.DedupDeleteKeepColIdxList
		if len(arg.RuntimeFilterSpecs) > 0 {
			ret.RuntimeFilterSpec = plan2.DeepCopyRuntimeFilterSpec(arg.RuntimeFilterSpecs[0])
		}
		ret.JoinMapTag = arg.JoinMapTag
		ret.ShuffleIdx = arg.ShuffleIdx

	case vm.RightDedupJoin:
		arg := op.(*rightdedupjoin.RightDedupJoin)
		ret.Conditions = arg.Conditions[1]
		ret.NeedBatches = false
		ret.NeedAllocateSels = false
		ret.IsDedup = false
		ret.OnDuplicateAction = arg.OnDuplicateAction
		ret.DedupColName = arg.DedupColName
		ret.DedupColTypes = arg.DedupColTypes
		ret.DedupKeyExprs = arg.DedupKeyExprs
		ret.DelColIdx = arg.DelColIdx
		if len(arg.RuntimeFilterSpecs) > 0 {
			ret.RuntimeFilterSpec = plan2.DeepCopyRuntimeFilterSpec(arg.RuntimeFilterSpecs[0])
		}
		ret.JoinMapTag = arg.JoinMapTag
		ret.ShuffleIdx = arg.ShuffleIdx

	default:
		ret.Release()
		panic(moerr.NewInternalErrorf(proc.Ctx, "unsupported type for shuffle join: '%v'", op.OpType()))
	}
	return ret
}

func constructJoinResult(expr *plan.Expr, proc *process.Process) (int32, int32) {
	e, ok := expr.Expr.(*plan.Expr_Col)
	if !ok {
		panic(moerr.NewNYIf(proc.GetTopContext(), "join result '%s'", expr))
	}
	return e.Col.RelPos, e.Col.ColPos
}

func constructJoinConditions(exprs []*plan.Expr, proc *process.Process) [][]*plan.Expr {
	conds := make([][]*plan.Expr, 2)
	conds[0] = make([]*plan.Expr, len(exprs))
	conds[1] = make([]*plan.Expr, len(exprs))
	for i, expr := range exprs {
		conds[0][i], conds[1][i] = constructJoinCondition(expr, proc)
	}
	return conds
}

func constructJoinCondition(expr *plan.Expr, proc *process.Process) (*plan.Expr, *plan.Expr) {
	if e, ok := expr.Expr.(*plan.Expr_Lit); ok { // constant bool
		b, ok := e.Lit.Value.(*plan.Literal_Bval)
		if !ok {
			panic(moerr.NewNYIf(proc.GetTopContext(), "join condition '%s'", expr))
		}
		if b.Bval {
			return expr, expr
		}
		return expr, &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_Bval{Bval: true},
				},
			},
		}
	}
	if !plan2.IsEquiJoinCondition(expr) {
		panic(moerr.NewNYIf(proc.GetTopContext(), "join condition '%s'", expr))
	}
	args := expr.GetF().Args
	return args[0], args[1]
}

func constructApply(n, right *plan.Node, applyType int, proc *process.Process) *apply.Apply {
	result := make([]colexec.ResultPos, len(n.ProjectList))
	for i, expr := range n.ProjectList {
		result[i].Rel, result[i].Pos = constructJoinResult(expr, proc)
	}
	rightTyps := make([]types.Type, len(right.TableDef.Cols))
	for i, expr := range right.TableDef.Cols {
		rightTyps[i] = dupType(&expr.Typ)
	}
	arg := apply.NewArgument()
	arg.ApplyType = applyType
	arg.Conditions = n.OnList
	arg.Result = result
	arg.Typs = rightTyps
	if right.NodeType == plan.Node_INDEX_SEARCH_SCAN {
		arg.IndexSearchScan = plan2.DeepCopyIndexSearchScan(right.IndexSearchScan)
		arg.VectorAttrs = make([]string, len(right.TableDef.Cols))
		for i, col := range right.TableDef.Cols {
			arg.VectorAttrs[i] = col.GetOriginCaseName()
		}
		for _, spec := range right.RuntimeFilterProbeList {
			if spec != nil && spec.UseMembershipFilter {
				arg.MembershipSpec = spec
				break
			}
		}
	} else {
		arg.TableFunction = constructTableFunction(right, nil)
	}
	return arg
}

func constructTableScan(node *plan.Node) *table_scan.TableScan {
	types := make([]plan.Type, len(node.TableDef.Cols))
	for j, col := range node.TableDef.Cols {
		types[j] = col.Typ
	}
	return table_scan.NewArgument().WithTypes(types)
}

func constructValueScan(proc *process.Process, node *plan.Node, allocations ...*mpool.MPool) (*value_scan.ValueScan, error) {
	op := value_scan.NewArgument()
	if len(allocations) > 0 {
		op.Allocation = allocations[0]
	}
	if node == nil {
		return op, nil
	}
	op.NodeType = node.NodeType
	if node.RowsetData == nil {
		return op, nil
	}

	if node.ExtraOptions == plan.ValuesWarningOrdinalScan {
		i := slices.IndexFunc(node.TableDef.Cols, func(col *plan.ColDef) bool {
			return col.Name == plan.ValuesWarningOrdinalColumn
		})
		if i < 0 || i >= len(node.RowsetData.Cols) || node.TableDef.Cols[i].Typ.Id != int32(types.T_int64) ||
			len(node.RowsetData.Cols[i].Data) != len(node.RowsetData.Cols[0].Data) {
			op.Release()
			return nil, moerr.NewInternalError(proc.Ctx, "missing or invalid VALUES warning ordinal column")
		}
		op.ValuesWarningOrdinalColumn = i + 1
	}

	op.ColCount = len(node.TableDef.Cols)
	op.Batchs = make([]*batch.Batch, 2)
	op.Batchs[0] = batch.NewWithSize(len(node.RowsetData.Cols))
	// A VALUES source with every supplied slot discarded (for example,
	// generated DEFAULT columns) still carries its tuple count.
	rowCount := int(node.RowsetData.RowCount)
	if len(node.RowsetData.Cols) > 0 {
		rowCount = len(node.RowsetData.Cols[0].Data)
	}
	op.Batchs[0].SetRowCount(rowCount)
	rowsetData := &plan.RowsetData{
		Cols: make([]*plan.ColData, op.ColCount),
	}
	for i := 0; i < op.ColCount; i++ {
		rowsetData.Cols[i] = new(plan.ColData)
	}

	for i, col := range node.RowsetData.Cols {
		typ := plan2.MakeTypeByPlan2Type(node.TableDef.Cols[i].Typ)
		// An accounted value batch folds constants into unaccounted scratch
		// and copies them into an off-heap vector through the view.
		vec := vector.NewVec(typ, proc.Mp())
		var accounted *vector.Vector
		if op.Allocation != nil {
			accounted = vector.NewVec(typ, op.Allocation)
			op.Batchs[0].Vecs[i] = accounted
		} else {
			op.Batchs[0].Vecs[i] = vec
		}
		for j, rowsetExpr := range col.Data {
			get, err := rule.GetConstantValue2(proc, rowsetExpr.Expr, vec)
			if err == nil && i+1 == op.ValuesWarningOrdinalColumn &&
				(!get || vec.IsNull(uint64(j)) || vector.GetFixedAtNoTypeCheck[int64](vec, j) < 0) {
				err = moerr.NewInternalError(proc.Ctx, "invalid VALUES warning ordinal")
			}
			if err != nil {
				if accounted != nil {
					vec.Free(proc.Mp())
				}
				op.Free(proc, true, err)
				op.Release()
				return nil, err
			}
			if !get {
				bound := *rowsetExpr
				bound.RowPos = int32(j)
				rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &bound)
			}
		}
		if accounted != nil {
			err := accounted.UnionBatch(vec, 0, vec.Length(), nil, op.Allocation)
			vec.Free(proc.Mp())
			if err != nil {
				op.Free(proc, true, err)
				op.Release()
				return nil, err
			}
		}
	}
	op.RowsetData = rowsetData

	return op, nil
}

// runtimeFiltersCoverJoinKeys reports whether a join's runtime filters test
// all of its keyCount equality keys, so that a probe row an exact filter keeps
// has a match on the build side. A SEMI join skips its probe only then: a
// filter on one key of several keeps rows that match that key alone. A filter
// on a serialized multi-column key is built only over every key of the join.
func runtimeFiltersCoverJoinKeys(specs []*plan.RuntimeFilterSpec, keyCount int) bool {
	if keyCount <= 1 {
		return true
	}
	for _, spec := range specs {
		key := spec.GetBuildExpr()
		if key == nil {
			key = spec.GetExpr()
		}
		if key == nil || key.GetF() == nil {
			return false
		}
	}
	return true
}

func extraJoinConditions(exprs []*plan.Expr) (*plan.Expr, []*plan.Expr) {
	exprs = colexec.SplitAndExprs(exprs)
	eqConds := make([]*plan.Expr, 0, len(exprs))
	notEqConds := make([]*plan.Expr, 0, len(exprs))
	for _, expr := range exprs {
		if plan2.IsEquiJoinCondition(expr) {
			eqConds = append(eqConds, expr)
		} else {
			notEqConds = append(notEqConds, expr)
		}
	}
	if len(notEqConds) == 0 {
		return nil, eqConds
	}
	return colexec.RewriteFilterExprList(notEqConds), eqConds
}

func constructPostDml(node *plan.Node, eng engine.Engine) *postdml.PostDml {
	oldCtx := node.PostDmlCtx
	delCtx := &postdml.PostDmlCtx{
		Ref:                    oldCtx.Ref,
		AddAffectedRows:        oldCtx.AddAffectedRows,
		PrimaryKeyIdx:          oldCtx.PrimaryKeyIdx,
		PrimaryKeyName:         oldCtx.PrimaryKeyName,
		IsDelete:               oldCtx.IsDelete,
		IsInsert:               oldCtx.IsInsert,
		IsDeleteWithoutFilters: oldCtx.IsDeleteWithoutFilters,
	}

	if oldCtx.FullText != nil {
		delCtx.FullText = &postdml.PostDmlFullTextCtx{
			SourceTableName: oldCtx.FullText.SourceTableName,
			IndexTableName:  oldCtx.FullText.IndexTableName,
			Parts:           oldCtx.FullText.Parts,
			AlgoParams:      oldCtx.FullText.AlgoParams,
		}
	}

	op := postdml.NewArgument()
	op.PostDmlCtx = delCtx
	return op
}

func constructTableClone(
	c *Compile,
	clonePlan *plan.CloneTable,
) (*table_clone.TableClone, error) {

	metaCopy := table_clone.NewTableClone()
	success := false
	defer func() {
		if !success {
			metaCopy.Release()
		}
	}()

	dstTableName := clonePlan.DstTableName
	if createTable := clonePlan.GetCreateTable().GetDdl().GetCreateTable(); createTable.GetTemporary() {
		dstTableName = physicalTemporaryTableName(c.proc, clonePlan.DstDatabaseName, dstTableName)
	}

	metaCopy.Ctx = &table_clone.TableCloneCtx{
		Eng:       c.e,
		SrcTblDef: clonePlan.SrcTableDef,
		SrcObjDef: clonePlan.SrcObjDef,

		ScanSnapshot:    clonePlan.ScanSnapshot,
		DstTblName:      dstTableName,
		DstDatabaseName: clonePlan.DstDatabaseName,
	}
	dstTblDef := clonePlan.SrcTableDef
	sameColumnIDSpace := true
	var dstCreateTable *plan.CreateTable
	metaCopy.Ctx.RequestedAutoIncrOffset = clonePlan.SrcTableDef.AutoIncrOffset
	if createPlan := clonePlan.GetCreateTable(); createPlan != nil {
		if createTable := createPlan.GetDdl().GetCreateTable(); createTable != nil && createTable.TableDef != nil {
			dstCreateTable = createTable
			dstTblDef = createTable.TableDef
			sameColumnIDSpace = false
			// The source carries an explicit schema lower bound (for example,
			// ALTER TABLE ... AUTO_INCREMENT), while the destination can carry
			// a session-requested lower bound. A fresh clone must honor both.
			metaCopy.Ctx.RequestedAutoIncrOffset = max(
				clonePlan.SrcTableDef.AutoIncrOffset,
				createTable.TableDef.AutoIncrOffset,
			)
		}
	}
	dstAutoIncrNames := mapCloneAutoIncrColumns(clonePlan.SrcTableDef, dstTblDef, sameColumnIDSpace)
	mappedIndexAutoIncrTables := mapCloneIndexAutoIncrementTables(clonePlan.SrcTableDef, dstCreateTable)

	var (
		err error
		ret executor.Result
		sql string

		account         = uint32(math.MaxUint32)
		colMaxValue     map[string]uint64
		autoIncrOffsets map[string]uint64
		mainHasAutoIncr bool
	)

	for _, colDef := range clonePlan.SrcTableDef.Cols {
		if colDef.Typ.AutoIncr {
			mainHasAutoIncr = true
			break
		}
	}

	if !mainHasAutoIncr && len(mappedIndexAutoIncrTables) == 0 {
		success = true
		return metaCopy, nil
	}

	if clonePlan.SrcObjDef != nil && clonePlan.SrcObjDef.PubInfo != nil {
		account = uint32(clonePlan.SrcObjDef.PubInfo.TenantId)
	} else if clonePlan.ScanSnapshot != nil {
		if clonePlan.ScanSnapshot.Tenant != nil {
			account = clonePlan.ScanSnapshot.Tenant.TenantID
		}
	}

	if account == math.MaxUint32 {
		if account, err = defines.GetAccountId(c.proc.Ctx); err != nil {
			return nil, err
		}
	}

	// Allocator queries run before RestoreTable. Lend the source owner's
	// session only within its account; publication/snapshot account switches
	// must not resolve the source through the caller's temporary aliases.
	originalCtx := c.proc.Ctx
	if caller, callerErr := defines.GetAccountId(originalCtx); callerErr == nil && caller == account {
		c.proc.Ctx = attachInternalExecutorSession(originalCtx, c.proc.GetSession())
	} else {
		// An inherited session must be masked, even if this process has none.
		c.proc.Ctx = process.ContextWithInternalExecutorSession(originalCtx, nil)
	}
	defer func() { c.proc.Ctx = originalCtx }()

	// A fresh visible column never consumes the source reservation watermark.
	// Only existing allocators and mapped hidden columns need a catalog read.
	readSourceOffsets := false
	for colIdx := range dstAutoIncrNames {
		if sameColumnIDSpace || clonePlan.SrcTableDef.Cols[colIdx].Hidden {
			readSourceOffsets = true
			break
		}
	}
	if readSourceOffsets {
		if err := c.proc.Ctx.Err(); err != nil {
			return nil, err
		}
		sql = fmt.Sprintf(
			"select col_index, offset from mo_catalog.mo_increment_columns where table_id = %d",
			clonePlan.SrcTableDef.TblId,
		)
		if clonePlan.ScanSnapshot != nil && clonePlan.ScanSnapshot.TS != nil {
			sql = fmt.Sprintf(
				"select col_index, offset from mo_catalog.mo_increment_columns {MO_TS = %d} where table_id = %d",
				clonePlan.ScanSnapshot.TS.PhysicalTime,
				clonePlan.SrcTableDef.TblId,
			)
		}
		if ret, err = c.runSqlWithResultAndOptions(
			sql,
			int32(account),
			executor.StatementOption{}.WithDisableLog(),
		); err != nil {
			ret.Close()
			return nil, err
		}
		autoIncrOffsets = make(map[string]uint64)
		func() {
			defer ret.Close()
			ret.ReadRows(func(rows int, cols []*vector.Vector) bool {
				colIdxes := vector.MustFixedColWithTypeCheck[int32](cols[0])
				offsets := vector.MustFixedColWithTypeCheck[uint64](cols[1])
				for i := 0; i < rows; i++ {
					colIdx := colIdxes[i]
					// A fresh clone has a new allocator. Its visible columns are
					// reconstructed from copied rows and schema lower bounds instead
					// of inheriting the source allocator's reserved batch upper bound.
					if dstName, ok := dstAutoIncrNames[colIdx]; ok &&
						(sameColumnIDSpace || clonePlan.SrcTableDef.Cols[colIdx].Hidden) {
						autoIncrOffsets[dstName] = offsets[i]
					}
				}
				return true
			})
		}()

	}
	if mainHasAutoIncr {
		colMaxValue = make(map[string]uint64)
		for colIdx, colDef := range clonePlan.SrcTableDef.Cols {
			dstName, mapped := dstAutoIncrNames[int32(colIdx)]
			if !mapped || colDef.Hidden {
				continue
			}
			if err := c.proc.Ctx.Err(); err != nil {
				return nil, err
			}

			colIdent := sqlquote.Ident(colDef.Name)
			tableIdent := sqlquote.QualifiedIdent(clonePlan.SrcTableDef.DbName, clonePlan.SrcTableDef.Name)
			if (clonePlan.SrcObjDef == nil || clonePlan.SrcObjDef.PubInfo == nil) &&
				clonePlan.ScanSnapshot != nil && clonePlan.ScanSnapshot.TS != nil {
				tableIdent += fmt.Sprintf(" {MO_TS = %d}", clonePlan.ScanSnapshot.TS.PhysicalTime)
			}
			sql = fmt.Sprintf(
				"select cast(coalesce(max(case when %s > 0 then %s else 0 end), 0) as unsigned) from %s",
				colIdent,
				colIdent,
				tableIdent,
			)

			if ret, err = c.runSqlWithResultAndOptions(
				sql,
				int32(account),
				executor.StatementOption{}.WithDisableLog(),
			); err != nil {
				ret.Close()
				return nil, err
			}
			func() {
				defer ret.Close()
				ret.ReadRows(func(rows int, cols []*vector.Vector) bool {
					if rows > 0 && len(cols) > 0 && !cols[0].IsNull(0) {
						colMaxValue[dstName] = executor.GetFixedRows[uint64](cols[0])[0]
					}
					return false
				})
			}()
		}

		metaCopy.Ctx.SrcAutoIncrMaxValues = colMaxValue
		metaCopy.Ctx.SrcAutoIncrOffsets = autoIncrOffsets
	}

	indexAutoIncrTables := mappedIndexAutoIncrTables
	if features.IsPartitioned(clonePlan.SrcTableDef.FeatureFlag) && len(mappedIndexAutoIncrTables) > 0 {
		partitionTables, err := c.readClonePartitionIndexAutoIncrementTables(
			clonePlan,
			mappedIndexAutoIncrTables,
			int32(account),
		)
		if err != nil {
			return nil, err
		}
		indexAutoIncrTables = append(indexAutoIncrTables, partitionTables...)
	}
	if len(indexAutoIncrTables) > 0 {
		metaCopy.Ctx.IndexAutoIncrStates = make(map[string]table_clone.AutoIncrementState, len(indexAutoIncrTables))
		for _, table := range indexAutoIncrTables {
			state, err := c.readCloneIndexAutoIncrementState(
				clonePlan,
				table.srcTableName,
				int32(account),
			)
			if err != nil {
				return nil, err
			}
			if len(state.Offsets) > 0 {
				metaCopy.Ctx.IndexAutoIncrStates[strings.ToLower(table.stateKey)] = state
			}
		}
	}
	success = true
	return metaCopy, nil
}

func validateApproxPercentileExpr(expr *plan.Expr) error {
	if !isPercentileConfigExpr(expr) {
		return moerr.NewInvalidInputNoCtx(
			"percentile argument of approx_percentile must be a constant or parameter")
	}
	return nil
}

func validateOrderedPercentileExpr(expr *plan.Expr, name string) error {
	if !isPercentileConfigExpr(expr) {
		return moerr.NewInvalidInputNoCtxf(
			"percentile argument of %s must be a constant or parameter", name)
	}
	return nil
}

func isPercentileConfigExpr(expr *plan.Expr) bool {
	return plan2.IsPercentileConfigExpr(expr)
}

// getPercentileConfig extracts the percentile value from a vector for
// approx_percentile. Keep this wrapper for existing callers while the named
// helper gives ordered-set aggregates accurate diagnostics.
func getPercentileConfig(vec *vector.Vector) ([]byte, error) {
	return getPercentileConfigNamed(vec, "approx_percentile")
}

func getEvaluatedPercentileConfigNamed(vec *vector.Vector, functionName string) ([]byte, error) {
	return getPercentileConfigValue(vec, functionName, true)
}

func getPercentileConfigNamed(vec *vector.Vector, functionName string) ([]byte, error) {
	return getPercentileConfigValue(vec, functionName, false)
}

func getPercentileConfigValue(vec *vector.Vector, functionName string, allowSingleton bool) ([]byte, error) {
	if vec == nil || (!vec.IsConst() && !(allowSingleton && vec.Length() == 1)) {
		return nil, moerr.NewInvalidInputNoCtxf(
			"percentile argument of %s must be a constant", functionName)
	}
	if vec.Length() == 0 || vec.IsConstNull() || vec.IsNull(0) {
		return nil, moerr.NewInvalidInputNoCtxf(
			"percentile argument of %s cannot be NULL", functionName)
	}

	typ := *vec.GetType()
	if !(typ.Oid == types.T_bit || typ.Oid.IsInteger() || typ.Oid.IsFloat() || typ.Oid.IsDecimal()) {
		return nil, moerr.NewInvalidInputNoCtxf(
			"unsupported percentile type %s for %s", vec.GetType().String(), functionName)
	}
	p, _ := types.RawToFloat64(typ, vec.GetRawBytesAt(0))
	config := types.ValueText(typ, vector.GetAny(vec, 0, false))
	if math.IsNaN(p) || math.IsInf(p, 0) || p < 0 || p > 1 {
		return nil, moerr.NewInvalidInputNoCtxf(
			"percentile argument of %s must be finite and in [0,1], got %v", functionName, p)
	}
	exact, ok := new(big.Rat).SetString(config)
	if !ok || exact.Sign() < 0 || exact.Cmp(big.NewRat(1, 1)) > 0 {
		return nil, moerr.NewInvalidInputNoCtxf(
			"percentile argument of %s must be in [0,1], got %s", functionName, config)
	}
	return []byte(config), nil
}

type cloneIndexAutoIncrementTable struct {
	srcTableName string
	sourceKey    string
	stateKey     string
}

func mapCloneIndexAutoIncrementTables(
	srcDef *plan.TableDef,
	dstCreate *plan.CreateTable,
) []cloneIndexAutoIncrementTable {
	if srcDef == nil || dstCreate == nil || dstCreate.TableDef == nil {
		return nil
	}

	dstIndexByKey := make(map[string]*plan.IndexDef, len(dstCreate.TableDef.Indexes))
	for _, index := range dstCreate.TableDef.Indexes {
		if index == nil {
			continue
		}
		dstIndexByKey[cloneIndexTableKey(index)] = index
	}
	dstTableByName := make(map[string]*plan.TableDef, len(dstCreate.IndexTables))
	for _, tableDef := range dstCreate.IndexTables {
		if tableDef == nil {
			continue
		}
		dstTableByName[strings.ToLower(tableDef.Name)] = tableDef
	}

	result := make([]cloneIndexAutoIncrementTable, 0, len(srcDef.Indexes))
	for _, srcIndex := range srcDef.Indexes {
		if srcIndex == nil {
			continue
		}
		dstIndex := dstIndexByKey[cloneIndexTableKey(srcIndex)]
		if dstIndex == nil {
			continue
		}
		dstTableDef := dstTableByName[strings.ToLower(dstIndex.IndexTableName)]
		if dstTableDef == nil || len(incrservice.GetAutoColumnFromDef(dstTableDef)) == 0 {
			continue
		}
		result = append(result, cloneIndexAutoIncrementTable{
			srcTableName: srcIndex.IndexTableName,
			sourceKey:    srcIndex.IndexName + "." + srcIndex.IndexAlgoTableType,
			stateKey:     dstIndex.IndexName + "." + dstIndex.IndexAlgoTableType,
		})
	}
	return result
}

func cloneIndexTableKey(index *plan.IndexDef) string {
	if index == nil {
		return ""
	}
	return strings.ToLower(index.IndexName) + "\x00" + strings.ToLower(index.IndexAlgoTableType)
}

func (c *Compile) readClonePartitionIndexAutoIncrementTables(
	clonePlan *plan.CloneTable,
	mapped []cloneIndexAutoIncrementTable,
	account int32,
) ([]cloneIndexAutoIncrementTable, error) {
	if err := c.proc.Ctx.Err(); err != nil {
		return nil, err
	}
	destinationKeyBySource := make(map[string]string, len(mapped))
	for _, table := range mapped {
		destinationKeyBySource[strings.ToLower(table.sourceKey)] = table.stateKey
	}
	hint := ""
	if clonePlan.ScanSnapshot != nil && clonePlan.ScanSnapshot.TS != nil {
		hint = fmt.Sprintf(" {MO_TS = %d}", clonePlan.ScanSnapshot.TS.PhysicalTime)
	}
	sql := fmt.Sprintf(
		"select pt.partition_name, mi.name, mi.algo_table_type, mi.index_table_name "+
			"from mo_catalog.%s%s pt join mo_catalog.%s%s mi on pt.partition_id = mi.table_id "+
			"where pt.primary_table_id = %d",
		catalog.MOPartitionTables,
		hint,
		catalog.MO_INDEXES,
		hint,
		clonePlan.SrcTableDef.TblId,
	)
	result, err := c.runSqlWithResultAndOptions(
		sql,
		account,
		executor.StatementOption{}.WithDisableLog(),
	)
	if err != nil {
		result.Close()
		return nil, err
	}
	var tables []cloneIndexAutoIncrementTable
	func() {
		defer result.Close()
		result.ReadRows(func(rows int, cols []*vector.Vector) bool {
			partitionNames := executor.GetStringRows(cols[0])
			indexNames := executor.GetStringRows(cols[1])
			tableTypes := executor.GetStringRows(cols[2])
			tableNames := executor.GetStringRows(cols[3])
			for i := 0; i < rows; i++ {
				sourceKey := indexNames[i] + "." + tableTypes[i]
				destinationKey, ok := destinationKeyBySource[strings.ToLower(sourceKey)]
				if !ok {
					continue
				}
				tables = append(tables, cloneIndexAutoIncrementTable{
					srcTableName: tableNames[i],
					sourceKey:    sourceKey,
					stateKey:     partitionNames[i] + "." + destinationKey,
				})
			}
			return true
		})
	}()
	return tables, nil
}

func (c *Compile) readCloneIndexAutoIncrementState(
	clonePlan *plan.CloneTable,
	srcTableName string,
	account int32,
) (table_clone.AutoIncrementState, error) {
	state := table_clone.AutoIncrementState{
		MaxValues: make(map[string]uint64),
		Offsets:   make(map[string]uint64),
	}
	hint := ""
	if clonePlan.ScanSnapshot != nil && clonePlan.ScanSnapshot.TS != nil {
		hint = fmt.Sprintf(" {MO_TS = %d}", clonePlan.ScanSnapshot.TS.PhysicalTime)
	}
	offsetSQL := fmt.Sprintf(
		"select col_name, offset from mo_catalog.mo_increment_columns%s where table_id = "+
			"(select rel_id from mo_catalog.mo_tables%s where reldatabase = %s and relname = %s)",
		hint,
		hint,
		sqlquote.String(clonePlan.SrcTableDef.DbName),
		sqlquote.String(srcTableName),
	)
	result, err := c.runSqlWithResultAndOptions(
		offsetSQL,
		account,
		executor.StatementOption{}.WithDisableLog(),
	)
	if err != nil {
		result.Close()
		return state, err
	}
	sourceColNames := make(map[string]string)
	func() {
		defer result.Close()
		result.ReadRows(func(rows int, cols []*vector.Vector) bool {
			names := executor.GetStringRows(cols[0])
			offsets := executor.GetFixedRows[uint64](cols[1])
			for i := 0; i < rows; i++ {
				key := strings.ToLower(names[i])
				sourceColNames[key] = names[i]
				state.Offsets[key] = offsets[i]
			}
			return true
		})
	}()

	for key, colName := range sourceColNames {
		if err := c.proc.Ctx.Err(); err != nil {
			return state, err
		}
		colIdent := sqlquote.Ident(colName)
		tableIdent := sqlquote.QualifiedIdent(clonePlan.SrcTableDef.DbName, srcTableName)
		if (clonePlan.SrcObjDef == nil || clonePlan.SrcObjDef.PubInfo == nil) && hint != "" {
			tableIdent += hint
		}
		maxSQL := fmt.Sprintf(
			"select cast(coalesce(max(case when %s > 0 then %s else 0 end), 0) as unsigned) from %s",
			colIdent,
			colIdent,
			tableIdent,
		)
		result, err = c.runSqlWithResultAndOptions(
			maxSQL,
			account,
			executor.StatementOption{}.WithDisableLog(),
		)
		if err != nil {
			result.Close()
			return state, err
		}
		func() {
			defer result.Close()
			result.ReadRows(func(rows int, cols []*vector.Vector) bool {
				if rows > 0 && len(cols) > 0 && !cols[0].IsNull(0) {
					state.MaxValues[key] = executor.GetFixedRows[uint64](cols[0])[0]
				}
				return false
			})
		}()
	}
	return state, nil
}

// mapCloneAutoIncrColumns translates source catalog indexes to destination
// column names. ALTER COPY can reorder or rename columns while retaining their
// planner column IDs, so source indexes must not be used as destination indexes.
func mapCloneAutoIncrColumns(src, dst *plan.TableDef, sameColumnIDSpace bool) map[int32]string {
	result := make(map[int32]string)
	if src == nil || dst == nil {
		return result
	}

	srcIDCounts := make(map[uint64]int, len(src.Cols))
	dstByID := make(map[uint64][]*plan.ColDef, len(dst.Cols))
	dstByName := make(map[string]*plan.ColDef, len(dst.Cols))
	for _, col := range src.Cols {
		srcIDCounts[col.ColId]++
	}
	for _, col := range dst.Cols {
		dstByID[col.ColId] = append(dstByID[col.ColId], col)
		dstByName[strings.ToLower(col.Name)] = col
	}

	for idx, srcCol := range src.Cols {
		if !srcCol.Typ.AutoIncr {
			continue
		}
		var dstCol *plan.ColDef
		if sameColumnIDSpace && srcIDCounts[srcCol.ColId] == 1 {
			if len(dstByID[srcCol.ColId]) == 1 {
				dstCol = dstByID[srcCol.ColId][0]
			} else {
				// The source column was dropped. A new column reusing its name
				// must not inherit the old allocator.
				continue
			}
		} else {
			// Fresh CREATE plans use a different column-ID coordinate system,
			// so the cloned name is the stable identity.
			dstCol = dstByName[strings.ToLower(srcCol.Name)]
		}
		if dstCol != nil && dstCol.Typ.AutoIncr {
			result[int32(idx)] = strings.ToLower(dstCol.Name)
		}
	}
	return result
}
