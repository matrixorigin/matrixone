// Copyright 2024 Matrix Origin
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

package external

import (
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type hiveRuntimeFilterState struct {
	receiver   *message.MessageReceiver
	received   bool
	emptyBuild bool
	predicate  PartitionPruneExpr
	columnType map[string]tree.HivePartColType
}

// Poll only between files. Late messages never invalidate rows already read.
// A complete IN reuses the same typed comparison as static Hive pruning.
func (external *External) skipHiveFile(proc *process.Process) bool {
	spec, s, p := external.HiveRuntimeProbe, &external.hiveRuntime, external.Es
	if spec == nil || spec.Expr.GetCol() == nil || proc.Ctx.Err() != nil {
		return false
	}
	if !s.received {
		if s.receiver == nil {
			if proc.GetMessageBoard() == nil {
				return false
			}
			s.receiver = message.NewMessageReceiver([]int32{spec.Tag}, message.AddrBroadCastOnCurrentCN(), proc.GetMessageBoard())
		}
		msgs, _, _ := s.receiver.ReceiveMessage(false, proc.Ctx)
		if len(msgs) == 0 {
			return false
		}
		s.received = true
		msg, ok := msgs[0].(message.RuntimeFilterMessage)
		if !ok || len(msgs) != 1 {
			return false
		}
		switch msg.Typ {
		case message.RuntimeFilter_DROP:
			s.emptyBuild = true
		case message.RuntimeFilter_IN:
			// Remapping can qualify the expression name ("alias.column").
			// The projected table definition still identifies the physical column.
			idx := spec.Expr.GetCol().ColPos
			if idx < 0 || int(idx) >= len(p.Cols) || p.Cols[idx] == nil {
				return false
			}
			name := p.Cols[idx].Name
			if msg.Card <= 0 || msg.Card > runtimefilter.HiveMaxKeys || len(msg.Data) > runtimefilter.HiveMaxPayloadBytes || len(p.Extern.HivePartitionColTypes) != len(p.Extern.HivePartitionCols) {
				return false
			}
			for i, n := range p.Extern.HivePartitionCols {
				if n == name {
					s.columnType = map[string]tree.HivePartColType{name: p.Extern.HivePartitionColTypes[i]}
					break
				}
			}
			if s.columnType == nil {
				return false
			}
			encoded := &plan.LiteralVec{Len: msg.Card, Data: msg.Data}
			values, ok := extractBoundedVecValues(encoded, spec.Expr.Typ, runtimefilter.HiveMaxKeyBytes)
			if !ok || len(values) == 0 {
				return false
			}
			pred := PartitionPredicate{ColName: name, Op: PartOpIn, Values: values}
			rhs := &plan.Expr{Typ: spec.Expr.Typ, Expr: &plan.Expr_Vec{Vec: encoded}}
			s.predicate = &PartitionAtom{ColName: name, Op: PartOpIn, Values: values,
				typedMatch: bindTypedPartitionComparison(pred, []*plan.Expr{spec.Expr, rhs})}
		}
	}
	if !s.emptyBuild && s.predicate == nil {
		return false
	}
	if err := p.refreshPartitionValues(proc); err != nil {
		return false
	}
	return s.emptyBuild || s.predicate.EvalPartial(p.currentPartValues, s.columnType) == MatchFalse
}
