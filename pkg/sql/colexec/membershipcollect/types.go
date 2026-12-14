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

package membershipcollect

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "membership_collect"

var _ vm.Operator = new(MembershipCollect)

// MembershipCollect adds the keys of column KeyCol to a KeyCollector, which it
// publishes to Group when its input ends. It passes its input batches on unchanged, or
// keeps them when the group consumes them.
type MembershipCollect struct {
	KeyCol  int32
	KeyType types.T
	// Required fails the statement when the keys cannot be kept; otherwise the
	// collector publishes the error and the hash build publishes no membership.
	Required bool
	Group    *Group

	keys       *KeyCollector
	registered bool
	stopped    bool

	vm.OperatorBase
}

// NewArgument returns a collector of column keyCol, of type keyType, for group.
func NewArgument(keyCol int32, keyType types.T, required bool, group *Group) *MembershipCollect {
	return &MembershipCollect{KeyCol: keyCol, KeyType: keyType, Required: required, Group: group}
}

func (c *MembershipCollect) GetOperatorBase() *vm.OperatorBase { return &c.OperatorBase }

func (c *MembershipCollect) OpType() vm.OpType { return vm.MembershipCollect }

func (c *MembershipCollect) TypeName() string { return opName }

func (c *MembershipCollect) String(buf *bytes.Buffer) { buf.WriteString(opName) }

func (c *MembershipCollect) Release() {}

func (c *MembershipCollect) Prepare(proc *process.Process) error {
	if c.Group == nil {
		return moerr.NewInternalErrorNoCtx("membership collector has no group")
	}
	if c.OpAnalyzer == nil {
		c.OpAnalyzer = process.NewAnalyzer(c.GetIdx(), c.IsFirst, c.IsLast, opName)
	} else {
		c.OpAnalyzer.Reset()
	}
	return nil
}

func (c *MembershipCollect) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := c.OpAnalyzer
	if !c.registered {
		c.registered = true
		c.Group.Register()
		keys, err := NewKeyCollector(c.KeyType, c.Group.Bloom(), docfilter.AdmissionForService(proc.GetService()))
		if err != nil {
			if err = c.stop(err); err != nil {
				return vm.CancelResult, err
			}
		}
		c.keys = keys
	}
	result, err := vm.ChildrenCall(c.GetChildren(0), proc, analyzer)
	if err != nil {
		return result, err
	}
	if result.Batch == nil {
		if !c.stopped {
			if err = c.keys.Finish(); err != nil {
				if err = c.stop(err); err != nil {
					return vm.CancelResult, err
				}
				return result, nil
			}
			c.Group.Publish(c.keys, nil)
			c.keys, c.stopped = nil, true
		}
		return result, nil
	}
	if c.stopped || result.Batch.IsEmpty() {
		return result, nil
	}
	src := result.Batch.Vecs[c.KeyCol]
	if src.GetType().Oid != c.KeyType {
		err = moerr.NewInternalErrorNoCtx("membership key column type mismatch")
	} else {
		err = c.keys.Add(src)
	}
	if err != nil {
		if err = c.stop(err); err != nil {
			return vm.CancelResult, err
		}
		return result, nil
	}
	if c.Group.Consumes() {
		result.Batch = batch.EmptyBatch
	}
	return result, nil
}

// stop ends the collection after err: a required membership returns it, an optional
// one publishes it.
func (c *MembershipCollect) stop(err error) error {
	c.keys.Free()
	c.keys, c.stopped = nil, true
	if c.Required {
		return err
	}
	c.Group.Publish(nil, err)
	return nil
}

func (c *MembershipCollect) Reset(proc *process.Process, pipelineFailed bool, err error) {
	c.keys.Free()
	c.keys, c.registered, c.stopped = nil, false, false
}

func (c *MembershipCollect) Free(proc *process.Process, pipelineFailed bool, err error) {
	c.Reset(proc, pipelineFailed, err)
}
