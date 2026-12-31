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

package compile

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const (
	placementTestCN1 = "cn1:6001"
	placementTestCN2 = "cn2:6001"
	placementTestCN3 = "cn3:6001"
)

func newPlacementTestScope(proc *process.Process, magic magicType, addr string, childCount int) *Scope {
	s := newScope(magic)
	s.NodeInfo = engine.Node{Addr: addr, Mcpu: 1}
	s.Proc = proc.NewNoContextChildProc(childCount)
	return s
}

func newPlacementTestDispatch(uid uuid.UUID, targetAddr string) *dispatch.Dispatch {
	dispatchOp := dispatch.NewArgument()
	dispatchOp.RemoteRegs = []colexec.ReceiveInfo{{Uuid: uid, NodeAddr: targetAddr}}
	dispatchOp.AppendChild(value_scan.NewArgument())
	return dispatchOp
}

func newPlacementTestReceiver(proc *process.Process, uid uuid.UUID, fromAddr string) *Scope {
	receiver := newPlacementTestScope(proc, Remote, placementTestCN1, 1)
	receiver.RootOp = merge.NewArgument()
	receiver.RemoteReceivRegInfos = []RemoteReceivRegInfo{{
		Idx:      0,
		Uuid:     uid,
		FromAddr: fromAddr,
	}}
	return receiver
}

func TestNormalizeRemoteDispatchReceiverAddresses(t *testing.T) {
	t.Run("retained dispatch root uses caller as owner", func(t *testing.T) {
		c := NewMockCompile(t)
		uid := uuid.Must(uuid.NewV7())

		root := newPlacementTestScope(c.proc, Merge, placementTestCN1, 0)
		t.Cleanup(root.release)
		root.RootOp = merge.NewArgument()

		localContainer := newPlacementTestScope(c.proc, Remote, placementTestCN1, 0)
		localContainer.RootOp = merge.NewArgument()
		producer := newPlacementTestScope(c.proc, Remote, placementTestCN2, 0)
		producer.RootOp = newPlacementTestDispatch(uid, placementTestCN1)
		receiver := newPlacementTestReceiver(c.proc, uid, placementTestCN2)
		unrelated := newPlacementTestReceiver(c.proc, uuid.Must(uuid.NewV7()), placementTestCN3)
		localContainer.PreScopes = []*Scope{producer, receiver, unrelated}
		root.PreScopes = []*Scope{localContainer}

		normalizeRemoteDispatchReceiverAddresses(root, placementTestCN1)
		require.Equal(t, placementTestCN1, receiver.RemoteReceivRegInfos[0].FromAddr)
		require.Equal(t, placementTestCN3, unrelated.RemoteReceivRegInfos[0].FromAddr)
	})

	t.Run("dispatch below retained connector stays on target", func(t *testing.T) {
		c := NewMockCompile(t)
		uid := uuid.Must(uuid.NewV7())

		root := newPlacementTestScope(c.proc, Merge, placementTestCN1, 0)
		t.Cleanup(root.release)
		root.RootOp = merge.NewArgument()

		producer := newPlacementTestScope(c.proc, Remote, placementTestCN2, 0)
		connectorOp := connector.NewArgument()
		connectorOp.AppendChild(newPlacementTestDispatch(uid, placementTestCN1))
		producer.RootOp = connectorOp
		receiver := newPlacementTestReceiver(c.proc, uid, placementTestCN2)
		root.PreScopes = []*Scope{producer, receiver}

		normalizeRemoteDispatchReceiverAddresses(root, placementTestCN1)
		require.Equal(t, placementTestCN2, receiver.RemoteReceivRegInfos[0].FromAddr)
	})

	t.Run("rejected remote dispatch root stays on target", func(t *testing.T) {
		c := NewMockCompile(t)
		c.proc.Base.TxnOperator = fakeTxnOperator{}
		uid := uuid.Must(uuid.NewV7())

		root := newPlacementTestScope(c.proc, Merge, placementTestCN1, 0)
		t.Cleanup(root.release)
		root.RootOp = merge.NewArgument()

		producer := newPlacementTestScope(c.proc, Remote, placementTestCN2, 0)
		producer.RootOp = newPlacementTestDispatch(uid, placementTestCN1)
		blockingPreScope := newPlacementTestScope(c.proc, Normal, placementTestCN2, 0)
		blockingConnector := connector.NewArgument()
		blockingConnector.Reg = &process.WaitRegister{
			Ch2: make(chan process.PipelineSignal, 1),
		}
		blockingPreScope.RootOp = blockingConnector
		producer.PreScopes = []*Scope{blockingPreScope}

		receiver := newPlacementTestReceiver(c.proc, uid, placementTestCN2)
		root.PreScopes = []*Scope{producer, receiver}

		require.False(t, checkPipelineStandaloneExecutableAtRemote(producer))
		normalizeRemoteDispatchReceiverAddresses(root, placementTestCN1)
		require.Equal(t, placementTestCN2, receiver.RemoteReceivRegInfos[0].FromAddr)
	})

	t.Run("rejected remote nested dispatch stays on target", func(t *testing.T) {
		c := NewMockCompile(t)
		c.proc.Base.TxnOperator = fakeTxnOperator{}
		uid := uuid.Must(uuid.NewV7())

		root := newPlacementTestScope(c.proc, Merge, placementTestCN1, 0)
		t.Cleanup(root.release)
		root.RootOp = merge.NewArgument()

		producer := newPlacementTestScope(c.proc, Remote, placementTestCN2, 0)
		producerRoot := connector.NewArgument()
		producerRoot.AppendChild(newPlacementTestDispatch(uid, placementTestCN1))
		producer.RootOp = producerRoot
		blockingPreScope := newPlacementTestScope(c.proc, Normal, placementTestCN2, 0)
		blockingConnector := connector.NewArgument()
		blockingConnector.Reg = &process.WaitRegister{
			Ch2: make(chan process.PipelineSignal, 1),
		}
		blockingPreScope.RootOp = blockingConnector
		producer.PreScopes = []*Scope{blockingPreScope}

		receiver := newPlacementTestReceiver(c.proc, uid, placementTestCN2)
		root.PreScopes = []*Scope{producer, receiver}

		require.False(t, checkPipelineStandaloneExecutableAtRemote(producer))
		normalizeRemoteDispatchReceiverAddresses(root, placementTestCN1)
		require.Equal(t, placementTestCN2, receiver.RemoteReceivRegInfos[0].FromAddr)
	})

	t.Run("rejected remote scope does not normalize descendants", func(t *testing.T) {
		c := NewMockCompile(t)
		c.proc.Base.TxnOperator = fakeTxnOperator{}
		uid := uuid.Must(uuid.NewV7())

		root := newPlacementTestScope(c.proc, Merge, placementTestCN1, 0)
		t.Cleanup(root.release)
		root.RootOp = merge.NewArgument()

		producer := newPlacementTestScope(c.proc, Remote, placementTestCN2, 0)
		producer.RootOp = merge.NewArgument()
		descendant := newPlacementTestScope(c.proc, Remote, placementTestCN3, 0)
		descendant.RootOp = newPlacementTestDispatch(uid, placementTestCN1)
		blockingPreScope := newPlacementTestScope(c.proc, Normal, placementTestCN2, 0)
		blockingConnector := connector.NewArgument()
		blockingConnector.Reg = &process.WaitRegister{
			Ch2: make(chan process.PipelineSignal, 1),
		}
		blockingPreScope.RootOp = blockingConnector
		producer.PreScopes = []*Scope{descendant, blockingPreScope}

		receiver := newPlacementTestReceiver(c.proc, uid, placementTestCN3)
		root.PreScopes = []*Scope{producer, receiver}

		require.False(t, checkPipelineStandaloneExecutableAtRemote(producer))
		normalizeRemoteDispatchReceiverAddresses(root, placementTestCN1)
		require.Equal(t, placementTestCN3, receiver.RemoteReceivRegInfos[0].FromAddr)
	})

	normalizeRemoteDispatchReceiverAddresses(nil, placementTestCN1)
}

func TestRemoteMergeConnectorPlacement(t *testing.T) {
	nodes := engine.Nodes{{Addr: placementTestCN1, Id: "cn1"}, {Addr: placementTestCN2, Id: "cn2"}}
	c := newCompileForShuffleJoinTest(t, nodes)
	t.Cleanup(c.proc.Free)
	scan := newScope(Remote)
	scan.NodeInfo = scopeNodeWithMcpu(nodes[1], 2)
	scan.Proc = c.proc.NewNoContextChildProc(0)
	scan.setRootOperator(table_scan.NewArgument())
	inner := c.newMergeScope([]*Scope{scan})
	root := c.newMergeScope([]*Scope{inner})
	t.Cleanup(root.release)
	data, err := encodeRemoteScope(root, c.proc)
	require.NoError(t, err)
	decode := func(t *testing.T) *Scope {
		restored, err := decodeScope(data, c.proc, true, nil)
		require.NoError(t, err)
		t.Cleanup(restored.release)
		normalizeRemoteDispatchReceiverAddresses(restored, placementTestCN2)
		return restored.PreScopes[0]
	}
	for _, fail := range []bool{false, true} {
		name := "data"
		if fail {
			name = "error"
		}
		t.Run(name, func(t *testing.T) {
			merged := decode(t)
			reg := merged.Proc.Reg.MergeReceivers[0]
			merged.PreScopes[0].Proc.BuildPipelineContext(t.Context())
			defer merged.PreScopes[0].Proc.Cancel(nil)
			_, workers := newParallelScope(merged.PreScopes[0])
			require.Len(t, workers, 2)
			first := workers[0].RootOp.(*connector.Connector)
			second := workers[1].RootOp.(*connector.Connector)
			require.Same(t, reg, first.Reg)
			require.Same(t, reg, second.Reg)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			receiver := process.InitPipelineSignalReceiver(ctx, merged.Proc.Reg.MergeReceivers)
			first.Reset(workers[0].Proc, false, nil)
			select {
			case <-reg.Done():
				t.Fatal("first worker closed the shared edge")
			default:
			}
			if fail {
				cause := errors.New("second worker failed")
				second.Reset(workers[1].Proc, true, cause)
				_, err := receiver.GetNextBatch(nil)
				require.ErrorIs(t, err, cause)
				return
			}
			row := batch.NewWithSize(0)
			row.SetRowCount(1)
			require.True(t, second.Reg.SendDataDirect(ctx, row, nil))
			second.Reset(workers[1].Proc, false, nil)
			got, err := receiver.GetNextBatch(nil)
			require.NoError(t, err)
			require.Same(t, row, got)
			got, err = receiver.GetNextBatch(nil)
			require.NoError(t, err)
			require.Nil(t, got)
		})
	}
	require.Equal(t, 1, inner.Proc.Reg.MergeReceivers[0].NilBatchCnt)
}

func TestRemoteMergeConnectorBoundaries(t *testing.T) {
	c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: placementTestCN1}})
	t.Cleanup(c.proc.Free)
	root := newPlacementTestScope(c.proc, Merge, placementTestCN1, 0)
	t.Cleanup(root.release)
	addInput := func(addr string, dop, initial int, op vm.Operator) *process.WaitRegister {
		input := newPlacementTestScope(c.proc, Remote, addr, 0)
		input.NodeInfo.Mcpu = dop
		input.RootOp = op
		reg := process.NewPipelineEdge(dop, initial)
		input.setRootOperator(connector.NewArgument().WithReg(reg))
		root.PreScopes = append(root.PreScopes, input)
		root.Proc.Reg.MergeReceivers = append(root.Proc.Reg.MergeReceivers, reg)
		return reg
	}
	remote := addInput(placementTestCN1, 2, 2, table_scan.NewArgument())
	single := addInput(placementTestCN2, 1, 1, table_scan.NewArgument())
	ordered := addInput(placementTestCN2, 2, 1, table_scan.NewArgument())
	ordered.OrderedStream = true
	serial := addInput(placementTestCN2, 2, 1, merge.NewArgument())
	a := newPlacementTestScope(c.proc, Remote, placementTestCN2, 0)
	a.RootOp = table_scan.NewArgument()
	b := newPlacementTestScope(c.proc, Remote, placementTestCN2, 0)
	b.RootOp = table_scan.NewArgument()
	shared := c.newMergeScopeByCN([]*Scope{a, b}, engine.Node{Addr: placementTestCN2})
	root.PreScopes = append(root.PreScopes, shared)
	normalizeRemoteDispatchReceiverAddresses(root, placementTestCN2)
	require.Equal(t, 1, remote.NilBatchCnt)
	require.Equal(t, 1, single.NilBatchCnt)
	require.Equal(t, 1, ordered.NilBatchCnt)
	require.Equal(t, 1, serial.NilBatchCnt)
	require.Equal(t, 2, shared.Proc.Reg.MergeReceivers[0].NilBatchCnt)
}
