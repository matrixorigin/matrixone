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

package dependent

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/odkuoverlay"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// OdkuOverlayKernel is the unary dependent-continuation adapter wrapping
// OdkuOverlay when its ON DUPLICATE KEY UPDATE assignments contain correlated
// subqueries.
type OdkuOverlayKernel struct {
	vm.OperatorBase
	Overlay    *odkuoverlay.OdkuOverlay
	Updates    []*colexec.DependentExpressionProgram
	UpdateCols []int32
	updater    SequentialDependentUpdater
}

func (k *OdkuOverlayKernel) BindDependent(factory colexec.DependentProgramFactory, allocation *mpool.MPool) {
	k.updater.Updates = k.Updates
	k.updater.UpdateCols = k.UpdateCols
	k.updater.Bind(factory, allocation)
	if len(k.Updates) > 0 && k.Overlay != nil {
		k.Overlay.UpdateExpressions = k.updater.Update
	}
}

func (k *OdkuOverlayKernel) TakeContinuation() vm.Continuation {
	return k.updater.TakeContinuation()
}

func (k *OdkuOverlayKernel) String(b *bytes.Buffer)            { b.WriteString("dependent odku overlay") }
func (k *OdkuOverlayKernel) OpType() vm.OpType                 { return vm.Dependent }
func (k *OdkuOverlayKernel) GetOperatorBase() *vm.OperatorBase { return &k.OperatorBase }

func (k *OdkuOverlayKernel) Prepare(p *process.Process) error {
	k.OpAnalyzer = process.NewAnalyzer(k.GetIdx(), false, false, "dependent odku overlay")
	return nil
}

func (k *OdkuOverlayKernel) Call(p *process.Process) (vm.CallResult, error) {
	return vm.Exec(k.Overlay, p)
}

func (k *OdkuOverlayKernel) Reset(*process.Process, bool, error) {
	k.updater.Close()
}

func (k *OdkuOverlayKernel) Free(p *process.Process, failed bool, err error) {
	k.Reset(p, failed, err)
}

func (k *OdkuOverlayKernel) Release() {}
