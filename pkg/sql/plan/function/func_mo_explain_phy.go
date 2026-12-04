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

package function

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func buildInM0ExplainPhy(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return buildInM0ExplainPhyWithCfg(parameters, result, proc, length, nil)
}

func buildInM0ExplainPhyWithCfg(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, cfg *config.OBCUConfig) error {
	var phyplan string
	rs := vector.MustFunctionResult[types.Varlena](result)

	p1 := vector.GenerateFunctionStrParameter(parameters[0])
	p2 := vector.GenerateFunctionStrParameter(parameters[1])

	for i := uint64(0); i < uint64(length); i++ {
		planJson, null1 := p1.GetStrValue(i) /* stats json array */
		target, null2 := p2.GetStrValue(i)   /* duration_ns */

		if null1 || null2 {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		if len(planJson) == 0 {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		var planData models.ExplainData
		if err := json.Unmarshal(planJson, &planData); err != nil {
			if err = rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		format := util.UnsafeBytesToString(target)
		var option models.ExplainOption
		switch strings.ToLower(format) {
		case "normal":
			option = models.NormalOption
		case "verbose":
			option = models.VerboseOption
		case "analyze":
			option = models.AnalyzeOption
		default:
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		if planData.StatementDiagnostics != nil {
			phyplan = models.RenderStatementDiagnostics(planData.StatementDiagnostics, option)
		} else {
			phyplan = models.ExplainPhyPlan(&planData.PhyPlan, &planData.NewPlanStats, option)
		}
		if err := rs.AppendBytes(functionUtil.QuickStrToBytes(phyplan), false); err != nil {
			return err
		}
	}
	return nil
}
