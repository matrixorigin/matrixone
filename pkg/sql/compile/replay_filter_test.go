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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestAllowReplayFilter(t *testing.T) {
	col := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "id"}}}
	param := &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{}}}
	eq := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "="}, Args: []*plan.Expr{col, param}}}}
	storage := []*plan.Expr{eq}
	n := &plan.Node{FilterList: storage}
	require.True(t, allowReplayFilter(n, storage))
	for _, name := range []string{"rand", "cast", "/"} {
		sibling := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: name}, Args: []*plan.Expr{col}}}}
		n.FilterList = []*plan.Expr{eq, sibling}
		require.False(t, allowReplayFilter(n, storage))
	}
	n.FilterList = storage
	n.IndexReaderParam = &plan.IndexReaderParam{}
	require.False(t, allowReplayFilter(n, storage))
	n.IndexReaderParam = nil
	n.OrderBy = []*plan.OrderBySpec{{}}
	require.False(t, allowReplayFilter(n, storage))
}
