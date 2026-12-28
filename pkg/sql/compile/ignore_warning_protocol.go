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

package compile

import (
	"context"
	"reflect"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func isIgnoreCheckFunction(encoded int64) bool {
	id, overload := function.DecodeOverloadID(encoded)
	return id == function.CHECK_CONSTRAINT_ASSERT && overload == 1
}

// A local runtime version is insufficient evidence for distributed warnings.
// Use the query service protocol handshake for the participating CNs.
// A missing or unreachable participant conservatively keeps warning operators local.
func supportsRemoteIgnoreWarnings(proc *process.Process, targets ...string) bool {
	if proc == nil || proc.Base == nil {
		return false
	}
	rt := moruntime.ServiceRuntime(proc.GetService())
	if rt == nil {
		return false
	}
	v, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	version, valid := v.(int64)
	if !ok || !valid || version < defines.MORPCVersion15 {
		return false
	}
	value, ok := rt.GetGlobalVariables(moruntime.ClusterService)
	cluster, valid := value.(clusterservice.MOCluster)
	if !ok || !valid || cluster == nil {
		return false
	}
	parent := proc.Ctx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeoutCause(parent, 3*time.Second, moerr.CauseHandleGetProtocolVersion)
	defer cancel()
	qc := proc.GetQueryClient()
	unknown := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		if target != "" {
			unknown[target] = struct{}{}
		}
	}
	supported, seen := true, false
	err := clusterservice.GetCNServiceWithoutWorkingStateWithContext(ctx, cluster, clusterservice.NewSelector(), func(cn metadata.CNService) bool {
		if len(targets) > 0 {
			if _, participating := unknown[cn.PipelineServiceAddress]; !participating {
				return true
			}
		}
		seen = true
		delete(unknown, cn.PipelineServiceAddress)
		if cn.ServiceID == proc.GetService() {
			return true
		}
		if qc == nil || cn.QueryAddress == "" {
			supported = false
			return false
		}
		req := qc.NewRequest(query.CmdMethod_GetProtocolVersion)
		req.GetProtocolVersion = &query.GetProtocolVersionRequest{}
		resp, err := qc.SendMessage(ctx, cn.QueryAddress, req)
		if resp != nil {
			defer qc.Release(resp)
		}
		supported = err == nil && resp.GetGetProtocolVersion() != nil &&
			resp.GetGetProtocolVersion().Version >= defines.MORPCVersion15
		return supported
	})
	return err == nil && seen && supported && len(unknown) == 0
}

// Walk the physical protobuf messages rather than maintaining a list of
// instruction expression fields. Skip logical-query and catalog metadata;
// the actual executable DataSource and instruction fields are visited.
func pipelineRequiresIgnoreWarnings(value reflect.Value) bool {
	if !value.IsValid() {
		return false
	}
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return false
		}
		switch v := value.Interface().(type) {
		case *plan.Expr:
			return exprHasEncodedFunction(v, isIgnoreCheckFunction)
		case *plan.Plan, *plan.Query, *plan.TableDef:
			return false
		case *pipeline.HashJoin:
			if v.DuplicateWarningName != "" {
				return true
			}
		case *pipeline.DedupJoin:
			if v.OnDuplicateAction == plan.Node_IGNORE {
				return true
			}
		case *pipeline.RightDedupJoin:
			if v.OnDuplicateAction == plan.Node_IGNORE {
				return true
			}
		case *pipeline.HashBuild:
			if v.IsDedup && v.OnDuplicateAction == plan.Node_IGNORE {
				return true
			}
		}
		return pipelineRequiresIgnoreWarnings(value.Elem())
	}
	switch value.Kind() {
	case reflect.Interface:
		return pipelineRequiresIgnoreWarnings(value.Elem())
	case reflect.Map:
		kind := value.Type().Elem().Kind()
		if kind != reflect.Pointer && kind != reflect.Struct {
			return false
		}
		iter := value.MapRange()
		for iter.Next() {
			if pipelineRequiresIgnoreWarnings(iter.Value()) {
				return true
			}
		}
	case reflect.Struct:
		for i := 0; i < value.NumField(); i++ {
			tag := value.Type().Field(i).Tag
			if (tag.Get("protobuf") != "" || tag.Get("protobuf_oneof") != "") && pipelineRequiresIgnoreWarnings(value.Field(i)) {
				return true
			}
		}
	case reflect.Slice:
		kind := value.Type().Elem().Kind()
		if kind != reflect.Pointer && kind != reflect.Struct {
			return false
		}
		for i := 0; i < value.Len(); i++ {
			if pipelineRequiresIgnoreWarnings(value.Index(i)) {
				return true
			}
		}
	}
	return false
}

func (c *Compile) supportsDistributedIgnoreWarnings(inputs ...[]*Scope) bool {
	var targets []string
	for _, node := range c.cnList {
		if node.Addr != "" && !sameExecutionAddr(node.Addr, c.addr) {
			targets = append(targets, node.Addr)
		}
	}
	for _, scopes := range inputs {
		for _, scope := range scopes {
			if scope.NodeInfo.Addr != "" && !sameExecutionAddr(scope.NodeInfo.Addr, c.addr) {
				targets = append(targets, scope.NodeInfo.Addr)
			}
		}
	}
	if len(targets) == 0 {
		return true
	}
	return supportsRemoteIgnoreWarnings(c.proc, targets...)
}

// Detect warning-producing nodes before scan and worker placement. Local
// fallback here also protects CHECKs embedded in scan readers and external
// scan instructions; a merge above those operators would be too late.
func nodeRequiresIgnoreWarningProtocol(node *plan.Node) bool {
	return node != nil && (node.JoinType == plan.Node_DEDUP && node.OnDuplicateAction == plan.Node_IGNORE ||
		node.JoinType == plan.Node_ANTI && node.DedupColName != "" ||
		nodeHasEncodedFunction(node, isIgnoreCheckFunction))
}

func queryRequiresIgnoreWarningProtocol(qry *plan.Query) bool {
	for _, node := range qry.GetNodes() {
		if nodeRequiresIgnoreWarningProtocol(node) {
			return true
		}
	}
	return false
}
