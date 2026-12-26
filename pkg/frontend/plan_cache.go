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

package frontend

import (
	"container/list"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type cachedStatement struct {
	stmt                   tree.Statement
	plan                   *plan.Plan
	indexStats             []indexPrefixDependency
	userVarTypes           []userVariableTypeDependency
	connectionCollation    uint8
	hasConnectionCollation bool
}

// A cached plan retains only the type information that influenced binding;
// variable values remain owned by the session and are resolved at execution.
type userVariableTypeDependency struct {
	name         string
	valueType    types.Type
	setMembers   string
	setCollation uint32
	exists       bool
	followSet    bool // prepared reads that have left a SET domain
}

func userVariableDependency(name string, variable *UserDefinedVar) userVariableTypeDependency {
	if variable == nil {
		return userVariableTypeDependency{name: name, valueType: types.T_text.ToType()}
	}
	return userVariableTypeDependency{
		name: name, valueType: variable.Type, exists: true,
		setMembers: variable.SetMembers, setCollation: variable.SetCollation,
	}
}

func (dep userVariableTypeDependency) isSet() bool {
	return dep.exists && types.IsSetType(dep.valueType.Oid, dep.setMembers, dep.setCollation)
}

// Check at statement execution, not only at cache lookup: an earlier
// statement in the same request can change a variable's type.
func (cwft *TxnComputationWrapper) sessionPlanDependenciesChanged() bool {
	for _, dep := range cwft.userVarTypes {
		value, err := cwft.ses.lookupUserDefinedVar(dep.name)
		if err != nil || userVariableDependency(dep.name, value) != dep {
			return true
		}
	}
	if cwft.hasConnectionCollation {
		value, err := cwft.ses.GetSessionSysVar("collation_connection")
		name, ok := value.(string)
		if err != nil || !ok || types.TextCollationForName(name) != cwft.connectionCollation {
			return true
		}
	}
	return false
}

type cachedPlan struct {
	sql             string
	statements      []cachedStatement
	protocolVersion int64
	invalid         bool
}

// planCache uses LRU to cache plan for the same sql
type planCache struct {
	capacity  int
	lruList   *list.List
	cachePool map[string]*list.Element
}

func newPlanCache(capacity int) *planCache {
	return &planCache{
		capacity: capacity,
	}
}

func (cp *cachedPlan) freeStmts() {
	for i := range cp.statements {
		if stmt := cp.statements[i].stmt; stmt != nil {
			stmt.Free()
		}
	}
	cp.statements = nil
}

func (pc *planCache) cache(cp *cachedPlan) {
	if pc.cachePool == nil {
		pc.cachePool = make(map[string]*list.Element)
		pc.lruList = list.New()
	}
	if element := pc.cachePool[cp.sql]; element != nil {
		element.Value.(*cachedPlan).freeStmts()
		element.Value = cp
		pc.lruList.MoveToFront(element)
		return
	}
	pc.cachePool[cp.sql] = pc.lruList.PushFront(cp)
	if pc.lruList.Len() > pc.capacity {
		pc.remove(pc.lruList.Back().Value.(*cachedPlan).sql)
	}
}

// Keep the cached ASTs on hits. A reparse can replace a stale entry once the
// whole request succeeds with its own ASTs and cacheable plans.
func (ses *Session) cacheExecutedPlans(sql string, cws []ComputationWrapper, protocolVersion int64) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	pc := ses.planCache
	if pc == nil || sql == "" {
		return
	}
	if elem := pc.cachePool[sql]; elem != nil {
		if cached := elem.Value.(*cachedPlan); !cached.invalid {
			cached.refresh(cws, protocolVersion)
			return
		}
	}

	for _, cw := range cws {
		tcw, ok := cw.(*TxnComputationWrapper)
		if !ok || tcw.stmtBorrowed || tcw.hasSQLUDF || tcw.protocolVersion != protocolVersion || !checkNodeCanCache(tcw.plan) {
			return
		}
	}
	entry := &cachedPlan{sql: sql, protocolVersion: protocolVersion, statements: make([]cachedStatement, len(cws))}
	for i, cw := range cws {
		tcw := cw.(*TxnComputationWrapper)
		entry.statements[i] = cachedStatement{
			stmt: tcw.stmt, plan: tcw.plan, indexStats: tcw.indexStats, userVarTypes: tcw.userVarTypes,
			connectionCollation: tcw.connectionCollation, hasConnectionCollation: tcw.hasConnectionCollation,
		}
		tcw.stmtBorrowed = true
	}
	pc.cache(entry)
}

// Each cached AST keeps its ownership and protocol. A cache-only sample
// cannot replace the last reusable plan.
func (cp *cachedPlan) refresh(cws []ComputationWrapper, protocolVersion int64) {
	if cp.protocolVersion != protocolVersion || len(cp.statements) != len(cws) {
		return
	}
	for i, cw := range cws {
		slot := &cp.statements[i]
		if (len(slot.indexStats) == 0 && len(slot.userVarTypes) == 0 && !slot.hasConnectionCollation) || slot.plan == cw.Plan() {
			continue
		}
		tcw, ok := cw.(*TxnComputationWrapper)
		if ok && tcw.stmtBorrowed && !tcw.hasSQLUDF && tcw.stmt == slot.stmt && tcw.protocolVersion == protocolVersion && checkNodeCanCache(tcw.plan) {
			slot.plan, slot.indexStats, slot.userVarTypes = tcw.plan, tcw.indexStats, tcw.userVarTypes
			slot.connectionCollation, slot.hasConnectionCollation = tcw.connectionCollation, tcw.hasConnectionCollation
		}
	}
}

// The active request may still use this entry's ASTs. Retire them when a
// successful reparse installs its own ASTs or when the next request looks up the SQL.
func (ses *Session) invalidateCachedPlan(sql string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if pc := ses.planCache; pc != nil {
		if elem := pc.cachePool[sql]; elem != nil {
			elem.Value.(*cachedPlan).invalid = true
		}
	}
}

func (pc *planCache) remove(sql string) {
	if pc.cachePool == nil {
		return
	}
	element, ok := pc.cachePool[sql]
	if !ok {
		return
	}
	pc.lruList.Remove(element)
	delete(pc.cachePool, sql)
	element.Value.(*cachedPlan).freeStmts()
}

// get gets a cached plan by its sql
func (pc *planCache) get(sql string) *cachedPlan {
	if pc.cachePool == nil {
		return nil
	}
	if element, ok := pc.cachePool[sql]; ok {
		cp := element.Value.(*cachedPlan)
		if cp.invalid {
			pc.remove(sql)
			return nil
		}
		pc.lruList.MoveToFront(element)
		return cp
	}
	return nil
}

func (pc *planCache) invalidateForeignKeyDeletePlans() {
	for _, element := range pc.cachePool {
		cached := element.Value.(*cachedPlan)
		if !cached.invalid && slices.ContainsFunc(cached.statements, func(stmt cachedStatement) bool {
			return deletePlanDependsOnForeignKeyChecks(stmt.plan)
		}) {
			// Keep the entry resident until lookup so the current request
			// retains its borrowed ASTs and cannot cache them a second time.
			cached.invalid = true
		}
	}
}

func deletePlanDependsOnForeignKeyChecks(p *plan.Plan) bool {
	query := p.GetQuery()
	if query.GetStmtType() != plan.Query_DELETE {
		return false
	}
	// The old plan may have been bound with checks disabled, so inspect
	// the write targets even if no child actions were emitted.
	return slices.ContainsFunc(query.Nodes, func(node *plan.Node) bool {
		if len(node.GetDeleteCtx().GetTableDef().GetRefChildTbls()) != 0 {
			return true
		}
		return slices.ContainsFunc(node.GetUpdateCtxList(), func(target *plan.UpdateCtx) bool {
			return len(target.GetDeleteCols()) != 0 && len(target.GetTableDef().GetRefChildTbls()) != 0
		})
	})
}

func (pc *planCache) clean() {
	if pc.lruList == nil {
		pc.cachePool = nil
		return
	}
	for pc.lruList.Len() > 0 {
		toRemove := pc.lruList.Front()
		pc.lruList.Remove(toRemove)
		delete(pc.cachePool, toRemove.Value.(*cachedPlan).sql)
		toRemove.Value.(*cachedPlan).freeStmts()
	}
	pc.lruList = nil
	pc.cachePool = nil
}
