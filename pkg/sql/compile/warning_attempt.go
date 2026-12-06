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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// warningAttempt binds a generation-specific sink without replacing Session,
// whose optional interfaces are still needed by expression execution.
type warningAttempt struct {
	collector *remoteWarningCollector
	previous  map[*process.Process]any
	terminal  *warningAttemptDiagnostics
}

type warningAttemptDiagnostics struct {
	total   uint64
	records []remoteWarningDiagnostic
	budget  *process.WarningDiagnosticBudget
	charged uint64
}

func newWarningAttempt(proc *process.Process, required bool) *warningAttempt {
	if proc == nil {
		return nil
	}
	destination := proc.GetWarningSink()
	required = required || requiresGroupConcatCutReporting(destination)
	_, single := destination.(warningDiagnosticSink)
	_, batch := destination.(warningDiagnosticBatchSink)
	_, count := destination.(warningDiagnosticCountSink)
	if !single && !batch && !count && !required {
		return nil
	}
	var warningBudget *process.WarningDiagnosticBudget
	if remote, ok := destination.(*remoteWarningCollector); ok && remote != nil {
		// The remote collector is itself a budget provider. Initialize or narrow
		// that provider before using it, otherwise its lazy compatibility budget
		// would hide a smaller process limitation from this new attempt.
		warningBudget = remote.ensureProcessWarningBudget(
			process.WarningDiagnosticBudgetLimitForProcess(proc))
	} else {
		warningBudget = process.WarningDiagnosticBudgetForProcess(proc)
	}
	a := &warningAttempt{
		collector: &remoteWarningCollector{
			maxRetained:          process.WarningDiagnosticRetentionLimitForProcess(proc),
			maxRetainedSet:       true,
			warningBudget:        warningBudget,
			requiresCutReporting: required,
		},
		previous: make(map[*process.Process]any),
	}
	a.bindProcess(proc)
	return a
}

func (a *warningAttempt) groupConcatCutDiagnostic() (bool, string) {
	if a == nil {
		return false, ""
	}
	return a.collector.groupConcatCutDiagnostic()
}

func (c *Compile) strictWriteGroupConcatPromotionEnabled() (bool, error) {
	if c == nil {
		return false, nil
	}
	switch stmt := c.stmt.(type) {
	case *tree.Insert:
		if stmt.IsIgnore() {
			return false, nil
		}
	case *tree.Update:
		if stmt.Ignore {
			return false, nil
		}
	case *tree.Replace:
	case *tree.CreateTable:
		if !stmt.IsAsSelect {
			return false, nil
		}
	default:
		return false, nil
	}
	err, strict := StrictSqlMode(c.proc)
	return strict, err
}

func (c *Compile) strictWriteGroupConcatCutError(
	warnings *warningAttempt,
	promotionEnabled bool,
) error {
	if !promotionEnabled {
		return nil
	}
	cut, message := warnings.groupConcatCutDiagnostic()
	if !cut {
		if warnings != nil && warnings.collector.incompleteGroupConcatReporting() {
			return moerr.NewNotSupportedNoCtx("strict writes require complete remote GROUP_CONCAT truncation reporting")
		}
		return nil
	}
	return moerr.NewGroupConcatCut(c.proc.Ctx, message)
}

func (a *warningAttempt) bindProcess(proc *process.Process) {
	if a == nil || proc == nil {
		return
	}
	if _, ok := a.previous[proc]; !ok {
		a.previous[proc] = proc.WarningSink
	}
	proc.WarningSink = a.collector
}

func (a *warningAttempt) bindScopes(scopes []*Scope) {
	if a == nil {
		return
	}
	seen := make(map[*Scope]bool)
	var bind func(*Scope)
	bind = func(s *Scope) {
		if s == nil || seen[s] {
			return
		}
		seen[s] = true
		a.bindProcess(s.Proc)
		for _, child := range s.PreScopes {
			bind(child)
		}
	}
	for _, s := range scopes {
		bind(s)
	}
}

func (a *warningAttempt) finish(success bool, destination any) {
	if a == nil {
		return
	}
	preserveFailure := !success && destination != nil && a.collector.containsNotes()
	total, warnings, cut, cutMessage, incomplete, budget, charged := a.collector.closeWarnings(success || preserveFailure)
	if a.terminal != nil {
		total, warnings, budget, charged = a.terminal.total, a.terminal.records, a.terminal.budget, a.terminal.charged
		a.terminal = nil
	}
	a.restore()
	if success && incomplete {
		if marker, ok := destination.(groupConcatCutMarker); ok {
			marker.markGroupConcatReportingIncomplete()
		}
	}
	if success && cut {
		if marker, ok := destination.(groupConcatCutMarker); ok {
			marker.markGroupConcatCut(cutMessage)
		}
	}
	if total == 0 {
		budget.Release(charged)
		return
	}
	for _, warning := range warnings {
		if warning.Level == "Note" {
			// Notes need the level-aware sink. Release the closed attempt's
			// charge before the destination reserves its bounded copy.
			budget.Release(charged)
			forwardDiagnosticBatch(destination, total, warnings)
			return
		}
	}
	codes := make([]uint16, len(warnings))
	messages := make([]string, len(warnings))
	for i, w := range warnings {
		codes[i], messages[i] = w.Code, w.Message
	}
	process.AppendWarningBatchToSinkOwned(destination, total, codes, messages, budget, charged)
}

// sealFailure rejects late writers before cancellation. A terminal error may
// follow an earlier DDL note; retain that generation until finish publishes it.
// Retried generations are always discarded.
func (a *warningAttempt) sealFailure(retry bool) {
	if a == nil {
		return
	}
	if !retry && a.collector.containsNotes() {
		total, records, _, _, _, budget, charged := a.collector.closeWarnings(true)
		a.terminal = &warningAttemptDiagnostics{total: total, records: records, budget: budget, charged: charged}
	} else {
		a.collector.closeWarnings(false)
	}
}

// restore runs before a retry compile returns its scopes to the pool.
func (a *warningAttempt) restore() {
	if a == nil {
		return
	}
	for proc, previous := range a.previous {
		proc.WarningSink = previous
	}
	clear(a.previous)
}
