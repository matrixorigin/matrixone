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
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

// The outer statement keeps rows alive until all writer scopes have
// finished. Each scan owns a separate read-only window.
type replaceInput struct {
	rows       *batch.Batch
	start, end int
	probe      string
	consume    func(*materialized.Source) error
	actions    *materialized.Source
	actionStep int32
	indirect   uint64 // stored matches already deleted by an earlier cascade
}

// A delete can change a later victim, release a unique key or change
// the children of a later victim. Read the assigned images in order
// and let the normal REPLACE plan apply actions to the current workspace.
func (c *Compile) runFKReplace() error {
	source := c.replaceSource
	defer source.ReleaseReader(0)
	if c.replaceInput != nil && c.replaceInput.consume != nil {
		return c.replaceInput.consume(source)
	}
	writer := plan2.DeepCopyPlan(c.pn)
	writer.IsPrepare = false
	q := writer.GetQuery()
	step := int32(plan2.ReplaceFKStep(q))
	sink := q.Nodes[q.Steps[step]]
	refs, err := newReplaceReferences(sink)
	if err != nil {
		return err
	}
	for _, id := range sink.TableDef.RefChildTbls {
		if id == 0 || id == sink.TableDef.TblId {
			continue
		}
		db, name, child, err := c.e.GetRelationById(c.proc.Ctx, c.proc.GetTxnOperator(), id)
		if err != nil {
			return err
		}
		if err := refs.addChildTable(sink.TableDef, child.GetTableDef(c.proc.Ctx), sqlquote.QualifiedIdent(db, name)); err != nil {
			return err
		}
	}
	refs.probes = plan2.ReplaceFKProbes(q, step)
	for pos := 0; ; pos++ {
		rows, end, err := source.Next(c.proc.Ctx, 0, pos)
		if err != nil || end {
			return err
		}
		if err := c.applyReplaceBatch(writer, refs, rows); err != nil {
			return err
		}
	}
}

type replaceReferences struct {
	target           string
	cols             []*plan.ColDef
	keys             []replaceReference
	batchKeys        []replaceBatchKey
	probeKeys        []replaceBatchKey
	probes           []string
	dependencyChecks []string
	victimQueries    []string
	workspaceClear   bool
	cascadeOnly      bool
}

// MATCH SIMPLE exempts a reference with any NULL component.
type replaceReference struct {
	children []int
	parents  []int
}

func (key replaceReference) present(rows *batch.Batch, row int) bool {
	for _, col := range key.children {
		if rows.Vecs[col].IsNull(uint64(row)) {
			return false
		}
	}
	return true
}

func newReplaceReferences(sink *plan.Node) (*replaceReferences, error) {
	refs := &replaceReferences{
		target: sqlquote.QualifiedIdent(sink.ObjRef.SchemaName, sink.TableDef.Name),
		cols:   sink.TableDef.Cols,
		// Compacting away an input would also skip any external child assertion.
		cascadeOnly: len(sink.TableDef.Fkeys) > 0 && !slices.ContainsFunc(sink.TableDef.Fkeys, func(fk *plan.ForeignKeyDef) bool {
			return (fk.ForeignTbl != 0 && fk.ForeignTbl != sink.TableDef.TblId) || fk.OnDelete != plan.ForeignKeyDef_CASCADE
		}),
	}
	refs.batchKeys = replaceBatchKeys(sink)
	// The range proof additionally needs a direct mapping from each FK
	// to an integer column. Keep the assigned keys for the hash proof even
	// if a composite reference later rules out that mapping.
	if len(refs.batchKeys) > 0 && canProbeReplaceKeys(sink.TableDef) {
		refs.probeKeys = refs.batchKeys
	}
	if err := refs.addChildTable(sink.TableDef, sink.TableDef, refs.target); err != nil {
		return nil, err
	}
	for _, key := range refs.keys {
		for i, child := range key.children {
			if child >= len(sink.ProjectList) || key.parents[i] >= len(sink.ProjectList) {
				return nil, moerr.NewInternalErrorNoCtx("missing REPLACE foreign key projection")
			}
		}
	}
	return refs, nil
}

func mutatesReplaceChild(fk *plan.ForeignKeyDef) bool {
	return fk.OnDelete != plan.ForeignKeyDef_RESTRICT && fk.OnDelete != plan.ForeignKeyDef_NO_ACTION
}

func independentReplaceChild(table *plan.TableDef) bool {
	// Different leaf tables cannot change each other's rows. Within one
	// table a mutating action can remove a later RESTRICT witness, but
	// any number of read-only checks commute.
	return len(table.RefChildTbls) == 0 &&
		(len(table.Fkeys) == 1 || !slices.ContainsFunc(table.Fkeys, mutatesReplaceChild))
}

// Every referencing table participates in the dependency proof. Only
// self references also supply children from this statement's input.
func (refs *replaceReferences) addChildTable(parent, table *plan.TableDef, name string) error {
	if table == nil {
		return moerr.NewInternalErrorNoCtx("missing REPLACE child table")
	}
	self := table.TblId == parent.TblId
	if !self {
		refs.cascadeOnly = false
	}
	column := func(cols []*plan.ColDef, id uint64) int {
		return slices.IndexFunc(cols, func(col *plan.ColDef) bool { return col.ColId == id })
	}
	// An external parent assertion reads the offered image before winner
	// selection. It cannot change a downstream RESTRICT witness. A self
	// reference or a cascading write can change what a later row observes.
	independent := !self && len(refs.keys) == 0 && independentReplaceChild(table)
	var predicates []string
	for _, fk := range table.Fkeys {
		if fk.ForeignTbl != parent.TblId && !(self && fk.ForeignTbl == 0) {
			continue
		}
		if len(fk.Cols) == 0 || len(fk.Cols) != len(fk.ForeignCols) {
			return moerr.NewInternalErrorNoCtx("invalid REPLACE foreign key")
		}
		var key replaceReference
		var parts, match []string
		compatible := true
		for i, id := range fk.Cols {
			child, target := column(table.Cols, id), column(parent.Cols, fk.ForeignCols[i])
			if child < 0 || target < 0 {
				return moerr.NewInternalErrorNoCtxf("missing REPLACE foreign key columns %d, %d", id, fk.ForeignCols[i])
			}
			key.children = append(key.children, child)
			key.parents = append(key.parents, target)
			col := "c." + sqlquote.Ident(table.Cols[child].Name)
			parts = append(parts, col+" is not null")
			// The orphan probe uses ordinary SQL equality. Mixed endpoint
			// conversions and floating-point key identity need the writer.
			from, to := table.Cols[child].Typ, parent.Cols[target].Typ
			if from.Id != to.Id || from.Scale != to.Scale || from.Charset != to.Charset ||
				from.CollationVersion != to.CollationVersion || types.T(to.Id).IsFloat() {
				compatible = false
			}
			match = append(match, "v."+refs.column(target)+" = "+col)
		}
		// A self reference sees our own writes. A mutating child can also
		// change a table the writer needs for upstream validation.
		interacts := self || (len(parent.Fkeys) > 0 && mutatesReplaceChild(fk))
		// On an independent edge only a pre-existing orphan can acquire
		// a parent and lose it again within this batch.
		orphanOnly := independent && !interacts && compatible && fk.OnDelete != plan.ForeignKeyDef_SET_DEFAULT
		if orphanOnly {
			parts = append(parts, "not exists (select 1 from "+refs.target+" v where "+strings.Join(match, " and ")+")")
		} else if interacts || !compatible || parent.Pkey.GetPkeyColName() == catalog.CPrimaryKeyColName {
			// Every edge must admit the proof. The query also cannot project
			// a hidden composite PK or reproduce mixed endpoint conversions.
			refs.probeKeys = nil
			refs.victimQueries = nil
		} else if len(refs.probeKeys) > 0 && mutatesReplaceChild(fk) {
			// Without a mutation no RESTRICT witness can disappear.
			// The writer still checks all read-only edges on actual victims.
			cols := strings.Join(refs.keyProjection(refs.probeKeys), ",")
			// Count parents, not child fan-out, against the result bound.
			refs.victimQueries = append(refs.victimQueries, "select "+cols+" from "+refs.target+
				" v where exists (select 1 from "+name+" c where "+strings.Join(match, " and ")+")")
		}
		predicates = append(predicates, strings.Join(parts, " and "))
		if self {
			refs.keys = append(refs.keys, key)
		}
		idx := slices.IndexFunc(refs.batchKeys, func(k replaceBatchKey) bool { return k.pos == key.parents[0] })
		child := table.Cols[key.children[0]]
		if len(key.parents) != 1 || idx < 0 || parent.Cols[key.parents[0]].Typ.Id != child.Typ.Id {
			refs.batchKeys = nil
			continue
		}
		dependent := replaceDependent{table: name, column: sqlquote.Ident(child.Name), input: -1, orphanOnly: orphanOnly}
		if self {
			dependent.input = key.children[0]
		}
		k := &refs.batchKeys[idx]
		k.children = append(k.children, dependent)
	}
	if !self && len(predicates) == 0 {
		return moerr.NewInternalErrorNoCtxf("missing REPLACE reference from table %d to %d", table.TblId, parent.TblId)
	}
	if len(predicates) != 0 {
		refs.dependencyChecks = append(refs.dependencyChecks, "select 1 from "+name+" c where "+strings.Join(predicates, " or ")+" limit 1")
	}
	return nil
}

func (refs *replaceReferences) column(pos int) string {
	return sqlquote.Ident(refs.cols[pos].Name)
}

func (refs *replaceReferences) hasChild(rows *batch.Batch, row int) bool {
	return slices.ContainsFunc(refs.keys, func(key replaceReference) bool { return key.present(rows, row) })
}

// Ordered replay validates each assigned child before the next row can hide it.
func (refs *replaceReferences) childCheck(key replaceReference, rows *batch.Batch, row int) (string, error) {
	if !key.present(rows, row) {
		return "", nil
	}
	var conditions []string
	for i, pos := range key.children {
		v := rows.Vecs[pos]
		value, err := types.AppendMOSQLLiteral(nil, *v.GetType(), vector.GetAny(v, row, false))
		if err != nil {
			return "", err
		}
		// A bare TIME string is coerced to the parent column's scale
		// before comparison. Preserve the precision of the assigned child.
		literal := string(value)
		if v.GetType().Oid == types.T_time {
			literal = fmt.Sprintf("cast(%s as time(%d))", value, v.GetType().Scale)
		}
		conditions = append(conditions, refs.column(key.parents[i])+" = "+literal)
	}
	return "select count(*) > 0 from " + refs.target + " where " + strings.Join(conditions, " and "), nil
}

// Positions in the assigned input, including a serialized composite PK.
// Only directly mapped integer columns also support range probes.
type replaceBatchKey struct {
	pos      int
	children []replaceDependent
}

type replaceDependent struct {
	table, column string
	orphanOnly    bool
	input         int // assigned child column, or -1 for a separate table
}

func replaceBatchKeys(sink *plan.Node) []replaceBatchKey {
	table := sink.TableDef
	var order []replaceBatchKey
	add := func(name string) bool {
		pos, ok := table.Name2ColIndex[name]
		if !ok || pos < 0 || int(pos) >= len(sink.ProjectList) || int(pos) >= len(table.Cols) || table.Cols[pos].Name != name {
			return false
		}
		for _, key := range order {
			if key.pos == int(pos) {
				return true
			}
		}
		order = append(order, replaceBatchKey{pos: int(pos)})
		return true
	}
	if pk := table.Pkey.GetPkeyColName(); pk != catalog.FakePrimaryKeyColName && !add(pk) {
		return nil
	}
	for _, idx := range table.Indexes {
		if idx.Unique && (len(idx.Parts) != 1 || !add(idx.Parts[0])) {
			return nil
		}
	}
	return order
}

// replaceBatchKeys has verified the projected slots. A secondary index
// may still truncate or encode the source value. Use only key domains
// where hashing the assigned column preserves every possible conflict.
func canProbeReplaceKeys(table *plan.TableDef) bool {
	if pk := table.Pkey.GetPkeyColName(); pk != catalog.FakePrimaryKeyColName && types.T(table.Cols[table.Name2ColIndex[pk]].Typ.Id).IsFloat() {
		return false
	}
	for _, idx := range table.Indexes {
		if !idx.Unique {
			continue
		}
		typ := table.Cols[table.Name2ColIndex[idx.Parts[0]]].Typ
		oid := types.T(typ.Id)
		if oid.IsInteger() || oid.IsDecimal() {
			continue
		}
		if oid != types.T_varchar || idx.KeyFormat != collation.KeyFormatLegacy || typ.Charset != uint32(types.CharsetLegacy) {
			return false
		}
		prefixes, err := catalog.IndexPrefixLengthsFromParamsWithError(idx.IndexAlgoParams)
		if err != nil || len(prefixes) != 0 {
			return false
		}
	}
	return true
}

func (c *Compile) replaceHasRows(sql string) (bool, error) {
	res, err := c.runSqlWithResultAndOptions(sql, NoAccountId, executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return false, err
	}
	defer res.Close()
	return slices.ContainsFunc(res.Batches, func(b *batch.Batch) bool { return b.RowCount() > 0 }), nil
}

// An input can delete an earlier input only by sharing a conflict key.
// Distinct offers rule out acquiring and then losing an orphan's parent.
// For interacting actions exclude every key of a stored mutation target.
func (refs *replaceReferences) withDistinctOffers(c *Compile, rows *batch.Batch, apply func([]hashmap.Iterator) (bool, error)) (bool, error) {
	probes := make([]hashmap.Iterator, len(refs.probeKeys))
	for i, key := range refs.probeKeys {
		keys, err := hashmap.NewStrHashMap(false, c.proc.Mp())
		if err != nil {
			return false, err
		}
		defer keys.Free()
		// A successful proof needs one group per non-NULL offer.
		nonNull := rows.RowCount() - rows.Vecs[key.pos].NullCount()
		if err := keys.PreAlloc(uint64(nonNull)); err != nil {
			return false, err
		}
		it := keys.NewIterator()
		col := rows.Vecs[key.pos : key.pos+1]
		for start := 0; start < rows.RowCount(); start += hashmap.UnitLimit {
			count := min(hashmap.UnitLimit, rows.RowCount()-start)
			if _, _, err := it.Insert(start, count, col); err != nil {
				return false, err
			}
		}
		if keys.GroupCount() != uint64(nonNull) {
			return false, nil
		}
		probes[i] = it
	}
	return apply(probes)
}

// A truncated result cannot prove that all referenced parents are disjoint.
// Bound materialized candidates per edge by the current input size.
func (c *Compile) replaceVictimHit(query string, probes []hashmap.Iterator, remaining int) (bool, error) {
	query += fmt.Sprintf(" limit %d", remaining+1)
	res, err := c.runSqlWithResultAndOptions(query, NoAccountId, executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return false, err
	}
	defer res.Close()
	for _, b := range res.Batches {
		remaining -= b.RowCount()
		if remaining < 0 || len(b.Vecs) != len(probes) {
			return true, nil
		}
		for start := 0; start < b.RowCount(); start += hashmap.UnitLimit {
			count := min(hashmap.UnitLimit, b.RowCount()-start)
			for i, keys := range probes {
				ids, _, err := keys.Find(start, count, b.Vecs[i:i+1])
				if err != nil {
					return false, err
				}
				if slices.ContainsFunc(ids, func(id uint64) bool { return id != 0 }) {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

// Without incoming child references, a batch can use the ordinary writer
// if no workspace reference requires ordered actions. A leaf cannot gain
// orphans through a checked parent write. Self references invalidate the
// proof as soon as an input supplies a child.
func (refs *replaceReferences) bulkPrefix(c *Compile, rows *batch.Batch) (int, error) {
	// With direct integer keys the lifetime pass can rule out or narrow
	// the orphan lookup to displaced keys. Avoid a full anti-join here.
	if len(refs.keys) == 0 && !refs.workspaceClear && rows.RowCount() > 1 && refs.canIndexOffers(rows) {
		return 0, nil
	}
	prefixEnd := 0
	for prefixEnd < rows.RowCount() && !refs.hasChild(rows, prefixEnd) {
		prefixEnd++
	}
	if prefixEnd > 1 && !refs.workspaceClear {
		refs.workspaceClear = true
		for _, query := range refs.dependencyChecks {
			found, err := c.replaceHasRows(query)
			if err != nil {
				return 0, err
			}
			if found {
				refs.workspaceClear = false
				break
			}
		}
	}
	if !refs.workspaceClear {
		prefixEnd = 0
	}
	if prefixEnd < rows.RowCount() {
		refs.workspaceClear = false
	}
	return prefixEnd, nil
}

// Distinct offers all survive. Elide only the owner-count join, never
// the stored victim lookups or the checks on the resulting actions.
// The writer is private to this statement but reused across batches.
func (c *Compile) applyDistinctReplace(writer *plan.Plan, rows *batch.Batch, queries []string, probes []hashmap.Iterator) (bool, error) {
	q := writer.GetQuery()
	for i, n := range q.Nodes {
		if n.ExtraOptions != plan2.ReplaceWinnersOption {
			continue
		}
		if projection := distinctReplaceProjection(q, n); projection != nil {
			q.Nodes[i] = projection
			defer func() { q.Nodes[i] = n }()
		}
		break
	}
	input := replaceInput{rows: rows, end: rows.RowCount()}
	apply := func(input replaceInput) (bool, error) {
		for _, query := range queries {
			blocked, err := c.replaceVictimHit(query, probes, rows.RowCount())
			if err != nil || blocked {
				return false, err
			}
		}
		return true, c.applyReplaceInput(writer, input)
	}
	step, rowID, ok := replaceActionStream(q)
	if !ok || len(queries) == 0 {
		return apply(input)
	}

	// Distinct inputs can only delete stored rows. Decide whether the
	// action steps are needed after the lookup and before any writes.
	// Both paths consume the same evaluated rows, including spilled ones.
	done := false
	input.consume = func(source *materialized.Source) error {
		write := replaceInput{actions: source, actionStep: int32(step)}
		if !source.ProvesAllNull(rowID, types.T_Rowid) {
			var err error
			done, err = apply(write)
			return err
		}
		// Keep the lock step and the regular writer. The lookup still
		// owns its plan, so only the nested writer gets a shorter step list.
		inserts := *q
		inserts.Steps = append(q.Steps[:step+2:step+2], q.Steps[len(q.Steps)-1])
		done = true
		return c.applyReplaceInput(&plan.Plan{Plan: &plan.Plan_Query{Query: &inserts}}, write)
	}
	err := c.applyReplaceInput(writer, input)
	return done, err
}

// The binder marks only regular parent plans. The locked sink preserves
// the evaluated projection. Resolve the physical RowID from the writer
// and decline plans with other consumers after the FK actions.
func replaceActionStream(q *plan.Query) (int, int32, bool) {
	step := plan2.ReplaceFKStep(q) + 1
	last := len(q.Steps) - 1
	if step <= 0 || step+2 >= last || q.Nodes[q.Steps[step]].ExtraOptions != plan2.ReplaceFKActions {
		return 0, 0, false
	}
	main := q.Nodes[q.Steps[last]]
	if main.NodeType != plan.Node_MULTI_UPDATE || len(main.Children) != 1 || len(main.UpdateCtxList) == 0 || len(main.UpdateCtxList[0].DeleteCols) == 0 {
		return 0, 0, false
	}
	scan := q.Nodes[main.Children[0]]
	if scan.NodeType != plan.Node_SINK_SCAN || len(scan.SourceStep) != 1 || int(scan.SourceStep[0]) != step+1 {
		return 0, 0, false
	}
	pos := main.UpdateCtxList[0].DeleteCols[0].ColPos
	if pos < 0 || int(pos) >= len(scan.ProjectList) || scan.ProjectList[pos].GetCol() == nil {
		return 0, 0, false
	}
	rowID := scan.ProjectList[pos].GetCol().ColPos
	cols := q.Nodes[q.Steps[step]].ProjectList
	return step, rowID, rowID >= 0 && int(rowID) < len(cols) && types.T(cols[rowID].Typ.Id) == types.T_Rowid
}

// Follow the physical column mapping through the winner filter and its
// LEFT join. Only a direct FK reader can run without the owner branch.
func distinctReplaceProjection(q *plan.Query, filter *plan.Node) *plan.Node {
	if filter.NodeType != plan.Node_FILTER || len(filter.Children) != 1 || len(filter.FilterList) != 1 {
		return nil
	}
	join := q.Nodes[filter.Children[0]]
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_LEFT || len(join.Children) != 2 {
		return nil
	}
	scan := q.Nodes[join.Children[0]]
	if scan.NodeType != plan.Node_SINK_SCAN || len(scan.SourceStep) != 1 || int(scan.SourceStep[0]) != plan2.ReplaceFKStep(q) {
		return nil
	}
	cols := make([]*plan.Expr, len(filter.ProjectList))
	for i, expr := range filter.ProjectList {
		out := expr.GetCol()
		if out == nil || out.RelPos != 0 || out.ColPos < 0 || int(out.ColPos) >= len(join.ProjectList) {
			return nil
		}
		in := join.ProjectList[out.ColPos].GetCol()
		if in == nil || in.RelPos != 0 || in.ColPos < 0 || int(in.ColPos) >= len(scan.ProjectList) {
			return nil
		}
		cols[i] = plan2.GetColExpr(expr.Typ, 0, in.ColPos)
	}
	return &plan.Node{
		NodeType: plan.Node_PROJECT, NodeId: filter.NodeId, Stats: filter.Stats,
		Children: []int32{join.Children[0]}, ProjectList: cols,
	}
}

func (c *Compile) applyReplaceBatch(writer *plan.Plan, refs *replaceReferences, rows *batch.Batch) error {
	defer rows.Clean(c.replaceSource.ReaderMP())
	if !refs.workspaceClear && rows.RowCount() > 1 && len(refs.probeKeys) > 0 && !refs.canIndexOffers(rows) {
		done, err := refs.withDistinctOffers(c, rows, func(probes []hashmap.Iterator) (bool, error) {
			return c.applyDistinctReplace(writer, rows, refs.victimQueries, probes)
		})
		if err != nil || done {
			return err
		}
	}
	prefixEnd, err := refs.bulkPrefix(c, rows)
	if err != nil {
		return err
	}
	if prefixEnd < rows.RowCount() {
		resolved, err := refs.planBatch(c, rows)
		if err != nil {
			return err
		}
		if resolved != nil {
			return c.applyResolvedReplace(writer, rows, resolved)
		}
	}
	if prefixEnd > 0 {
		if err := c.applyReplaceInput(writer, replaceInput{rows: rows, end: prefixEnd}); err != nil {
			return err
		}
	}
	for row := prefixEnd; row < rows.RowCount(); row++ {
		// Earlier matches can change later keys. Run their deletes first,
		// leaving the last lookup together with the insert.
		input := replaceInput{rows: rows, start: row, end: row + 1}
		for _, probe := range refs.probes {
			input.probe = probe
			if err := c.applyReplaceInput(writer, input); err != nil {
				return err
			}
		}
		input.probe = ""
		if err := c.applyReplaceInput(writer, input); err != nil {
			return err
		}
		for _, key := range refs.keys {
			query, err := refs.childCheck(key, rows, row)
			if err != nil {
				return err
			}
			if query != "" {
				if err := runDetectSql(c, query); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (refs *replaceReferences) planBatch(c *Compile, rows *batch.Batch) (*replaceBatchPlan, error) {
	resolved, err := refs.resolveBatch(rows)
	if err != nil || resolved == nil {
		return nil, err
	}
	for _, guard := range resolved.guards {
		res, err := c.runSqlWithResultAndOptions(guard, NoAccountId, executor.StatementOption{}.WithDisableLog())
		if err != nil {
			return nil, err
		}
		blocked := resolved.blocked(res.Batches, rows.RowCount())
		res.Close()
		if !blocked {
			continue
		}
		if resolved.stored == "" {
			return nil, nil
		}
		res, err = c.runSqlWithResultAndOptions(resolved.stored, NoAccountId, executor.StatementOption{}.WithDisableLog())
		if err != nil {
			return nil, err
		}
		defer res.Close()
		indirect, ok := refs.storedCascades(rows, resolved.survivors, res.Batches)
		if !ok {
			return nil, nil
		}
		resolved.indirect = indirect
		// The stored projection covers all keys and all referencing
		// columns, including the remaining guards.
		return resolved, nil
	}
	return resolved, nil
}

func (c *Compile) applyResolvedReplace(writer *plan.Plan, rows *batch.Batch, resolved *replaceBatchPlan) error {
	if len(resolved.survivors) > 0 {
		mp := c.replaceSource.ReaderMP()
		live := batch.NewWithTypes(rows.Types(), mp)
		defer live.Clean(mp)
		if err := live.Union(rows, resolved.survivors, mp); err != nil {
			return err
		}
		rows = live
	}
	input := replaceInput{rows: rows, end: rows.RowCount(), indirect: resolved.indirect}
	if err := c.applyReplaceInput(writer, input); err != nil {
		return err
	}
	for _, query := range resolved.checks {
		if err := runDetectSql(c, query); err != nil {
			return err
		}
	}
	c.addAffectedRows(resolved.omitted)
	return nil
}

func (c *Compile) applyReplaceInput(writer *plan.Plan, input replaceInput) error {
	// The child sees earlier writes but cannot start or retry a statement.
	// An error rolls back all of this REPLACE through its outer owner.
	ctx := c.proc.Ctx
	proc := c.proc.NewViewBindingProcess(ctx)
	proc.SetIncrStatementDisabled(true)
	proc.Base.WaitPolicy = c.proc.Base.WaitPolicy
	proc.Base.UnixTime = c.proc.Base.UnixTime
	child := NewCompile(c.addr, c.db, c.sql, c.tenant, c.uid, c.e, proc, c.stmt, true, c.cnLabel, time.Now())
	defer child.Release()
	child.replaceInput = &input
	if err := child.Compile(ctx, writer, nil); err != nil {
		return err
	}
	result, err := child.Run(0)
	if err != nil {
		return err
	}
	if result.AffectRows < input.indirect {
		return moerr.NewInternalErrorNoCtx("inconsistent REPLACE cascade count")
	}
	c.addAffectedRows(result.AffectRows - input.indirect)
	return nil
}
