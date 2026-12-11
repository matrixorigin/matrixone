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

package table_function

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// propertyGraphMetadataState describes one property graph per input row: it
// reads the database and the declaration, and returns the graph's elements,
// keys, labels and properties with its status against the tables as they are
// in this transaction, or at the snapshot the query reads. A declaration is small, so the rows of one graph fit
// in the one batch that simpleOneBatchState returns.
type propertyGraphMetadataState struct {
	simpleOneBatchState
}

func propertyGraphMetadataPrepare(proc *process.Process, tf *TableFunction) (tvfState, error) {
	var err error
	tf.ctr.executorsForArgs, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, tf.Args)
	tf.ctr.argVecs = make([]*vector.Vector, len(tf.Args))
	return &propertyGraphMetadataState{}, err
}

func (s *propertyGraphMetadataState) start(tf *TableFunction, proc *process.Process, nthRow int, _ process.Analyzer) error {
	s.startPreamble(tf, proc, nthRow)
	if err := proc.Ctx.Err(); err != nil {
		return err
	}
	if len(tf.ctr.argVecs) != 2 {
		return moerr.NewInvalidInput(proc.Ctx, "invalid property graph metadata arguments")
	}
	for _, arg := range tf.ctr.argVecs {
		if arg.IsNull(uint64(nthRow)) {
			return nil
		}
	}
	database := tf.ctr.argVecs[0].GetStringAt(nthRow)
	declaration := tf.ctr.argVecs[1].GetStringAt(nthRow)

	// Bind in a compiler context of its own, so that describing a graph
	// leaves the statement's binding state untouched.
	compilerValue := proc.GetSessionInfo().CompilerContext
	if helper := proc.GetSessionInfo().SqlHelper; compilerValue == nil && helper != nil {
		compilerValue = helper.GetCompilerContext()
	}
	provider, ok := compilerValue.(plan.ViewDescriptionContextProvider)
	if !ok || provider == nil {
		return moerr.NewNotSupported(proc.Ctx, "property graph metadata requires an isolated compiler context")
	}
	compiler, closeCompiler, err := provider.NewViewDescriptionCompilerContext(proc.Ctx)
	if err != nil {
		return err
	}
	defer closeCompiler()

	if tf.ScanSnapshot != nil {
		compiler.SetSnapshot(tf.ScanSnapshot)
	}
	rows, err := plan.DescribePropertyGraph(compiler, database, declaration, tf.ScanSnapshot)
	if err != nil {
		return err
	}
	text := func(v *vector.Vector, value string) error {
		return vector.AppendBytes(v, []byte(value), value == "", proc.Mp())
	}
	for _, row := range rows {
		for j, attr := range tf.Attrs {
			v := s.batch.Vecs[j]
			switch attr {
			case "row_kind":
				err = text(v, row.Kind)
			case "status":
				err = text(v, row.Status)
			case "element_alias":
				err = text(v, row.ElementAlias)
			case "element_kind":
				err = text(v, row.ElementKind)
			case "table_name":
				err = text(v, row.TableName)
			case "label_name":
				err = text(v, row.LabelName)
			case "property_name":
				err = text(v, row.PropertyName)
			case "column_name":
				err = text(v, row.ColumnName)
			case "ordinal_position":
				err = vector.AppendFixed(v, row.OrdinalPosition, row.OrdinalPosition == 0, proc.Mp())
			case "edge_end":
				err = text(v, row.EdgeEnd)
			case "vertex_alias":
				err = text(v, row.VertexAlias)
			case "vertex_column_name":
				err = text(v, row.VertexColumnName)
			default:
				err = moerr.NewInternalErrorf(proc.Ctx, "unknown property graph metadata field %s", attr)
			}
			if err != nil {
				return err
			}
		}
	}
	s.batch.SetRowCount(len(rows))
	return nil
}
