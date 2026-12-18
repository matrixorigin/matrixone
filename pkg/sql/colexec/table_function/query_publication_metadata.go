// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_function

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type queryPublicationMetadataSession interface {
	OpenQueryPublicationMetadata(context.Context, pubsub.QueryPublicationMetadataLookup) (pubsub.QueryPublicationMetadataCursor, error)
}

type queryPublicationMetadataState struct {
	cursor pubsub.QueryPublicationMetadataCursor
	page   []pubsub.QueryPublicationMetadata
	column int
	batch  *batch.Batch
}

// The function runs as a coordinator-only scalar-input scope. The session
// opens both catalog readers at the statement's authorization/data boundaries.
func (s *queryPublicationMetadataState) start(tf *TableFunction, proc *process.Process, nthRow int, _ process.Analyzer) error {
	if session, ok := proc.GetSession().(queryPublicationMetadataSession); ok {
		var lookup pubsub.QueryPublicationMetadataLookup
		if len(tf.ctr.argVecs) == 2 {
			lookup.Database = queryPublicationMetadataLookupKey(tf.ctr.argVecs[0], nthRow)
			lookup.Name = queryPublicationMetadataLookupKey(tf.ctr.argVecs[1], nthRow)
		}
		cursor, err := session.OpenQueryPublicationMetadata(proc.Ctx, lookup)
		if err != nil {
			return err
		}
		s.cursor = cursor
	}
	return nil
}

func queryPublicationMetadataLookupKey(arg *vector.Vector, row int) *string {
	if arg.IsNull(uint64(row)) || arg.GetIsBin() {
		return nil
	}
	value := arg.GetStringAt(row)
	if !utf8.ValidString(value) || strings.IndexByte(value, 0) >= 0 {
		return nil
	}
	return &value
}

func (s *queryPublicationMetadataState) call(tf *TableFunction, proc *process.Process) (vm.CallResult, error) {
	result := vm.NewCallResult()
	if s.cursor == nil {
		return result, nil
	}
	if s.batch == nil {
		s.batch = tf.createResultBatch()
	} else {
		s.batch.CleanOnlyData()
	}
	columns := tf.FuncName == plan2.QueryPublicationColumnsFunction
	const outputBatchRows = 1024
	emitted := 0
	for emitted < outputBatchRows {
		if len(s.page) == 0 {
			page, err := s.cursor.Next(proc.Ctx)
			if err != nil {
				s.closeCursor()
				return vm.CancelResult, err
			}
			if len(page) == 0 {
				s.closeCursor()
				break
			}
			s.page = page
		}
		current := s.page[0]
		if !columns {
			for i, attr := range tf.Attrs {
				value := current.Database
				if attr == "export_name" {
					value = current.Name
				}
				if err := vector.AppendBytes(s.batch.Vecs[i], []byte(value), false, proc.Mp()); err != nil {
					return vm.CancelResult, err
				}
			}
			s.page = s.page[1:]
		} else {
			col := current.Columns[s.column]
			if err := s.appendColumn(tf, proc, current, col); err != nil {
				return vm.CancelResult, err
			}
			s.column++
			if s.column == len(current.Columns) {
				s.column = 0
				s.page = s.page[1:]
			}
		}
		emitted++
	}
	if emitted > 0 {
		s.batch.SetRowCount(emitted)
		result.Batch = s.batch
	}
	return result, nil
}

func (s *queryPublicationMetadataState) appendColumn(tf *TableFunction, proc *process.Process, p pubsub.QueryPublicationMetadata, col pubsub.QueryPublicationColumn) error {
	signature := col.MetadataType()
	for i, attr := range tf.Attrs {
		var data []byte
		v := s.batch.Vecs[i]
		switch attr {
		case "sub_db":
			data = []byte(p.Database)
		case "export_name":
			data = []byte(p.Name)
		case "col_name":
			data = []byte(col.Name)
		case "members":
			data = []byte(signature.Enumvalues)
		case "type_bin":
			typ := plan2.MakeTypeByPlan2Type(signature)
			var err error
			data, err = types.Encode(&typ)
			if err != nil {
				return err
			}
		case "ord":
			if err := vector.AppendFixed(v, int32(s.column+1), false, proc.Mp()); err != nil {
				return err
			}
			continue
		case "is_required":
			var required int32
			if signature.NotNullable {
				required = 1
			}
			if err := vector.AppendFixed(v, required, false, proc.Mp()); err != nil {
				return err
			}
			continue
		default:
			return moerr.NewInternalErrorf(proc.Ctx, "unknown query publication result column %s", attr)
		}
		if err := vector.AppendBytes(v, data, false, proc.Mp()); err != nil {
			return err
		}
	}
	return nil
}

func (s *queryPublicationMetadataState) closeCursor() {
	if s.cursor != nil {
		s.cursor.Close()
		s.cursor = nil
	}
	s.page = nil
	s.column = 0
}

func (s *queryPublicationMetadataState) end(_ *TableFunction, _ *process.Process) error {
	s.closeCursor()
	return nil
}

func (s *queryPublicationMetadataState) reset(_ *TableFunction, _ *process.Process) {
	s.closeCursor()
	if s.batch != nil {
		s.batch.CleanOnlyData()
		s.batch.SetRowCount(0)
	}
}

func (s *queryPublicationMetadataState) free(_ *TableFunction, proc *process.Process, _ bool, _ error) {
	s.closeCursor()
	if s.batch != nil {
		s.batch.Clean(proc.Mp())
		s.batch = nil
	}
}
