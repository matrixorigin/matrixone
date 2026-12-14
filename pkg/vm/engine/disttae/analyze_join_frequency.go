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

package disttae

import (
	"context"
	"encoding/binary"
	"errors"
	"sort"

	"github.com/gogo/protobuf/proto"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	exactJoinMaxEntries     = 4096
	exactJoinMaxProtoBytes  = 16 << 10
	exactJoinAdmissionBytes = 8 << 20
)

type exactJoinColumn struct {
	column *plan.ColDef
	typ    types.Type
	counts map[uint64]uint64
}

type exactJoinPair struct {
	first, second int
	counts        map[[2]uint64]uint64
}

// collectExactJoinDistribution is optional ANALYZE evidence. Only a complete
// sample can supply exact frequencies. A budget miss drops this one summary,
// while an actual read failure still fails the containing ANALYZE generation.
func (tbl *txnTable) collectExactJoinDistribution(
	ctx context.Context,
	proc, stmt *process.Process,
	tableDef *plan.TableDef,
	columns []*plan.ColDef,
	selectedData engine.RelData,
	selected []analyzeSelectedRange,
	populationRows uint64,
) (*pbstats.ExactJoinDistribution, error) {
	if stmt == nil || stmt.Base == nil || populationRows == 0 || populationRows > pbstats.ExactJoinMaxRows {
		return nil, nil
	}
	primary := make(map[string]bool)
	if tableDef.Pkey != nil {
		primary[tableDef.Pkey.PkeyColName] = true
		for _, name := range tableDef.Pkey.Names {
			primary[name] = true
		}
	}
	var active []exactJoinColumn
	for _, column := range columns {
		if column == nil || column.Hidden || primary[column.Name] || column.Name == catalog.FakePrimaryKeyColName {
			continue
		}
		typ := types.New(types.T(column.Typ.Id), column.Typ.Width, column.Typ.Scale)
		if !typ.Oid.IsInteger() {
			continue
		}
		active = append(active, exactJoinColumn{column: column, typ: typ, counts: make(map[uint64]uint64)})
		if len(active) > pbstats.ExactJoinMaxColumns {
			return nil, nil
		}
	}
	if len(active) == 0 {
		return nil, nil
	}
	reserve, err := stmt.GetExecutionTransientMemoryAdmission()
	if err != nil {
		return nil, err
	}
	held, err := reserve(exactJoinAdmissionBytes)
	if errors.Is(err, process.ErrExecutionResourceAdmission) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer held.Release()

	pairs := make([]exactJoinPair, 0, len(active)*(len(active)-1)/2)
	for i := range active {
		for j := i + 1; j < len(active); j++ {
			pairs = append(pairs, exactJoinPair{i, j, make(map[[2]uint64]uint64)})
		}
	}
	attrs := make([]string, len(active))
	attrTypes := make([]types.Type, len(active))
	for i := range active {
		attrs[i], attrTypes[i] = active[i].column.Name, active[i].typ
	}
	data := batch.NewWithTypes(attrTypes, proc.Mp())
	defer data.Clean(proc.Mp())
	policy := fileservice.GetFileServicePolicy(ctx) &^ fileservice.ColumnPrefetch
	scanCtx := fileservice.WithFileServicePolicy(ctx, policy|fileservice.ExactColumnsRead)
	entries := 0
	var rows uint64
	for block := range selected {
		if err := scanCtx.Err(); err != nil {
			return nil, err
		}
		readers, err := tbl.BuildReaders(scanCtx, proc, nil, selectedData.DataSlice(block, block+1), 1, 0, false, engine.Policy_CheckAll, engine.FilterHint{})
		if err != nil {
			return nil, err
		}
		if len(readers) != 1 {
			for _, reader := range readers {
				_ = reader.Close()
			}
			return nil, moerr.NewInternalErrorNoCtxf("ANALYZE join frequency expected one reader, got %d", len(readers))
		}
		reader := readers[0]
		for {
			data.CleanOnlyData()
			end, readErr := reader.Read(scanCtx, attrs, nil, proc.Mp(), data)
			if readErr != nil {
				_ = reader.Close()
				return nil, readErr
			}
			if end {
				break
			}
			rows += uint64(data.RowCount())
			if rows > populationRows {
				_ = reader.Close()
				return nil, moerr.NewInternalErrorNoCtxf("ANALYZE join frequency read more than %d rows", populationRows)
			}
			for row := 0; row < data.RowCount(); row++ {
				var keys [pbstats.ExactJoinMaxColumns]uint64
				var valid [pbstats.ExactJoinMaxColumns]bool
				for i := range active {
					vec := data.Vecs[i]
					if vec.IsNull(uint64(row)) {
						continue
					}
					var raw [8]byte
					copy(raw[:], vec.GetRawBytesAt(row))
					keys[i] = binary.LittleEndian.Uint64(raw[:])
					valid[i] = true
					if active[i].counts[keys[i]] == 0 {
						entries++
						if entries > exactJoinMaxEntries {
							if closeErr := reader.Close(); closeErr != nil {
								return nil, closeErr
							}
							return nil, nil
						}
					}
					active[i].counts[keys[i]]++
				}
				for i := range pairs {
					p := &pairs[i]
					if !valid[p.first] || !valid[p.second] {
						continue
					}
					key := [2]uint64{keys[p.first], keys[p.second]}
					if p.counts[key] == 0 {
						entries++
						if entries > exactJoinMaxEntries {
							if closeErr := reader.Close(); closeErr != nil {
								return nil, closeErr
							}
							return nil, nil
						}
					}
					p.counts[key]++
				}
			}
		}
		if err := reader.Close(); err != nil {
			return nil, err
		}
	}
	if rows != populationRows {
		return nil, moerr.NewInternalErrorNoCtxf("ANALYZE join frequency read %d rows, expected %d", rows, populationRows)
	}

	distribution := &pbstats.ExactJoinDistribution{
		Version:        pbstats.ExactJoinDistributionVersion,
		TableVersion:   tableDef.Version,
		PopulationRows: populationRows,
	}
	for _, c := range active {
		column := &pbstats.JoinColumnDistribution{Name: c.column.Name, Seqnum: uint32(c.column.Seqnum), TypeId: uint32(c.typ.Oid)}
		keys := make([]uint64, 0, len(c.counts))
		for key := range c.counts {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		for _, key := range keys {
			column.Values = append(column.Values, &pbstats.JoinKeyFrequency{Key: key, Count: c.counts[key]})
		}
		distribution.Columns = append(distribution.Columns, column)
	}
	for _, p := range pairs {
		pair := &pbstats.JoinPairDistribution{FirstColumn: uint32(p.first), SecondColumn: uint32(p.second)}
		keys := make([][2]uint64, 0, len(p.counts))
		for key := range p.counts {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i][0] != keys[j][0] {
				return keys[i][0] < keys[j][0]
			}
			return keys[i][1] < keys[j][1]
		})
		for _, key := range keys {
			pair.Values = append(pair.Values, &pbstats.JoinPairFrequency{First: key[0], Second: key[1], Count: p.counts[key]})
		}
		distribution.Pairs = append(distribution.Pairs, pair)
	}
	if proto.Size(distribution) > exactJoinMaxProtoBytes {
		return nil, nil
	}
	return distribution, nil
}
