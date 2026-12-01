// Copyright 2021 Matrix Origin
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

package pubsub

import (
	"encoding/json"
	"errors"
	"math"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

const (
	PublicationScopeTables = iota
	PublicationScopeQuery
	QueryPublicationVersion = 1
	// Bound allocation and parser work on a definition loaded from the catalog.
	MaxQueryPublicationDefinitionBytes = 64 << 10
)

type QueryPublicationColumn struct {
	Name     string
	Sequence uint32
	Type     plan.Type
	// ENUM/SET results are evaluated as labels and described by their declaration.
	DeclaredType *plan.Type `json:",omitempty"`
}

func (c QueryPublicationColumn) MetadataType() plan.Type {
	if c.DeclaredType != nil {
		return *c.DeclaredType
	}
	return c.Type
}

type QueryPublicationSource struct {
	Name       string
	LogicalID  uint64
	PhysicalID uint64
	Columns    []QueryPublicationColumn
}

type QueryPublicationDefinition struct {
	Version               int
	ID                    string
	SQL                   string
	SQLMode               string
	DivPrecisionIncrement int32
	LowerCaseTableNames   int64
	Sources               []QueryPublicationSource
	Columns               []QueryPublicationColumn
}

func DecodeQueryPublication(raw string) (*QueryPublicationDefinition, error) {
	if len(raw) == 0 || len(raw) > MaxQueryPublicationDefinitionBytes {
		return nil, errors.New("invalid query publication definition size")
	}
	d := new(QueryPublicationDefinition)
	if err := json.Unmarshal([]byte(raw), d); err != nil {
		return nil, err
	}
	if d.Version != QueryPublicationVersion || len(d.ID) != 36 || d.SQL == "" ||
		d.DivPrecisionIncrement < 0 || d.DivPrecisionIncrement > 30 ||
		d.LowerCaseTableNames < 0 || d.LowerCaseTableNames > 2 || len(d.Sources) == 0 || len(d.Columns) == 0 {
		return nil, errors.New("invalid query publication definition")
	}
	seen := make(map[string]struct{}, len(d.Columns))
	for _, col := range d.Columns {
		name := strings.ToLower(col.Name)
		if _, duplicate := seen[name]; duplicate || name == "" || !col.validOutputType() {
			return nil, errors.New("invalid query publication output")
		}
		seen[name] = struct{}{}
	}
	clear(seen)
	for _, source := range d.Sources {
		if _, duplicate := seen[source.Name]; duplicate || source.Name == "" || source.LogicalID == 0 {
			return nil, errors.New("invalid query publication source")
		}
		seen[source.Name] = struct{}{}
	}
	return d, nil
}

func (c QueryPublicationColumn) validOutputType() bool {
	if !validQueryPublicationColumnType(c.Type) {
		return false
	}
	if c.DeclaredType == nil {
		return true
	}
	declared := *c.DeclaredType
	return validQueryPublicationColumnType(declared) && types.T(c.Type.Id).IsMySQLString() &&
		(declared.Id == int32(types.T_enum) || (declared.Id == int32(types.T_uint64) && declared.Enumvalues != "")) &&
		declared.NotNullable == c.Type.NotNullable && declared.Table == "" && !declared.AutoIncr
}

func validQueryPublicationColumnType(t plan.Type) bool {
	if t.Id < 0 || t.Id > math.MaxUint8 {
		return false
	}
	_, known := types.T(t.Id).TryToType()
	return known && t.ValidateCollation() == nil
}
