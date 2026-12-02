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
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

const (
	PublicationScopeTables = iota
	PublicationScopeQuery
	QueryPublicationVersion = 1
	// InvalidQueryPublicationColumn is outside the uint16 storage identity space.
	InvalidQueryPublicationColumn uint32 = math.MaxUint32
	// InvalidQueryPublicationTable covers FROM sources with no referenced columns.
	InvalidQueryPublicationTable uint64 = math.MaxUint64
	// Bound allocation and parser work on a definition loaded from the catalog.
	MaxQueryPublicationDefinitionBytes = 64 << 10
)

// QueryPublicationPublisherLockSQL writes the publisher's existing account
// row. A point lock serializes pessimistic transactions. The update also
// supplies a write conflict under optimistic isolation, even before the
// publisher has any publication rows. No account metadata value changes.
func QueryPublicationPublisherLockSQL(account uint32) string {
	return fmt.Sprintf("update mo_catalog.mo_account set comments=comments where account_id=%d", account)
}

// QueryPublicationPublisherShareSQL locks the same publisher key for source
// DDL in a pessimistic transaction without excluding other source DDL.
func QueryPublicationPublisherShareSQL(account uint32) string {
	return fmt.Sprintf("select account_id from mo_catalog.mo_account where account_id=%d for share", account)
}

type QueryPublicationColumn struct {
	Name     string
	Sequence uint32
	Type     plan.Type
	// Charset uses the catalog v1/main values, independent of protobuf tags.
	Charset uint32 `json:"-"`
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
		return nil, moerr.NewInvalidInputNoCtx("invalid query publication definition size")
	}
	d := new(QueryPublicationDefinition)
	if err := json.Unmarshal([]byte(raw), d); err != nil {
		return nil, err
	}
	if d.Version != QueryPublicationVersion || len(d.ID) != 36 || d.SQL == "" ||
		d.DivPrecisionIncrement < 0 || d.DivPrecisionIncrement > 30 ||
		d.LowerCaseTableNames < 0 || d.LowerCaseTableNames > 2 || len(d.Sources) == 0 || len(d.Columns) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("invalid query publication definition")
	}
	seen := make(map[string]struct{}, len(d.Columns))
	for _, col := range d.Columns {
		name := strings.ToLower(col.Name)
		if _, duplicate := seen[name]; duplicate || name == "" || !col.validOutputType() {
			return nil, moerr.NewInvalidInputNoCtx("invalid query publication output")
		}
		seen[name] = struct{}{}
	}
	clear(seen)
	for _, source := range d.Sources {
		if _, duplicate := seen[source.Name]; duplicate || source.Name == "" || source.LogicalID == 0 {
			return nil, moerr.NewInvalidInputNoCtx("invalid query publication source")
		}
		seen[source.Name] = struct{}{}
		seenColumns := make(map[string]struct{}, len(source.Columns))
		for _, col := range source.Columns {
			if _, duplicate := seenColumns[col.Name]; duplicate || col.Name == "" || !col.validOutputType() {
				return nil, moerr.NewInvalidInputNoCtx("invalid query publication source column")
			}
			seenColumns[col.Name] = struct{}{}
		}

	}
	return d, nil
}

// MatchQueryPublicationReadDefinitions compares the frozen logical contract in
// the data and authorization snapshots. A source DDL can replace its physical
// table and remap column sequences in one commit while retaining that contract.
// The caller must verify both bindings against their own storage snapshots.
func MatchQueryPublicationReadDefinitions(data, authority string) (historical, current *QueryPublicationDefinition) {
	historical, err := DecodeQueryPublication(data)
	if err != nil {
		return nil, nil
	}
	current = historical
	if authority != data {
		current, err = DecodeQueryPublication(authority)
		if err != nil {
			return nil, nil
		}
	}
	if historical.Version != current.Version || historical.ID != current.ID ||
		historical.SQL != current.SQL || historical.SQLMode != current.SQLMode ||
		historical.LowerCaseTableNames != current.LowerCaseTableNames ||
		historical.DivPrecisionIncrement != current.DivPrecisionIncrement ||
		!reflect.DeepEqual(historical.Columns, current.Columns) || len(historical.Sources) != len(current.Sources) {
		return nil, nil
	}
	for i, old := range historical.Sources {
		next := current.Sources[i]
		if old.Name != next.Name || old.LogicalID != next.LogicalID || old.LogicalID == InvalidQueryPublicationTable ||
			old.PhysicalID == 0 || next.PhysicalID == 0 || len(old.Columns) != len(next.Columns) {
			return nil, nil
		}
		for j, before := range old.Columns {
			after := next.Columns[j]
			if before.Sequence == InvalidQueryPublicationColumn || after.Sequence == InvalidQueryPublicationColumn {
				return nil, nil
			}
			if old.PhysicalID != next.PhysicalID {
				before.Sequence, after.Sequence = 0, 0
			}
			if !reflect.DeepEqual(before, after) {
				return nil, nil
			}
		}
	}
	return historical, current
}

// MatchesSourceColumn checks the binding-independent part of a source column.
func (c QueryPublicationColumn) MatchesSourceColumn(col *plan.ColDef) bool {
	t := col.Typ
	t.Table = ""
	return !col.Hidden && (col.GeneratedCol == nil || col.GeneratedCol.IsStored) &&
		c.Charset == QueryPublicationCharset(t, false) && reflect.DeepEqual(c.Type, t)
}

func (c QueryPublicationColumn) validOutputType() bool {
	if !validQueryPublicationColumnType(c.Type) || c.Charset > 3 {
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
	oid := types.T(t.Id)
	return (oid == types.T_any || oid.OidString() != "unknown_type") &&
		types.ValidateEnumEncoding(t.EnumEncoding) == nil
}

type queryPublicationWireType struct {
	plan.Type
	Charset uint32 `json:"charset,omitempty"`
}

type queryPublicationWireColumn struct {
	Name         string
	Sequence     uint32
	Type         queryPublicationWireType
	DeclaredType *plan.Type `json:",omitempty"`
}

func (c QueryPublicationColumn) MarshalJSON() ([]byte, error) {
	return json.Marshal(queryPublicationWireColumn{
		Name: c.Name, Sequence: c.Sequence, Type: queryPublicationWireType{Type: c.Type, Charset: c.Charset}, DeclaredType: c.DeclaredType,
	})
}

func (c *QueryPublicationColumn) UnmarshalJSON(data []byte) error {
	var wire queryPublicationWireColumn
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*c = QueryPublicationColumn{Name: wire.Name, Sequence: wire.Sequence, Type: wire.Type.Type, Charset: wire.Type.Charset, DeclaredType: wire.DeclaredType}
	return nil
}

// QueryPublicationCharset converts the stored 4.2 type to the matching main
// v1 type. A legacy text column retains charset 0 on upgrade. Binding a new
// display string (such as the ENUM adapter) uses the main default charset 3.
func QueryPublicationCharset(t plan.Type, derived bool) uint32 {
	oid := types.T(t.Id)
	if types.CharsetType(oid) == 1 {
		return 1
	}
	if derived && oid.IsMySQLString() {
		return 3
	}
	return 0
}

// QueryPublicationMetadata is the logical schema a subscription may discover.
// It carries no publisher relation identities or SQL.
type QueryPublicationMetadata struct {
	Database, Name string
	Columns        []QueryPublicationColumn
}

// QueryPublicationMetadataLookup restricts either catalog key when present.
type QueryPublicationMetadataLookup struct {
	Database, Name *string
}

type QueryPublicationMetadataCursor interface {
	Next(context.Context) ([]QueryPublicationMetadata, error)
	Close()
}
