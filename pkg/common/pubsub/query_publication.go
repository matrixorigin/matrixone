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
	"slices"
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
	InvalidQueryPublicationTable          uint64 = math.MaxUint64
	MaxNewQueryPublicationDefinitionBytes        = 64 << 10
	// Remaps only change source IDs and source column sequences. Each source's
	// two uint64 IDs can grow by at most 38 bytes together and each uint32
	// sequence by at most 9 bytes, including invalidation. The corresponding
	// source fields (excluding column objects) and column fields already
	// occupy more bytes than those increases. Each field grows only up to
	// its maximum width, so repeated remaps stay within the same bound.
	MaxQueryPublicationDefinitionBytes = 2 * MaxNewQueryPublicationDefinitionBytes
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

// EncodeNewQueryPublication applies the admission limit for new definitions.
func EncodeNewQueryPublication(definition *QueryPublicationDefinition) ([]byte, error) {
	return encodeQueryPublication(definition, MaxNewQueryPublicationDefinitionBytes)
}

// EncodeQueryPublication applies the catalog limit when rewriting an existing definition.
func EncodeQueryPublication(definition *QueryPublicationDefinition) ([]byte, error) {
	return encodeQueryPublication(definition, MaxQueryPublicationDefinitionBytes)
}

func encodeQueryPublication(definition *QueryPublicationDefinition, limit int) ([]byte, error) {
	raw, err := json.Marshal(definition)
	if err != nil {
		return nil, err
	}
	if len(raw) > limit {
		return nil, moerr.NewInvalidInputNoCtx("query publication definition is too large")
	}
	return raw, nil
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
		!slices.EqualFunc(historical.Columns, current.Columns, QueryPublicationColumn.Matches) || len(historical.Sources) != len(current.Sources) {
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
			if !before.Matches(after) {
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
		c.Charset == QueryPublicationCharset(t, false) && queryPublicationTypesMatch(c.Type, t)
}

// Matches compares the frozen public column shape across catalog encodings.
func (c QueryPublicationColumn) Matches(other QueryPublicationColumn) bool {
	c, other = c.withEffectiveSpecialDisplayCollation(), other.withEffectiveSpecialDisplayCollation()
	if c.Name != other.Name || c.Sequence != other.Sequence || c.Charset != other.Charset ||
		!queryPublicationTypesMatch(c.Type, other.Type) {
		return false
	}
	if c.DeclaredType == nil || other.DeclaredType == nil {
		return c.DeclaredType == other.DeclaredType
	}
	return queryPublicationTypesMatch(*c.DeclaredType, *other.DeclaredType)
}

func (c QueryPublicationColumn) withEffectiveSpecialDisplayCollation() QueryPublicationColumn {
	typ, declared := c.Type, c.DeclaredType
	if declared == nil || c.Charset != uint32(types.CharsetUTF8) || typ.EnumEncoding != 0 ||
		typ.CollationCoercibilitySet || typ.CollationCoercibility != 0 {
		return c
	}
	declaredID := types.T(declared.Id)
	switch {
	case declaredID == types.T_enum && declared.EnumCollation != types.EnumCollationLegacy && types.T(typ.Id).IsMySQLString():
		// Older 4.2 ENUM displays kept the explicit collation in the declaration.
		c.Charset = declared.EnumCollation
	case typ.Id == int32(types.T_varchar) && declared.EnumCollation == types.EnumCollationLegacy &&
		types.IsSetType(declaredID, declared.Enumvalues, declared.EnumCollation):
		// Older SET displays used the derived charset and omitted the column rank.
	default:
		return c
	}
	c.Type.CollationCoercibility = 2
	c.Type.CollationCoercibilitySet = true
	return c
}

func queryPublicationTypesMatch(left, right plan.Type) bool {
	if left.Id != right.Id {
		return false
	}
	oid := types.T(left.Id)
	switch {
	case oid == types.T_enum:
		if !types.EnumMembersEqual(left.Enumvalues, left.EnumEncoding, right.Enumvalues, right.EnumEncoding) {
			return false
		}
		left.Enumvalues, right.Enumvalues = "", ""
		left.EnumEncoding, right.EnumEncoding = 0, 0
	case oid.IsMySQLString():
		// Both wire spellings carry the same catalog charset, checked
		// separately from the embedded protobuf type.
		left.EnumEncoding, right.EnumEncoding = 0, 0
	}
	return reflect.DeepEqual(left, right)
}

func (c QueryPublicationColumn) validOutputType() bool {
	if !validQueryPublicationColumnType(c.Type) || c.Charset > uint32(types.CharsetUTF8) {
		return false
	}
	if types.T(c.Type.Id).IsMySQLString() && c.Type.EnumEncoding != 0 && c.Type.EnumEncoding != c.Charset {
		return false
	}
	if c.DeclaredType == nil {
		return true
	}
	declared := *c.DeclaredType
	return validQueryPublicationColumnType(declared) && types.T(c.Type.Id).IsMySQLString() &&
		(declared.Id == int32(types.T_enum) || types.IsSetType(types.T(declared.Id), declared.Enumvalues, declared.EnumCollation)) &&
		declared.NotNullable == c.Type.NotNullable && declared.Table == "" && !declared.AutoIncr
}

func validQueryPublicationColumnType(t plan.Type) bool {
	if t.Id < 0 || t.Id > math.MaxUint8 {
		return false
	}
	oid := types.T(t.Id)
	if oid != types.T_any && oid.OidString() == "unknown_type" {
		return false
	}
	switch {
	case oid == types.T_enum:
		return types.ValidateEnumEncoding(t.EnumEncoding) == nil && types.ValidateEnumCollation(t.EnumCollation) == nil
	case types.IsSetType(oid, t.Enumvalues, t.EnumCollation):
		return t.EnumEncoding == 0 && types.ValidateEnumCollation(t.EnumCollation) == nil
	case oid.IsMySQLString():
		return t.EnumEncoding <= uint32(types.CharsetUTF8)
	default:
		return t.EnumEncoding == 0
	}
}

type queryPublicationWireType struct {
	plan.Type
	Charset uint32 `json:"charset,omitempty"`
}

type queryPublicationWireColumn struct {
	Name         string
	Sequence     uint32
	Type         queryPublicationWireType
	DeclaredType *queryPublicationWireType `json:",omitempty"`
}

// Field 8 of plan.Type is named charset on main and enum_encoding on 4.2.
// The JSON catalog predates the shared name and must accept either spelling.
func queryPublicationTypeToWire(typ plan.Type, charset uint32) queryPublicationWireType {
	if typ.Id == int32(types.T_enum) {
		charset = typ.EnumEncoding
	}
	if charset == typ.EnumEncoding {
		typ.EnumEncoding = 0
	}
	return queryPublicationWireType{Type: typ, Charset: charset}
}

func (w queryPublicationWireType) planType() (plan.Type, uint32, error) {
	typ := w.Type
	if typ.Id == int32(types.T_enum) {
		switch {
		case typ.EnumEncoding == types.EnumEncodingLegacy:
			typ.EnumEncoding = w.Charset
		case w.Charset != 0 && w.Charset != typ.EnumEncoding:
			return plan.Type{}, 0, moerr.NewInvalidInputNoCtx("conflicting query publication ENUM encoding")
		}
		return typ, 0, nil
	}
	return typ, w.Charset, nil
}

func (c QueryPublicationColumn) MarshalJSON() ([]byte, error) {
	wire := queryPublicationWireColumn{
		Name: c.Name, Sequence: c.Sequence, Type: queryPublicationTypeToWire(c.Type, c.Charset),
	}
	if c.DeclaredType != nil {
		declared := queryPublicationTypeToWire(*c.DeclaredType, 0)
		wire.DeclaredType = &declared
	}
	return json.Marshal(wire)
}

func (c *QueryPublicationColumn) UnmarshalJSON(data []byte) error {
	var wire queryPublicationWireColumn
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	typ, charset, err := wire.Type.planType()
	if err != nil {
		return err
	}
	column := QueryPublicationColumn{Name: wire.Name, Sequence: wire.Sequence, Type: typ, Charset: charset}
	if wire.DeclaredType != nil {
		declared, _, err := wire.DeclaredType.planType()
		if err != nil {
			return err
		}
		column.DeclaredType = &declared
	}
	*c = column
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
	if oid.IsMySQLString() {
		if t.EnumEncoding != 0 {
			return t.EnumEncoding
		}
		if derived {
			return uint32(types.CharsetUTF8)
		}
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
