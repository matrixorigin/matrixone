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
	"math"
	"reflect"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

const (
	PublicationScopeTables = iota
	PublicationScopeQuery
	QueryPublicationVersion = 1
	// Bound allocation and parser work on a definition loaded from the catalog.
	MaxQueryPublicationDefinitionBytes = 64 << 10
	// The catalog's TEXT column stores at most 65535 bytes.
	MaxStoredQueryPublicationDefinitionBytes = types.MaxStringSize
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
	// RestoreOrigin identifies a historical binding proved by table restore.
	// Column sequences are in the same order as Columns.
	RestoreOrigin *QueryPublicationRestoreOrigin `json:",omitempty"`
}

type QueryPublicationRestoreOrigin struct {
	LogicalID       uint64
	PhysicalID      uint64
	ColumnSequences []uint32 `json:",omitempty"`
	// ColumnOrigins is present when the original snapshot itself was taken
	// after a COPY. Older origins use the physical IDs and sequences above.
	ColumnOrigins []api.CopyColumnIdentity `json:",omitempty"`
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
	// Unavailable records a restored definition already stale in its snapshot.
	Unavailable bool `json:",omitempty"`
}

// Unavailable definitions near the TEXT limit use a short key for the
// precision to preserve both the availability marker and the frozen definition.
type queryPublicationEncoding struct {
	*QueryPublicationDefinition
	DivPrecisionIncrement *int32 `json:",omitempty"`
	CompactPrecision      *int32 `json:"d,omitempty"`
}

// MarshalQueryPublication preserves the exact restore origins and discards
// optional COPY origins only when necessary to fit the catalog limit. The
// caller handles definitions that remain oversized after this compaction.
func MarshalQueryPublication(definition *QueryPublicationDefinition) ([]byte, error) {
	raw, err := marshalQueryPublicationForCatalog(definition)
	if err != nil || len(raw) <= MaxStoredQueryPublicationDefinitionBytes {
		return raw, err
	}
	compact := *definition
	compact.Sources = slices.Clone(definition.Sources)
	for index, source := range definition.Sources {
		origin := source.RestoreOrigin
		if origin == nil || len(origin.ColumnOrigins) == 0 {
			continue
		}
		exact := *origin
		exact.ColumnOrigins = nil
		compact.Sources[index].RestoreOrigin = &exact
		raw, err = marshalQueryPublicationForCatalog(&compact)
		if err != nil || len(raw) <= MaxStoredQueryPublicationDefinitionBytes {
			break
		}
	}
	return raw, err
}

func marshalQueryPublicationForCatalog(d *QueryPublicationDefinition) ([]byte, error) {
	raw, err := json.Marshal(d)
	if err != nil || len(raw) <= MaxStoredQueryPublicationDefinitionBytes {
		return raw, err
	}
	if d.Unavailable {
		return json.Marshal(queryPublicationEncoding{QueryPublicationDefinition: d, CompactPrecision: &d.DivPrecisionIncrement})
	}
	if len(raw) != MaxQueryPublicationDefinitionBytes {
		return raw, nil
	}
	// The 64 KiB application limit is one byte wider than TEXT. At this
	// boundary, omit zero-valued output sequences, which both old and new
	// readers default to zero. Preserve all source column identities.
	type outputColumn struct {
		QueryPublicationColumn
		Sequence uint32 `json:",omitempty"`
	}
	columns := make([]outputColumn, len(d.Columns))
	for i, column := range d.Columns {
		columns[i] = outputColumn{QueryPublicationColumn: column, Sequence: column.Sequence}
	}
	return json.Marshal(struct {
		*QueryPublicationDefinition
		Columns []outputColumn
	}{d, columns})
}

func (c QueryPublicationColumn) MatchesSource(col *plan.ColDef) bool {
	if col == nil || c.Name != col.Name || c.Sequence != col.Seqnum {
		return false
	}
	return c.MatchesSourceType(col)
}

func (c QueryPublicationColumn) MatchesSourceType(col *plan.ColDef) bool {
	if col == nil || col.Hidden || col.GeneratedCol != nil && !col.GeneratedCol.IsStored {
		return false
	}
	typ := col.Typ
	typ.Table = ""
	return reflect.DeepEqual(c.Type, typ)
}

// SameQueryPublicationAuthorization compares two decoded definitions from
// different snapshots. Only source physical IDs and sequence numbers can
// change while COPY preserves the authorized logical column identities.
func SameQueryPublicationAuthorization(a, b *QueryPublicationDefinition) bool {
	if a == nil || b == nil || a.Unavailable || b.Unavailable || a.Version != b.Version ||
		a.ID != b.ID || a.SQL != b.SQL || a.SQLMode != b.SQLMode ||
		a.DivPrecisionIncrement != b.DivPrecisionIncrement || a.LowerCaseTableNames != b.LowerCaseTableNames ||
		!reflect.DeepEqual(a.Columns, b.Columns) {
		return false
	}
	return slices.EqualFunc(a.Sources, b.Sources, func(first, second QueryPublicationSource) bool {
		return first.Name == second.Name && first.LogicalID == second.LogicalID &&
			slices.EqualFunc(first.Columns, second.Columns, func(left, right QueryPublicationColumn) bool {
				return left.Name == right.Name && reflect.DeepEqual(left.Type, right.Type) &&
					reflect.DeepEqual(left.DeclaredType, right.DeclaredType)
			})
	})
}

func DecodeQueryPublication(raw string) (*QueryPublicationDefinition, error) {
	if len(raw) == 0 || len(raw) > MaxQueryPublicationDefinitionBytes {
		return nil, moerr.NewInvalidInputNoCtx("invalid query publication definition size")
	}
	d := new(QueryPublicationDefinition)
	encoded := queryPublicationEncoding{QueryPublicationDefinition: d}
	if err := json.Unmarshal([]byte(raw), &encoded); err != nil {
		return nil, err
	}
	if encoded.CompactPrecision != nil {
		if !d.Unavailable || encoded.DivPrecisionIncrement != nil {
			return nil, moerr.NewInvalidInputNoCtx("invalid query publication precision")
		}
		d.DivPrecisionIncrement = *encoded.CompactPrecision
	} else if encoded.DivPrecisionIncrement != nil {
		d.DivPrecisionIncrement = *encoded.DivPrecisionIncrement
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
		if origin := source.RestoreOrigin; origin != nil {
			if origin.LogicalID == 0 || origin.PhysicalID == 0 || len(origin.ColumnSequences) != len(source.Columns) ||
				len(origin.ColumnOrigins) != 0 && len(origin.ColumnOrigins) != len(source.Columns) ||
				slices.ContainsFunc(origin.ColumnOrigins, func(column api.CopyColumnIdentity) bool { return column.PhysicalID == 0 }) {
				return nil, moerr.NewInvalidInputNoCtx("invalid query publication restore origin")
			}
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
