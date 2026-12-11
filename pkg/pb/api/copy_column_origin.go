// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package api

import (
	"cmp"
	"context"
	"slices"
)

type CopyColumnIdentity struct {
	PhysicalID uint64
	Sequence   uint32
}

// ResolveCopyColumnIdentity returns the column's physical birth, using its
// own generation when there is no certified replacement history.
func ResolveCopyColumnIdentity(extra *SchemaExtra, physicalID uint64, sequence uint32) CopyColumnIdentity {
	origins := extra.GetCopyColumnOrigins()
	if origins != nil && origins.PhysicalId == physicalID {
		if i, ok := slices.BinarySearchFunc(origins.Columns, sequence, func(column *CopyColumnOrigin, sequence uint32) int {
			return cmp.Compare(column.GetSequence(), sequence)
		}); ok {
			if column := origins.Columns[i]; column.GetOriginalPhysicalId() != 0 {
				return CopyColumnIdentity{PhysicalID: column.OriginalPhysicalId, Sequence: column.OriginalSequence}
			}
		}
	}
	return CopyColumnIdentity{PhysicalID: physicalID, Sequence: sequence}
}

type copyColumnOriginsKey struct{}

type copyColumnOriginsGrant struct {
	database, table string
	logicalID       uint64
	byName          map[string]CopyColumnIdentity
}

// WithCopyColumnOrigins carries the COPY owner's proof only to the intended
// replacement table. Nested creates for indexes and other tables cannot use it.
func WithCopyColumnOrigins(ctx context.Context, database, table string, logicalID uint64, byName map[string]CopyColumnIdentity) context.Context {
	return context.WithValue(ctx, copyColumnOriginsKey{}, copyColumnOriginsGrant{database, table, logicalID, byName})
}

func CopyColumnOriginsForTable(ctx context.Context, database, table string, physicalID, logicalID uint64) map[string]CopyColumnIdentity {
	grant, ok := ctx.Value(copyColumnOriginsKey{}).(copyColumnOriginsGrant)
	if !ok || physicalID == logicalID || grant.logicalID != logicalID || grant.database != database || grant.table != table {
		return nil
	}
	return grant.byName
}
