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

package defines

import (
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// TempTableAliasKey returns an injective map key for a logical temporary
// table identity. The lengths make the encoding unambiguous even when either
// identifier contains dots or other separator-like bytes.
func TempTableAliasKey(dbName, alias string) string {
	return fmt.Sprintf("%d:%s%d:%s", len(dbName), dbName, len(alias), alias)
}

const (
	// TempTableNamePrefix is used to identify session temporary tables.
	TempTableNamePrefix = "__mo_tmp_"
)

// GenTempTableName generates the physical table name for a session-scoped
// temporary table. Hyphens are stripped from the session ID to keep the name
// a valid identifier.
func GenTempTableName(sessionID uuid.UUID, dbName, alias string) string {
	sid := strings.ReplaceAll(sessionID.String(), "-", "")
	return fmt.Sprintf("%s%s_%s_%s", TempTableNamePrefix, sid, dbName, alias)
}

// Keep the session and database prefix used by catalog visibility checks.
// Encode arbitrary service IDs so case folding and underscores are harmless.
// An empty service produces an invalid owner tag, never a legacy name.
const tempTableCNTag = "cn$"

func GenTempTableNameForCN(service string, sessionID uuid.UUID, dbName, alias string) string {
	return GenTempTableName(sessionID, dbName, tempTableCNTag+hex.EncodeToString([]byte(service))+"_"+alias)
}

// ParseTempTableOwner returns an empty CN for pre-upgrade names. Callers must
// check the catalog relation kind first: ordinary tables can use this prefix.
func ParseTempTableOwner(db, name string) (cn string, session uuid.UUID, ok bool) {
	rest, tagged := strings.CutPrefix(name, TempTableNamePrefix)
	id, tail, found := strings.Cut(rest, "_")
	if !tagged || !found || len(id) != 32 || db == "" {
		return "", uuid.Nil, false
	}
	session, err := uuid.Parse(id)
	if err != nil || session == uuid.Nil {
		return "", uuid.Nil, false
	}
	tail, found = strings.CutPrefix(tail, db+"_")
	if !found || tail == "" {
		return "", uuid.Nil, false
	}
	owner, tagged := strings.CutPrefix(tail, tempTableCNTag)
	if !tagged {
		return "", session, true
	}
	encoded, alias, found := strings.Cut(owner, "_")
	if !found || encoded == "" || alias == "" {
		return "", uuid.Nil, false
	}
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		return "", uuid.Nil, false
	}
	return string(raw), session, true
}

// IsTempTableName reports whether the given name belongs to a session temporary
// table.
func IsTempTableName(name string) bool {
	return strings.HasPrefix(name, TempTableNamePrefix)
}
