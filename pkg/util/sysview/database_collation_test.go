// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sysview

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInformationSchemaSchemataDDLReadsDeclaredDefaults(t *testing.T) {
	ddl := InformationSchemaSchemataDDL
	require.Equal(t, informationSchemaSchemataDDL(), ddl, "the DDL must be deterministic for upgrade checks")
	assert.Contains(t, InitInformationSchemaSysTables, ddl)
	assert.True(t, strings.HasPrefix(ddl, "CREATE VIEW information_schema.SCHEMATA AS SELECT "))
	assert.Contains(t, ddl, "lower(dat_createsql)")
	assert.Contains(t, ddl, "FROM mo_catalog.mo_database where account_id = current_account_id() or (account_id = 0 and datname in ('mo_catalog'))")
	// Backslashes would be reinterpreted when the stored view is re-parsed.
	assert.NotContains(t, ddl, `\`)

	for name, cs := range DatabaseCollationCharsets {
		assert.Contains(t, ddl, "when coll = '"+name+"' and (cs is null or cs = '"+cs+"') then '"+name+"'")
		assert.Contains(t, ddl, "when coll = '"+name+"' and (cs is null or cs = '"+cs+"') then '"+cs+"'")
	}
	for cs, name := range DatabaseCharsetDefaultCollations {
		assert.Contains(t, ddl, "when '"+cs+"' then '"+name+"'")
		assert.Contains(t, ddl, "when '"+cs+"' then '"+cs+"'")
	}
	assert.Contains(t, ddl, "end end, 'utf8mb4') as varchar(64)) AS DEFAULT_CHARACTER_SET_NAME")
	assert.Contains(t, ddl, "end end, 'utf8mb4_0900_ai_ci') as varchar(64)) AS DEFAULT_COLLATION_NAME")
}

func TestDatabaseCollationMapsAreAdvertised(t *testing.T) {
	advertised := make(map[string]string, len(SupportedCollationDefinitions))
	for _, def := range SupportedCollationDefinitions {
		advertised[def.Name] = def.Charset
	}
	for name, cs := range DatabaseCollationCharsets {
		require.Equal(t, advertised[name], cs, name)
	}
	for cs, name := range DatabaseCharsetDefaultCollations {
		require.Equal(t, cs, DatabaseCollationCharsets[name], cs)
	}
}
