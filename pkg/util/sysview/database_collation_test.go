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

	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/regexp"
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

// schemataViewDefaults evaluates the view's patterns in the order the view
// applies them, with the engine and line mode used by regexp_replace and
// regexp_substr, and then applies the CASE mapping.
func schemataViewDefaults(t *testing.T, createSQL string) (string, string) {
	t.Helper()
	compile := func(pattern string) *regexp.Regexp {
		re, err := regexp.CompileWithLineMode(pattern, regexp.UnixLines)
		require.NoError(t, err, pattern)
		return re
	}
	opts := compile(schemataCommentPattern).ReplaceAllString(strings.ToLower(createSQL)+" ", schemataCommentReplacement)
	opts = compile(schemataNamePattern).ReplaceAllString(opts, " ")
	last := func(pattern string) (string, bool) {
		prefix := compile(pattern).FindStringIndex(opts)
		if prefix == nil {
			return "", false
		}
		value := compile(schemataTrailingNamePattern).FindString(opts[:prefix[1]])
		return compile(schemataUnquotePattern).ReplaceAllString(value, "$1"), true
	}
	coll, hasColl := last(schemataLastCollatePattern)
	cs, hasCS := last(schemataLastCharsetPattern)
	coll = strings.Replace(coll, "utf8mb3_", "utf8_", 1)
	if cs == "utf8mb3" {
		cs = "utf8"
	}
	if hasColl {
		if collCS, ok := DatabaseCollationCharsets[coll]; ok && (!hasCS || cs == collCS) {
			return collCS, coll
		}
	} else if name, ok := DatabaseCharsetDefaultCollations[cs]; ok && hasCS {
		return cs, name
	}
	return schemataFallbackCharset, schemataFallbackCollation
}

func TestSchemataDefaultsFollowDeclaredOptions(t *testing.T) {
	for _, tc := range []struct {
		sql, cs, coll string
	}{
		{"create database d", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d collate = 'UTF8MB4_BIN'", "utf8mb4", "utf8mb4_bin"},
		{"create database d default charset = utf8", "utf8", "utf8_general_ci"},
		{"create database d collate utf8mb3_bin", "utf8", "utf8_bin"},
		{"create database d charset utf8 collate utf8mb4_bin", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database `collate` charset utf8mb4", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d collate 'utf8mb4_bin-extra'", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d collate ' utf8mb4_bin '", "utf8mb4", "utf8mb4_bin"},
		{"create database d charset ' utf8 '", "utf8", "utf8_general_ci"},
		{"create database d charset binary charset 'utf8-extra'", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d collate utf8mb4_bin collate 'utf8_bin-extra'", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d collate utf8mb4_bin collate '  '", "utf8mb4", "utf8mb4_bin"},
		{"create database d charset `utf8$extra`", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d charset utf8$extra$", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d charset utf8$extra", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d collate 'x collate utf8_bin'", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d char set utf8", "utf8", "utf8_general_ci"},
		{"create database d char set utf8 collate utf8mb4_bin", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d default char set = _utf8mb4'utf8'", "utf8", "utf8_general_ci"},
		{"create database d collate _utf8mb4'utf8mb4_bin'", "utf8mb4", "utf8mb4_bin"},
		{"create database d collate _utf8mb4 ' utf8mb4_bin '", "utf8mb4", "utf8mb4_bin"},
		{"create database d collate utf8mb4_bin collate _utf8mb4'utf8_bin-extra'", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d collate utf8mb4_bin collate _utf8mb4' '", "utf8mb4", "utf8mb4_bin"},
		{"create database d collate $$utf8mb4_bin$$", "utf8mb4", "utf8mb4_bin"},
		{"create database d collate $tag$ utf8mb4_bin $tag$", "utf8mb4", "utf8mb4_bin"},
		{"create database d charset $$utf8$$", "utf8", "utf8_general_ci"},
		{"create database d collate utf8mb4_bin collate $$  $$", "utf8mb4", "utf8mb4_bin"},
		{"create database d collate $$utf8mb4_bin-extra$$", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d collate $$utf8mb4_bin # comment$$", "utf8mb4", "utf8mb4_0900_ai_ci"},
		// Executable comments are SQL text.
		{"create database d /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci */", "utf8mb4", "utf8mb4_unicode_ci"},
		{"CREATE DATABASE /*!32312 IF NOT EXISTS*/ `d` /*!40100 DEFAULT CHARACTER SET utf8 */", "utf8", "utf8_general_ci"},
		{"create database d /*! collate utf8mb4_bin */", "utf8mb4", "utf8mb4_bin"},
		// Ordinary comments are not, whatever they contain.
		{"create database d /* COLLATE utf8mb4_bin */ COLLATE utf8mb4_unicode_ci", "utf8mb4", "utf8mb4_unicode_ci"},
		{"create database d /* COLLATE utf8mb4_bin */", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d /* charset binary */ charset utf8", "utf8", "utf8_general_ci"},
		{"create database d /* a /*! collate utf8mb4_bin */ charset utf8", "utf8", "utf8_general_ci"},
		{"create database d collate/* x */utf8mb4_bin", "utf8mb4", "utf8mb4_bin"},
		{"create database d # collate utf8mb4_bin\ncharset utf8", "utf8", "utf8_general_ci"},
		{"create database d -- collate utf8mb4_bin\ncharset utf8", "utf8", "utf8_general_ci"},
		{"create database d --\ncollate utf8mb4_bin", "utf8mb4", "utf8mb4_bin"},
		{"create database d charset utf8 -- collate utf8mb4_bin", "utf8", "utf8_general_ci"},
		{"create database d // collate utf8mb4_bin\ncharacter set utf8mb4", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d charset utf8 // collate utf8mb4_bin", "utf8", "utf8_general_ci"},
		{"create database `a//b` collate utf8mb4_bin", "utf8mb4", "utf8mb4_bin"},
		// Comments inside an executable comment are comments too.
		{"create database d /*!40100 # collate utf8mb4_bin\n charset utf8 */", "utf8", "utf8_general_ci"},
		{"create database d /*!40100 -- collate utf8mb4_bin\n charset utf8 */", "utf8", "utf8_general_ci"},
		{"create database d /*!40100 // collate utf8mb4_bin\n charset utf8 */", "utf8", "utf8_general_ci"},
		{"create database d /*!40100 charset utf8 # collate utf8mb4_bin\n*/", "utf8", "utf8_general_ci"},
		{"create database d /*!40100 # x */ collate utf8mb4_bin\n charset utf8", "utf8", "utf8_general_ci"},
		{"create database d /*!40100 /* collate utf8mb4_bin */ charset utf8mb4 */", "utf8mb4", "utf8mb4_0900_ai_ci"},
		{"create database d /*!40100 /* charset utf8 */ collate utf8mb4_bin */", "utf8mb4", "utf8mb4_bin"},
		{"create database d /*!40100 /* x */ charset utf8 */", "utf8", "utf8_general_ci"},
		{"create database d /*!40100 encryption 'n#' collate utf8mb4_bin */", "utf8mb4", "utf8mb4_bin"},
		// Comment markers inside a quoted name are part of the name.
		{"create database `a/*b` collate utf8mb4_bin /* c*/", "utf8mb4", "utf8mb4_bin"},
		{"create database `a#b` collate utf8mb4_bin", "utf8mb4", "utf8mb4_bin"},
		// A later option overrides an earlier one, as in SHOW CREATE DATABASE.
		{"create database d collate utf8mb4_bin collate utf8mb4_unicode_ci", "utf8mb4", "utf8mb4_unicode_ci"},
		{"create database d charset binary charset utf8", "utf8", "utf8_general_ci"},
	} {
		cs, coll := schemataViewDefaults(t, tc.sql)
		assert.Equal(t, []string{tc.cs, tc.coll}, []string{cs, coll}, tc.sql)
	}
}
