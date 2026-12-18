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

package tree

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func TestIndexOptionReplayFormatting(t *testing.T) {
	const comment = "it's two words C:\\new\\"
	option := &IndexOption{Comment: comment}
	index := &Index{Name: "ix space", IndexOption: option}
	require.Equal(t, "index ix space  comment "+comment+" ", String(index, dialect.MYSQL))
	require.Equal(t, "index `ix space`  comment 'it''s two words C:\\\\new\\\\' ",
		StringWithOpts(index, dialect.MYSQL, WithQuoteIdentifier(), WithSingleQuoteString()))
	require.Equal(t, "index `ix space`  comment 'it''s two words C:\\new\\' ",
		StringWithOpts(index, dialect.MYSQL, WithQuoteIdentifier(), WithSingleQuoteString(), WithNoBackslashEscape()))
}

func TestForeignKeyReplayFormatting(t *testing.T) {
	fk := &ForeignKey{ConstraintSymbol: "fk two words", Name: "ix `quoted`", Empty: true}
	require.Equal(t, "constraint `fk two words` foreign key `ix ``quoted```",
		StringWithOpts(fk, dialect.MYSQL, WithQuoteIdentifier()))
}
