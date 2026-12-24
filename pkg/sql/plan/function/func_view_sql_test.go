// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestViewSQLWithoutComments(t *testing.T) {
	const body = `SELECT 'a\'`
	const noEscape = `{"sql_mode":"NO_BACKSLASH_ESCAPES"}`
	require.Equal(t, body, viewSQLWithoutComments(body+" -- WITH LOCAL CHECK OPTION", []byte(noEscape)))
	require.Equal(t, body+" WITH LOCAL CHECK OPTION", viewSQLWithoutComments(body+" WITH/*policy*/LOCAL CHECK OPTION", []byte(noEscape)))
	for _, def := range []string{"", "{}", `{"sql_mode":""}`} {
		const quoted = `SELECT 'a\'//still quoted'`
		require.Equal(t, quoted, viewSQLWithoutComments(quoted+" // WITH CHECK OPTION", []byte(def)))
	}
}
