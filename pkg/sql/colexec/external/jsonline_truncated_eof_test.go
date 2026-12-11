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

package external

import (
	"errors"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// A JSONLINE record that is still incomplete at end of file must fail the
// strict scan instead of being silently dropped (issue #29842).
func TestJSONLineIncompleteRecordAtEOFFails(t *testing.T) {
	for name, content := range map[string]string{
		"complete then truncated":      `{"a":1,"s":"x"}` + "\n" + `{"a":2,"s":"y"`,
		"complete then truncated + nl": `{"a":1,"s":"x"}` + "\n" + `{"a":2,"s":"y"` + "\n",
		"only truncated":               `{"a":2,"s":"y"`,
		"complete then malformed":      `{"a":1,"s":"x"}` + "\n" + `{"a":2,"s":{invalid}}`,
	} {
		t.Run(name, func(t *testing.T) {
			param, proc, bat := errorModeParam(t, tree.JSONLINE, tree.OBJECT, colLine)
			err := readAllText(t, param, proc, bat, content)
			require.ErrorContains(t, err, "incomplete json record")
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
		})
	}

	t.Run("complete records still load", func(t *testing.T) {
		param, proc, bat := errorModeParam(t, tree.JSONLINE, tree.OBJECT, colLine)
		require.NoError(t, readAllText(t, param, proc, bat, `{"a":1,"s":"x"}`+"\n"+`{"a":2,"s":"y"}`))
		require.Equal(t, 2, bat.RowCount())
	})

	t.Run("tolerant scan reports it as a row", func(t *testing.T) {
		param, proc, bat := errorModeParam(t, tree.JSONLINE, tree.OBJECT, numTestCols)
		require.NoError(t, readAllText(t, param, proc, bat, `{"a":1,"s":"x"}`+"\n"+`{"a":2,"s":"y"`))
		require.Equal(t, 2, bat.RowCount())
	})

	t.Run("close precedence", func(t *testing.T) {
		closeErr := errors.New("final close failed")
		for _, tc := range []struct {
			name, shape, tail, rowError string
		}{
			{name: "complete", shape: tree.OBJECT, tail: `{"a":2,"s":"y"}`},
			{name: "pending", shape: tree.OBJECT, tail: `{"a":2,"s":"y"`},
			{name: "missing key", shape: tree.OBJECT, tail: `{"b":2,"s":"y"}`, rowError: "the attr a is not in json"},
			{name: "continued array", shape: tree.ARRAY, tail: "[2,\n3,4]", rowError: "[2,3,4] , wrong number of colunms"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				param, proc, bat := errorModeParam(t, tree.JSONLINE, tc.shape, colLine)
				source := &strictBoundaryTestReader{Reader: strings.NewReader(tc.tail), closeErr: closeErr}
				r := &CsvReader{param: param, reader: source}
				t.Cleanup(func() { _ = r.Close() })
				parser, err := newCSVLoadParser(param.Extern, source)
				require.NoError(t, err)
				r.plh = &ParseLineHandler{csvReader: parser}

				finished, err := r.makeBatchRows(proc, bat)
				require.False(t, finished)
				if tc.rowError != "" {
					require.ErrorContains(t, err, tc.rowError)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
					require.Zero(t, source.closes)
				} else {
					require.ErrorIs(t, err, closeErr)
					require.Equal(t, 1, source.closes)
				}
				require.Empty(t, r.pending.data)
			})
		}
	})
}
