// Copyright 2026 Matrix Origin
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
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
)

// An explicit CAST of text to a number turns the error of every row that is not
// a number into a warning. Reporting each of them made such a CAST about 40 times slower.
func TestTextCastErrorIsNotReported(t *testing.T) {
	reported := 0
	old := errutil.GetReportErrorFunc()
	errutil.SetErrorReporter(func(context.Context, error, int) { reported++ })
	defer errutil.SetErrorReporter(old)

	for _, text := range []string{"", "++1", "1 2", "0x"} {
		_, err := parseCastNumericToken(text)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), text)
		require.ErrorContains(t, err, "is invalid numeric string")
	}
	_, _, err := parseUnsignedExplicitCastStringWithWarning("word", 64)
	require.Error(t, err)
	_, _, err = parseSignedExplicitCastStringWithWarning("word", 64)
	require.Error(t, err)
	for _, text := range []string{"word", "12abc", "0xZZ"} {
		_, err = parseDecimal64CastString(text, 18, 2)
		require.Error(t, err)
		_, err = parseDecimal128CastString(text, 38, 2)
		require.Error(t, err)
		_, err = parseDecimal256CastString(text, 76, 2)
		require.Error(t, err)
	}
	require.Zero(t, reported)
}
