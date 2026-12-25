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

package moerr

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewRawParseError(t *testing.T) {
	ctx := context.Background()
	rawMsg := `You have an error in your SQL syntax; syntax error at line 1 column 11 near " 1.5e";`

	err := NewRawParseError(ctx, rawMsg)
	require.Equal(t, uint16(ErrParseError), err.ErrorCode())
	require.Equal(t, uint16(ER_PARSE_ERROR), err.MySQLCode())
	require.Equal(t, "42000", err.SqlState())
	require.Equal(t, rawMsg, err.Error())
	require.True(t, IsMoErrCode(err, ErrParseError))

	code, ok := GetMoErrCode(err)
	require.True(t, ok)
	require.Equal(t, uint16(ErrParseError), code)

	prefixed := NewParseError(ctx, rawMsg)
	require.Equal(t, "SQL parser error: "+rawMsg, prefixed.Error())
	require.True(t, IsSameMoErr(err, prefixed))
	require.Same(t, err, ConvertGoError(ctx, err))

	data, marshalErr := err.MarshalBinary()
	require.NoError(t, marshalErr)
	var decoded Error
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.Equal(t, uint16(ErrParseError), decoded.ErrorCode())
	require.Equal(t, uint16(ER_PARSE_ERROR), decoded.MySQLCode())
	require.Equal(t, "42000", decoded.SqlState())
	require.Equal(t, rawMsg, decoded.Error())
}
