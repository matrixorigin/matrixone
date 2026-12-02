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

package logutil

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

func TestDoIfEnabled(t *testing.T) {
	for _, c := range []struct {
		level zapcore.Level
		do    func(func())
	}{
		{zapcore.InfoLevel, DoIfInfoEnabled},
		{zapcore.DebugLevel, DoIfDebugEnabled},
	} {
		called := false
		c.do(func() { called = true })
		require.Equal(t, GetSkip1Logger().Core().Enabled(c.level), called)
	}
}
