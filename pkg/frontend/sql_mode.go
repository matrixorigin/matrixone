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

package frontend

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
)

func sqlModeHasMatrixOneNativeValue(value interface{}) (bool, bool) {
	mode, ok := value.(string)
	if !ok {
		return false, false
	}
	return mysql.HasMatrixOneNativeSQLMode(mode), true
}

func sqlModeHasOnlyFullGroupByValue(value interface{}) (bool, bool) {
	mode, ok := value.(string)
	if !ok {
		return false, false
	}
	return mysql.HasSQLMode(mode, "ONLY_FULL_GROUP_BY"), true
}

func sqlModeHasEnableBoolSumAvgValue(value interface{}) (bool, bool) {
	mode, ok := value.(string)
	if !ok {
		return false, false
	}
	return mysql.HasEnableBoolSumAvgSQLMode(mode), true
}

func sqlModeHasHighNotPrecedenceValue(value interface{}) (bool, bool) {
	mode, ok := value.(string)
	if !ok {
		return false, false
	}
	return mysql.HasSQLMode(mode, "HIGH_NOT_PRECEDENCE"), true
}

func sqlModeParserFlagsValue(value interface{}) (mysql.SQLModeFlags, bool) {
	mode, ok := value.(string)
	if !ok {
		return 0, false
	}
	return mysql.ParseSQLModeFlags(mode), true
}

type preparedSQLModeKey struct{}

// The presence of the override matters even when the stored mode is empty.
func preparedSQLMode(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	mode, ok := ctx.Value(preparedSQLModeKey{}).(string)
	return mode, ok
}

func preparedBindingSQLMode(ctx context.Context, ses FeSession) string {
	if mode, ok := preparedSQLMode(ctx); ok {
		return mode
	}
	return sessionSQLMode(ses)
}
