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
	"crypto/sha256"
	"encoding/hex"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const defaultMaxDigestLength = 1024

func resolveDigestSettings(proc *process.Process) (sqlMode string, maxDigestLength int) {
	maxDigestLength = defaultMaxDigestLength
	if proc == nil || proc.Base == nil {
		return "", maxDigestLength
	}
	resolvedSqlMode := false
	resolve := proc.GetResolveVariableFunc()
	if resolve != nil {
		if v, err := resolve("sql_mode", true, false); err == nil && v != nil {
			if s, ok := v.(string); ok {
				if s == "" && !proc.Base.IsFrontend {
					if info := proc.GetSessionInfo(); info != nil && info.SqlMode != "" && info.SqlMode != process.EmptySqlModeSentinel {
						s = info.SqlMode
					}
				}
				sqlMode = s
				resolvedSqlMode = true
			}
		}
		v, err := resolve("max_digest_length", true, false)
		if err != nil || v == nil {
			v, err = resolve("max_digest_length", true, true)
		}
		if err == nil && v != nil {
			switch n := v.(type) {
			case int64:
				maxDigestLength = int(n)
			case uint64:
				maxDigestLength = int(n)
			case int32:
				maxDigestLength = int(n)
			case uint32:
				maxDigestLength = int(n)
			case int:
				maxDigestLength = n
			}
		}
	}
	if !resolvedSqlMode {
		if info := proc.GetSessionInfo(); info != nil {
			sqlMode = info.SqlMode
		}
	}
	if sqlMode == process.EmptySqlModeSentinel {
		sqlMode = ""
	}
	return sqlMode, maxDigestLength
}

func evalStatementDigest(
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	discloseParseError bool,
	computeFn func(ctx context.Context, sql string, sqlMode string, maxDigestLength int) (string, bool, error),
) error {
	ctx := context.Background()
	if proc != nil && proc.Ctx != nil {
		ctx = proc.Ctx
	}
	sqlMode, maxDigestLength := resolveDigestSettings(proc)
	isConstInput := ivecs[0].IsConst()

	source := vector.GenerateFunctionStrParameter(ivecs[0])
	rs := vector.MustFunctionResult[types.Varlena](result)
	isJSON := ivecs[0].GetType().Oid == types.T_json

	readInput := func(row uint64) ([]byte, bool, error) {
		if isJSON {
			return getJSONStringConsumerValue(ctx, source, row)
		}
		v, null := source.GetStrValue(row)
		return v, null, nil
	}

	if isConstInput && length > 0 {
		valBytes, isNull, err := readInput(0)
		if err != nil {
			return err
		}
		var out string
		var outNull bool
		if isNull {
			outNull = true
		} else {
			out, outNull, err = computeFn(ctx, string(valBytes), sqlMode, maxDigestLength)
			if err != nil {
				if discloseParseError {
					return moerr.NewParseErrorInDigestFn(ctx, err.Error())
				}
				return moerr.NewUndisclosedParseErrorInDigestFn(ctx)
			}
		}
		outBytes := []byte(out)
		for row := 0; row < length; row++ {
			if err := rs.AppendBytes(outBytes, outNull); err != nil {
				return err
			}
		}
		return nil
	}

	for row := uint64(0); row < uint64(length); row++ {
		valBytes, isNull, err := readInput(row)
		if err != nil {
			return err
		}
		if isNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		out, outNull, err := computeFn(ctx, string(valBytes), sqlMode, maxDigestLength)
		if err != nil {
			return moerr.NewUndisclosedParseErrorInDigestFn(ctx)
		}
		if outNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		if err := rs.AppendBytes([]byte(out), false); err != nil {
			return err
		}
	}
	return nil
}

const statementDigestUndisclosedOverloadOffset = 3

type statementDigestLiteralArgContextKey struct{}

// WithStatementDigestLiteralArg records whether the AST argument to
// STATEMENT_DIGEST(_TEXT) originated from a plain literal rather than a
// variable, parameter, column reference, or expression.
func WithStatementDigestLiteralArg(ctx context.Context, isLiteral bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, statementDigestLiteralArgContextKey{}, isLiteral)
}

// IsStatementDigestLiteralArg reports whether ctx explicitly carries a true
// literal-argument provenance marker from AST function binding.
func IsStatementDigestLiteralArg(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	isLiteral, _ := ctx.Value(statementDigestLiteralArgContextKey{}).(bool)
	return isLiteral
}

// IsStatementDigestUndisclosedOverload reports whether overload is a planner-only
// variant whose input did not originate from a literal and must not disclose
// parser error details.
func IsStatementDigestUndisclosedOverload(overload int32) bool {
	return overload >= statementDigestUndisclosedOverloadOffset
}

// StatementDigestUndisclosedOverload maps a public STATEMENT_DIGEST(_TEXT)
// overload index to its undisclosed-error counterpart.
func StatementDigestUndisclosedOverload(overload int32) int32 {
	if IsStatementDigestUndisclosedOverload(overload) {
		return overload
	}
	return overload + statementDigestUndisclosedOverloadOffset
}

// Hash the same normalized text exposed to SQL, including its truncation marker.
// Raw SQL and parser token numbers are deliberately outside the digest contract.
func computeStatementDigest(ctx context.Context, sql, sqlMode string, maxDigestLength int) (string, bool, error) {
	text, isNull, err := mysql.ComputeStatementDigestText(ctx, sql, sqlMode, maxDigestLength)
	if err != nil || isNull {
		return "", isNull, err
	}
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:]), false, nil
}

func StatementDigest(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return evalStatementDigest(ivecs, result, proc, length, true, computeStatementDigest)
}

func StatementDigestUndisclosed(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return evalStatementDigest(ivecs, result, proc, length, false, computeStatementDigest)
}

func StatementDigestText(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return evalStatementDigest(ivecs, result, proc, length, true, mysql.ComputeStatementDigestText)
}

func StatementDigestTextUndisclosed(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return evalStatementDigest(ivecs, result, proc, length, false, mysql.ComputeStatementDigestText)
}
