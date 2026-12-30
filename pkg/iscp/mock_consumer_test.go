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

package iscp

import (
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

type flushErrorSQLExecutor struct {
	err error
}

func (e flushErrorSQLExecutor) Exec(context.Context, string, executor.Options) (executor.Result, error) {
	return executor.Result{}, e.err
}

func (e flushErrorSQLExecutor) ExecTxn(
	context.Context,
	func(executor.TxnExecutor) error,
	executor.Options,
) error {
	return e.err
}

func TestInternalSQLConsumerFlushReturnsError(t *testing.T) {
	expected := errors.New("flush failed")
	consumer := &interalSqlConsumer{
		internalSqlExecutor: flushErrorSQLExecutor{err: expected},
		dataRetriever:       &DataRetrieverImpl{accountID: 7},
		tableInfo:           &plan.TableDef{Name: "source"},
	}

	require.ErrorIs(t, consumer.tryFlushSqlBuf(context.Background(), nil, []byte("insert")), expected)
}

func TestInternalSQLConsumerCompositeDecimal256Delete(t *testing.T) {
	decimalType := types.New(types.T_decimal256, 42, 2)
	value, err := types.ParseDecimal256("123.45", decimalType.Width, decimalType.Scale)
	require.NoError(t, err)
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeDecimal256(value)
	decimal128Type := types.New(types.T_decimal128, 20, 3)
	decimal64Type := types.New(types.T_decimal64, 9, 1)
	value128, err := types.ParseDecimal128("9007199254740992.001", decimal128Type.Width, decimal128Type.Scale)
	require.NoError(t, err)
	packer.EncodeDecimal128(value128)
	packer.EncodeDecimal64(types.Decimal64(42))
	packer.EncodeInt64(7)

	intType := types.T_int64.ToType()
	consumer := interalSqlConsumer{
		pkColNames:         []string{"d", "m", "s", "i"},
		deleteTypes:        []*types.Type{&decimalType, &decimal128Type, &decimal64Type, &intType},
		deleteRow:          []any{packer.Bytes()},
		deleteColSeparator: []byte(" and "),
	}
	require.NoError(t, consumer.getDeleteRowBuf(context.Background()))
	require.Equal(t, "d=CAST('123.45' AS DECIMAL(42,2)) and m=CAST('9007199254740992.001' AS DECIMAL(20,3)) and s=CAST('4.2' AS DECIMAL(9,1)) and i=7", string(consumer.rowBuf))
}
