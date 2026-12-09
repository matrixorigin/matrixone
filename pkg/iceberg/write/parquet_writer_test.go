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

package write

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/testutil/parquettest"
)

func TestParquetDataWriterWritesFieldIDsMetricsAndPartition(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(3)
	idVec := vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixed[int32](idVec, 1, false, mp))
	require.NoError(t, vector.AppendFixed[int32](idVec, 2, false, mp))
	bat.Vecs[0] = idVec
	nameVec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(nameVec, []byte("alice"), false, mp))
	require.NoError(t, vector.AppendBytes(nameVec, []byte("bob"), true, mp))
	bat.Vecs[1] = nameVec
	dateVec := vector.NewVec(types.T_date.ToType(), mp)
	require.NoError(t, vector.AppendFixed[types.Date](dateVec, types.DateFromCalendar(2026, 6, 10), false, mp))
	require.NoError(t, vector.AppendFixed[types.Date](dateVec, types.DateFromCalendar(2026, 6, 20), false, mp))
	bat.Vecs[2] = dateVec
	bat.SetRowCount(2)
	defer bat.Clean(mp)

	schema := api.Schema{SchemaID: 3, Fields: []api.SchemaField{
		{ID: 1, Name: "id", Required: true, Type: api.IcebergType{Kind: api.TypeInt}},
		{ID: 2, Name: "name", Type: api.IcebergType{Kind: api.TypeString}},
		{ID: 3, Name: "created_at", Type: api.IcebergType{Kind: api.TypeDate}},
	}}
	spec := api.PartitionSpec{SpecID: 7, Fields: []api.PartitionField{{
		SourceID:  3,
		FieldID:   1000,
		Name:      "created_month",
		Transform: "month",
	}}}
	var buf bytes.Buffer
	writer, err := NewParquetDataWriter(ctx, DataWriterConfig{
		Schema:        schema,
		PartitionSpec: spec,
		FilePath:      "s3://warehouse/sales/orders/data/created_month=677/part-1.parquet",
	}, &buf)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"id", "name", "created_at"}, bat))
	dataFile, err := writer.Close(ctx)
	require.NoError(t, err)

	file, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	parquettest.RequireNoDataPageStatistics(t, buf.Bytes(), file)
	require.Equal(t, 1, file.Root().Column("id").ID())
	require.Equal(t, 2, file.Root().Column("name").ID())
	require.Equal(t, 3, file.Root().Column("created_at").ID())
	requireParquetColumnDictionaryEncoded(t, file, "name")
	type row struct {
		ID        int32   `parquet:"id"`
		Name      *string `parquet:"name,optional"`
		CreatedAt int32   `parquet:"created_at,date"`
	}
	rows, err := parquet.Read[row](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	alice := "alice"
	require.Equal(t, []row{
		{1, &alice, int32(time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC).Unix() / 86400)},
		{2, nil, int32(time.Date(2026, 6, 20, 0, 0, 0, 0, time.UTC).Unix() / 86400)},
	}, rows)
	require.Equal(t, int64(2), dataFile.RecordCount)
	require.Equal(t, int64(buf.Len()), dataFile.FileSizeInBytes)
	require.Equal(t, int64(2), dataFile.ValueCounts[1])
	require.Equal(t, int64(1), dataFile.NullValueCounts[2])
	require.Equal(t, int64(0), dataFile.NullValueCounts[1])
	require.Equal(t, int32((2026-1970)*12+5), dataFile.Partition["created_month"])
	require.Equal(t, "created_month=677", writer.PartitionPath())
	require.Equal(t, "parquet", dataFile.FileFormat)
	require.NotEmpty(t, dataFile.FilePathHash)
	require.False(t, strings.Contains(dataFile.FilePathRedacted, "warehouse"))
	require.Equal(t, int32(1), int32(binary.LittleEndian.Uint32(dataFile.LowerBounds[1])))
	require.Equal(t, int32(2), int32(binary.LittleEndian.Uint32(dataFile.UpperBounds[1])))
	require.Equal(t, []byte("alice"), dataFile.LowerBounds[2])
	require.Equal(t, []byte("alice"), dataFile.UpperBounds[2])
}

func TestParquetDataWriterWritesNullPartitionValue(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	idVec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed[int64](idVec, 1, false, mp))
	bat.Vecs[0] = idVec
	regionVec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(regionVec, nil, true, mp))
	bat.Vecs[1] = regionVec
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	var buf bytes.Buffer
	writer, err := NewParquetDataWriter(ctx, DataWriterConfig{
		Schema: api.Schema{SchemaID: 3, Fields: []api.SchemaField{
			{ID: 1, Name: "id", Required: true, Type: api.IcebergType{Kind: api.TypeLong}},
			{ID: 2, Name: "region", Type: api.IcebergType{Kind: api.TypeString}},
		}},
		PartitionSpec: api.PartitionSpec{SpecID: 7, Fields: []api.PartitionField{{
			SourceID: 2,
			FieldID:  1000,
			Name:     "region",
		}}},
		FilePath: "s3://warehouse/accounts/data/region=null/part-1.parquet",
	}, &buf)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"id", "region"}, bat))
	dataFile, err := writer.Close(ctx)
	require.NoError(t, err)

	require.Contains(t, dataFile.Partition, "region")
	require.Nil(t, dataFile.Partition["region"])
	require.Equal(t, "region=null", writer.PartitionPath())
	require.Equal(t, int64(1), dataFile.NullValueCounts[2])
}

func TestParquetDataWriterFillsMissingNullableColumnWithNull(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	idVec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed[int64](idVec, 1, false, mp))
	bat.Vecs[0] = idVec
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	var buf bytes.Buffer
	writer, err := NewParquetDataWriter(ctx, DataWriterConfig{
		Schema: api.Schema{SchemaID: 3, Fields: []api.SchemaField{
			{ID: 1, Name: "id", Required: true, Type: api.IcebergType{Kind: api.TypeLong}},
			{ID: 2, Name: "region", Type: api.IcebergType{Kind: api.TypeString}},
		}},
		PartitionSpec: api.PartitionSpec{SpecID: 7, Fields: []api.PartitionField{{
			SourceID: 2,
			FieldID:  1000,
			Name:     "region",
		}}},
		FilePath: "s3://warehouse/accounts/data/region=null/part-1.parquet",
	}, &buf)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"id"}, bat))
	dataFile, err := writer.Close(ctx)
	require.NoError(t, err)

	require.Contains(t, dataFile.Partition, "region")
	require.Nil(t, dataFile.Partition["region"])
	require.Equal(t, "region=null", writer.PartitionPath())
	require.Equal(t, int64(1), dataFile.NullValueCounts[2])
	require.Equal(t, int64(1), dataFile.ValueCounts[2])
}

func TestParquetDataWriterRejectsMissingRequiredColumn(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	idVec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed[int64](idVec, 1, false, mp))
	bat.Vecs[0] = idVec
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	var buf bytes.Buffer
	writer, err := NewParquetDataWriter(ctx, DataWriterConfig{
		Schema: api.Schema{SchemaID: 3, Fields: []api.SchemaField{
			{ID: 1, Name: "id", Required: true, Type: api.IcebergType{Kind: api.TypeLong}},
			{ID: 2, Name: "region", Required: true, Type: api.IcebergType{Kind: api.TypeString}},
		}},
		PartitionSpec: api.PartitionSpec{SpecID: 7},
		FilePath:      "s3://warehouse/accounts/data/part-1.parquet",
	}, &buf)
	require.NoError(t, err)
	err = writer.WriteBatch(ctx, []string{"id"}, bat)
	require.Error(t, err)
	require.Contains(t, err.Error(), "required column is missing")
}

func TestParquetDataWriterRejectsMultiplePartitionsInOneFile(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	dateVec := vector.NewVec(types.T_date.ToType(), mp)
	require.NoError(t, vector.AppendFixed[types.Date](dateVec, types.DateFromCalendar(2026, 6, 20), false, mp))
	require.NoError(t, vector.AppendFixed[types.Date](dateVec, types.DateFromCalendar(2026, 7, 1), false, mp))
	bat.Vecs[0] = dateVec
	bat.SetRowCount(2)
	defer bat.Clean(mp)

	var buf bytes.Buffer
	writer, err := NewParquetDataWriter(ctx, DataWriterConfig{
		Schema: api.Schema{Fields: []api.SchemaField{{
			ID: 1, Name: "created_at", Type: api.IcebergType{Kind: api.TypeDate},
		}}},
		PartitionSpec: api.PartitionSpec{SpecID: 7, Fields: []api.PartitionField{{
			SourceID: 1, Name: "created_month", Transform: "month",
		}}},
		FilePath: "s3://warehouse/sales/orders/data/part-1.parquet",
	}, &buf)
	require.NoError(t, err)
	err = writer.WriteBatch(ctx, []string{"created_at"}, bat)
	require.Error(t, err)
	require.Contains(t, err.Error(), "multiple partition tuples")
}

func TestParquetDataWriterWritesTimestampBounds(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	datetimeVec := vector.NewVec(types.T_datetime.ToType(), mp)
	dt1 := types.DatetimeFromClock(2026, 6, 10, 1, 2, 3, 123456)
	dt2 := types.DatetimeFromClock(2026, 6, 10, 2, 3, 4, 654321)
	require.NoError(t, vector.AppendFixed[types.Datetime](datetimeVec, dt2, false, mp))
	require.NoError(t, vector.AppendFixed[types.Datetime](datetimeVec, dt1, false, mp))
	bat.Vecs[0] = datetimeVec
	timestampVec := vector.NewVec(types.T_timestamp.ToType(), mp)
	ts1, err := types.ParseTimestamp(time.UTC, "2026-06-10 01:02:03.123456", 6)
	require.NoError(t, err)
	ts2, err := types.ParseTimestamp(time.UTC, "2026-06-10 02:03:04.654321", 6)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed[types.Timestamp](timestampVec, ts2, false, mp))
	require.NoError(t, vector.AppendFixed[types.Timestamp](timestampVec, ts1, false, mp))
	bat.Vecs[1] = timestampVec
	bat.SetRowCount(2)
	defer bat.Clean(mp)

	var buf bytes.Buffer
	writer, err := NewParquetDataWriter(ctx, DataWriterConfig{
		Schema: api.Schema{SchemaID: 3, Fields: []api.SchemaField{
			{ID: 10, Name: "event_time", Required: true, Type: api.IcebergType{Kind: api.TypeTimestamp}},
			{ID: 11, Name: "event_instant", Required: true, Type: api.IcebergType{Kind: api.TypeTimestampTZ}},
		}},
		PartitionSpec: api.PartitionSpec{SpecID: 7},
		FilePath:      "s3://warehouse/sales/events/data/part-1.parquet",
	}, &buf)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"event_time", "event_instant"}, bat))
	dataFile, err := writer.Close(ctx)
	require.NoError(t, err)

	file, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	require.Equal(t, 10, file.Root().Column("event_time").ID())
	require.Equal(t, 11, file.Root().Column("event_instant").ID())
	epoch := types.DatetimeFromClock(1970, 1, 1, 0, 0, 0, 0)
	require.Equal(t, int64(dt1-epoch), int64(binary.LittleEndian.Uint64(dataFile.LowerBounds[10])))
	require.Equal(t, int64(dt2-epoch), int64(binary.LittleEndian.Uint64(dataFile.UpperBounds[10])))
	require.Equal(t, int64(ts1)-int64(epoch), int64(binary.LittleEndian.Uint64(dataFile.LowerBounds[11])))
	require.Equal(t, int64(ts2)-int64(epoch), int64(binary.LittleEndian.Uint64(dataFile.UpperBounds[11])))
}

func TestParquetDataWriterWritesDecimalAndMOTimestamp(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	fareVec := vector.NewVec(types.New(types.T_decimal64, 12, 2), mp)
	lowFare, err := types.ParseDecimal64("-5.67", 12, 2)
	require.NoError(t, err)
	highFare, err := types.ParseDecimal64("12.34", 12, 2)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed[types.Decimal64](fareVec, highFare, false, mp))
	require.NoError(t, vector.AppendFixed[types.Decimal64](fareVec, lowFare, false, mp))
	bat.Vecs[0] = fareVec
	pickupVec := vector.NewVec(types.T_timestamp.ToType(), mp)
	ts1, err := types.ParseTimestamp(time.UTC, "2024-01-15 00:00:00.123456", 6)
	require.NoError(t, err)
	ts2, err := types.ParseTimestamp(time.UTC, "2024-01-15 01:02:03.654321", 6)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed[types.Timestamp](pickupVec, ts2, false, mp))
	require.NoError(t, vector.AppendFixed[types.Timestamp](pickupVec, ts1, false, mp))
	bat.Vecs[1] = pickupVec
	bat.SetRowCount(2)
	defer bat.Clean(mp)

	var buf bytes.Buffer
	writer, err := NewParquetDataWriter(ctx, DataWriterConfig{
		Schema: api.Schema{SchemaID: 3, Fields: []api.SchemaField{
			{ID: 20, Name: "fare_amount", Type: api.IcebergType{Kind: api.TypeDecimal, Precision: 12, Scale: 2}},
			{ID: 21, Name: "pickup_time", Type: api.IcebergType{Kind: api.TypeTimestamp}},
		}},
		PartitionSpec: api.PartitionSpec{SpecID: 7},
		FilePath:      "s3://warehouse/tlc/export/data/part-1.parquet",
		TimeZone:      time.UTC,
	}, &buf)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"fare_amount", "pickup_time"}, bat))
	dataFile, err := writer.Close(ctx)
	require.NoError(t, err)

	file, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	require.Equal(t, 20, file.Root().Column("fare_amount").ID())
	require.Equal(t, 21, file.Root().Column("pickup_time").ID())
	require.Equal(t, int64(2), dataFile.RecordCount)
	require.Equal(t, decimalInt64BoundBytes(-567), dataFile.LowerBounds[20])
	require.Equal(t, decimalInt64BoundBytes(1234), dataFile.UpperBounds[20])
	epoch := types.DatetimeFromClock(1970, 1, 1, 0, 0, 0, 0)
	require.Equal(t, int64(ts1.ToDatetime(time.UTC)-epoch), int64(binary.LittleEndian.Uint64(dataFile.LowerBounds[21])))
	require.Equal(t, int64(ts2.ToDatetime(time.UTC)-epoch), int64(binary.LittleEndian.Uint64(dataFile.UpperBounds[21])))
}

func TestParquetWriterPrimitiveConversionsAndBounds(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	loc := time.FixedZone("KSA", 3*3600)

	boolVec := vector.NewVec(types.T_bool.ToType(), mp)
	defer boolVec.Free(mp)
	require.NoError(t, vector.AppendFixed(boolVec, true, false, mp))
	got, isNull, err := vectorValue(ctx, boolVec, 0, api.IcebergType{Kind: api.TypeBoolean}, loc)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, true, got)

	int8Vec := vector.NewVec(types.T_int8.ToType(), mp)
	defer int8Vec.Free(mp)
	require.NoError(t, vector.AppendFixed(int8Vec, int8(-8), false, mp))
	got, _, err = vectorValue(ctx, int8Vec, 0, api.IcebergType{Kind: api.TypeInt}, loc)
	require.NoError(t, err)
	require.Equal(t, int32(-8), got)
	got, _, err = vectorValue(ctx, int8Vec, 0, api.IcebergType{Kind: api.TypeLong}, loc)
	require.NoError(t, err)
	require.Equal(t, int64(-8), got)

	int16Vec := vector.NewVec(types.T_int16.ToType(), mp)
	defer int16Vec.Free(mp)
	require.NoError(t, vector.AppendFixed(int16Vec, int16(-16), false, mp))
	got, _, err = vectorValue(ctx, int16Vec, 0, api.IcebergType{Kind: api.TypeInt}, loc)
	require.NoError(t, err)
	require.Equal(t, int32(-16), got)
	got, _, err = vectorValue(ctx, int16Vec, 0, api.IcebergType{Kind: api.TypeLong}, loc)
	require.NoError(t, err)
	require.Equal(t, int64(-16), got)

	int32Vec := vector.NewVec(types.T_int32.ToType(), mp)
	defer int32Vec.Free(mp)
	require.NoError(t, vector.AppendFixed(int32Vec, int32(32), false, mp))
	got, _, err = vectorValue(ctx, int32Vec, 0, api.IcebergType{Kind: api.TypeLong}, loc)
	require.NoError(t, err)
	require.Equal(t, int64(32), got)

	floatVec := vector.NewVec(types.T_float32.ToType(), mp)
	defer floatVec.Free(mp)
	require.NoError(t, vector.AppendFixed(floatVec, float32(1.25), false, mp))
	got, _, err = vectorValue(ctx, floatVec, 0, api.IcebergType{Kind: api.TypeFloat}, loc)
	require.NoError(t, err)
	require.Equal(t, float32(1.25), got)

	doubleVec := vector.NewVec(types.T_float64.ToType(), mp)
	defer doubleVec.Free(mp)
	require.NoError(t, vector.AppendFixed(doubleVec, float64(2.5), false, mp))
	got, _, err = vectorValue(ctx, doubleVec, 0, api.IcebergType{Kind: api.TypeDouble}, loc)
	require.NoError(t, err)
	require.Equal(t, float64(2.5), got)

	textVec := vector.NewVec(types.T_text.ToType(), mp)
	defer textVec.Free(mp)
	require.NoError(t, vector.AppendBytes(textVec, []byte("ksa"), false, mp))
	got, _, err = vectorValue(ctx, textVec, 0, api.IcebergType{Kind: api.TypeString}, loc)
	require.NoError(t, err)
	require.Equal(t, "ksa", got)

	nullVec := vector.NewVec(types.T_int32.ToType(), mp)
	defer nullVec.Free(mp)
	require.NoError(t, vector.AppendFixed(nullVec, int32(0), true, mp))
	got, isNull, err = vectorValue(ctx, nullVec, 0, api.IcebergType{Kind: api.TypeInt}, loc)
	require.NoError(t, err)
	require.True(t, isNull)
	require.Nil(t, got)

	_, _, err = vectorValue(ctx, boolVec, 0, api.IcebergType{Kind: api.TypeInt}, loc)
	require.Error(t, err)
	require.Contains(t, err.Error(), "type mismatch")
	_, _, err = vectorValue(ctx, nil, 0, api.IcebergType{Kind: api.TypeInt}, loc)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil vector")

	boolBound, cmp, err := encodeBound(ctx, api.IcebergType{Kind: api.TypeBoolean}, true)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, boolBound)
	require.Equal(t, true, cmp)
	floatBound, cmp, err := encodeBound(ctx, api.IcebergType{Kind: api.TypeFloat}, float32(1.5))
	require.NoError(t, err)
	require.Equal(t, float64(1.5), cmp)
	require.Equal(t, float32(1.5), math.Float32frombits(binary.LittleEndian.Uint32(floatBound)))
	_, _, err = encodeBound(ctx, api.IcebergType{Kind: api.TypeBinary}, []byte("x"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "ICEBERG_UNSUPPORTED_FEATURE")

	require.Equal(t, true, DecodeMetricValue(api.IcebergType{Kind: api.TypeBoolean}, []byte{1}))
	require.Equal(t, int64(-7), DecodeMetricValue(api.IcebergType{Kind: api.TypeDecimal}, decimalInt64BoundBytes(-7)))
	require.Equal(t, float64(1.5), DecodeMetricValue(api.IcebergType{Kind: api.TypeFloat}, floatBound))
	require.Equal(t, "abc", DecodeMetricValue(api.IcebergType{Kind: api.TypeString}, []byte("abc")))
	require.Nil(t, DecodeMetricValue(api.IcebergType{Kind: api.TypeBinary}, []byte{1}))
	require.Equal(t, -1, CompareMetricValues(false, true))
	require.Equal(t, 1, CompareMetricValues(int64(2), int64(1)))
	require.Equal(t, -1, CompareMetricValues(float64(1), float64(2)))
	require.Equal(t, 1, CompareMetricValues("b", "a"))
	require.Equal(t, 0, CompareMetricValues(struct{}{}, struct{}{}))

	require.True(t, IsMetricNaN(float32(math.NaN())))
	require.True(t, IsMetricNaN(math.NaN()))
	require.False(t, IsMetricNaN("nan"))
	require.Equal(t, int64(1), estimatedValueSize(nil))
	require.Equal(t, int64(4), estimatedValueSize(int32(1)))
	require.Equal(t, int64(8), estimatedValueSize(int64(1)))
	require.Equal(t, int64(3), estimatedValueSize("ksa"))
	require.Equal(t, int64(3), estimatedValueSize(struct{ A int }{A: 7}))
}

func TestParquetWriterPartitionTransformsAndFormatting(t *testing.T) {
	ctx := context.Background()
	dateValue := int32(types.DateFromCalendar(2026, 7, 6) - types.DateFromCalendar(1970, 1, 1))
	year, err := transformPartitionValue(ctx, api.IcebergType{Kind: api.TypeDate}, "year", dateValue)
	require.NoError(t, err)
	require.Equal(t, int32(56), year)
	month, err := transformPartitionValue(ctx, api.IcebergType{Kind: api.TypeDate}, "month", dateValue)
	require.NoError(t, err)
	require.Equal(t, int32(678), month)
	day, err := transformPartitionValue(ctx, api.IcebergType{Kind: api.TypeDate}, "day", dateValue)
	require.NoError(t, err)
	require.Equal(t, dateValue, day)
	hour, err := transformPartitionValue(ctx, api.IcebergType{Kind: api.TypeTimestamp}, "hour", time.Date(2026, 7, 6, 9, 0, 0, 0, time.UTC).UnixMicro())
	require.NoError(t, err)
	require.Equal(t, int32(time.Date(2026, 7, 6, 9, 0, 0, 0, time.UTC).Unix()/3600), hour)
	preEpochDay, err := transformTemporal(ctx, "day", time.Unix(-1, 0).UTC())
	require.NoError(t, err)
	require.Equal(t, int32(-1), preEpochDay)
	preEpochHour, err := transformTemporal(ctx, "hour", time.Unix(-1, 0).UTC())
	require.NoError(t, err)
	require.Equal(t, int32(-1), preEpochHour)
	identity, err := transformPartitionValue(ctx, api.IcebergType{Kind: api.TypeString}, "identity", "ksa")
	require.NoError(t, err)
	require.Equal(t, "ksa", identity)
	nilValue, err := transformPartitionValue(ctx, api.IcebergType{Kind: api.TypeString}, "identity", nil)
	require.NoError(t, err)
	require.Nil(t, nilValue)
	_, err = transformPartitionValue(ctx, api.IcebergType{Kind: api.TypeString}, "bucket", "ksa")
	require.Error(t, err)
	_, err = transformTemporal(ctx, "bucket", time.Unix(0, 0))
	require.Error(t, err)

	require.Equal(t, "null", partitionValueString(nil))
	require.Equal(t, "7", partitionValueString(int(7)))
	require.Equal(t, "true", partitionValueString(true))
	require.Equal(t, "ksa", partitionValueString("ksa"))
	require.Equal(t, "{7}", partitionValueString(struct{ N int }{N: 7}))
	spec := api.PartitionSpec{Fields: []api.PartitionField{
		{Name: "region"},
		{Name: "bucket"},
	}}
	require.NotEmpty(t, partitionKey(map[string]any{"region": "ksa", "bucket": int32(7)}, spec))
	require.Equal(t, "", partitionKey(nil, api.PartitionSpec{}))
	require.NotEqual(t,
		partitionKey(map[string]any{"region": nil, "bucket": int32(7)}, spec),
		partitionKey(map[string]any{"region": "null", "bucket": int32(7)}, spec),
	)
	require.NotEqual(t,
		partitionKey(map[string]any{"region": "x/bucket=y", "bucket": "z"}, spec),
		partitionKey(map[string]any{"region": "x", "bucket": "y/bucket=z"}, spec),
	)
}

func TestSchemaFieldLookupPreservesCaseSensitiveColumns(t *testing.T) {
	lookup, err := newSchemaFieldLookup([]api.SchemaField{
		{ID: 1, Name: "ID", Type: api.IcebergType{Kind: api.TypeLong}},
		{ID: 2, Name: "id", Type: api.IcebergType{Kind: api.TypeLong}},
		{ID: 3, Name: "Region", Type: api.IcebergType{Kind: api.TypeString}},
	})
	require.NoError(t, err)
	upper, err := lookup.field("ID")
	require.NoError(t, err)
	require.Equal(t, 1, upper.ID)
	lower, err := lookup.field("id")
	require.NoError(t, err)
	require.Equal(t, 2, lower.ID)
	region, err := lookup.field("region")
	require.NoError(t, err)
	require.Equal(t, 3, region.ID)
	_, err = lookup.field("Id")
	require.Error(t, err)
	require.Contains(t, err.Error(), "ambiguous")
}

func TestFanoutParquetDataWriterSplitsByPartitionAndTargetSize(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	idVec := vector.NewVec(types.T_int32.ToType(), mp)
	dateVec := vector.NewVec(types.T_date.ToType(), mp)
	for i, date := range []types.Date{
		types.DateFromCalendar(2026, 6, 20),
		types.DateFromCalendar(2026, 6, 21),
		types.DateFromCalendar(2026, 7, 1),
		types.DateFromCalendar(2026, 7, 2),
	} {
		require.NoError(t, vector.AppendFixed[int32](idVec, int32(i+1), false, mp))
		require.NoError(t, vector.AppendFixed[types.Date](dateVec, date, false, mp))
	}
	bat.Vecs[0] = idVec
	bat.Vecs[1] = dateVec
	bat.SetRowCount(4)
	defer bat.Clean(mp)

	factory := &memoryDataFileFactory{objects: make(map[string]*bytes.Buffer)}
	writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
		Schema: api.Schema{Fields: []api.SchemaField{
			{ID: 1, Name: "id", Required: true, Type: api.IcebergType{Kind: api.TypeInt}},
			{ID: 2, Name: "created_at", Type: api.IcebergType{Kind: api.TypeDate}},
		}},
		PartitionSpec: api.PartitionSpec{SpecID: 7, Fields: []api.PartitionField{{
			SourceID: 2, Name: "created_month", Transform: "month",
		}}},
		ParquetOptions:      ParquetOptions{codec: "gzip"},
		TableLocation:       "s3://warehouse/sales/orders",
		WriterID:            "stmt-1",
		TargetFileSizeBytes: 1,
	}, factory)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"id", "created_at"}, bat))
	files, err := writer.Close(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(files), 2)

	seenPartitions := make(map[int32]bool)
	for _, file := range files {
		require.Equal(t, "parquet", file.FileFormat)
		require.Equal(t, int64(1), file.RecordCount)
		require.NotEmpty(t, factory.objects[file.FilePath])
		require.True(t, strings.HasPrefix(file.FilePath, "s3://warehouse/sales/orders/data/created_month="))
		seenPartitions[file.Partition["created_month"].(int32)] = true
		pf, err := parquet.OpenFile(bytes.NewReader(factory.objects[file.FilePath].Bytes()), file.FileSizeInBytes)
		require.NoError(t, err)
		for _, group := range pf.Metadata().RowGroups {
			for _, column := range group.Columns {
				require.Equal(t, "GZIP", column.MetaData.Codec.String())
			}
		}
	}
	require.True(t, seenPartitions[int32((2026-1970)*12+5)])
	require.True(t, seenPartitions[int32((2026-1970)*12+6)])
}

func TestFanoutParquetDataWriterWritesNullPartitionValue(t *testing.T) {
	for _, tc := range []struct {
		name      string
		constNull bool
	}{
		{name: "flat"},
		{name: "constant", constNull: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mp := mpool.MustNewZero()
			bat := batch.NewWithSize(2)
			t.Cleanup(func() {
				bat.Clean(mp)
				require.Zero(t, mp.CurrNB())
			})

			const rowCount = 2
			idVec := vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[0] = idVec
			for _, id := range []int64{1, 2} {
				require.NoError(t, vector.AppendFixed(idVec, id, false, mp))
			}
			if tc.constNull {
				bat.Vecs[1] = vector.NewConstNull(types.T_varchar.ToType(), rowCount, mp)
			} else {
				regionVec := vector.NewVec(types.T_varchar.ToType(), mp)
				bat.Vecs[1] = regionVec
				for range rowCount {
					require.NoError(t, vector.AppendBytes(regionVec, nil, true, mp))
				}
			}
			bat.SetRowCount(rowCount)

			factory := &memoryDataFileFactory{objects: make(map[string]*bytes.Buffer)}
			writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
				Schema: api.Schema{Fields: []api.SchemaField{
					{ID: 1, Name: "id", Required: true, Type: api.IcebergType{Kind: api.TypeLong}},
					{ID: 2, Name: "region", Type: api.IcebergType{Kind: api.TypeString}},
				}},
				PartitionSpec: api.PartitionSpec{SpecID: 7, Fields: []api.PartitionField{{
					SourceID: 2,
					FieldID:  1000,
					Name:     "region",
				}}},
				TableLocation:       "s3://warehouse/accounts",
				WriterID:            "stmt-1",
				TargetFileSizeBytes: 1024 * 1024,
			}, factory)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, writer.Abort(ctx)) })
			require.NoError(t, writer.WriteBatch(ctx, []string{"id", "region"}, bat))
			files, err := writer.Close(ctx)
			require.NoError(t, err)
			require.Len(t, files, 1)
			file := files[0]
			require.Contains(t, file.Partition, "region")
			require.Nil(t, file.Partition["region"])
			require.Contains(t, file.FilePath, "/region=null/")
			require.Equal(t, int64(rowCount), file.RecordCount)
			require.Equal(t, int64(rowCount), file.NullValueCounts[2])

			buf := factory.objects[file.FilePath]
			require.NotNil(t, buf)
			type parquetRow struct {
				ID     int64   `parquet:"id"`
				Region *string `parquet:"region,optional"`
			}
			rows, err := parquet.Read[parquetRow](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			require.NoError(t, err)
			require.Equal(t, []parquetRow{{ID: 1}, {ID: 2}}, rows)
		})
	}
}

func TestFanoutParquetDataWriterFillsMissingNullablePartitionValue(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	idVec := vector.NewVec(types.T_int64.ToType(), mp)
	for _, id := range []int64{1, 2} {
		require.NoError(t, vector.AppendFixed[int64](idVec, id, false, mp))
	}
	bat.Vecs[0] = idVec
	bat.SetRowCount(2)
	defer bat.Clean(mp)

	factory := &memoryDataFileFactory{objects: make(map[string]*bytes.Buffer)}
	writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
		Schema: api.Schema{Fields: []api.SchemaField{
			{ID: 1, Name: "id", Required: true, Type: api.IcebergType{Kind: api.TypeLong}},
			{ID: 2, Name: "region", Type: api.IcebergType{Kind: api.TypeString}},
		}},
		PartitionSpec: api.PartitionSpec{SpecID: 7, Fields: []api.PartitionField{{
			SourceID: 2,
			FieldID:  1000,
			Name:     "region",
		}}},
		TableLocation:       "s3://warehouse/accounts",
		WriterID:            "stmt-1",
		TargetFileSizeBytes: 1024 * 1024,
	}, factory)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"id"}, bat))
	files, err := writer.Close(ctx)
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.Contains(t, files[0].Partition, "region")
	require.Nil(t, files[0].Partition["region"])
	require.Contains(t, files[0].FilePath, "/region=null/")
	require.Equal(t, int64(2), files[0].NullValueCounts[2])
}

func TestFanoutParquetDataWriterAbortsSinkWhenWriterInitializationFails(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed[int64](vec, 1, false, mp))
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	sink := &abortTrackingDataFileSink{}
	writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
		Schema: api.Schema{Fields: []api.SchemaField{{
			ID: 1, Name: "unsupported", Type: api.IcebergType{Kind: api.TypeStruct},
		}}},
		TableLocation: "s3://warehouse/accounts",
	}, DataFileOutputFactoryFunc(func(context.Context, string) (io.WriteCloser, error) {
		return sink, nil
	}))
	require.NoError(t, err)
	require.Error(t, writer.WriteBatch(ctx, []string{"unsupported"}, bat))
	require.True(t, sink.aborted)
	require.False(t, sink.closed, "abort-capable sinks must not be finalized on initialization failure")
	require.Empty(t, writer.OrphanPaths(), "successful abort guarantees no object was published")
}

func TestFanoutParquetDataWriterBoundsOpenPartitionWriters(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	idVec := vector.NewVec(types.T_int64.ToType(), mp)
	regionVec := vector.NewVec(types.T_varchar.ToType(), mp)
	for idx, region := range []string{"a", "b", "c"} {
		require.NoError(t, vector.AppendFixed[int64](idVec, int64(idx+1), false, mp))
		require.NoError(t, vector.AppendBytes(regionVec, []byte(region), false, mp))
	}
	bat.Vecs[0] = idVec
	bat.Vecs[1] = regionVec
	bat.SetRowCount(3)
	defer bat.Clean(mp)

	factory := &memoryDataFileFactory{objects: make(map[string]*bytes.Buffer)}
	writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
		Schema: api.Schema{Fields: []api.SchemaField{
			{ID: 1, Name: "id", Required: true, Type: api.IcebergType{Kind: api.TypeLong}},
			{ID: 2, Name: "region", Type: api.IcebergType{Kind: api.TypeString}},
		}},
		PartitionSpec: api.PartitionSpec{SpecID: 7, Fields: []api.PartitionField{{
			SourceID: 2, FieldID: 1000, Name: "region", Transform: "identity",
		}}},
		TableLocation:       "s3://warehouse/accounts",
		TargetFileSizeBytes: 1024 * 1024,
		MaxOpenFiles:        2,
	}, factory)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"id", "region"}, bat))
	require.Len(t, writer.active, 2)
	require.Len(t, writer.files, 1, "opening the third partition should close the least-recently-used writer")
	var activeSize int64
	for _, active := range writer.active {
		activeSize += active.writer.ApproxSize()
	}
	require.Equal(t, activeSize, writer.activeSize, "LRU removal must drop only the closed writer's size")

	files, err := writer.Close(ctx)
	require.NoError(t, err)
	require.Len(t, files, 3)
	require.Empty(t, writer.active)
	require.Zero(t, writer.activeSize)
}

func requireParquetColumnDictionaryEncoded(t *testing.T, file *parquet.File, path string) {
	t.Helper()
	found := 0
	for _, rowGroup := range file.Metadata().RowGroups {
		for _, column := range rowGroup.Columns {
			if strings.Join(column.MetaData.PathInSchema, ".") != path {
				continue
			}
			encodings := make([]string, 0, len(column.MetaData.Encoding))
			for _, encoding := range column.MetaData.Encoding {
				encodings = append(encodings, encoding.String())
			}
			require.Contains(t, encodings, "RLE_DICTIONARY")
			require.NotContains(t, encodings, "DELTA_LENGTH_BYTE_ARRAY")
			require.Positive(t, column.MetaData.DictionaryPageOffset)
			found++
		}
	}
	require.Equal(t, len(file.Metadata().RowGroups), found, "column %s in every row group", path)
}

type memoryDataFileFactory struct {
	objects map[string]*bytes.Buffer
}

func (f *memoryDataFileFactory) CreateDataFile(ctx context.Context, location string) (io.WriteCloser, error) {
	buf := new(bytes.Buffer)
	f.objects[location] = buf
	return nopWriteCloser{Writer: buf}, nil
}

type nopWriteCloser struct {
	io.Writer
}

func (nopWriteCloser) Close() error {
	return nil
}

type abortTrackingDataFileSink struct {
	bytes.Buffer
	aborted bool
	closed  bool
}

func (s *abortTrackingDataFileSink) Close() error {
	s.closed = true
	return nil
}

func (s *abortTrackingDataFileSink) Abort() error {
	s.aborted = true
	s.Reset()
	return nil
}

func TestParquetDataWriterCompressionAndDictionary(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	values := []string{"repeat", "repeat", "", "世界"}
	for i := 0; i < 8193; i++ {
		require.NoError(t, vector.AppendBytes(vec, []byte(values[i%len(values)]), i == 3, mp))
	}
	bat.Vecs[0] = vec
	bat.SetRowCount(8193)
	defer bat.Clean(mp)
	schema := api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "name", Type: api.IcebergType{Kind: api.TypeString}}}}
	for _, tc := range []struct {
		name, value, codec string
		absent             bool
	}{
		{"default", "", "ZSTD", true}, {"zstd", " ZsTd ", "ZSTD", false},
		{"snappy", "snappy", "SNAPPY", false}, {"gzip", "gzip", "GZIP", false},
		{"brotli", "brotli", "BROTLI", false}, {"lz4", "lz4", "LZ4_RAW", false},
		{"uncompressed", "uncompressed", "UNCOMPRESSED", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			props := map[string]string{}
			if !tc.absent {
				props[parquetCompressionProperty] = tc.value
			}
			opts, err := ParseParquetOptions(props)
			require.NoError(t, err)
			var buf bytes.Buffer
			writer, err := NewParquetDataWriter(ctx, DataWriterConfig{Schema: schema, FilePath: "test.parquet", ParquetOptions: opts}, &buf)
			require.NoError(t, err)
			require.NoError(t, writer.WriteBatch(ctx, []string{"name"}, bat))
			_, err = writer.Close(ctx)
			require.NoError(t, err)
			file, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(file.Metadata().RowGroups), 2)
			for _, group := range file.Metadata().RowGroups {
				require.LessOrEqual(t, group.NumRows, int64(parquetWriteMaxRowsPerRowGroup))
				for _, col := range group.Columns {
					require.Equal(t, tc.codec, col.MetaData.Codec.String())
				}
			}
			requireParquetColumnDictionaryEncoded(t, file, "name")
			reader := parquet.NewGenericReader[struct {
				Name *string `parquet:"name,optional"`
			}](bytes.NewReader(buf.Bytes()))
			defer reader.Close()
			rows := make([]struct {
				Name *string `parquet:"name,optional"`
			}, 8193)
			n, err := reader.Read(rows)
			require.True(t, err == nil || err == io.EOF)
			require.Equal(t, len(rows), n)
			for i, row := range rows {
				if i == 3 {
					require.Nil(t, row.Name)
				} else {
					require.NotNil(t, row.Name)
					require.Equal(t, values[i%len(values)], *row.Name)
				}
			}
		})
	}
	for _, value := range []string{"", "  ", "lzo"} {
		_, err := ParseParquetOptions(map[string]string{parquetCompressionProperty: value})
		require.Error(t, err)
		require.Contains(t, err.Error(), parquetCompressionProperty)
	}
}

func TestParquetDictionaryHighCardinalityAcrossRowGroups(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < 8193; i++ {
		require.NoError(t, vector.AppendBytes(vec, []byte(strconv.Itoa(i)), false, mp))
	}
	bat.Vecs[0] = vec
	bat.SetRowCount(8193)
	defer bat.Clean(mp)
	schema := api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "name", Type: api.IcebergType{Kind: api.TypeString}}}}
	var buf bytes.Buffer
	writer, err := NewParquetDataWriter(ctx, DataWriterConfig{Schema: schema, FilePath: "unique.parquet"}, &buf)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"name"}, bat))
	_, err = writer.Close(ctx)
	require.NoError(t, err)
	file, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(file.Metadata().RowGroups), 2)
	reader := parquet.NewGenericReader[struct {
		Name *string `parquet:"name,optional"`
	}](bytes.NewReader(buf.Bytes()))
	defer reader.Close()
	rows := make([]struct {
		Name *string `parquet:"name,optional"`
	}, 8193)
	n, err := reader.Read(rows)
	require.True(t, err == nil || err == io.EOF)
	require.Equal(t, len(rows), n)
	for i, row := range rows {
		require.NotNil(t, row.Name)
		require.Equal(t, strconv.Itoa(i), *row.Name)
	}
}

func TestParquetRowGroupStringBudget(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	a, b := vector.NewVec(types.T_varchar.ToType(), mp), vector.NewVec(types.T_varchar.ToType(), mp)
	// The first two rows exactly fill the aggregate budget; the third crosses it.
	valuesA := []string{strings.Repeat("a", (1<<19)-8), "", "z", strings.Repeat("x", (1<<20)+1), "tail"}
	valuesB := []string{strings.Repeat("b", (1<<19)-8), "", "", "", ""}
	for i := range valuesA {
		require.NoError(t, vector.AppendBytes(a, []byte(valuesA[i]), false, mp))
		require.NoError(t, vector.AppendBytes(b, []byte(valuesB[i]), false, mp))
	}
	bat.Vecs[0], bat.Vecs[1] = a, b
	bat.SetRowCount(len(valuesA))
	defer bat.Clean(mp)
	schema := api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "a", Type: api.IcebergType{Kind: api.TypeString}}, {ID: 2, Name: "b", Type: api.IcebergType{Kind: api.TypeString}}}}
	var buf bytes.Buffer
	w, err := NewParquetDataWriter(ctx, DataWriterConfig{Schema: schema, FilePath: "budget.parquet"}, &buf)
	require.NoError(t, err)
	for _, indexes := range [][]int{{0}, {1, 2}, {3}, {4}} {
		require.NoError(t, w.WriteRows(ctx, []string{"a", "b"}, bat, indexes))
	}
	fileInfo, err := w.Close(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(5), fileInfo.RecordCount)
	file, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	counts := make([]int64, 0, len(file.Metadata().RowGroups))
	for _, group := range file.Metadata().RowGroups {
		counts = append(counts, group.NumRows)
	}
	require.Equal(t, []int64{2, 1, 1, 1}, counts)
	reader := parquet.NewGenericReader[struct {
		A string `parquet:"a,optional"`
		B string `parquet:"b,optional"`
	}](bytes.NewReader(buf.Bytes()))
	defer reader.Close()
	rows := make([]struct {
		A string `parquet:"a,optional"`
		B string `parquet:"b,optional"`
	}, 5)
	n, err := reader.Read(rows)
	require.True(t, err == nil || err == io.EOF)
	require.Equal(t, 5, n)
	for i := range rows {
		require.Equal(t, valuesA[i], rows[i].A)
		require.Equal(t, valuesB[i], rows[i].B)
	}
}

type failingParquetSink struct{}

func (failingParquetSink) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestParquetFlushFailureCannotCloseSuccessfully(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(vec, []byte(strings.Repeat("x", (1<<20)+1)), false, mp))
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	defer bat.Clean(mp)
	schema := api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "name", Type: api.IcebergType{Kind: api.TypeString}}}}
	w, err := NewParquetDataWriter(ctx, DataWriterConfig{Schema: schema, FilePath: "error.parquet", ParquetOptions: ParquetOptions{codec: "uncompressed"}}, failingParquetSink{})
	require.NoError(t, err)
	require.Error(t, w.WriteBatch(ctx, []string{"name"}, bat))
	_, err = w.Close(ctx)
	require.Error(t, err)
}

type qaFlushSink struct {
	bytes.Buffer
	fail    bool
	cancel  context.CancelFunc
	aborted bool
}

func (s *qaFlushSink) Write(p []byte) (int, error) {
	if s.fail {
		return 0, io.ErrClosedPipe
	}
	n, err := s.Buffer.Write(p)
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
	return n, err
}
func (s *qaFlushSink) Close() error { return nil }
func (s *qaFlushSink) Abort() error { s.aborted = true; s.Reset(); return nil }

func TestFanoutFlushFailureAndCancellationAbort(t *testing.T) {
	for _, mode := range []string{"failure", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			mp := mpool.MustNewZero()
			bat := batch.NewWithSize(1)
			vec := vector.NewVec(types.T_varchar.ToType(), mp)
			// The first row forces a flush; the second observes cancellation after it.
			require.NoError(t, vector.AppendBytes(vec, []byte(strings.Repeat("x", (1<<20)+1)), false, mp))
			require.NoError(t, vector.AppendBytes(vec, []byte("tail"), false, mp))
			bat.Vecs[0] = vec
			bat.SetRowCount(2)
			defer bat.Clean(mp)
			sink := &qaFlushSink{fail: mode == "failure"}
			if mode == "cancel" {
				sink.cancel = cancel
			}
			w, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
				Schema:        api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "name", Type: api.IcebergType{Kind: api.TypeString}}}},
				TableLocation: "s3://warehouse/test", ParquetOptions: ParquetOptions{codec: "uncompressed"},
			}, DataFileOutputFactoryFunc(func(context.Context, string) (io.WriteCloser, error) { return sink, nil }))
			require.NoError(t, err)
			err = w.WriteBatch(ctx, []string{"name"}, bat)
			require.Error(t, err)
			if mode == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			}
			require.NoError(t, w.Abort(context.Background()))
			require.True(t, sink.aborted)
			require.Empty(t, sink.Bytes())
			require.Empty(t, w.OrphanPaths())
			files, err := w.Close(context.Background())
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}

type pressureDataFileFactory struct {
	memoryDataFileFactory
	remaining int64
	limited   bool
}

func (f *pressureDataFileFactory) AvailableMemory() (int64, bool) {
	return f.remaining, f.limited
}

func TestFanoutMemoryPressureRotatesUnpartitioned(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_int32.ToType(), mp)
	for i := int32(0); i < 3; i++ {
		require.NoError(t, vector.AppendFixed[int32](vec, i, false, mp))
	}
	bat.Vecs[0] = vec
	bat.SetRowCount(3)
	defer bat.Clean(mp)
	for _, limited := range []bool{false, true} {
		factory := &pressureDataFileFactory{memoryDataFileFactory: memoryDataFileFactory{objects: make(map[string]*bytes.Buffer)}, remaining: 1, limited: limited}
		writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
			Schema:        api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "id", Required: true, Type: api.IcebergType{Kind: api.TypeInt}}}},
			TableLocation: "s3://warehouse/table",
		}, factory)
		require.NoError(t, err)
		require.NoError(t, writer.WriteBatch(ctx, []string{"id"}, bat))
		files, err := writer.Close(ctx)
		require.NoError(t, err)
		if limited {
			require.Len(t, files, 3)
		} else {
			require.Len(t, files, 1)
		}
		var rows int64
		for _, file := range files {
			rows += file.RecordCount
			_, err := parquet.OpenFile(bytes.NewReader(factory.objects[file.FilePath].Bytes()), file.FileSizeInBytes)
			require.NoError(t, err)
		}
		require.Equal(t, int64(3), rows)
	}
}

func TestFanoutMemoryPressureClosesPartitionsInLRUOrder(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	for _, value := range []string{"a", "b", "a"} {
		require.NoError(t, vector.AppendBytes(vec, []byte(value), false, mp))
	}
	bat.Vecs[0] = vec
	bat.SetRowCount(3)
	defer bat.Clean(mp)
	factory := &pressureDataFileFactory{memoryDataFileFactory: memoryDataFileFactory{objects: make(map[string]*bytes.Buffer)}}
	writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
		Schema:        api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "region", Type: api.IcebergType{Kind: api.TypeString}}}},
		PartitionSpec: api.PartitionSpec{Fields: []api.PartitionField{{SourceID: 1, FieldID: 1000, Name: "region", Transform: "identity"}}},
		TableLocation: "s3://warehouse/table",
	}, factory)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"region"}, bat))
	require.Len(t, writer.active, 2)
	factory.limited, factory.remaining = true, 1
	require.NoError(t, writer.relieveMemoryPressure(ctx))
	require.Empty(t, writer.active)
	require.Zero(t, writer.activeSize)
	require.Len(t, writer.files, 2)
	require.Equal(t, "b", writer.files[0].Partition["region"])
	require.Equal(t, "a", writer.files[1].Partition["region"])
	files, err := writer.Close(ctx)
	require.NoError(t, err)
	require.Len(t, files, 2)
}

type failingAbortSink struct {
	writeErr, abortErr error
	closed, aborted    bool
}

func (s *failingAbortSink) Write([]byte) (int, error) { return 0, s.writeErr }
func (s *failingAbortSink) Close() error              { s.closed = true; return nil }
func (s *failingAbortSink) Abort() error              { s.aborted = true; return s.abortErr }

func TestFanoutCloseEncodingFailurePreservesCleanupError(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixed[int32](vec, 1, false, mp))
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	defer bat.Clean(mp)
	writeErr, abortErr := moerr.NewInternalError(ctx, "write failure"), moerr.NewInternalError(ctx, "abort failure")
	sink := &failingAbortSink{writeErr: writeErr, abortErr: abortErr}
	writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
		Schema:        api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "id", Type: api.IcebergType{Kind: api.TypeInt}}}},
		TableLocation: "s3://warehouse/table",
	}, DataFileOutputFactoryFunc(func(context.Context, string) (io.WriteCloser, error) { return sink, nil }))
	require.NoError(t, err)
	require.NoError(t, writer.WriteBatch(ctx, []string{"id"}, bat))
	_, err = writer.Close(ctx)
	require.ErrorIs(t, err, writeErr)
	require.ErrorIs(t, err, abortErr)
	require.True(t, sink.aborted)
	require.False(t, sink.closed)
	require.Len(t, writer.OrphanPaths(), 1)
	require.Zero(t, writer.activeSize, "failed close must not retain the removed writer's size")
	require.NoError(t, writer.Abort(ctx))
	require.Len(t, writer.OrphanPaths(), 1)
}

func TestFanoutMemoryPressureThresholdBoundary(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		delta   int64
		rotates bool
	}{
		{"before", 4, false}, {"equal", 0, true}, {"after", -4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
			defer bat.Clean(mp)
			require.NoError(t, vector.AppendFixed[int32](bat.Vecs[0], 1, false, mp))
			bat.SetRowCount(1)
			factory := &pressureDataFileFactory{memoryDataFileFactory: memoryDataFileFactory{objects: make(map[string]*bytes.Buffer)}}
			writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{Schema: api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "id", Type: api.IcebergType{Kind: api.TypeInt}}}}, TableLocation: "s3://warehouse/table"}, factory)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, writer.Abort(ctx)) })
			require.NoError(t, writer.WriteBatch(ctx, []string{"id"}, bat))
			active := writer.active[""]
			require.NotNil(t, active)
			size := active.writer.ApproxSize()
			require.Positive(t, size)
			require.Equal(t, size, writer.activeSize)
			factory.limited, factory.remaining = true, 4*size+tc.delta
			require.NoError(t, writer.relieveMemoryPressure(ctx))
			require.Equal(t, tc.rotates, len(writer.files) == 1)
			files, err := writer.Close(ctx)
			require.NoError(t, err)
			require.Len(t, files, 1)
			require.Zero(t, writer.activeSize)
		})
	}
}

func TestFanoutActiveSizeSaturationRecovery(t *testing.T) {
	ctx := context.Background()
	writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
		Schema:        api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "id", Type: api.IcebergType{Kind: api.TypeInt}}}},
		TableLocation: "s3://warehouse/table",
	}, &memoryDataFileFactory{objects: make(map[string]*bytes.Buffer)})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Abort(ctx)) })
	large, err := writer.openForPartition(ctx, "large", nil)
	require.NoError(t, err)
	small, err := writer.openForPartition(ctx, "small", nil)
	require.NoError(t, err)
	// Inject the accounting boundary without allocating an unbounded payload.
	large.writer.estimated, small.writer.estimated = math.MaxInt64-3, 8
	writer.activeSize = math.MaxInt64
	require.NoError(t, writer.closeActive(ctx, "large"))
	require.EqualValues(t, 8, writer.activeSize, "removing a writer must recover the non-saturated sum")
	require.NoError(t, writer.Abort(ctx))
	require.Zero(t, writer.activeSize)
}

func TestFanoutActiveSizeAfterWriteFailure(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	defer bat.Clean(mp)
	for i := range bat.Vecs {
		bat.Vecs[i] = vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixed[int32](bat.Vecs[i], 1, false, mp))
	}
	bat.SetRowCount(1)
	writer, err := NewFanoutParquetDataWriter(ctx, FanoutWriterConfig{
		Schema:        api.Schema{Fields: []api.SchemaField{{ID: 1, Name: "id", Type: api.IcebergType{Kind: api.TypeInt}}}},
		TableLocation: "s3://warehouse/table",
	}, &memoryDataFileFactory{objects: make(map[string]*bytes.Buffer)})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Abort(ctx)) })
	require.Error(t, writer.WriteBatch(ctx, []string{"id", "missing"}, bat))
	require.Positive(t, writer.activeSize, "the first column was observed before conversion failed")
	require.Equal(t, writer.active[""].writer.ApproxSize(), writer.activeSize)
	require.NoError(t, writer.Abort(ctx))
	require.Zero(t, writer.activeSize)
}

func BenchmarkFanoutMemoryPressure(b *testing.B) {
	for _, partitions := range []int{1, 8, 2000} {
		b.Run(strconv.Itoa(partitions), func(b *testing.B) {
			factory := &pressureDataFileFactory{limited: true, remaining: math.MaxInt64}
			writer := &FanoutParquetDataWriter{factory: factory, active: make(map[string]*activeDataFileWriter)}
			for i := 0; i < partitions; i++ {
				writer.active[strconv.Itoa(i)] = &activeDataFileWriter{writer: &ParquetDataWriter{out: &countingWriter{}}}
			}
			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				if err := writer.relieveMemoryPressure(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
