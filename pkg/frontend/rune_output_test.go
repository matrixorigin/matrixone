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

package frontend

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

// runeOutputTexts are the values of the RuneX output tests, nil for NULL.
var runeOutputTexts = []*string{strPtr("a"), strPtr(""), nil, strPtr("中é"), strPtr(" b"), strPtr("😀")}

func strPtr(s string) *string { return &s }

// runeAndTextVectors returns a RuneX vector of typ holding the texts that
// fit it, and the vector of the CHAR(N) / VARCHAR(N) it stands for holding
// the same texts: what the client must not be able to tell apart.
func runeAndTextVectors(t *testing.T, typ types.Type, mp *mpool.MPool) (*vector.Vector, *vector.Vector, []*string) {
	appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
	require.NoError(t, err)
	runes := vector.NewVec(typ, mp)
	text := vector.NewVec(typ.RuneStringType(), mp)
	var texts []*string
	for _, s := range runeOutputTexts {
		if s == nil {
			require.NoError(t, vector.AppendAny(runes, nil, true, mp))
			require.NoError(t, vector.AppendBytes(text, nil, true, mp))
		} else {
			if len([]rune(*s)) > int(typ.Width) {
				continue
			}
			require.NoError(t, appendText(runes, *s, mp))
			require.NoError(t, vector.AppendBytes(text, []byte(*s), false, mp))
		}
		texts = append(texts, s)
	}
	return runes, text, texts
}

func runeOutputTypes() []types.Type {
	var out []types.Type
	for x := int32(1); x <= types.MaxRuneLen; x++ {
		for _, varchar := range []bool{false, true} {
			for _, charset := range []uint8{types.CharsetUTF8, types.CharsetUTF8MB4Bin, types.CharsetLegacy} {
				typ, _ := types.NewRuneType(x, varchar, charset)
				out = append(out, typ)
			}
		}
	}
	return out
}

// TestRuneWireOutput: a RuneX column is described and sent exactly as the
// CHAR(N) / VARCHAR(N) it stands for, in the text and the binary protocol,
// and read as that string by internal row extraction.
func TestRuneWireOutput(t *testing.T) {
	for _, typ := range runeOutputTypes() {
		for _, binaryRow := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/charset=%d/binary=%v", typ.DescString(), typ.Charset, binaryRow), func(t *testing.T) {
				write := func(colType types.Type, vec *vector.Vector, rows int) ([]byte, [][]byte) {
					conn := &prepareResponseCaptureConn{}
					proto, _, stmt := newBinaryPrepareProtocolTestCaseWithConn(t, "select 1", conn)
					cleanupGeometryWireFixture(t, proto, stmt)
					col := new(MysqlColumn)
					col.SetName("c")
					require.NoError(t, setMysqlColumnTypeInfo(context.Background(), colType, col))
					definition := proto.makeColumnDefinition41Payload(col, int(COM_QUERY))[HeaderOffset:]
					mrs := &MysqlResultSet{}
					mrs.AddColumn(col)
					bat := batch.NewWithSize(1)
					bat.Vecs[0] = vec
					bat.SetRowCount(rows)
					slices := &ColumnSlices{ctx: context.Background(), colIdx2SliceIdx: make([]int, 1), dataSet: bat}
					defer slices.Close()
					require.NoError(t, convertBatchToSlices(context.Background(), proto.GetSession(), bat, slices))
					for _, safeRef := range []bool{true, false} {
						slices.safeRefSlice = safeRef
						for r := 0; r < rows; r++ {
							if binaryRow {
								require.NoError(t, proto.appendResultSetBinaryRow2(mrs, slices, uint64(r)))
							} else {
								require.NoError(t, proto.appendResultSetTextRow2(mrs, slices, uint64(r)))
							}
						}
					}
					require.NoError(t, proto.flush())
					return definition, splitProtocolPackets(t, conn.writes)
				}

				mp := mpool.MustNewZero()
				runes, text, texts := runeAndTextVectors(t, typ, mp)
				wantDef, wantRows := write(typ.RuneStringType(), text, len(texts))
				gotDef, gotRows := write(typ, runes, len(texts))
				require.Equal(t, wantDef, gotDef, "column definition")
				require.Equal(t, wantRows, gotRows, "rows")

				// internal row extraction reads the text
				bat := batch.NewWithSize(1)
				bat.Vecs[0] = runes
				bat.SetRowCount(len(texts))
				slices := &ColumnSlices{ctx: context.Background(), colIdx2SliceIdx: make([]int, 1), dataSet: bat}
				require.NoError(t, convertBatchToSlices(context.Background(), nil, bat, slices))
				for r, s := range texts {
					row := make([]any, 1)
					row2 := make([]any, 1)
					require.NoError(t, extractRowFromEveryVector(context.Background(), nil, bat, r, row, false))
					require.NoError(t, extractRowFromVector2(context.Background(), nil, runes, 0, row2, r, false, slices))
					if s == nil {
						require.Nil(t, row[0])
						require.Nil(t, row2[0])
						continue
					}
					require.Equal(t, []byte(*s), row[0])
					require.Equal(t, []byte(*s), row2[0])
				}
				slices.Close()
				runes.Free(mp)
				text.Free(mp)
				require.Zero(t, mp.CurrNB())
			})
		}
	}
}

// TestRuneParamTypeIsChar: a prepared parameter typed by a RuneX id is
// described as a CHAR.
func TestRuneParamTypeIsChar(t *testing.T) {
	for _, oid := range []types.T{types.T_rune1, types.T_rune2, types.T_rune3, types.T_rune4} {
		got, want := new(MysqlColumn), new(MysqlColumn)
		require.NoError(t, convertEngineTypeToMysqlType(context.Background(), oid, got))
		require.NoError(t, convertEngineTypeToMysqlType(context.Background(), types.T_char, want))
		require.Equal(t, want.ColumnType(), got.ColumnType())
		require.Equal(t, defines.MYSQL_TYPE_STRING, got.ColumnType())
	}
}

// TestRuneExportClone: the export writers get RuneX columns as their text.
func TestRuneExportClone(t *testing.T) {
	mp := mpool.MustNewZero()
	typ, _ := types.NewRuneType(3, true, types.CharsetUTF8)
	runes, text, texts := runeAndTextVectors(t, typ, mp)
	text.Free(mp)
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = runes
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	for i := range texts {
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(i), false, mp))
	}
	bat.SetRowCount(len(texts))

	copied, err := cloneExportWorkerBatch(bat, mp)
	require.NoError(t, err)
	require.Equal(t, typ.RuneStringType(), *copied.Vecs[0].GetType())
	require.Equal(t, types.T_int64, copied.Vecs[1].GetType().Oid)
	require.Equal(t, len(texts), copied.RowCount())
	for i, s := range texts {
		require.Equal(t, s == nil, copied.Vecs[0].IsNull(uint64(i)))
		if s != nil {
			require.Equal(t, *s, copied.Vecs[0].GetStringAt(i))
		}
		require.Equal(t, int64(i), vector.GetFixedAtNoTypeCheck[int64](copied.Vecs[1], i))
	}
	copied.Clean(mp)
	bat.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

// TestRuneFrontendValues: the frontend helpers that read a value of a
// string column read a RuneX value as its text.
func TestRuneFrontendValues(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	typ, _ := types.NewRuneType(2, false, types.CharsetUTF8)

	val, err := types.ParseRune[types.Rune2]([]byte("中x"), false)
	require.NoError(t, err)
	con, err := vector.NewConstFixed(typ, val, 3, mp)
	require.NoError(t, err)
	v, err := getValueFromVector(ctx, con, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "中x", v)

	key, err := formatPickKeyVectorValueAsString(nil, con, 1)
	require.NoError(t, err)
	require.Equal(t, "中x", key)
	cmp, err := compareValueFromVector(con, 2)
	require.NoError(t, err)
	require.Equal(t, []byte("中x"), cmp)
	n, err := compareTupleValueWithVector([]byte("中x"), con, 0)
	require.NoError(t, err)
	require.Zero(t, n)
	n, err = compareTupleValueWithVector([]byte("中y"), con, 0)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	// a pick key text packs into a RuneX key column
	keys := vector.NewVec(typ, mp)
	require.NoError(t, appendNumericStringToVec(keys, "ab  ", typ, time.UTC, mp))
	require.Error(t, appendNumericStringToVec(keys, "abc", typ, time.UTC, mp))
	require.Equal(t, 1, keys.Length())
	require.Equal(t, "ab", types.ValueText(typ, vector.GetAny(keys, 0, false)))

	cast, ok := lcaProbeJoinCastType(typ)
	require.True(t, ok)
	want, _ := lcaProbeJoinCastType(typ.RuneStringType())
	require.Equal(t, want, cast)

	for _, charset := range []uint8{types.CharsetLegacy, types.CharsetUTF8} {
		rt, _ := types.NewRuneType(1, true, charset)
		pt := rt.PlanType()
		require.True(t, isTableDumpTextType(pt))
		bin := pt
		bin.Charset = uint32(types.CharsetUTF8MB4Bin)
		require.Equal(t, charset == types.CharsetLegacy, tableDumpLegacyTextCollation(pt, bin))
		def := &plan.TableDef{DefaultCharset: uint32(types.CharsetUTF8MB4Bin), Cols: []*plan.ColDef{{Name: "c", Typ: pt}}}
		require.Equal(t, charset == types.CharsetLegacy, tableDumpHasLegacyTextMetadata(def))
		normalizeTableDumpIndexSchema(def)
		wantCharset := uint32(charset)
		if charset == types.CharsetLegacy {
			wantCharset = uint32(types.CharsetUTF8MB4Bin)
		}
		require.Equal(t, wantCharset, def.Cols[0].Typ.Charset)
	}
	require.False(t, isTableDumpTextType(types.T_int32.ToType().PlanType()))
	require.False(t, preparedJSONConcreteTypeAllowed(types.T_rune1, types.StringConversionString, false))

	con.Free(mp)
	keys.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// TestRuneUserVariableType: a value read from a RuneX column is held as the
// CHAR / VARCHAR the column declares.
func TestRuneUserVariableType(t *testing.T) {
	ses, prepareStmt, _, _ := newPreparedExecuteEnv(t, 131)
	defer prepareStmt.Close()
	rt, ok := types.NewRuneType(3, true, types.CharsetUTF8)
	require.True(t, ok)
	require.NoError(t, ses.setUserDefinedVarWithTypeAndReplayability(
		"rv", "abc", "", false, plan2.MakePlan2Type(&rt), false))
	v, err := ses.GetUserDefinedVar("rv")
	require.NoError(t, err)
	require.Equal(t, int32(types.T_varchar), v.Type.Id)
	require.Equal(t, int32(3), v.Type.Width)
	require.Equal(t, "abc", v.Value)
}

// TestRuneStorageFingerprint: a table dump's fingerprint tells RuneX storage
// from the CHAR it declares, and is unchanged for a table without RuneX.
func TestRuneStorageFingerprint(t *testing.T) {
	plain := &plan.TableDef{Cols: []*plan.ColDef{{Name: "c", Typ: plan.Type{Id: int32(types.T_char), Width: 2}}}}
	require.Equal(t, "h", withRuneStorageFingerprint("h", plain))
	runes := &plan.TableDef{Cols: []*plan.ColDef{{Name: "c", Typ: plan.Type{Id: int32(types.T_rune2), Width: 2}}}}
	got := withRuneStorageFingerprint("h", runes)
	require.NotEqual(t, "h", got)
	require.Equal(t, got, withRuneStorageFingerprint("h", runes))
}

// TestRuneDumpManifestColumns: a dump's manifest names exactly the columns
// stored as RuneX, so LOAD can recreate a table that mixes RuneX and legacy
// columns; the names survive the manifest's encoding and bounded decoding,
// and a manifest without them (pre-RuneX archives) decodes to none.
func TestRuneDumpManifestColumns(t *testing.T) {
	mixed := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
		{Name: "c", Typ: plan.Type{Id: int32(types.T_char), Width: 2}},
		{Name: "extra", Typ: plan.Type{Id: int32(types.T_rune2), Width: 2}},
		{Name: "v", Typ: plan.Type{Id: int32(types.T_varchar), Width: 4}},
		{Name: "w", Typ: plan.Type{Id: int32(types.T_rune4), Width: 4}},
	}}
	require.Equal(t, []string{"extra", "w"}, plan2.RuneColumnNames(mixed))
	require.Nil(t, plan2.RuneColumnNames(&plan.TableDef{Cols: mixed.Cols[:2]}))

	data, err := json.Marshal(&tableDumpManifest{Version: tableDumpFormatVersion, RuneColumns: plan2.RuneColumnNames(mixed)})
	require.NoError(t, err)
	manifest, err := decodeTableDumpManifest(data)
	require.NoError(t, err)
	require.Equal(t, []string{"extra", "w"}, manifest.RuneColumns)

	data, err = json.Marshal(&tableDumpManifest{Version: tableDumpFormatVersion})
	require.NoError(t, err)
	require.NotContains(t, string(data), "rune_columns")
	manifest, err = decodeTableDumpManifest(data)
	require.NoError(t, err)
	require.Nil(t, manifest.RuneColumns)

	_, err = decodeTableDumpManifest([]byte(`{"rune_columns":"c"}`))
	require.Error(t, err)
	_, err = decodeTableDumpManifest([]byte(`{"rune_columns":[` + strings.Repeat(`"c",`, tableDumpMaxRuneColumns) + `"c"]}`))
	require.ErrorContains(t, err, "rune_columns")
}
