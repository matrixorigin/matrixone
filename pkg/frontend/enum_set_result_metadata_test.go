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
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestEnumSetColumnDefinitionMetadata(t *testing.T) {
	framed, encoding, err := types.EncodeEnumMembers([]string{"甲乙", "a,b", ""})
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		source *pb.Type
		oid    types.T
		wire   defines.MysqlType
		length uint32
		flag   uint32
	}{
		{"enum", &pb.Type{Id: int32(types.T_enum), Enumvalues: "a,bb,"}, types.T_varchar, defines.MYSQL_TYPE_STRING, 8, defines.ENUM_FLAG},
		{"set", &pb.Type{Id: int32(types.T_uint64), Enumvalues: "x,yy"}, types.T_varchar, defines.MYSQL_TYPE_STRING, 16, defines.SET_FLAG},
		{"unicode enum", &pb.Type{Id: int32(types.T_enum), Enumvalues: "甲乙,😀"}, types.T_varchar, defines.MYSQL_TYPE_STRING, 8, defines.ENUM_FLAG},
		{"framed enum", &pb.Type{Id: int32(types.T_enum), Enumvalues: framed, Charset: encoding}, types.T_varchar, defines.MYSQL_TYPE_STRING, 12, defines.ENUM_FLAG},
		{"unicode set", &pb.Type{Id: int32(types.T_uint64), Enumvalues: "x,😀"}, types.T_varchar, defines.MYSQL_TYPE_STRING, 12, defines.SET_FLAG},
		{"empty enum", &pb.Type{Id: int32(types.T_enum)}, types.T_varchar, defines.MYSQL_TYPE_STRING, 0, defines.ENUM_FLAG},
		{"empty set", &pb.Type{Id: int32(types.T_uint64), Enumvalues: ","}, types.T_varchar, defines.MYSQL_TYPE_STRING, 0, defines.SET_FLAG},
		{"varchar control", nil, types.T_varchar, defines.MYSQL_TYPE_VAR_STRING, 12, 0},
		{"char control", nil, types.T_char, defines.MYSQL_TYPE_STRING, 12, 0},
		{"uint64 control", nil, types.T_uint64, defines.MYSQL_TYPE_LONGLONG, 64, defines.UNSIGNED_FLAG},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def := &pb.ColDef{Name: "label", Typ: pb.Type{Id: int32(tc.oid), Width: 3}, EnumSetResultType: tc.source}
			if tc.oid.IsMySQLString() {
				def.Typ.Charset = uint32(types.CharsetUTF8)
			}
			for _, notNull := range []bool{false, true} {
				def.Typ.NotNullable = notNull
				data, err := def.Marshal()
				require.NoError(t, err)
				var restored pb.ColDef
				require.NoError(t, restored.Unmarshal(data))
				snapshot := proto.Clone(&restored)
				col, err := colDef2MysqlColumn(t.Context(), &restored)
				require.NoError(t, err)
				protocol := &MysqlProtocolImpl{io: NewIOPackage(true)}
				cached, err := protocol.MakeColumnDefData(t.Context(), []*pb.ColDef{&restored})
				require.NoError(t, err)
				for _, cmd := range []CommandType{COM_QUERY, COM_STMT_PREPARE, COM_STMT_EXECUTE} {
					packet := protocol.makeColumnDefinition41Payload(col, int(cmd))
					require.Equal(t, cached[0], packet)
					wire := parsePrepareColumnDefinition(t, packet[HeaderOffset:])
					require.Equal(t, tc.wire, wire.typ)
					require.Equal(t, tc.length, wire.length)
					flags := uint16(tc.flag)
					if notNull {
						flags |= uint16(defines.NOT_NULL_FLAG)
					}
					require.Equal(t, flags, wire.flags)
					if tc.oid.IsMySQLString() {
						require.Equal(t, uint16(Utf8mb4CollationID), wire.charset)
					}
					require.Zero(t, wire.decimals)
				}
				require.True(t, proto.Equal(snapshot, &restored), "publication must not mutate cached metadata")
			}
		})
	}
}

func TestEnumSetResultMetadataCollation(t *testing.T) {
	for _, tc := range []struct {
		charset    uint8
		wire       uint16
		length     uint32
		wantBinary bool
	}{
		{types.CharsetLegacy, charsetVarchar, 6, false},
		{types.CharsetUTF8, uint16(Utf8mb4CollationID), 8, false},
		{types.CharsetUTF8MB4Bin, uint16(utf8mb4BinCollationID), 8, true},
	} {
		col, err := colDef2MysqlColumn(t.Context(), &pb.ColDef{
			Typ:               pb.Type{Id: int32(types.T_varchar), Charset: uint32(tc.charset)},
			EnumSetResultType: &pb.Type{Id: int32(types.T_enum), Enumvalues: "甲乙"},
		})
		require.NoError(t, err)
		require.Equal(t, tc.wire, col.Charset())
		require.Equal(t, tc.length, col.Length())
		wantFlags := uint16(defines.ENUM_FLAG)
		if tc.wantBinary {
			wantFlags |= uint16(defines.BINARY_FLAG)
		}
		require.Equal(t, wantFlags, col.Flag()&uint16(defines.ENUM_FLAG|defines.BINARY_FLAG))
	}
}

func TestProtoP305ColumnDefinitionFlagsAndWirePacket(t *testing.T) {
	const mask = uint16(defines.MULTIPLE_KEY_FLAG | defines.UNSIGNED_FLAG | defines.BINARY_FLAG | defines.ENUM_FLAG)
	protocol := &MysqlProtocolImpl{io: NewIOPackage(true)}

	for _, tc := range []struct {
		name        string
		def         *pb.ColDef
		wantType    defines.MysqlType
		wantCharset uint16
		wantMasked  uint16
	}{
		{
			name: "number_alias unsigned multiple_key",
			def: &pb.ColDef{
				Name:          "number_alias",
				TblName:       "a",
				OriginTblName: "c_p3_meta_5",
				OriginName:    "n",
				NotNull:       true,
				MultipleKey:   true,
				Typ:           pb.Type{Id: int32(types.T_uint32), NotNullable: true},
			},
			wantType:    defines.MYSQL_TYPE_LONG,
			wantCharset: charsetBinary,
			wantMasked:  uint16(defines.UNSIGNED_FLAG | defines.MULTIPLE_KEY_FLAG),
		},
		{
			name: "binary_alias varbinary",
			def: &pb.ColDef{
				Name:          "binary_alias",
				TblName:       "a",
				OriginTblName: "c_p3_meta_5",
				OriginName:    "b",
				Typ:           pb.Type{Id: int32(types.T_varbinary), Width: 6, Charset: uint32(types.CharsetBinary)},
			},
			wantType:    defines.MYSQL_TYPE_VAR_STRING,
			wantCharset: charsetBinary,
			wantMasked:  uint16(defines.BINARY_FLAG),
		},
		{
			name: "enum_alias utf8mb4_bin legacy revision",
			def: &pb.ColDef{
				Name:              "enum_alias",
				TblName:           "a",
				OriginTblName:     "c_p3_meta_5",
				OriginName:        "e",
				Typ:               pb.Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetUTF8MB4Bin), CollationVersion: uint32(types.CollationVersionLegacy)},
				EnumSetResultType: &pb.Type{Id: int32(types.T_enum), Enumvalues: "yes,no"},
			},
			wantType:    defines.MYSQL_TYPE_STRING,
			wantCharset: uint16(utf8mb4BinCollationID),
			wantMasked:  uint16(defines.BINARY_FLAG | defines.ENUM_FLAG),
		},
		{
			name: "enum_alias utf8mb4_bin v1 revision",
			def: &pb.ColDef{
				Name:              "enum_alias",
				TblName:           "a",
				OriginTblName:     "c_p3_meta_5",
				OriginName:        "e",
				Typ:               pb.Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetUTF8MB4Bin), CollationVersion: uint32(types.CollationVersionV1)},
				EnumSetResultType: &pb.Type{Id: int32(types.T_enum), Enumvalues: "yes,no"},
			},
			wantType:    defines.MYSQL_TYPE_STRING,
			wantCharset: uint16(utf8mb4BinCollationID),
			wantMasked:  uint16(defines.BINARY_FLAG | defines.ENUM_FLAG),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col, err := colDef2MysqlColumn(t.Context(), tc.def)
			require.NoError(t, err)
			require.Equal(t, tc.def.TblName, col.Table())
			require.Equal(t, tc.def.OriginTblName, col.OrgTable())
			require.Equal(t, tc.def.OriginName, col.OrgName())

			packet := protocol.makeColumnDefinition41Payload(col, int(COM_QUERY))
			wire := parsePrepareColumnDefinition(t, packet[HeaderOffset:])
			require.Equal(t, tc.def.Name, wire.name)
			require.Equal(t, tc.wantType, wire.typ)
			require.Equal(t, tc.wantCharset, wire.charset)
			require.Equal(t, tc.wantMasked, wire.flags&mask)
		})
	}
}

func TestEnumSetResultMetadataInvalidDomain(t *testing.T) {
	for _, source := range []*pb.Type{{Id: int32(types.T_varchar)}, {Id: int32(types.T_uint64)}, {Id: int32(types.T_enum), Enumvalues: "2#1:a", Charset: types.EnumEncodingFramed}} {
		_, err := colDef2MysqlColumn(t.Context(), &pb.ColDef{
			Typ: pb.Type{Id: int32(types.T_varchar)}, EnumSetResultType: source,
		})
		require.Error(t, err)
	}
}

type resultKeyMetadataCompiler struct {
	*sqlplan.MockCompilerContext
	tables map[string]*pb.TableDef
}

func (c *resultKeyMetadataCompiler) Resolve(db, name string, snapshot *pb.Snapshot, output *sqlplan.TableResolution) (*pb.ObjectRef, *pb.TableDef, error) {
	if table := c.tables[name]; db == "tpch" && table != nil {
		output.Reset()
		return &pb.ObjectRef{SchemaName: db, ObjName: name, Obj: int64(table.TblId)}, sqlplan.DeepCopyTableDef(table, true), nil
	}
	return c.MockCompilerContext.Resolve(db, name, snapshot, output)
}

func (c *resultKeyMetadataCompiler) ResolveWithoutTemporaryAlias(db, name string, snapshot *pb.Snapshot, output *sqlplan.TableResolution) (*pb.ObjectRef, *pb.TableDef, error) {
	return c.Resolve(db, name, snapshot, output)
}

func buildResultKeyMetadataPlan(t *testing.T, compiler sqlplan.CompilerContext, query string) *pb.Plan {
	t.Helper()
	stmts, err := mysql.Parse(t.Context(), query, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	p, err := sqlplan.BuildPlan(compiler, stmts[0], false, nil)
	require.NoError(t, err)
	return p
}

func TestResultColumnMySQLKeyFlagsWire(t *testing.T) {
	const specialDDL = "create table mk_special (id int primary key, e enum('a','b'), s set('x','y'), unique key uq_e (e), key k_e (e,s), key k_s (s))"
	type field struct {
		name, orgName, table, orgTable string
		flags                          uint16
	}
	for _, tc := range []struct {
		name            string
		ddl             string
		view            bool
		skipTableOrigin bool
		sql             string
		want            []field
	}{
		{
			name: "overlap",
			ddl:  "create table mk_overlap (p int not null, q int not null, u int, v int, primary key (p,q), unique key uq_u (u), key k_p (p,v), key k_u (u,v))",
			sql:  "select a.p as p_alias, a.q, a.u as u_alias, a.v from mk_overlap a where 1=0",
			want: []field{{"p_alias", "p", "a", "mk_overlap", 0x0b}, {"q", "q", "a", "mk_overlap", 0x03}, {"u_alias", "u", "a", "mk_overlap", 0x0c}, {"v", "v", "a", "mk_overlap", 0}},
		},
		{
			name: "candidate",
			ddl:  "create table mk_candidate (a int not null, b int not null, unique key uq (a,b))",
			sql:  "select a,b from mk_candidate where 1=0",
			want: []field{{"a", "a", "mk_candidate", "mk_candidate", 0x03}, {"b", "b", "mk_candidate", "mk_candidate", 0x03}},
		},
		{
			name: "candidate_pruned_part",
			ddl:  "create table mk_candidate (a int not null, b int not null, unique key uq (a,b))",
			sql:  "select b as b_alias from mk_candidate where 1=0",
			want: []field{{"b_alias", "b", "mk_candidate", "mk_candidate", 0x03}},
		},
		{
			name: "primary_only",
			ddl:  "create table mk_primary (p int not null, q int not null, primary key (p,q))",
			sql:  "select p,q from mk_primary where 1=0",
			want: []field{{"p", "p", "mk_primary", "mk_primary", 0x03}, {"q", "q", "mk_primary", "mk_primary", 0x03}},
		},
		{
			name: "nullable_unique",
			ddl:  "create table mk_nullable (a int not null, b int, unique key uq (a,b))",
			sql:  "select a,b from mk_nullable where 1=0",
			want: []field{{"a", "a", "mk_nullable", "mk_nullable", 0x09}, {"b", "b", "mk_nullable", "mk_nullable", 0}},
		},
		{
			name: "single_candidate",
			ddl:  "create table mk_single (a int not null, unique key uq (a))",
			sql:  "select a from mk_single where 1=0",
			want: []field{{"a", "a", "mk_single", "mk_single", 0x03}},
		},
		{
			name: "virtual_generated_candidate",
			ddl:  "create table mk_virtual (a int not null, g int generated always as (a + 1) virtual not null, b int not null, unique key uq_virtual (a,g), unique key uq_valid (b))",
			sql:  "select a,b from mk_virtual where 1=0",
			want: []field{{"a", "a", "mk_virtual", "mk_virtual", 0x09}, {"b", "b", "mk_virtual", "mk_virtual", 0x03}},
		},
		{
			name: "stored_generated_candidate",
			ddl:  "create table mk_stored (a int not null, g int generated always as (a + 1) stored not null, b int not null, unique key uq_stored (a,g), unique key uq_next (b))",
			sql:  "select a,b from mk_stored where 1=0",
			want: []field{{"a", "a", "mk_stored", "mk_stored", 0x03}, {"b", "b", "mk_stored", "mk_stored", 0x05}},
		},
		{
			name: "varbinary_full_prefix",
			ddl:  "create table mk_full_length (a varbinary(10) not null, b int not null, unique key uq_length (a(10)), unique key uq_next (b))",
			sql:  "select a,b from mk_full_length where 1=0",
			want: []field{{"a", "a", "mk_full_length", "mk_full_length", 0x83}, {"b", "b", "mk_full_length", "mk_full_length", 0x05}},
		},
		{
			name: "varbinary_partial_prefix",
			ddl:  "create table mk_partial_length (a varbinary(10) not null, b int not null, unique key uq_length (a(3)), unique key uq_next (b))",
			sql:  "select a,b from mk_partial_length where 1=0",
			want: []field{{"a", "a", "mk_partial_length", "mk_partial_length", 0x85}, {"b", "b", "mk_partial_length", "mk_partial_length", 0x03}},
		},
		{
			name: "varchar_full_prefix",
			ddl:  "create table mk_full_length (a varchar(10) not null, b int not null, unique key uq_length (a(10)), unique key uq_next (b))",
			sql:  "select a,b from mk_full_length where 1=0",
			want: []field{{"a", "a", "mk_full_length", "mk_full_length", 0x03}, {"b", "b", "mk_full_length", "mk_full_length", 0x05}},
		},
		{
			name: "varchar_partial_prefix",
			ddl:  "create table mk_partial_length (a varchar(10) not null, b int not null, unique key uq_length (a(3)), unique key uq_next (b))",
			sql:  "select a,b from mk_partial_length where 1=0",
			want: []field{{"a", "a", "mk_partial_length", "mk_partial_length", 0x05}, {"b", "b", "mk_partial_length", "mk_partial_length", 0x03}},
		},
		{
			name: "tinyblob_full_prefix",
			ddl:  "create table mk_tinyblob (a tinyblob not null, b int not null, unique key uq_full (a(255)), unique key uq_next (b))",
			sql:  "select a,b from mk_tinyblob where 1=0",
			want: []field{{"a", "a", "mk_tinyblob", "mk_tinyblob", 0x0093}, {"b", "b", "mk_tinyblob", "mk_tinyblob", 0x0005}},
		},
		{
			name: "tinyblob_composite_full_prefix",
			ddl:  "create table mk_tiny_composite (b int not null, a tinyblob not null, unique key uq (b,a(255)))",
			sql:  "select b,a from mk_tiny_composite where 1=0",
			want: []field{{"b", "b", "mk_tiny_composite", "mk_tiny_composite", 0x0003}, {"a", "a", "mk_tiny_composite", "mk_tiny_composite", 0x0093}},
		},
		{
			name: "tinyblob_partial_prefix_254",
			ddl:  "create table mk_tinyblob (a tinyblob not null, b int not null, unique key uq_part (a(254)), unique key uq_next (b))",
			sql:  "select a,b from mk_tinyblob where 1=0",
			want: []field{{"a", "a", "mk_tinyblob", "mk_tinyblob", 0x0095}, {"b", "b", "mk_tinyblob", "mk_tinyblob", 0x0003}},
		},
		{
			name: "tinytext_mb3_full_prefix",
			ddl:  "create table mk_tinytext_mb3 (a tinytext character set utf8mb3 collate utf8mb3_unicode_ci not null, b int not null, unique key uq_full (a(85)), unique key uq_next (b))",
			sql:  "select a,b from mk_tinytext_mb3 where 1=0",
			want: []field{{"a", "a", "mk_tinytext_mb3", "mk_tinytext_mb3", 0x0013}, {"b", "b", "mk_tinytext_mb3", "mk_tinytext_mb3", 0x0005}},
		},
		{
			name: "tinytext_mb3_full_prefix_pruned",
			ddl:  "create table mk_tinytext_mb3 (a tinytext character set utf8mb3 collate utf8mb3_unicode_ci not null, b int not null, unique key uq_full (a(85)), unique key uq_next (b))",
			sql:  "select b from mk_tinytext_mb3 where 1=0",
			want: []field{{"b", "b", "mk_tinytext_mb3", "mk_tinytext_mb3", 0x0005}},
		},
		{
			name: "tinytext_mb3_partial_prefix_84",
			ddl:  "create table mk_tinytext_mb3 (a tinytext character set utf8mb3 collate utf8mb3_unicode_ci not null, b int not null, unique key uq_part (a(84)), unique key uq_next (b))",
			sql:  "select a,b from mk_tinytext_mb3 where 1=0",
			want: []field{{"a", "a", "mk_tinytext_mb3", "mk_tinytext_mb3", 0x0015}, {"b", "b", "mk_tinytext_mb3", "mk_tinytext_mb3", 0x0003}},
		},
		{
			name: "aliased_enum_set",
			ddl:  specialDDL,
			sql:  "select a.e as enum_alias, a.s as set_alias from mk_special a where 1=0",
			want: []field{{"enum_alias", "e", "a", "mk_special", 0x0c | uint16(defines.ENUM_FLAG)}, {"set_alias", "s", "a", "mk_special", 0x08 | uint16(defines.SET_FLAG)}},
		},
		{
			name: "self_join_enum_set",
			ddl:  specialDDL,
			sql:  "select a.e as enum_alias, a.s as set_alias from mk_special a join mk_special b on a.id=b.id where 1=0",
			want: []field{{"enum_alias", "e", "a", "mk_special", 0x0c | uint16(defines.ENUM_FLAG)}, {"set_alias", "s", "a", "mk_special", 0x08 | uint16(defines.SET_FLAG)}},
		},
		{
			name: "view_join_enum_set",
			ddl:  specialDDL,
			view: true,
			// MySQL 8.0 view-origin preservation is separate from #34327. Leave
			// the view's table origin unspecified until that behavior is resolved.
			skipTableOrigin: true,
			sql:             "select a.e as enum_alias, a.s as set_alias from mk_view a join mk_special b on a.id=b.id where 1=0",
			want:            []field{{"enum_alias", "e", "", "", 0x0c | uint16(defines.ENUM_FLAG)}, {"set_alias", "s", "", "", 0x08 | uint16(defines.SET_FLAG)}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := sqlplan.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
			compiler := &resultKeyMetadataCompiler{MockCompilerContext: mock, tables: make(map[string]*pb.TableDef)}
			ddl := buildResultKeyMetadataPlan(t, compiler, tc.ddl)
			table := ddl.GetDdl().GetCreateTable().GetTableDef()
			require.NotNil(t, table)
			table.TblId = 9012
			table.DbName = "tpch"
			// Match engine.Attribute.PlanType when loading the DDL into the catalog.
			for _, col := range table.Cols {
				col.Typ.NotNullable = col.Default != nil && !col.Default.NullAbility
			}
			compiler.tables[table.Name] = table
			if tc.view {
				compiler.tables["mk_view"] = &pb.TableDef{
					TblId: 9013, Name: "mk_view", DbName: "tpch", TableType: catalog.SystemViewRel,
					ViewSql: &pb.ViewDef{View: `{"Stmt":"create view mk_view as select id,e,s from mk_special","DefaultDatabase":"tpch","lower_case_table_names":1}`},
				}
			}

			conn := &prepareResponseCaptureConn{}
			protocol, proc, stmt := newBinaryPrepareProtocolTestCaseWithConnAndContext(t, tc.sql, conn, compiler)
			defer protocol.Close()
			defer func() { proc.SetPrepareParams(nil); stmt.Close() }()
			protocol.capability &^= CLIENT_DEPRECATE_EOF
			require.NoError(t, protocol.SendPrepareResponse(t.Context(), stmt))
			packets := splitProtocolPackets(t, conn.writes)
			require.Len(t, packets, len(tc.want)+2)

			direct := buildResultKeyMetadataPlan(t, compiler, tc.sql)
			cols := sqlplan.GetResultColumnsFromPlan(direct)
			require.Len(t, cols, len(tc.want))
			cached, err := protocol.MakeColumnDefData(t.Context(), cols)
			require.NoError(t, err)
			require.Len(t, cached, len(cols))

			for i, want := range tc.want {
				col, err := colDef2MysqlColumn(t.Context(), cols[i])
				require.NoError(t, err)
				queryPacket := protocol.makeColumnDefinition41Payload(col, int(COM_QUERY))
				require.Equal(t, queryPacket, cached[i])
				require.Equal(t, queryPacket[HeaderOffset:], packets[i+1])
				for _, payload := range [][]byte{queryPacket[HeaderOffset:], packets[i+1]} {
					meta := parsePrepareColumnDefinition(t, payload)
					require.Equal(t, want.name, meta.name)
					require.Equal(t, want.flags, meta.flags)
					pos := 0
					require.Equal(t, "def", readPrepareLenEncString(t, payload, &pos))
					require.Equal(t, "tpch", readPrepareLenEncString(t, payload, &pos))
					table := readPrepareLenEncString(t, payload, &pos)
					orgTable := readPrepareLenEncString(t, payload, &pos)
					if !tc.skipTableOrigin {
						require.Equal(t, want.table, table)
						require.Equal(t, want.orgTable, orgTable)
					}
					require.Equal(t, want.name, readPrepareLenEncString(t, payload, &pos))
					require.Equal(t, want.orgName, readPrepareLenEncString(t, payload, &pos))
				}
			}
		})
	}
}
