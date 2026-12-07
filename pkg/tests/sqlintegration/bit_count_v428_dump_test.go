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

package sqlintegration

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

type bitCountArchiveManifest struct {
	CreateSQL string `json:"create_sql"`
	Relations []struct {
		Role    string `json:"role"`
		Objects []struct {
			FixturePath string `json:"fixture_path"`
		}
	}
}

func readBitCountArchive(t *testing.T, dir, checksum string) bitCountArchiveManifest {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	require.NoError(t, err)
	require.Equal(t, checksum, fmt.Sprintf("%x", sha256.Sum256(data)))
	var manifest bitCountArchiveManifest
	require.NoError(t, json.Unmarshal(data, &manifest))
	return manifest
}

type bitCountDumpSession struct {
	t    *testing.T
	ctx  context.Context
	conn *sql.Conn
}

func withBitCountDumpSession(t *testing.T, schema string, scenario func(bitCountDumpSession)) {
	t.Helper()
	runSQLIntegration(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		s := bitCountDumpSession{t, ctx, conn}
		s.exec("create database " + schema)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		s.exec("use " + schema)
		scenario(s)
	})
}

func (s bitCountDumpSession) exec(query string) {
	s.t.Helper()
	_, err := s.conn.ExecContext(s.ctx, query)
	require.NoError(s.t, err, query)
}

func (s bitCountDumpSession) scalar(query, want string) {
	s.t.Helper()
	var got string
	require.NoError(s.t, s.conn.QueryRowContext(s.ctx, query).Scan(&got), query)
	require.Equal(s.t, want, got, query)
}

func TestLoadV428BitCountArchive(t *testing.T) {
	const checksum = "3217cdc85ac5c07d7d736754945006b6a35295303ed5dfcdbc24af994d4e033b"
	archive := t.TempDir()
	require.NoError(t, os.CopyFS(archive, os.DirFS(filepath.Join("testdata", "bit_count_v428"))))
	manifest := readBitCountArchive(t, archive, checksum)
	require.Len(t, manifest.Relations, 1)
	require.Len(t, manifest.Relations[0].Objects, 1)
	objectPath := filepath.Join(archive, manifest.Relations[0].Objects[0].FixturePath)
	object, err := os.ReadFile(objectPath)
	require.NoError(t, err)
	require.NotEmpty(t, object)

	const schema = "bit_count_v428_dump"
	withBitCountDumpSession(t, schema, func(s bitCountDumpSession) {
		s.exec(manifest.CreateSQL)
		load := "load table t from '" + archive + "'"
		source := " with release 'v4.2.8' checksum '" + checksum + "'"
		_, err = s.conn.ExecContext(s.ctx, load)
		require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
		_, err = s.conn.ExecContext(s.ctx, load+" with release 'v4.2.8' checksum '"+strings.Repeat("0", 64)+"'")
		require.ErrorContains(t, err, "manifest checksum does not match")
		s.exec("create table wrong_schema like t")
		s.exec("alter table wrong_schema add column extra int")
		_, err = s.conn.ExecContext(s.ctx, "load table wrong_schema from '"+archive+"'"+source)
		require.ErrorContains(t, err, "target table schema does not match table dump")
		s.scalar("select count(*) from wrong_schema", "0")
		s.exec("alter table wrong_schema add column label varchar(8)")
		_, err = s.conn.ExecContext(s.ctx, "load table wrong_schema from '"+archive+"'"+source)
		require.ErrorContains(t, err, "requires numeric columns")
		s.exec("create table indexed_schema like t")
		s.exec("create index by_d on indexed_schema(d)")
		_, err = s.conn.ExecContext(s.ctx, "load table indexed_schema from '"+archive+"'"+source)
		require.ErrorContains(t, err, "target table schema does not match table dump")
		s.scalar("select count(*) from indexed_schema", "0")

		object[0] ^= 1
		require.NoError(t, os.WriteFile(objectPath, object, 0600))
		_, err = s.conn.ExecContext(s.ctx, load+source)
		require.ErrorContains(t, err, "object")
		require.ErrorContains(t, err, "does not match manifest checksum")
		s.scalar("select count(*) from t", "0")
		s.exec("insert into t(id,d,f) values(9,3.9,3.9)")
		s.scalar("select concat(x, ':', vx) from t where id=9", "2:2")
		s.exec("truncate table t")
		object[0] ^= 1
		require.NoError(t, os.WriteFile(objectPath, object, 0600))
		s.exec(load + source)
		s.scalar("select count(*) from t", "4")
		s.scalar("select count(*) from t where id=3 and s is null and x is null and v is null and vx is null", "1")
		s.scalar("select group_concat(concat_ws(':',id,s,x,v,vx) order by id) from t where id<>3", "1:1:1:1:1,2:64:64:64:64,4:1:1:1:1")
		s.exec("insert into t(id,d,f) values(5,3.9,3.9)")
		s.exec("update t set d=3.9,f=3.9 where id=3")
		s.scalar("select group_concat(concat_ws(':',id,s,x,v,vx) order by id) from t where id in (3,5)", "3:1:1:1:1,5:1:1:1:1")
	})
}

func TestLoadReleasedBitCountArithmeticArchives(t *testing.T) {
	for _, tc := range []struct {
		release, fixture, checksum string
	}{
		{"v4.2.8", "v428", "b595729041f35963ec9018bda2fec645630ae83ce78134376a56d478e165a7b0"},
		{"v4.2.9", "v429", "09f0e2edfb0eb78b6c55a5abd3136b9da2ffe76b57ac02a60af14445a7939477"},
	} {
		t.Run(tc.release, func(t *testing.T) {
			archive, err := filepath.Abs(filepath.Join("testdata", "bit_count_release_arithmetic", tc.fixture))
			require.NoError(t, err)
			manifest := readBitCountArchive(t, archive, tc.checksum)
			withBitCountDumpSession(t, "bit_count_release_arithmetic", func(s bitCountDumpSession) {
				s.exec(manifest.CreateSQL)
				const firstRow = "select concat_ws(':',direct,nested,virtual_bits) from t where id=1"
				s.exec("insert into t(id,d) values (1,3.9)")
				s.scalar(firstRow, "2:6:3")
				s.exec("truncate table t")
				load := "load table t from '" + archive + "'"
				_, err = s.conn.ExecContext(s.ctx, load)
				require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
				_, err = s.conn.ExecContext(s.ctx, load+" with release 'v4.1.9' checksum '"+tc.checksum+"'")
				require.ErrorContains(t, err, "requires a supported v4.2 GA release")
				s.scalar("select count(*) from t", "0")
				s.exec(load + " with release '" + tc.release + "' checksum '" + tc.checksum + "'")
				s.scalar(firstRow, "1:4:2")
				s.scalar("select count(*) from t where id=2 and direct is null and nested is null and virtual_bits is null", "1")
				s.scalar("select concat_ws(':',direct,nested,virtual_bits) from t where id=3", "64:130:65")
				s.exec("insert into t(id,d) values (4,3.9)")
				s.exec("update t set d=3.9 where id=2")
				s.scalar("select group_concat(concat_ws(':',id,direct,nested,virtual_bits) order by id) from t where id in (2,4)", "2:1:4:2,4:1:4:2")
			})
		})
	}
}

func TestLoadReleasedBitCountBoundedExpressions(t *testing.T) {
	const subtractionChecksum = "d9ba4db87bf7a6cfa5dba70957e4a2d38e63397fa9a4e858c63854619f8e0314"
	const betweenChecksum = "8dfbda1bf6ee4d99888da3f36ac0904cd717429f4a1e480419bdec5053a516b2"
	fixtures, err := filepath.Abs(filepath.Join("testdata", "bit_count_release_arithmetic"))
	require.NoError(t, err)
	subtraction := filepath.Join(fixtures, "subtraction_v428")
	between := filepath.Join(fixtures, "between_v429")
	subtractionManifest := readBitCountArchive(t, subtraction, subtractionChecksum)
	betweenManifest := readBitCountArchive(t, between, betweenChecksum)

	withBitCountDumpSession(t, "bit_count_bounded_v1", func(s bitCountDumpSession) {
		s.exec(subtractionManifest.CreateSQL)
		s.exec(betweenManifest.CreateSQL)
		for _, filename := range []string{
			"load table subtract from '" + subtraction + "'",
			"load table between_check from '" + between + "'",
		} {
			_, err := s.conn.ExecContext(s.ctx, filename)
			require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
		}
		s.scalar("select count(*) from subtract", "0")
		s.scalar("select count(*) from between_check", "0")
		s.exec("load table subtract from '" + subtraction + "' with release 'v4.2.8' checksum '" + subtractionChecksum + "'")
		s.scalar("select count(*) from subtract where (id=1 and c=63) or (id=2 and c=0) or (id=3 and c is null) or (id=4 and c=64)", "4")
		s.exec("insert into subtract(id,d) values (5,3.9)")
		s.exec("update subtract set d=-0.6 where id=1")
		s.scalar("select group_concat(concat_ws(':',id,c) order by id) from subtract where id in(1,5)", "1:0,5:63")

		s.exec("load table between_check from '" + between + "' with release 'v4.2.9' checksum '" + betweenChecksum + "'")
		s.scalar("select count(*) from between_check where (id=1 and d=3.9) or (id=2 and d=1.0) or (id=3 and d is null) or (id=4 and d=0)", "4")
		s.exec("insert into between_check values (5,3.9),(6,null)")
		_, err = s.conn.ExecContext(s.ctx, "insert into between_check values (7,2.9)")
		require.ErrorContains(t, err, "Check constraint 'bw' is violated")
		_, err = s.conn.ExecContext(s.ctx, "update between_check set d=2.9 where id=5")
		require.ErrorContains(t, err, "Check constraint 'bw' is violated")
		s.scalar("select count(*) from between_check where (id=5 and d=3.9) or (id=6 and d is null)", "2")
		s.scalar("select count(*) from between_check", "6")
	})
}

func TestLoadReleasedBitCountDateArchives(t *testing.T) {
	const keyedChecksum = "e6d49398be85f7c66aa59d673a858f3a03a3a33e1a68f8bc33ec2f4ed68fab50"
	const nullableChecksum = "091b847fdb3aa92f6c982161b3da2334ed1516ffbbe475701024591e57536e0a"
	fixtures, err := filepath.Abs(filepath.Join("testdata", "bit_count_release_date_default"))
	require.NoError(t, err)
	keyed := filepath.Join(fixtures, "keyed_date_v428")
	nullable := filepath.Join(fixtures, "nullable_date_v429")
	keyedManifest := readBitCountArchive(t, keyed, keyedChecksum)
	nullableManifest := readBitCountArchive(t, nullable, nullableChecksum)

	withBitCountDumpSession(t, "bit_count_release_date", func(s bitCountDumpSession) {
		s.exec(keyedManifest.CreateSQL)
		s.exec(nullableManifest.CreateSQL)
		keyedLoad := "load table dated_keyed from '" + keyed + "'"
		_, err := s.conn.ExecContext(s.ctx, keyedLoad)
		require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
		s.scalar("select count(*) from dated_keyed", "0")
		s.exec(keyedLoad + " with release 'v4.2.8' checksum '" + keyedChecksum + "'")
		s.scalar("select concat(id, ':', b) from dated_keyed force index(ix_stamp) where stamp='2024-02-29'", "1:1")
		s.exec("insert into dated_keyed(id,d,stamp) values(1,3.9,'2024-04-01')")
		_, err = s.conn.ExecContext(s.ctx, "insert into dated_keyed(id,d,stamp) values(1,3.9,'2024-04-01')")
		require.ErrorContains(t, err, "Duplicate entry")
		s.exec("update dated_keyed set stamp='2024-04-02',d=-0.6 where id=1 and stamp='2024-04-01'")
		s.scalar("select count(*) from dated_keyed force index(ix_stamp) where stamp='2024-04-01'", "0")
		s.scalar("select concat(id, ':', b) from dated_keyed force index(ix_stamp) where stamp='2024-04-02'", "1:64")

		nullableSource := " from '" + nullable + "' with release 'v4.2.9' checksum '" + nullableChecksum + "'"
		s.exec("create table wrong_date (id int primary key, d double, stamp int, b bigint as (bit_count(cast(d as double))) stored)")
		_, err = s.conn.ExecContext(s.ctx, "load table wrong_date"+nullableSource)
		require.ErrorContains(t, err, "target table schema does not match table dump")
		s.scalar("select count(*) from wrong_date", "0")
		s.exec("load table dated" + nullableSource)
		s.scalar("select count(*) from dated where id=2 and stamp is null and b=64", "1")
		s.exec("insert into dated(id,d,stamp) values(4,3.9,'2024-04-01')")
		s.scalar("select concat(stamp, ':', b) from dated where id=4", "2024-04-01:1")
	})
}

func TestLoadReleasedFoldedBitCountDefaults(t *testing.T) {
	fixtures, err := filepath.Abs(filepath.Join("testdata", "bit_count_release_date_default"))
	require.NoError(t, err)
	withBitCountDumpSession(t, "bit_count_release_default", func(s bitCountDumpSession) {
		for _, tc := range []struct {
			release, fixture, table, checksum, current, released string
		}{
			{"v4.2.8", "double_default_v428", "folded_double", "3244447556f62e8833135f436167fc02d67f5a61769f5813729a2566137f4547", "2", "1"},
			{"v4.2.9", "arithmetic_default_v429", "folded_arithmetic", "00051598abed6cfac84ee3dae97f333f07fec2cc33ca6cd4d3775581c02db67d", "62", "63"},
			{"v4.2.8", "string_default_v428", "folded_string", "83debc0d7e2ec8d5fd9f22ee51232b9970dfc3fb0e328cedea3f5325523f356a", "", ""},
		} {
			archive := filepath.Join(fixtures, tc.fixture)
			manifest := readBitCountArchive(t, archive, tc.checksum)
			s.exec(manifest.CreateSQL)
			load := "load table " + tc.table + " from '" + archive + "'"
			_, err := s.conn.ExecContext(s.ctx, load)
			require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
			s.scalar("select count(*) from "+tc.table, "0")
			qualified := load + " with release '" + tc.release + "' checksum '" + tc.checksum + "'"
			if tc.released == "" {
				_, err = s.conn.ExecContext(s.ctx, qualified)
				require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
				s.scalar("select count(*) from "+tc.table, "0")
				continue
			}
			s.exec("insert into " + tc.table + "(id) values(1)")
			s.scalar("select b from "+tc.table+" where id=1", tc.current)
			s.exec("truncate table " + tc.table)
			s.exec(qualified)
			s.scalar("select b from "+tc.table+" where id=1", tc.released)
			s.exec("insert into " + tc.table + "(id) values(10)")
			s.exec("insert into " + tc.table + "(id,b) values(11,8),(12,null)")
			s.scalar("select b from "+tc.table+" where id=10", tc.released)
			s.scalar("select b from "+tc.table+" where id=11", "8")
			s.scalar("select count(*) from "+tc.table+" where id=12 and b is null", "1")
		}
	})
}

func TestLoadReleasedBitCountNativeAndSignedArchives(t *testing.T) {
	fixtures, err := filepath.Abs(filepath.Join("testdata", "bit_count_release_native"))
	require.NoError(t, err)
	withBitCountDumpSession(t, "bit_count_release_native", func(s bitCountDumpSession) {
		s.exec("set time_zone='+00:00'")
		load := func(fixture, table, release, checksum string) {
			t.Helper()
			archive := filepath.Join(fixtures, fixture)
			manifest := readBitCountArchive(t, archive, checksum)
			s.exec(manifest.CreateSQL)
			query := "load table " + table + " from '" + archive + "'"
			_, err := s.conn.ExecContext(s.ctx, query)
			require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
			s.scalar("select count(*) from "+table, "0")
			_, err = s.conn.ExecContext(s.ctx, query+" with release 'v4.2.99' checksum '"+checksum+"'")
			require.ErrorContains(t, err, "requires a supported v4.2 GA release")
			s.exec("drop table " + table)
			s.exec(query + " with release '" + release + "' checksum '" + checksum + "'")
		}

		load("earliest_temporal", "temporal", "v4.2.0", "29a1a7dd89f590c956b2e5be5a8e68b188ac62909861f611a6be3616d60a7351")
		s.scalar("select concat(elapsed, ':', b) from temporal where id=1", "-12:34:56.123456:1")
		s.scalar("select count(*) from temporal where id=3 and elapsed is null and instant_at is null and b is null", "1")
		s.exec("update temporal set d=3.9, elapsed='01:02:03.123456' where id=3")
		s.scalar("select concat(elapsed, ':', b) from temporal where id=3", "01:02:03.123456:1")

		load("earliest_default", "folded", "v4.2.0", "e5e0e29d7b8b1633c136f5c6a68bb006385bfeed4668f43f240dd343e75b34f4")
		s.exec("insert into folded(id) values (2)")
		s.scalar("select b from folded where id=2", "1")

		load("signed", "negated", "v4.2.7", "9d0a57af2ee5c10872c8f44c1ca830bc932f79fe47ccc67a3a046b18b81e471e")
		s.scalar("select concat_ws(':',b,p,fb) from negated where id=1", "62:1:62")
		s.scalar("select count(*) from negated where id=3 and b is null and p is null and fb is null", "1")
		s.exec("insert into negated(id,d,f) values (20,-3.9,-3.9)")
		s.scalar("select concat_ws(':',b,p,fb) from negated where id=20", "1:62:1")

		load("indexed_temporal", "temporal_keys", "v4.2.8", "fc9885df805abc7841b521156b76262ea7506b96e64352542e44a9b0f0b2e7da")
		const lookup = "from temporal_keys force index(ix_time_at) where local_at='2024-02-29 01:02:03.654321'"
		s.scalar("select b "+lookup+" and elapsed='-12:34:56.123456'", "1")
		s.exec("update temporal_keys set elapsed='00:01:00.000001',d=-0.6 where local_at='2024-02-29 01:02:03.654321'")
		s.scalar("select count(*) "+lookup+" and elapsed='-12:34:56.123456'", "0")
		s.scalar("select b "+lookup+" and elapsed='00:01:00.000001'", "64")

		load("native_scalars", "native", "v4.2.9", "808abe57249709cd7ddab3d7ae9bf9e1a6561004c976e0a0137e668d0216906c")
		s.scalar("select concat_ws(':',yr,cast(flag as signed),hex(fixed_val),hex(bytes_val),b) from native where id=1", "2024:1:41000000:FF0012:1")
		s.exec("update native set d=-0.6 where id=1")
		s.scalar("select b from native where id=1", "64")
	})
}

func TestLoadReleasedBitCountJSONAndVectorArchives(t *testing.T) {
	const (
		release            = "v4.2.8-hotfix-20261114"
		nativeChecksum     = "a3da8e99251fa7da6a49838e78cfb4899cee740ce5f7635c439039c6387ec6d9"
		expressionChecksum = "c66771e2ab8db06a23f044ed933c2e39fe81fac67e41406320322e0114498e99"
	)
	fixtures, err := filepath.Abs(filepath.Join("testdata", "bit_count_release_native"))
	require.NoError(t, err)
	native := filepath.Join(fixtures, "hotfix_json_vectors")
	expression := filepath.Join(fixtures, "json_collation_expression")
	nativeManifest := readBitCountArchive(t, native, nativeChecksum)
	expressionManifest := readBitCountArchive(t, expression, expressionChecksum)

	withBitCountDumpSession(t, "bit_count_release_json_vectors", func(s bitCountDumpSession) {
		const table = "native_doc_vec"
		load := "load table " + table + " from '" + native + "'"
		source := " with release '" + release + "' checksum '" + nativeChecksum + "'"
		s.exec(nativeManifest.CreateSQL)
		_, err := s.conn.ExecContext(s.ctx, load+" with release 'v4.2.8-hotfix-20261115' checksum '"+nativeChecksum+"'")
		require.ErrorContains(t, err, "requires a supported v4.2 GA release")
		s.scalar("select count(*) from native_doc_vec", "0")

		wrongWidth := strings.Replace(nativeManifest.CreateSQL, "CREATE TABLE "+table, "CREATE TABLE wrong_width", 1)
		wrongWidth = strings.Replace(wrongWidth, "VECF32(3)", "VECF32(2)", 1)
		s.exec(wrongWidth)
		_, err = s.conn.ExecContext(s.ctx, "load table wrong_width from '"+native+"'"+source)
		require.ErrorContains(t, err, "target table schema does not match table dump")
		s.scalar("select count(*) from wrong_width", "0")

		s.exec("insert into native_doc_vec(id,k,d) values (8,18,3.9)")
		s.scalar("select b from native_doc_vec where id=8", "2")
		s.exec("drop table " + table)
		s.exec(load + source)
		s.scalar("select b from native_doc_vec force index(by_k) where k=11", "1")
		s.scalar("select v4 from native_doc_vec where id=1", "[1.25, -2.5, 3]")
		var v8 string
		err = s.conn.QueryRowContext(s.ctx, "select v8 from native_doc_vec where id=1").Scan(&v8)
		require.NoError(t, err)
		var vector []float64
		require.NoError(t, json.Unmarshal([]byte(v8), &vector))
		require.Equal(t, []float64{1e-100, 2.25}, vector)
		s.scalar("select count(*) from native_doc_vec where id=2 and doc is not null and v4 is null", "1")
		s.scalar("select count(*) from native_doc_vec where id=3 and doc is null and v8 is null and b is null", "1")
		s.exec("insert into native_doc_vec(id,k,d,doc,v4,v8) values (8,18,3.9,'{\"kind\":\"new\"}','[1,2,3]','[0.5,2.25]')")
		s.scalar("select b from native_doc_vec force index(by_k) where k=18", "1")
		s.scalar("select v8 from native_doc_vec where id=8", "[0.5, 2.25]")

		s.exec(expressionManifest.CreateSQL)
		_, err = s.conn.ExecContext(s.ctx, "load table native_expression from '"+expression+
			"' with release 'v4.2.8' checksum '"+expressionChecksum+"'")
		require.ErrorContains(t, err, "requires a collation-independent schema")
		s.scalar("select count(*) from native_expression", "0")
	})
}

func TestLoadReleasedBitCountBytewiseArchives(t *testing.T) {
	const (
		indexedChecksum  = "a5317e5a4662136909cfdfbe1370e10601bd7abfd809ede3b7dc94091727a546"
		hotfixChecksum   = "1bcf7ce113f2f4b23493802f6a8c4cac91ce3256b4863a87373d1b133dffca3f"
		checkChecksum    = "acb14ae91c723b1b2f038694267d7b89939556f4983b1afbecd0841f8d77fcae"
		compoundChecksum = "c4b498f68d237f5fcb066fb016bbda2468eb98658164f1dbc8952f1d9416dc0d"
	)
	fixtures, err := filepath.Abs(filepath.Join("testdata", "bit_count_release_bytewise"))
	require.NoError(t, err)
	indexed := filepath.Join(fixtures, "indexed_v428")
	hotfix := filepath.Join(fixtures, "mixed_hotfix_v421")
	textCheck := filepath.Join(fixtures, "text_check_v428")
	compound := filepath.Join(fixtures, "compound_check_v428")
	indexedManifest := readBitCountArchive(t, indexed, indexedChecksum)
	hotfixManifest := readBitCountArchive(t, hotfix, hotfixChecksum)
	checkManifest := readBitCountArchive(t, textCheck, checkChecksum)
	compoundManifest := readBitCountArchive(t, compound, compoundChecksum)
	const bytewise = " COLLATE=utf8mb4_bin"

	withBitCountDumpSession(t, "bit_count_release_bytewise", func(s bitCountDumpSession) {
		s.exec(indexedManifest.CreateSQL + bytewise)
		s.exec("load table mixed_indexed from '" + indexed + "' with release 'v4.2.8' checksum '" + indexedChecksum + "'")
		s.scalar("select concat_ws(':', b, payload='a', payload='A ') from mixed_indexed force index(by_k) where k=1", "1:0:0")
		s.scalar("select count(*) from mixed_indexed where id=3 and b is null and payload='A ' and payload<>'A'", "1")
		s.exec("insert into mixed_indexed(id,d,payload,k) values (9,3.9,'A ',9)")
		s.scalar("select concat_ws(':', b, payload='A ', payload='A') from mixed_indexed force index(by_k) where k=9", "1:1:0")

		s.exec(hotfixManifest.CreateSQL + bytewise)
		load := "load table mixed from '" + hotfix + "'"
		_, err := s.conn.ExecContext(s.ctx, load+" with release 'v4.2.1-hotfix-20261104' checksum '"+hotfixChecksum+"'")
		require.ErrorContains(t, err, "requires a supported v4.2 GA release")
		s.scalar("select count(*) from mixed", "0")
		s.exec(load + " with release 'v4.2.1-hotfix-20261103' checksum '" + hotfixChecksum + "'")
		s.exec("update mixed set d=3.9,payload='a' where id=3")
		s.scalar("select concat_ws(':', b, payload='A', payload='a') from mixed where id=3", "1:0:1")

		wrong := strings.Replace(hotfixManifest.CreateSQL, "CREATE TABLE mixed ", "CREATE TABLE wrong_collation ", 1)
		require.NotEqual(t, hotfixManifest.CreateSQL, wrong)
		s.exec(wrong + " COLLATE=utf8mb4_general_ci")
		_, err = s.conn.ExecContext(s.ctx, "load table wrong_collation from '"+hotfix+
			"' with release 'v4.2.1-hotfix-20261103' checksum '"+hotfixChecksum+"'")
		require.ErrorContains(t, err, "bytewise VARCHAR")
		s.scalar("select count(*) from wrong_collation", "0")

		checkLoad := "load table text_check from '" + textCheck + "'"
		s.exec(checkManifest.CreateSQL + bytewise)
		_, err = s.conn.ExecContext(s.ctx, checkLoad)
		require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
		s.scalar("select count(*) from text_check", "0")
		s.exec(checkLoad + " with release 'v4.2.8' checksum '" + checkChecksum + "'")
		s.scalar("select count(*) from text_check", "6")
		s.exec("insert into text_check(id,d,payload) values (10,3.9,'FORBIDDEN'),(11,3.9,'forbidden '),(12,null,null)")
		s.scalar("select count(*) from text_check where id in (10,11) and b=1", "2")
		s.scalar("select count(*) from text_check where id=12 and payload is null and b is null", "1")
		_, err = s.conn.ExecContext(s.ctx, "update text_check set payload='forbidden' where id=10")
		require.ErrorContains(t, err, "Check constraint 'txt_ok' is violated")
		s.scalar("select payload from text_check where id=10", "FORBIDDEN")

		s.exec(compoundManifest.CreateSQL + bytewise)
		s.exec("load table compound from '" + compound + "' with release 'v4.2.8' checksum '" + compoundChecksum + "'")
		s.scalar("select count(*) from compound", "4")
		s.exec("insert into compound(id,d,payload) values (10,3.9,'ok'),(11,null,'allowed')")
		s.scalar("select b from compound where id=10", "1")
		s.scalar("select count(*) from compound where id=11 and b is null", "1")
		for _, values := range []string{"(12,-0.6,'ok')", "(12,3.9,'forbidden')"} {
			_, err = s.conn.ExecContext(s.ctx, "insert into compound(id,d,payload) values "+values)
			require.ErrorContains(t, err, "constraint violation")
		}
		s.scalar("select count(*) from compound where id=12", "0")
	})
}

func TestLoadReleasedBitCountBytewiseNullChecks(t *testing.T) {
	fixtures, err := filepath.Abs(filepath.Join("testdata", "bit_count_release_bytewise"))
	require.NoError(t, err)
	cases := []struct {
		name, checksum, want, refusal string
	}{
		{name: "text_null", checksum: "97be54d010c37aa81b22545ceea0b5b5133dc09628dda5b66b35a99164e1d27b", want: "2"},
		{name: "text_not_null", checksum: "e2c2d09493e3a10a87b6a45cb7ae45b9969bd061a1ec538ba588e1e8853aec1f", want: "2"},
		{name: "reported_text_null", checksum: "1a90a0844a26a17e28e733569529c58e8f5dec499f7d906e4bb51b8f5f4c5437", want: "2"},
		{name: "compound_text_null", checksum: "56595ceef1b563234ba7bbc10f71c015d49c86dd0c0d7c055c4a7c656ff044f6", want: "4"},
		{name: "text_null_aliases", checksum: "67662c44b3a177313e0ee9061e9ca47684b8fa0ccdbb9cc2acbf6b94e46e907f", want: "2"},
		{name: "null_with_cast", checksum: "d027f7b600e1381975fa41f6773963644b0952cc38c8c06862483317e2f1f275", refusal: "requires a collation-independent schema"},
		{name: "null_with_function", checksum: "f26d327270730e772d605c67b8e94cb0caf95913890e4fe2d00c4bd172b78031", refusal: "requires a collation-independent schema"},
		{name: "text_null_alias_ops", checksum: "c16dbb86ccfd0d9ee90bbd01b88f0a27cf33c9ce92080ff4956be82594fafad3", want: "2"},
	}

	withBitCountDumpSession(t, "bit_count_bytewise_null_checks", func(s bitCountDumpSession) {
		for _, tc := range cases {
			archive := filepath.Join(fixtures, tc.name)
			manifest := readBitCountArchive(t, archive, tc.checksum)
			s.exec(manifest.CreateSQL + " COLLATE=utf8mb4_bin")
			load := fmt.Sprintf("load table %s from '%s' with release 'v4.2.8' checksum '%s'", tc.name, archive, tc.checksum)
			_, err := s.conn.ExecContext(s.ctx, load)
			if tc.refusal != "" {
				require.ErrorContains(t, err, tc.refusal)
				s.scalar("select count(*) from "+tc.name, "0")
				continue
			}
			require.NoError(t, err, load)
			s.scalar("select count(*) from "+tc.name, tc.want)
		}

		s.exec("insert into text_null(id,d,payload) values (10,-0.6,null)")
		s.scalar("select b from text_null where id=10 and payload is null", "64")
		_, err := s.conn.ExecContext(s.ctx, "insert into text_null(id,d,payload) values (11,3.9,'present')")
		require.ErrorContains(t, err, "constraint violation")

		s.exec("insert into text_not_null(id,d,payload) values (10,3.9,'')")
		s.scalar("select b from text_not_null where id=10 and payload=''", "1")
		_, err = s.conn.ExecContext(s.ctx, "insert into text_not_null(id,d,payload) values (11,3.9,null)")
		require.ErrorContains(t, err, "constraint violation")

		s.exec("insert into reported_text_null(id,d,payload) values (10,3.9,'FORBIDDEN'),(11,-0.6,null)")
		s.scalar("select b from reported_text_null where id=11 and payload is null", "64")
		_, err = s.conn.ExecContext(s.ctx, "insert into reported_text_null(id,d,payload) values (12,3.9,'forbidden')")
		require.ErrorContains(t, err, "constraint violation")

		s.exec("insert into compound_text_null(id,d,payload) values (10,3.9,'ok'),(11,-0.6,null)")
		s.scalar("select b from compound_text_null where id=10", "1")
		s.scalar("select b from compound_text_null where id=11", "64")
		_, err = s.conn.ExecContext(s.ctx, "insert into compound_text_null(id,d,payload) values (12,-0.6,'ok')")
		require.ErrorContains(t, err, "constraint violation")

		s.exec("insert into text_null_aliases(id,d,payload) values (10,-0.6,null),(-1,3.9,'ok')")
		s.scalar("select b from text_null_aliases where id=10", "64")
		s.scalar("select b from text_null_aliases where id=-1", "1")
		_, err = s.conn.ExecContext(s.ctx, "insert into text_null_aliases(id,d,payload) values (0,3.9,null)")
		require.ErrorContains(t, err, "constraint violation")
		_, err = s.conn.ExecContext(s.ctx, "update text_null_aliases set payload=null where id=-1")
		require.ErrorContains(t, err, "constraint violation")
		s.scalar("select payload from text_null_aliases where id=-1", "ok")

		s.exec("insert into text_null_alias_ops(id,d,payload) values (10,3.9,'ok'),(11,-0.6,null)")
		s.scalar("select b from text_null_alias_ops where id=10", "1")
		s.scalar("select b from text_null_alias_ops where id=11", "64")
		_, err = s.conn.ExecContext(s.ctx, "insert into text_null_alias_ops(id,d,payload) values (12,-0.6,'ok')")
		require.ErrorContains(t, err, "constraint violation")
	})
}

func TestLoadReleasedBitCountIntegerComparisons(t *testing.T) {
	dir, err := filepath.Abs(filepath.Join("testdata", "bit_count_release_integer_checks"))
	require.NoError(t, err)
	withBitCountDumpSession(t, "bit_count_integer_checks", func(s bitCountDumpSession) {
		for _, tc := range []struct {
			name, checksum, rows string
		}{
			{name: "integer_peers", checksum: "6610e2327c8f59e3e2b6583e17b3a6405db906c1d32f05e531b796b028847130", rows: "3"},
			{name: "out_of_range", checksum: "92d0e054027140a363614c2afd0e3bdabfd4eba5ff71c874a5d45b38351458e8", rows: "1"},
			{name: "wide_peers", checksum: "1ba20d7ff8dc3970fa09ef6645f9c18d936ccae4823726018323eb32f73e86f2", rows: "3"},
			{name: "mixed_uint64", checksum: "878aa58e7f44a80b58901037c98f88cf6b909e225eac59c554938b823d492ead"},
		} {
			path := filepath.Join(dir, tc.name)
			manifest := readBitCountArchive(t, path, tc.checksum)
			s.exec(manifest.CreateSQL)
			load := fmt.Sprintf("load table %s from '%s' with release 'v4.2.9' checksum '%s'", tc.name, path, tc.checksum)
			if tc.rows == "" {
				_, err := s.conn.ExecContext(s.ctx, load)
				require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
				s.scalar("select count(*) from "+tc.name, "0")
				continue
			}
			s.exec(load)
			s.scalar("select count(*) from "+tc.name, tc.rows)
		}

		// The archived SMALLINT predicate compares in BIGINT. Writes at both
		// SMALLINT endpoints and a NULL preserve the released CHECK and count.
		s.exec("insert into out_of_range(id,s,d) values (10,-32768,3.9),(11,32767,3.9),(12,null,null)")
		s.scalar("select count(*) from out_of_range where id in (10,11) and b=1", "2")
		s.scalar("select count(*) from out_of_range where id=12 and b is null", "1")
		_, err := s.conn.ExecContext(s.ctx, "update out_of_range set d=2.9 where id=11")
		require.ErrorContains(t, err, "constraint violation")
		s.scalar("select count(*) from out_of_range where id=11 and d=3.9 and b=1", "1")

		s.exec("insert into wide_peers(id,s,u,z,w,d) values (10,32767,65535,-9223372036854775808,18446744073709551615,3.9)")
		s.scalar("select count(*) from wide_peers where id=10 and b=1 and w=18446744073709551615", "1")
		s.exec("insert into integer_peers(id,s,u,d) values (10,-2,0,3.9),(11,2,18446744073709551615,3.9),(12,null,null,null)")
		s.scalar("select count(*) from integer_peers where id in (10,11) and b=1", "2")
		s.scalar("select count(*) from integer_peers where id=12 and b is null", "1")
		for _, values := range []string{"1,0,3.9", "-3,0,3.9", "3,0,3.9", "-32768,0,3.9", "32767,0,3.9", "0,4,3.9", "0,0,-0.6"} {
			_, err := s.conn.ExecContext(s.ctx, "insert into integer_peers(id,s,u,d) values (13,"+values+")")
			require.ErrorContains(t, err, "constraint violation")
		}
		s.scalar("select count(*) from integer_peers where id=13", "0")
	})
}

func TestLoadV428BitCountCheckArchive(t *testing.T) {
	const checksum = "3f94f1bba745eb421a471bf33c31829c9c58800b323a92adec0e1e8d269a0b6c"
	archive, err := filepath.Abs(filepath.Join("testdata", "bit_count_v428_check_index", "check"))
	require.NoError(t, err)
	manifest := readBitCountArchive(t, archive, checksum)
	require.Len(t, manifest.Relations, 1)

	withBitCountDumpSession(t, "bit_count_v428_check", func(s bitCountDumpSession) {
		s.exec(manifest.CreateSQL)
		_, err := s.conn.ExecContext(s.ctx, "insert into checked values (9,3.9)")
		require.ErrorContains(t, err, "Check constraint 'accepted_bits' is violated")
		s.exec("insert into checked values (9,2.9)")
		s.exec("truncate table checked")
		load := "load table checked from '" + archive + "'"
		_, err = s.conn.ExecContext(s.ctx, load)
		require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
		s.scalar("select count(*) from checked", "0")

		s.exec(load + " with release 'v4.2.8' checksum '" + checksum + "'")
		s.scalar("select count(*) from checked where (id=1 and d=3.9) or (id=2 and d=1.0) or (id=3 and d is null)", "3")
		s.exec("insert into checked values (4,3.9)")
		_, err = s.conn.ExecContext(s.ctx, "insert into checked values (5,2.9)")
		require.ErrorContains(t, err, "Check constraint 'accepted_bits' is violated")
		_, err = s.conn.ExecContext(s.ctx, "update checked set d=2.9 where id=4")
		require.ErrorContains(t, err, "Check constraint 'accepted_bits' is violated")
		s.scalar("select count(*) from checked where id=4 and d=3.9", "1")
		s.scalar("select count(*) from checked", "4")

		const anonymousChecksum = "39778eb84b21fa2cd326751b38f260d13afb9f50b53eec1774d0b2be2e162906"
		anonymousArchive, err := filepath.Abs(filepath.Join("testdata", "bit_count_v428_check_index", "anonymous_check"))
		require.NoError(t, err)
		anonymous := readBitCountArchive(t, anonymousArchive, anonymousChecksum)
		s.exec(anonymous.CreateSQL)
		anonymousSource := " from '" + anonymousArchive + "' with release 'v4.2.8' checksum '" + anonymousChecksum + "'"
		s.exec("load table declared" + anonymousSource)
		s.scalar("select count(*) from declared where id=1 and d=3.9", "1")
		s.exec("insert into declared values (2,3.9)")
		_, err = s.conn.ExecContext(s.ctx, "update declared set d=2.9 where id=2")
		require.ErrorContains(t, err, "Check constraint 'declared_chk_1' is violated")

		s.exec("create table wrong_check (id int primary key, d double, constraint different_bits check (bit_count(cast(d as double)) < 2))")
		_, err = s.conn.ExecContext(s.ctx, "load table wrong_check"+anonymousSource)
		require.ErrorContains(t, err, "target table schema does not match table dump")
		s.scalar("select count(*) from wrong_check", "0")
	})
}

func TestLoadV428BitCountCompoundCheckArchive(t *testing.T) {
	const checksum = "fa7928d9a340e9046b4bc6c20a3e533906397a71ca1c6bd03cade56ea98f7fe3"
	archive, err := filepath.Abs(filepath.Join("testdata", "bit_count_v428_check_index", "compound_check"))
	require.NoError(t, err)
	manifest := readBitCountArchive(t, archive, checksum)

	withBitCountDumpSession(t, "bit_count_v428_compound_check", func(s bitCountDumpSession) {
		s.exec(manifest.CreateSQL)
		_, err := s.conn.ExecContext(s.ctx, "insert into compound values (9,3.9)")
		require.ErrorContains(t, err, "Check constraint 'compound_and' is violated")
		s.exec("insert into compound values (9,2.9)")
		s.exec("truncate table compound")
		load := "load table compound from '" + archive + "'"
		_, err = s.conn.ExecContext(s.ctx, load)
		require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
		s.scalar("select count(*) from compound", "0")

		s.exec(load + " with release 'v4.2.8' checksum '" + checksum + "'")
		s.scalar("select count(*) from compound where (id=1 and d=3.9) or (id=2 and d=1.0) or (id=3 and d is null) or (id=4 and d=0)", "4")
		s.exec("insert into compound values (5,3.9),(6,null)")
		_, err = s.conn.ExecContext(s.ctx, "insert into compound values (7,2.9)")
		require.ErrorContains(t, err, "Check constraint 'compound_and' is violated")
		_, err = s.conn.ExecContext(s.ctx, "update compound set d=2.9 where id=5")
		require.ErrorContains(t, err, "Check constraint 'compound_and' is violated")
		s.scalar("select count(*) from compound where (id=5 and d=3.9) or (id=6 and d is null)", "2")
		s.scalar("select count(*) from compound", "6")
	})
}

func TestLoadV428BitCountSecondaryIndexArchive(t *testing.T) {
	const checksum = "18d02dcbda4c26152cadfac1d8e074c132ff9285fc4844ccda1ec1c5d82b958e"
	archive := t.TempDir()
	require.NoError(t, os.CopyFS(archive, os.DirFS(filepath.Join("testdata", "bit_count_v428_check_index", "index"))))
	manifest := readBitCountArchive(t, archive, checksum)
	require.Len(t, manifest.Relations, 2)
	require.Equal(t, "index", manifest.Relations[1].Role)
	require.Len(t, manifest.Relations[1].Objects, 1)
	indexPath := filepath.Join(archive, manifest.Relations[1].Objects[0].FixturePath)
	object, err := os.ReadFile(indexPath)
	require.NoError(t, err)
	require.NotEmpty(t, object)

	withBitCountDumpSession(t, "bit_count_v428_index", func(s bitCountDumpSession) {
		s.exec(manifest.CreateSQL)
		source := " from '" + archive + "' with release 'v4.2.8' checksum '" + checksum + "'"
		s.exec("create table wrong_index (id int primary key, d double, s bigint as (bit_count(cast(d as double))) stored, key ix_d(id))")
		_, err := s.conn.ExecContext(s.ctx, "load table wrong_index"+source)
		require.ErrorContains(t, err, "target table schema does not match table dump")
		s.scalar("select count(*) from wrong_index", "0")

		object[0] ^= 1
		require.NoError(t, os.WriteFile(indexPath, object, 0600))
		_, err = s.conn.ExecContext(s.ctx, "load table indexed"+source)
		require.ErrorContains(t, err, "object")
		require.ErrorContains(t, err, "does not match manifest checksum")
		s.scalar("select count(*) from indexed", "0")
		object[0] ^= 1
		require.NoError(t, os.WriteFile(indexPath, object, 0600))

		s.exec("load table indexed" + source)
		s.scalar("select count(*) from indexed", "3")
		s.scalar("select concat(id, ':', s) from indexed force index(ix_d) where d=3.9", "1:1")
		s.exec("insert into indexed(id,d) values (4,3.9)")
		s.exec("update indexed set d=-0.6 where id=1")
		s.scalar("select concat(id, ':', s) from indexed force index(ix_d) where d=3.9", "4:1")
		s.scalar("select concat(id, ':', s) from indexed force index(ix_d) where d=-0.6", "1:64")
	})
}

func TestLoadV428BitCountCompositeKeyArchive(t *testing.T) {
	const checksum = "b7c657566e7fc8d7189307c68a226351a0ff9bc7dc4871e9dfb8641fa26456c8"
	archive, err := filepath.Abs(filepath.Join("testdata", "bit_count_v428_composite"))
	require.NoError(t, err)
	manifest := readBitCountArchive(t, archive, checksum)

	const schema = "bit_count_v428_composite"
	withBitCountDumpSession(t, schema, func(s bitCountDumpSession) {
		s.exec(manifest.CreateSQL)
		load := " from '" + archive + "' with release 'v4.2.8' checksum '" + checksum + "'"
		s.exec("load table t" + load)
		s.scalar("select count(*) from t", "3")
		s.scalar("select concat(s,':',v) from t where id=1 and part=10", "1:1")
		s.scalar("select concat(s,':',v) from t where id=1 and part=20", "64:64")
		_, err = s.conn.ExecContext(s.ctx, "insert into t(id,part,d) values(1,20,3.9)")
		require.ErrorContains(t, err, "Duplicate entry")
		s.exec("insert into t(id,part,d) values(1,30,3.9)")
		s.exec("update t set d=3.9 where id=2 and part=10")
		s.scalar("select group_concat(concat_ws(':',id,part,s,v) order by id,part) from t",
			"1:10:1:1,1:20:64:64,1:30:1:1,2:10:1:1")

		s.exec("create table wrong_order(id int, part smallint, d double, s int generated always as (bit_count(d)) stored, v int generated always as (bit_count(cast(d as double))) virtual, primary key(part,id))")
		_, err = s.conn.ExecContext(s.ctx, "load table wrong_order"+load)
		require.ErrorContains(t, err, "target table schema does not match table dump")
		s.exec("create table text_key(id int, part varchar(8), d double, primary key(id,part))")
		_, err = s.conn.ExecContext(s.ctx, "load table text_key"+load)
		require.ErrorContains(t, err, "requires numeric columns")
		s.exec("create table set_column(id int, part smallint, tags set('Red','Blue'), primary key(id,part))")
		_, err = s.conn.ExecContext(s.ctx, "load table set_column"+load)
		require.ErrorContains(t, err, "requires numeric columns")
	})
}

func TestLoadIntegerBitCountV1Archives(t *testing.T) {
	const checksum = "7dad5bf01aa2c474dadc134a463e142e6aad951fa6283757e4ab79575c9f4155"
	const baseChecksum = "0f5398ad632f67555c04962965629eb873ab03b71dcac5a00895cca8a5062730"
	archive, err := filepath.Abs(filepath.Join("testdata", "bit_count_v428_integer"))
	require.NoError(t, err)
	baseArchive, err := filepath.Abs(filepath.Join("testdata", "bit_count_base_integer"))
	require.NoError(t, err)
	historical := readBitCountArchive(t, archive, checksum)
	readBitCountArchive(t, baseArchive, baseChecksum)

	const schema = "bit_count_v428_integer"
	withBitCountDumpSession(t, schema, func(s bitCountDumpSession) {
		s.exec(historical.CreateSQL)
		load := "load table t from '" + archive + "' with release 'v4.2.8' checksum '"
		_, err = s.conn.ExecContext(s.ctx, load+strings.Repeat("0", 64)+"'")
		require.ErrorContains(t, err, "manifest checksum does not match")
		s.scalar("select count(*) from t", "0")
		s.exec(load + checksum + "'")
		s.scalar("select count(*) from t where (id=1 and i=7 and s=3 and v=3) or (id=2 and i=0 and s=0 and v=0) or (id=3 and i is null and s is null and v is null) or (id=4 and i=-1 and s=64 and v=64)", "4")
		s.exec("create table base_copy like t")
		s.exec("load table base_copy from '" + baseArchive + "'")
		s.scalar("select count(*) from base_copy where (id=1 and i=7 and s=3 and v=3) or (id=2 and i=0 and s=0 and v=0) or (id=3 and i is null and s is null and v is null) or (id=4 and i=-1 and s=64 and v=64)", "4")
		s.exec("insert into t(id,i) values(5,-2)")
		s.exec("update t set i=5 where id=3")
		s.scalar("select count(*) from t where (id=3 and s=2 and v=2) or (id=5 and s=63 and v=63)", "2")

		// An unchanged integer binding must still produce and accept ordinary v1
		// backups without requiring a release annotation.
		var flush string
		require.NoError(t, s.conn.QueryRowContext(s.ctx, "select mo_ctl('dn','flush','"+schema+".t')").Scan(&flush))
		current := filepath.Join(t.TempDir(), "current")
		s.exec("dump table t to '" + current + "'")
		data, err := os.ReadFile(filepath.Join(current, "manifest.json"))
		require.NoError(t, err)
		var manifest struct {
			Version int `json:"version"`
		}
		require.NoError(t, json.Unmarshal(data, &manifest))
		require.Equal(t, 1, manifest.Version)
		s.exec("create table copy like t")
		s.exec("load table copy from '" + current + "'")
		s.scalar("select count(*) from copy where (id=3 and s=2 and v=2) or (id=5 and s=63 and v=63)", "2")
	})
}
