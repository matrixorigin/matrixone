-- CHAR(N) / VARCHAR(N) with N <= 4 of a bytewise collation are stored as the
-- RuneX types (docs/design/20261204-rune-types.md). Users see the declared
-- type everywhere; the storage type shows only in mo_columns.atttyp.
-- the session decides; a full BVT run may set the global default off
set map_short_char_type = on;
drop database if exists rune_types;
create database rune_types;
use rune_types;

-- @case
-- @desc: which declarations are stored as RuneX, and how they are shown
-- @label:bvt
create table r1 (
  id int primary key,
  c1 char(1),
  c4 char(4) not null default 'ab',
  v2 varchar(2),
  v4 varchar(4) collate utf8mb4_bin,
  c5 char(5),
  vu varchar(3) collate utf8mb4_unicode_ci,
  b2 binary(2),
  vb varchar(3) character set binary,
  ch char
);
select attname, hex(substring(atttyp, 2, 1)) as oid, mo_show_visible_bin(atttyp, 3) as declared
from mo_catalog.mo_columns
where att_database = 'rune_types' and att_relname = 'r1' and attnum > 0 and attname not like '\_\_mo%'
order by attnum;
show create table r1;
desc r1;
select column_name, data_type, column_type, character_maximum_length, character_octet_length, collation_name
from information_schema.columns
where table_schema = 'rune_types' and table_name = 'r1'
order by ordinal_position;

-- @case
-- @desc: values, D1 (CHAR drops trailing spaces), D2 (NUL is rejected), widths
-- @label:bvt
insert into r1 (id, c1, c4, v2, v4) values (1, 'a', 'abcd', 'xy', 'wxyz');
insert into r1 (id, c1, c4, v2, v4) values (2, '中', '中文 ', 'é ', '😀 b ');
insert into r1 (id, c1, c4, v2, v4) values (3, '', '', '', '');
insert into r1 (id) values (4);
insert into r1 (id, c1, c4, v2, v4) values (5, null, 'ab  ', null, null);
select id, c1, c4, v2, v4, length(c4), char_length(c4), length(v4), concat('[', c4, ']', v2, ']') from r1 order by id;
insert into r1 (id, c1) values (6, 'ab');
insert into r1 (id, c4) values (6, 'abcde');
insert into r1 (id, v2) values (6, 'abc');
insert into r1 (id, c4) values (6, concat('a', char(0), 'b'));
insert into r1 (id, c1) values (6, 'a   ');
select id, c1, length(c1) from r1 where id = 6;
delete from r1 where id = 6;

-- @case
-- @desc: comparison, ordering, grouping, joins and set operations
-- @label:bvt
select id from r1 where c4 = 'ab' order by id;
select id from r1 where c4 = 'ab   ' order by id;
select id from r1 where v4 = '😀 b' order by id;
select id from r1 where v4 = '😀 b ' order by id;
select id from r1 where c4 > 'ab' order by id;
select id from r1 where c4 between 'a' and 'abcz' order by id;
select id from r1 where c1 in ('a', '中') order by id;
select id from r1 where c4 like 'ab%' order by id;
select id from r1 where c4 = v4 order by id;
select c4 from r1 order by c4, id;
select c4 from r1 order by c4 desc, id;
select c4, count(*) from r1 group by c4 order by c4;
select distinct c4 from r1 order by c4;
select min(c4), max(c4), min(v4), max(v4), count(distinct c4) from r1;
create table r2 (k varchar(4) primary key, name varchar(20));
insert into r2 values ('ab', 'short'), ('abcd', 'full'), ('中文', 'cjk'), ('', 'empty');
select r1.id, r2.name from r1 join r2 on r1.c4 = r2.k order by r1.id;
select r1.id, r2.name from r1 left join r2 on r1.c4 = r2.k order by r1.id;
create table r3 (k varchar(10));
insert into r3 values ('ab'), ('abcd'), ('nope');
select r1.id, r3.k from r1 join r3 on r1.c4 = r3.k order by r1.id;
select c4 from r1 union select k from r2 order by 1;
select c4 from r1 intersect select k from r2 order by 1;
select c1 from r1 union all select c4 from r1 order by 1;

-- @case
-- @desc: string functions promote to the declared type
-- @label:bvt
select upper(c4), lower(c4), reverse(c4), substring(c4, 2), concat(c4, v2), lpad(c1, 3, '*'), replace(c4, 'b', 'B') from r1 where id = 1;
select hex(c4), ascii(c1), instr(c4, 'c'), left(v4, 2), trim(v4) from r1 where id in (1, 2) order by id;
select cast(c4 as char(2)), cast(c4 as varchar(10)), cast(c4 as signed) from r1 where id = 3;
select coalesce(c1, v2, 'none'), ifnull(v2, c4), if(id > 2, c1, c4), case when id = 1 then c4 else v4 end from r1 order by id;

-- @case
-- @desc: indexes, primary and unique keys
-- @label:bvt
create table r4 (a char(3), b varchar(2), c int, primary key (a, b));
insert into r4 values ('x', 'y', 1), ('x', 'z', 2), ('中', 'y', 3);
insert into r4 values ('x  ', 'y', 4);
create unique index r4_c on r4 (c);
create index r4_b on r4 (b);
select * from r4 where b = 'y' order by a;
select * from r4 where a = 'x' and b = 'z';
create table r5 (u char(2) unique key, n int);
insert into r5 values ('a', 1), ('b', 2);
insert into r5 values ('a ', 3);
insert into r5 values ('a', 4) on duplicate key update n = n + 10;
select * from r5 order by u;
update r5 set u = 'c' where n = 2;
select * from r5 order by u;
-- a fulltext index tokenizes a RuneX column, keyed by a RuneX primary key
create table rf (k char(2) primary key, w varchar(4), c4 char(4), fulltext index rf_w (w), fulltext index rf_wc (w, c4));
insert into rf values ('k1', 'abc', 'zz'), ('k2', 'abc', 'qq'), ('中', 'de', 'zz');
select k from rf where match(w) against('abc') order by k;
select k from rf where match(w) against('de');
select k from rf where match(w, c4) against('zz') order by k;
select k from rf where match(w) against('+abc' in boolean mode) and k = 'k2';
insert into rf values ('k3', 'abc', 'ab');
delete from rf where k = 'k1';
update rf set w = 'xyz' where k = 'k2';
select k from rf where match(w) against('abc') order by k;
select k from rf where match(w) against('xyz');
-- an IVF-FLAT INCLUDE column may be RuneX, and its filter is pushed down
create table rv (id int primary key, emb vecf32(2), ch char(4));
insert into rv values (1, '[0,0]', 'a'), (2, '[1,0]', 'bb'), (3, '[0,1]', 'a');
create index rv_emb using ivfflat on rv(emb) lists=1 op_type 'vector_l2_ops' include(ch);
select id from rv where ch = 'a' order by l2_distance(emb, '[0,0]') limit 5;

-- @case
-- @desc: defaults are admitted as for the declared type
-- @label:bvt
create table r6 (a varchar(3) default 'abcd');
create table r6 (a char(3) default 12345);
create table r6 (a char(3) default 123, b varchar(2) default '中文', c char(1) default '');
insert into r6 values ();
select a, b, c, length(c) from r6;
drop table r6;

-- @case
-- @desc: ALTER, TRUNCATE, CREATE LIKE and CTAS keep the RuneX storage
-- @label:bvt
create table r7 (id int primary key, a char(2), b varchar(10));
insert into r7 values (1, 'x', 'abc'), (2, 'yz', 'de');
alter table r7 add column c varchar(3) default 'q';
alter table r7 modify column a char(4);
alter table r7 modify column b varchar(4);
alter table r7 change column c cc char(3);
create table r8 like r7;
insert into r8 select * from r7;
truncate table r7;
insert into r7 select * from r8;
create table r9 as select a, b, cc, concat(a, b) as ab from r7;
select attname, hex(substring(atttyp, 2, 1)) as oid, mo_show_visible_bin(atttyp, 3) as declared
from mo_catalog.mo_columns
where att_database = 'rune_types' and att_relname in ('r7', 'r8', 'r9') and attnum > 0 and attname not like '\_\_mo%'
order by att_relname, attnum;
select * from r7 order by id;
select * from r9 order by a;
-- ADD of a short column without a default, a scalar COPY
alter table r7 add column d char(1);
select id, d from r7 order by id;
alter table r7 drop column d;
alter table r7 modify column b varchar(10);
select attname, hex(substring(atttyp, 2, 1)) as oid
from mo_catalog.mo_columns
where att_database = 'rune_types' and att_relname = 'r7' and attname = 'b';
select * from r7 order by id;

-- @case
-- @desc: PAD_CHAR_TO_FULL_LENGTH pads a RuneX CHAR as a CHAR when it is read
-- @label:bvt
set @saved_sql_mode = @@sql_mode;
set sql_mode = 'STRICT_TRANS_TABLES,PAD_CHAR_TO_FULL_LENGTH';
select id, c4, length(c4), concat('[', c4, ']'), v4 from r1 where id in (1, 2, 3) order by id;
select id from r1 where c4 = 'ab' order by id;
select length(c), hex(c) from (select c4 as c from r1 where id = 5 union select c4 from r1 where id = 4) u;
select count(*) from (select c4 as c from r1 where id = 5 union select k from r2 where k = 'ab') u;
-- a RuneX CHAR still compares PAD SPACE with a padded CHAR(8)
create table rp (c8 char(8), c4 char(4), v8 varchar(8));
insert into rp values ('MO', 'MO', 'MO');
select hex(c8), hex(c4), c8 = c4, c4 = v8, c4 = cast('MO' as char(8)) from rp;
select count(*) from rp l join rp r on l.c8 = r.c4;
select count(*) from rp l join rp r on l.c4 = r.v8;
set sql_mode = @saved_sql_mode;

-- @case
-- @desc: map_short_char_type decides storage at DDL time only; tables created
-- with it off (as by a release before RuneX) keep CHAR / VARCHAR and work
-- unchanged once it is on again
-- @label:bvt
show variables like 'map_short_char_type';
set map_short_char_type = off;
show variables like 'map_short_char_type';
create table op (k char(2) primary key, name varchar(10));
create table ot (
  id int primary key,
  c1 char(1) not null default 'x',
  c4 char(4),
  v4 varchar(4),
  g char(1) generated always as (left(c4, 1)) stored,
  pk2 char(2),
  unique key uk_v4 (v4),
  key k_c1 (c1),
  check (c4 <> 'bad'),
  constraint fk_op foreign key (pk2) references op(k)
);
create table ocpk (a char(3), b varchar(2), n int, primary key (a, b));
insert into op values ('p1', 'one'), ('p2', 'two'), ('中', 'cjk');
insert into ot (id, c1, c4, v4, pk2) values (1, 'a', 'abcd', 'wxyz', 'p1'), (2, '中', '中文 ', '😀 b ', 'p2'), (3, 'b', '', '', null);
insert into ot (id) values (4);
insert into ocpk values ('x', 'y', 1), ('中', 'y', 2);
set map_short_char_type = on;
create table nt (k char(2) primary key, w varchar(4));
insert into nt values ('p1', 'one'), ('p2', 'two'), ('中', 'cjk');
select att_relname, attname, hex(substring(atttyp, 2, 1)) as oid
from mo_catalog.mo_columns
where att_database = 'rune_types' and att_relname in ('op', 'ot', 'ocpk', 'nt') and attnum > 0 and attname not like '\_\_mo%'
order by att_relname, attnum;
-- the old-style tables read and write as before
select * from ot order by id;
select id from ot where c1 = 'a' and c4 = 'abcd';
select id from ot where c4 = '中文' order by id;
select c1, count(*) from ot group by c1 order by c1;
insert into ot (id, c1, c4, v4, pk2) values (5, 'q', 'qrst', 'qqqq', '中');
insert into ot (id, v4) values (6, 'wxyz');
insert into ot (id, pk2) values (6, 'no');
insert into ot (id, c4) values (6, 'bad');
insert into ot (id, c1) values (6, 'ab');
update ot set c4 = 'upd', c1 = 'u' where id = 3;
delete from ot where id = 4;
insert into ot (id, c1) values (1, 'a') on duplicate key update c4 = 'odku';
replace into ot (id, c1, c4) values (2, 'r', 'repl');
insert into ocpk values ('x', 'y', 9);
update op set k = 'p9' where k = 'p1';
select * from ot order by id;
-- old CHAR columns compare, join and union with RuneX columns
select ot.id, nt.w from ot join nt on ot.pk2 = nt.k order by ot.id;
select op.name, nt.w from op join nt on op.k = nt.k order by 1;
select c4 from ot union select k from nt order by 1;
-- a new table can reference an old-style key
create table nchild (x char(2), foreign key (x) references op(k));
insert into nchild values ('p2'), ('中');
insert into nchild values ('no');
-- DDL on an old-style table: only what it declares anew is remapped
alter table ot add column extra char(2) default 'e';
truncate table ocpk;
insert into ocpk values ('a', 'b', 1);
-- LIKE declares its columns anew, so they are remapped; CLONE copies the
-- data as it is stored, so every column keeps the source's exact type
create table olike like ot;
create table oclone clone ot;
set map_short_char_type = off;
create table nclone clone nt;
set map_short_char_type = on;
select att_relname, attname, hex(substring(atttyp, 2, 1)) as oid
from mo_catalog.mo_columns
where att_database = 'rune_types' and att_relname in ('ot', 'ocpk', 'nchild', 'olike', 'oclone', 'nclone') and attnum > 0 and attname not like '\_\_mo%'
order by att_relname, attnum;
select * from ocpk;
select * from oclone order by id;
select * from nclone order by k;
insert into olike (id, c1, c4, v4, pk2) values (1, 'l', 'like', 'lk', 'p2');
insert into olike (id, c4) values (2, 'dflt');
insert into olike (id, c4) values (3, 'bad');
insert into olike (id, pk2) values (3, 'no');
select id, c1, c4, v4, g, pk2, extra from olike order by id;
insert into oclone (id, c1, c4) values (9, 'c', 'cl');
insert into oclone (id, c4) values (10, 'bad');
select id, c1, c4, g from oclone where id = 9;
insert into nclone values ('zz', 'zz');
select * from nclone order by k;

-- A RuneX value is the CHAR / VARCHAR it stands for everywhere except in the
-- native comparisons, IN, BETWEEN, MIN / MAX / ANY_VALUE, COUNT and the serial
-- key builders: every other function, table function and integer argument
-- binds it as that string. Each case below behaves as on a CHAR(10) column.
set map_short_char_type = on;
create table au(id int primary key, c char(3), v varchar(4), u char(2), dd date, nn char(2) not null default 'x');
insert into au (id, c, v, u, dd) values (1, 'a', '1.25', '3x', '2020-01-01'), (2, 'b', '2', 'ab', '2020-01-02'), (3, 'c', '[1]', '7', '2020-01-03');
create unique index au_c on au(c);
-- PAD SPACE domain folding: 'a' = 'a ' for a CHAR
select id from au where c = 'a' and c = 'a ';
select id from au where c = 'a' and c <> 'a ';
-- an exclusive range on a unique key builds in_range
select id from au where c > 'a' and c < 'c';
select c + u, u & 1, left('abcdef', u), repeat('x', u) from au where id = 3;
select timestamp('2020-01-01', v) from au where id = 1;
select date_add(dd, interval u day) from au where id = 3;
select bit_and(u), approx_count_distinct(c) from au;
-- GROUPING keeps its arguments as the group key columns
select c, u, count(*), grouping(c), grouping(c, u) from au group by rollup(c, u) order by grouping(c, u), c, u;
select json_arrayagg(c), json_objectagg(c, u) from au;
select count(*) from au cross apply unnest(au.v, '$') x where au.id = 3;
select x.a from au, json_table(au.v, '$[*]' columns (a int path '$')) x where au.id = 3;
select id from au where cast('"a"' as json) < c;
create table aud(x decimal(10, 2) unsigned);
insert into aud select u from au where id = 3;
select x from aud;
insert ignore into au (id, c, u, dd, nn) values (4, 'd', 'dd', '2020-01-04', null);
update ignore au set nn = null where id = 1;
select id, concat('[', nn, ']') from au order by id;
select c into @rv from au where id = 1;
select @rv, concat(@rv, 'z');
set @rw = (select v from au where id = 2);
select @rw;
create table aw(id int primary key, c char(2), ts datetime);
insert into aw values (1, 'ab', '2024-01-01 00:00:10'), (2, 'cd', '2024-01-01 00:01:20'), (3, null, '2024-01-01 00:03:30');
select _wstart, max(c) from aw interval(ts, 1, minute) fill(prev);
-- CREATE TABLE AS SELECT stores its columns as declared columns are stored
set map_short_char_type = off;
create table au_off as select c, v from au;
set map_short_char_type = on;
create table au_on as select c, v from au;
select att_relname, attname, hex(substring(atttyp, 2, 1)) as oid
from mo_catalog.mo_columns
where att_database = 'rune_types' and att_relname in ('au_off', 'au_on') and attnum > 0 and attname not like '\_\_mo%'
order by att_relname, attnum;

-- LOAD TABLE copies a dump's objects, so the target stores each column as
-- the dumped table did, whatever map_short_char_type says now
drop stage if exists rune_dump_stage;
create stage rune_dump_stage url = 'file:///tmp/mo-rune-types-dump/';
remove files from stage if exists 'stage://rune_dump_stage/on/*';
remove files from stage if exists 'stage://rune_dump_stage/off/*';
create table dump_on(id int primary key, c char(2), v varchar(3));
insert into dump_on values (1, 'ab', 'xyz'), (2, 'c', '');
-- @ignore:0
select mo_ctl('dn', 'flush', 'rune_types.dump_on');
dump table dump_on to 'stage://rune_dump_stage/on';
set map_short_char_type = off;
create table dump_off(id int primary key, c char(2), v varchar(3));
insert into dump_off values (1, 'ab', 'xyz'), (2, 'c ', '');
-- @ignore:0
select mo_ctl('dn', 'flush', 'rune_types.dump_off');
dump table dump_off to 'stage://rune_dump_stage/off';
load table load_on from 'stage://rune_dump_stage/on';
set map_short_char_type = on;
load table load_off from 'stage://rune_dump_stage/off';
select att_relname, attname, hex(substring(atttyp, 2, 1)) as oid
from mo_catalog.mo_columns
where att_database = 'rune_types' and att_relname in ('dump_on', 'dump_off', 'load_on', 'load_off') and attnum > 0 and attname not like '\_\_mo%'
order by att_relname, attnum;
select id, concat('[', c, ']'), concat('[', v, ']') from load_on order by id;
select id, concat('[', c, ']'), concat('[', v, ']') from load_off order by id;
select count(*) from load_on where c = 'ab';
remove files from stage if exists 'stage://rune_dump_stage/on/*';
remove files from stage if exists 'stage://rune_dump_stage/off/*';
drop stage rune_dump_stage;

set map_short_char_type = @@global.map_short_char_type;
drop database rune_types;
