-- Rows a FULLTEXT2 index cannot read (#31583). Each section proves the claim of
-- docs/design/20261028-index-ignored-rows.md it is headed by.
drop database if exists ft2_ignored;
create database ft2_ignored;
use ft2_ignored;
set experimental_fulltext2_index = 1;

-- ---------------- I19: by default a build fails on text that is not JSON -----
create table j(id bigint primary key, body varchar(200));
insert into j values (1,'{"a":"red"}'),(2,'{not json'),(3,'{"a":"blue"}');
create fulltext2 index fj on j(body) with parser json;
show index ignored from j;
-- MAX_BAD_RECORDS lets the build leave out that many rows, with the reason of each
create fulltext2 index fj on j(body) with parser json max_bad_records 2;
-- @ignore:4
show index ignored from j;
-- a build that can store none of the rows fails within the limit
create table z(id bigint primary key, body varchar(200));
insert into z values (1,'{x'),(2,'[y');
create fulltext2 index fz on z(body) with parser json max_bad_records 10;

-- ---------------- I20: the sync records the rows and follows the source -----
insert into j values (4,'[broken'),(5,'{"a":"green"}');
-- @ignore:4
-- @wait_expect(2, 60)
show index ignored from j;
update j set body = '{"a":"gray"}' where id = 2;
update j set body = '{bad' where id = 1;
delete from j where id = 4;
-- @ignore:4
-- @wait_expect(2, 60)
show index ignored from j;
-- one row more than the limit stops the sync
insert into j values (6,'{six'),(7,'{seven');
-- @ignore:6
-- @wait_expect(2, 60)
show index status from j;
-- REINDEX with a higher limit rebuilds it and starts it again
alter table j alter reindex fj fulltext2 max_bad_records 5;
-- @ignore:4
show index ignored from j;
-- @ignore:6
-- @wait_expect(2, 60)
show index status from j;
show create table j;

-- ---------------- I22: the reason of a row is bounded -----
-- a malformed value as long as the column builds, and the sync records another
create table big(id bigint primary key, body text);
insert into big values (1,'{"a":"red"}'),(2,concat('{', repeat('x', 65534)));
create fulltext2 index fbig on big(body) with parser json max_bad_records 2;
-- @ignore:3,4
show index ignored from big where length(`Reason`) <= 1024;
insert into big values (3,concat('[', repeat('y', 65534)));
-- @ignore:3,4
-- @wait_expect(2, 60)
show index ignored from big where length(`Reason`) <= 1024;
-- @ignore:6
-- @wait_expect(2, 60)
show index status from big;

-- ---------------- I8: an index on text that needs no parsing is unchanged -----
create table p(id bigint primary key, body varchar(200));
insert into p values (1,'{not json but plain text}');
create fulltext2 index fp on p(body);
show index ignored from p;
select id from p where match(body) against('plain');

-- #34843: count eligible rows in the build. INCLUDE payloads do not turn a
-- NULL text row into a kept row, and valid JSON without tokens still counts.
set fulltext2_threads_build = 1;
create table single_pass(id varchar(12) primary key, body text, payload int);
insert into single_pass values ('bad key','{bad',1),('null text',null,2);
create fulltext2 index fsp on single_pass(body) include(payload) with parser json max_bad_records 1;
show index ignored from single_pass;
insert into single_pass values ('empty json','{}',3);
create fulltext2 index fsp on single_pass(body) include(payload) with parser json max_bad_records 1;
-- @ignore:4
show index ignored from single_pass;
set fulltext2_threads_build = 2;
alter table single_pass alter reindex fsp fulltext2 max_bad_records=0;
alter table single_pass alter reindex fsp fulltext2 max_bad_records=1;
-- @ignore:4
show index ignored from single_pass;
select id from single_pass where match(body) against('missing') order by id;
set fulltext2_threads_build = 0;

-- BIT keys use the same VARCHAR representation as SHOW INDEX IGNORED.
create table bit_key(id bit(8) primary key, body text);
insert into bit_key values (65,'{bad');
create fulltext2 index fb on bit_key(body) with parser json max_bad_records 1;

-- ---------------- #32856: MERGE enforces the bound on existing ignored rows -----
create table t(id bigint primary key, v text);
insert into t values (1,'{"a":"controlword"}'),(2,'{bad');
create fulltext2 index ix on t(v) with parser json_value max_bad_records 1 comment 'JSON value index';
alter table t alter reindex ix fulltext2 max_bad_records=0;
show create table t;
alter table t alter reindex ix fulltext2 merge max_bad_records=0;
show create table t;
-- @ignore:4
show index ignored from t;
-- @ignore:6
show index status from t;

alter table t alter reindex ix fulltext2 merge max_bad_records=2;
show create table t;
-- @ignore:6
show index status from t;
alter table t alter reindex ix fulltext2 merge max_bad_records=1;
show create table t;
-- @ignore:6
show index status from t;
set @t_ft2_storage = (select index_table_name from mo_catalog.mo_indexes where name = 'ix' and algo = 'fulltext2' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 't') limit 1);
insert into t values (3,'{"a":"laterword"}');
set @t_tail_sql = concat('select count(*) > 0 as tail_ready from `', database(), '`.`', @t_ft2_storage, '` where index_id = ''cdc_tail'' and tag = 1');
prepare t_tail from @t_tail_sql;
-- @wait_expect(1, 60)
execute t_tail;
deallocate prepare t_tail;
select id from t where match(v) against('laterword');
-- @ignore:6
show index status from t;

-- composite primary key MERGE rejection formats the key as X'...' matching SHOW INDEX IGNORED
create table tc(a int, b varchar(10), v text, primary key(a, b));
insert into tc values (1,'ok','{"a":"alpha"}'),(2,'bad','{bad');
create fulltext2 index ixc on tc(v) with parser json_value max_bad_records 1 comment 'composite key index';
-- @ignore:4
show index ignored from tc;
alter table tc alter reindex ixc fulltext2 merge max_bad_records=0;
select a, b from tc where serial(a, b) = X'3A1502460162616400';
show create table tc;
-- @ignore:6
show index status from tc;

drop database ft2_ignored;
