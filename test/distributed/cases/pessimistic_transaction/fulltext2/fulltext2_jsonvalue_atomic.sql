-- Include a 65537-byte leaf to exercise dictionary construction for large keys.
-- json_value must preserve embedded LF and complete 127, 128, 200 and 129-byte UTF-8 leaves.
set experimental_fulltext2_index = 1;
drop database if exists ft2_jv_atomic;
create database ft2_jv_atomic;
use ft2_jv_atomic;
-- Synchronous CREATE over existing rows.
drop table if exists jv;
create table jv(id bigint primary key, doc json);
insert into jv values (1,'{"a":"x\\ny"}'),(2,'{"a":"x","b":"y"}'),(3,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}'),(4,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab"}'),(5,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}'),(6,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa中"}'),(7,'{"a":"gone"}'),(8,concat('{"a":"',repeat('z',65535),'zb"}'));
select octet_length(json_extract_string(doc, '$.a')) as leaf_bytes from jv where id = 8;
create fulltext2 index ft on jv(doc) with parser json_value;
select id from jv where match(doc) against('x' in boolean mode) order by id;
select id from jv where match(doc) against('y*' in boolean mode) order by id;
select id from jv where match(doc) against('x*' in boolean mode) order by id;
select id from jv where match(doc) against('x\ny') order by id;
select id from jv where match(doc) against('"x\ny"' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc') order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa中' in boolean mode) order by id;
select id from jv where match(doc) against('zz*' in boolean mode) order by id;
select id from jv where match(doc) against('zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz') order by id;
select id from jv where match(doc) against('gone' in boolean mode) order by id;
-- CDC INSERT into an empty index. Wait for persisted tail chunks before the first MATCH.
drop table if exists jv;
create table jv(id bigint primary key, doc json);
create fulltext2 index ft on jv(doc) with parser json_value;
set @ft = (select index_table_name from mo_catalog.mo_indexes where name = 'ft' and algo = 'fulltext2' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'jv') limit 1);
set @prev_tail = -1;
insert into jv values (1,'{"a":"x\\ny"}'),(2,'{"a":"x","b":"y"}'),(3,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}'),(4,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab"}'),(5,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}'),(6,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa中"}'),(7,'{"a":"gone"}'),(8,concat('{"a":"',repeat('z',65535),'zb"}'));
set @wait_sql = concat('select coalesce(max(chunk_id), -1) > ', @prev_tail, ' as json_ready from `', database(), '`.`', @ft, '` where index_id = ''cdc_tail'' and tag = 1');
prepare wait_json from @wait_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
select id from jv where match(doc) against('x' in boolean mode) order by id;
select id from jv where match(doc) against('y*' in boolean mode) order by id;
select id from jv where match(doc) against('x*' in boolean mode) order by id;
select id from jv where match(doc) against('x\ny') order by id;
select id from jv where match(doc) against('"x\ny"' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc') order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa中' in boolean mode) order by id;
select id from jv where match(doc) against('zz*' in boolean mode) order by id;
select id from jv where match(doc) against('zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz') order by id;
select id from jv where match(doc) against('gone' in boolean mode) order by id;
-- Use a fresh index for mutations to avoid warming a different CN before CDC finishes.
drop table if exists jv;
create table jv(id bigint primary key, doc json);
create fulltext2 index ft on jv(doc) with parser json_value;
set @ft = (select index_table_name from mo_catalog.mo_indexes where name = 'ft' and algo = 'fulltext2' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'jv') limit 1);
set @prev_tail = -1;
insert into jv values (1,'{"a":"x\\ny"}'),(2,'{"a":"x","b":"y"}'),(3,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}'),(4,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab"}'),(5,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}'),(6,'{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa中"}'),(7,'{"a":"gone"}'),(8,concat('{"a":"',repeat('z',65535),'zb"}'));
set @wait_sql = concat('select coalesce(max(chunk_id), -1) > ', @prev_tail, ' as json_ready from `', database(), '`.`', @ft, '` where index_id = ''cdc_tail'' and tag = 1');
prepare wait_json from @wait_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
set @capture_sql = concat('set @prev_tail = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @ft, '` where index_id = ''cdc_tail'' and tag = 1)');
prepare capture_json from @capture_sql;
execute capture_json;
deallocate prepare capture_json;
update jv set doc = '{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaad"}' where id = 4;
set @wait_sql = concat('select coalesce(max(chunk_id), -1) > ', @prev_tail, ' as json_ready from `', database(), '`.`', @ft, '` where index_id = ''cdc_tail'' and tag = 1');
prepare wait_json from @wait_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
set @capture_sql = concat('set @prev_tail = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @ft, '` where index_id = ''cdc_tail'' and tag = 1)');
prepare capture_json from @capture_sql;
execute capture_json;
deallocate prepare capture_json;
delete from jv where id = 7;
set @wait_sql = concat('select coalesce(max(chunk_id), -1) > ', @prev_tail, ' as json_ready from `', database(), '`.`', @ft, '` where index_id = ''cdc_tail'' and tag = 1');
prepare wait_json from @wait_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
select id from jv where match(doc) against('x' in boolean mode) order by id;
select id from jv where match(doc) against('y*' in boolean mode) order by id;
select id from jv where match(doc) against('x*' in boolean mode) order by id;
select id from jv where match(doc) against('x\ny') order by id;
select id from jv where match(doc) against('"x\ny"' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaad' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaad*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc') order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa中' in boolean mode) order by id;
select id from jv where match(doc) against('zz*' in boolean mode) order by id;
select id from jv where match(doc) against('zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz') order by id;
select id from jv where match(doc) against('gone' in boolean mode) order by id;
-- Compaction must preserve the live terms and keep superseded or deleted terms absent.
alter table jv alter reindex ft fulltext2 merge force_sync;
select id from jv where match(doc) against('x' in boolean mode) order by id;
select id from jv where match(doc) against('y*' in boolean mode) order by id;
select id from jv where match(doc) against('x*' in boolean mode) order by id;
select id from jv where match(doc) against('x\ny') order by id;
select id from jv where match(doc) against('"x\ny"' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaad' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaad*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc') order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa中' in boolean mode) order by id;
select id from jv where match(doc) against('zz*' in boolean mode) order by id;
select id from jv where match(doc) against('zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz') order by id;
select id from jv where match(doc) against('gone' in boolean mode) order by id;
-- Rebuilding from source must produce exactly the same live primary keys.
alter table jv alter reindex ft fulltext2 force_sync;
select id from jv where match(doc) against('x' in boolean mode) order by id;
select id from jv where match(doc) against('y*' in boolean mode) order by id;
select id from jv where match(doc) against('x*' in boolean mode) order by id;
select id from jv where match(doc) against('x\ny') order by id;
select id from jv where match(doc) against('"x\ny"' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaad' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaad*' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc') order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc' in boolean mode) order by id;
select id from jv where match(doc) against('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa中' in boolean mode) order by id;
select id from jv where match(doc) against('zz*' in boolean mode) order by id;
select id from jv where match(doc) against('zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz') order by id;
select id from jv where match(doc) against('gone' in boolean mode) order by id;
drop table if exists jv;
drop table if exists jt;
create table jt(id bigint primary key, doc json);
insert into jt values (1,'{"a":"red apple"}');
create fulltext2 index ft_tuple on jt(doc) with parser json;
select distinct json_extract_string(algo_params,'$.include_keys') as tuple_keys from mo_catalog.mo_indexes where name = 'ft_tuple' and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'jt');
select id from jt where json_extract_string(doc,'$.a') = 'red apple' order by id;
select id from jt where match(doc) against('red' in boolean mode) order by id;
explain select id from jt where match(doc) against('red');
alter table jt alter reindex ft_tuple fulltext2 merge force_sync;
select distinct json_extract_string(algo_params,'$.include_keys') as tuple_keys from mo_catalog.mo_indexes where name = 'ft_tuple' and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'jt');
select id from jt where json_extract_string(doc,'$.a') = 'red apple' order by id;
alter table jt alter reindex ft_tuple fulltext2 force_sync;
select distinct json_extract_string(algo_params,'$.include_keys') as tuple_keys from mo_catalog.mo_indexes where name = 'ft_tuple' and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'jt');
select id from jt where json_extract_string(doc,'$.a') = 'red apple' order by id;
drop table if exists jt;
-- FULLTEXT2 json_value permits at most 128 KiB per decoded leaf. A larger
-- key must fail the whole build, never silently truncate or skip the row.
drop table if exists oversized;
create table oversized(id bigint primary key, doc json);
insert into oversized values (1,'{"a":"ok"}'),(2,concat('{"a":"',repeat('z',131073),'"}'));
create fulltext2 index ft_limit on oversized(doc) with parser json_value;
select id,octet_length(json_extract_string(doc,'$.a')) as leaf_bytes from oversized order by id;
select count(*) as index_rows from mo_catalog.mo_indexes where name = 'ft_limit' and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'oversized');
drop table if exists oversized;
-- Existing json_value index: CDC insert of an oversized (>128 KiB) leaf must
-- stop ISCP permanently rather than replay forever; fixing the row and running
-- REBUILD resumes indexing for both existing and later normal rows.
drop table if exists oversized_cdc;
create table oversized_cdc(id bigint primary key, doc json);
insert into oversized_cdc values (1,'{"a":"before"}');
create fulltext2 index ft_limit_cdc on oversized_cdc(doc) with parser json_value;
insert into oversized_cdc values (2,concat('{"a":"',repeat('z',131073),'"}')),(3,'{"a":"after"}');
-- @ignore:6
-- @wait_expect(2, 60)
show index status from oversized_cdc;
select id,octet_length(json_extract_string(doc,'$.a')) as leaf_bytes from oversized_cdc order by id;
delete from oversized_cdc where id = 2;
alter table oversized_cdc alter reindex ft_limit_cdc fulltext2 force_sync;
-- @ignore:6
-- @wait_expect(2, 60)
show index status from oversized_cdc;
-- Insert a post-REBUILD row and wait for CDC before the first MATCH so
-- multi-CN runs do not warm another CN's search cache before CDC finishes.
set @ft_cdc = (select index_table_name from mo_catalog.mo_indexes where name = 'ft_limit_cdc' and algo = 'fulltext2' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'oversized_cdc') limit 1);
set @prev_tail = -1;
insert into oversized_cdc values (4,'{"a":"recovered"}');
set @wait_sql = concat('select coalesce(max(chunk_id), -1) > ', @prev_tail, ' as json_ready from `', database(), '`.`', @ft_cdc, '` where index_id = ''cdc_tail'' and tag = 1');
prepare wait_json from @wait_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
select id from oversized_cdc where match(doc) against('before' in boolean mode) order by id;
select id from oversized_cdc where match(doc) against('after' in boolean mode) order by id;
select id from oversized_cdc where match(doc) against('recovered' in boolean mode) order by id;
drop table if exists oversized_cdc;
drop database if exists ft2_jv_atomic;
