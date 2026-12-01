-- BVT for fulltext2 CDC/rebuild correctness fixes (self-review findings):
--   #1 temporal/decimal PK: CDC INSERT must NOT panic encodePk — the consumer now
--      extracts PKs as native Go values (ReprNative), not SQL-display strings.
--   #3 T_json column via CDC is searchable — each json column is flattened
--      per-column, binary-aware (bytejson.ByteJson), matching the CREATE build.
--   #4 multi-column json via CDC is searchable on EVERY column — per-column flatten
--      instead of joining raw columns then flattening the blob once (zero tokens).
--   #6 REBUILD over an emptied table drops the stale tag=0 base — no longer serves
--      deleted docs when the rebuild sees zero source rows.
-- All four are CDC/async-path bugs, so the index is created on an empty table and the
-- rows flow in through ISCP CDC; durable tail polling waits for the exact work.
set experimental_fulltext2_index = 1;
drop database if exists ft2_bugfix;
create database ft2_bugfix;
use ft2_bugfix;

-- #1: datetime PK — CDC path (index created before the rows exist)
create table pk_dt (id datetime primary key, body text);
create fulltext2 index ftidx on pk_dt(body);
insert into pk_dt values ('2020-01-02 03:04:05','alpha beta'), ('2021-06-07 08:09:10','beta gamma');

-- #1: decimal PK
create table pk_dec (id decimal(18,4) primary key, body text);
create fulltext2 index ftidx on pk_dec(body);
insert into pk_dec values (123.4567,'alpha beta'), (890.1234,'beta gamma');

-- #3: single T_json column
create table j1 (id bigint primary key, doc json);
create fulltext2 index ftidx on j1(doc) with parser json;
insert into j1 values (1,'{"title":"quantum physics","tag":"science"}'), (2,'{"title":"cooking recipes","tag":"food"}');

-- #4: multi-column json
create table j2 (id bigint primary key, a json, b json);
create fulltext2 index ftidx on j2(a,b) with parser json;
insert into j2 values (1,'{"x":"hello world"}','{"y":"foo bar"}'), (2,'{"x":"lorem ipsum"}','{"y":"dolor sit"}');

-- Wait for every table's committed CDC tail. One completed table is not enough:
-- each independent writer must persist a chunk before its semantic checks run.
set @pk_dt_ft2 = (select index_table_name from mo_catalog.mo_indexes where name = 'ftidx' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'pk_dt') limit 1);
set @pk_dec_ft2 = (select index_table_name from mo_catalog.mo_indexes where name = 'ftidx' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'pk_dec') limit 1);
set @j1_ft2 = (select index_table_name from mo_catalog.mo_indexes where name = 'ftidx' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'j1') limit 1);
set @j2_ft2 = (select index_table_name from mo_catalog.mo_indexes where name = 'ftidx' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'j2') limit 1);
set @wait_bugfix_initial_sql = concat(
    'select ',
    '(select coalesce(max(chunk_id), -1) >= 0 from `', database(), '`.`', @pk_dt_ft2, '` where index_id = ''cdc_tail'' and tag = 1) as pk_dt_ready, ',
    '(select coalesce(max(chunk_id), -1) >= 0 from `', database(), '`.`', @pk_dec_ft2, '` where index_id = ''cdc_tail'' and tag = 1) as pk_dec_ready, ',
    '(select coalesce(max(chunk_id), -1) >= 0 from `', database(), '`.`', @j1_ft2, '` where index_id = ''cdc_tail'' and tag = 1) as j1_ready, ',
    '(select coalesce(max(chunk_id), -1) >= 0 from `', database(), '`.`', @j2_ft2, '` where index_id = ''cdc_tail'' and tag = 1) as j2_ready'
);
prepare wait_bugfix_initial from @wait_bugfix_initial_sql;
-- @wait_expect(2, 120)
execute wait_bugfix_initial;
deallocate prepare wait_bugfix_initial;

-- #1: both temporal/decimal-PK tables searchable => the consumer did not crash
select id from pk_dt where match(body) against('beta') order by id;
select id from pk_dt where match(body) against('gamma') order by id;
select id from pk_dec where match(body) against('beta') order by id;

-- #3: T_json flattened + searchable (both values and both docs)
select id from j1 where match(doc) against('quantum') order by id;
select id from j1 where match(doc) against('food') order by id;

-- #4: BOTH json columns searchable (a and b)
select id from j2 where match(a,b) against('hello') order by id;
select id from j2 where match(a,b) against('bar') order by id;
select id from j2 where match(a,b) against('dolor') order by id;

-- #6: REBUILD over an emptied table must not serve the stale (deleted) base
create table reb (id bigint primary key, body text);
create fulltext2 index ftidx on reb(body);
insert into reb values (1,'stale zebra'),(2,'stale zebra');
set @reb_ft2 = (select index_table_name from mo_catalog.mo_indexes where name = 'ftidx' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'reb') limit 1);
set @wait_reb_initial_sql = concat(
    'select coalesce(max(chunk_id), -1) >= 0 as reb_ready from `', database(), '`.`', @reb_ft2,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_reb_initial from @wait_reb_initial_sql;
-- @wait_expect(2, 120)
execute wait_reb_initial;
deallocate prepare wait_reb_initial;
-- both rows searchable before the rebuild
select count(*) from reb where match(body) against('zebra');
-- empty the table, then REBUILD (rebuilds the base from the now-empty source)
delete from reb;
alter table reb alter reindex ftidx fulltext2;
-- the stale base is cleared => zero matches (before the fix this returned 2)
select count(*) from reb where match(body) against('zebra');

-- #6b: a single source row that becomes all-empty must survive REBUILD as a
-- zero-term row without resurrecting its previous posting.
create table reb_one (id bigint primary key, body text);
insert into reb_one values (1, 'single stale');
create fulltext2 index ftidx on reb_one(body);
select count(*) from reb_one where match(body) against('single');
set @reb_one_ft2 = (select index_table_name from mo_catalog.mo_indexes where name = 'ftidx' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'reb_one') limit 1);
set @capture_reb_one_tail_sql = concat(
    'set @reb_one_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @reb_one_ft2,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_reb_one_tail from @capture_reb_one_tail_sql;
execute capture_reb_one_tail;
deallocate prepare capture_reb_one_tail;
update reb_one set body = NULL where id = 1;
set @wait_reb_one_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @reb_one_tail_before,
    ' as reb_one_update_ready from `', database(), '`.`', @reb_one_ft2,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_reb_one from @wait_reb_one_sql;
-- @wait_expect(2, 120)
execute wait_reb_one;
deallocate prepare wait_reb_one;
select id from reb_one where id = 1;
alter table reb_one alter reindex ftidx fulltext2 force_sync;
select id from reb_one where id = 1;
select count(*) from reb_one where match(body) against('single');

-- Legacy rows with a NULL sibling could contain malformed JSON text. CREATE
-- and REBUILD must accept those rows, and CDC must advance past them.
create table compat_json (id bigint primary key, a text, b varchar(80));
insert into compat_json values (1,NULL,'{bad'), (2,NULL,'{"k":"stalejson"}'), (4,'{"k":"keepbuild"}',NULL);
create fulltext2 index ftidx on compat_json(a,b) with parser json;
set @compat_ft2 = (select index_table_name from mo_catalog.mo_indexes where name = 'ftidx' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'compat_json') limit 1);
set @capture_compat_sql = concat('set @compat_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @compat_ft2, '` where index_id = ''cdc_tail'' and tag = 1)');
prepare capture_compat_tail from @capture_compat_sql;
execute capture_compat_tail;
deallocate prepare capture_compat_tail;
update compat_json set b = '{broken' where id = 2;
insert into compat_json values (3,'{"k":"afterbad"}',NULL);
set @wait_compat_sql = concat('select coalesce(max(chunk_id), -1) > ', @compat_tail_before, ' as compat_cdc_ready from `', database(), '`.`', @compat_ft2, '` where index_id = ''cdc_tail'' and tag = 1');
prepare wait_compat_tail from @wait_compat_sql;
-- @wait_expect(2, 120)
execute wait_compat_tail;
deallocate prepare wait_compat_tail;
-- @wait_expect(2, 120)
select id from compat_json where match(a,b) against('afterbad' in boolean mode) order by id;
select id from compat_json where match(a,b) against('stalejson' in boolean mode) order by id;
select id from compat_json where match(a,b) against('keepbuild' in boolean mode) order by id;
alter table compat_json alter reindex ftidx fulltext2 force_sync;
select id from compat_json where match(a,b) against('afterbad' in boolean mode) order by id;
select id from compat_json where match(a,b) against('stalejson' in boolean mode) order by id;
select id from compat_json where match(a,b) against('keepbuild' in boolean mode) order by id;
select id from compat_json where b in ('{bad','{broken') order by id;

drop database ft2_bugfix;
