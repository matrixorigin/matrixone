-- fulltext2 CDC (always-async) — ported from pessimistic_transaction/fulltext
-- (fulltext_async). fulltext2 is AlwaysAsync (no ASYNC keyword): the inline index
-- builds an empty tag=0 base at CREATE, then post-create INSERT/UPDATE/DELETE flow
-- into the tag=1 CdcTail via ISCP CDC. Poll that durable tail before MATCH so the
-- test waits only as long as needed and cannot silently search before CDC settles.

-- CREATE FULLTEXT2 INDEX is gated behind experimental_fulltext2_index (default off).
set experimental_fulltext2_index = 1;

-- create src async (multi-column body+title)
create table src (id bigint primary key, body varchar, title text, FULLTEXT2 ftidx (body, title));

insert into src values (0, 'color is red', 't1'), (1, 'car is yellow', 'crazy car'), (2, 'sky is blue', 'no limit'), (3, 'blue is not red', 'colorful'),
(4, '遠東兒童中文是針對6到9歲的小朋友精心設計的中文學習教材，共三冊，目前已出版一、二冊。', '遠東兒童中文'),
(5, '每冊均採用近百張全幅彩圖及照片，生動活潑、自然真實，加深兒童學習印象，洋溢學習樂趣。', '遠東兒童中文'),
(6, '各個單元主題內容涵蓋中華文化及生活應用的介紹。本套教材含課本、教學指引、生字卡、學生作業本與CD，中英對照，精美大字版。本系列有繁體字及簡體字兩種版本印行。', '中文短篇小說'),
(7, '59個簡單的英文和中文短篇小說', '適合初學者'),
(8, NULL, 'NOT INCLUDED'),
(9, 'NOT INCLUDED BODY', NULL),
(10, NULL, NULL);

-- composite primary key
create table src2 (id1 varchar, id2 bigint, body char(128), title text, primary key (id1, id2), FULLTEXT2 ftidx(body, title));

insert into src2 values ('id0', 0, 'red', 't1'), ('id1', 1, 'yellow', 't2'), ('id2', 2, 'blue', 't3'), ('id3', 3, 'blue red', 't4'), ('id4', 4, 'bright red null', NULL);

-- Wait for the initial CDC sync of src and src2. Do not poll MATCH: an early
-- MATCH can pin a stale per-CN cache. A cdc_tail chunk is the durable readiness
-- signal produced in the same transaction that advances the CDC watermark.
set @src_ft2_index = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftidx' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'src')
    limit 1
);
set @src2_ft2_index = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftidx' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'src2')
    limit 1
);
set @wait_initial_ft2_sql = concat(
    'select ',
    '(select coalesce(max(chunk_id), -1) >= 0 from `', database(), '`.`', @src_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1) as src_ready, ',
    '(select coalesce(max(chunk_id), -1) >= 0 from `', database(), '`.`', @src2_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1) as src2_ready'
);
prepare wait_initial_ft2 from @wait_initial_ft2_sql;
-- @wait_expect(2, 120)
execute wait_initial_ft2;
deallocate prepare wait_initial_ft2;

-- Independent CDC boundary: create an empty JSON_VALUE index first so this
-- lifecycle is not masked by an initial CREATE mismatch.
drop table if exists json_null_cdc;
create table json_null_cdc(id bigint primary key, left_doc json, right_doc json);
create fulltext2 index ftv on json_null_cdc(left_doc, right_doc) with parser json_value;
set @json_ft2_index = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftv' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'json_null_cdc')
    limit 1
);
insert into json_null_cdc values
(1,'{"k":"leftboth"}','{"k":"rightboth"}'),
(2,NULL,'{"k":"onlyrighttoken"}'),
(3,'{"k":"onlylefttoken"}',NULL),
(4,NULL,NULL),
(5,'null','{"k":"literalcontrol"}'),
(6,'"null"',NULL);
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) >= 0 as json_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;

-- Initial CDC INSERT: partial NULL rows retain the non-NULL sibling; all-NULL
-- has no searchable terms and the JSON string "null" remains searchable.
select id from json_null_cdc where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('+leftboth +rightboth' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('null' in boolean mode) order by id;

-- The per-CN fulltext2 cache is not cross-invalidated by a CDC consumer on another CN.
-- Run each mutation oracle against a fresh index so every MATCH is the first search after
-- that table's final CDC mutation; the writer and tail path remain production-real.

-- left value -> SQL NULL: the right sibling remains searchable.
drop table json_null_cdc;
create table json_null_cdc(id bigint primary key, left_doc json, right_doc json);
create fulltext2 index ftv on json_null_cdc(left_doc, right_doc) with parser json_value;
set @json_ft2_index = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftv' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'json_null_cdc')
    limit 1
);
insert into json_null_cdc values
(1,'{"k":"leftboth"}','{"k":"rightboth"}'),
(2,NULL,'{"k":"onlyrighttoken"}'),
(3,'{"k":"onlylefttoken"}',NULL),
(4,NULL,NULL),
(5,'null','{"k":"literalcontrol"}'),
(6,'"null"',NULL);
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) >= 0 as json_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
set @capture_json_tail_sql = concat(
    'set @json_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_json_tail from @capture_json_tail_sql;
execute capture_json_tail;
deallocate prepare capture_json_tail;
update json_null_cdc set left_doc = NULL where id = 1;
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @json_tail_before,
    ' as json_update_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
select id from json_null_cdc where match(left_doc, right_doc) against('leftboth' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('rightboth' in boolean mode) order by id;
drop table json_null_cdc;

-- right value -> new left value: the old right term is replaced.
create table json_null_cdc(id bigint primary key, left_doc json, right_doc json);
create fulltext2 index ftv on json_null_cdc(left_doc, right_doc) with parser json_value;
set @json_ft2_index = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftv' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'json_null_cdc')
    limit 1
);
insert into json_null_cdc values
(1,NULL,'{"k":"rightboth"}'),
(2,NULL,'{"k":"onlyrighttoken"}'),
(3,'{"k":"onlylefttoken"}',NULL),
(4,NULL,NULL),
(5,'null','{"k":"literalcontrol"}'),
(6,'"null"',NULL);
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) >= 0 as json_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
set @capture_json_tail_sql = concat(
    'set @json_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_json_tail from @capture_json_tail_sql;
execute capture_json_tail;
deallocate prepare capture_json_tail;
update json_null_cdc set right_doc = NULL, left_doc = '{"k":"newleft"}' where id = 1;
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @json_tail_before,
    ' as json_update_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
select id from json_null_cdc where match(left_doc, right_doc) against('rightboth' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('newleft' in boolean mode) order by id;
drop table json_null_cdc;

-- all-NULL UPSERT: the source PK survives, but all old postings disappear.
-- MERGE and REBUILD must preserve the zero-word shadow rather than resurrecting terms.
create table json_null_cdc(id bigint primary key, left_doc json, right_doc json);
create fulltext2 index ftv on json_null_cdc(left_doc, right_doc) with parser json_value;
set @json_ft2_index = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftv' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'json_null_cdc')
    limit 1
);
insert into json_null_cdc values
(1,'{"k":"newleft"}',NULL),
(2,NULL,'{"k":"onlyrighttoken"}'),
(3,'{"k":"onlylefttoken"}',NULL),
(4,NULL,NULL),
(5,'null','{"k":"literalcontrol"}'),
(6,'"null"',NULL);
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) >= 0 as json_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
set @capture_json_tail_sql = concat(
    'set @json_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_json_tail from @capture_json_tail_sql;
execute capture_json_tail;
deallocate prepare capture_json_tail;
update json_null_cdc set left_doc = NULL where id = 1;
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @json_tail_before,
    ' as json_update_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
select id from json_null_cdc where id = 1;
select id from json_null_cdc where match(left_doc, right_doc) against('newleft' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('+leftboth +rightboth' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('null' in boolean mode) order by id;
alter table json_null_cdc alter reindex ftv fulltext2 merge force_sync;
select id from json_null_cdc where match(left_doc, right_doc) against('newleft' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('+leftboth +rightboth' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('null' in boolean mode) order by id;
alter table json_null_cdc alter reindex ftv fulltext2 force_sync;
select id from json_null_cdc where match(left_doc, right_doc) against('newleft' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('+leftboth +rightboth' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('null' in boolean mode) order by id;
drop table json_null_cdc;

-- all-NULL -> right value: content can be restored after an empty document.
create table json_null_cdc(id bigint primary key, left_doc json, right_doc json);
create fulltext2 index ftv on json_null_cdc(left_doc, right_doc) with parser json_value;
set @json_ft2_index = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftv' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'json_null_cdc')
    limit 1
);
insert into json_null_cdc values
(1,NULL,NULL),
(2,NULL,'{"k":"onlyrighttoken"}'),
(3,'{"k":"onlylefttoken"}',NULL),
(4,NULL,NULL),
(5,'null','{"k":"literalcontrol"}'),
(6,'"null"',NULL);
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) >= 0 as json_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
set @capture_json_tail_sql = concat(
    'set @json_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_json_tail from @capture_json_tail_sql;
execute capture_json_tail;
deallocate prepare capture_json_tail;
update json_null_cdc set right_doc = '{"k":"revived"}' where id = 1;
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @json_tail_before,
    ' as json_update_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
select id from json_null_cdc where match(left_doc, right_doc) against('revived' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('null' in boolean mode) order by id;
drop table json_null_cdc;

-- DELETE removes the revived word while control rows remain searchable.
create table json_null_cdc(id bigint primary key, left_doc json, right_doc json);
create fulltext2 index ftv on json_null_cdc(left_doc, right_doc) with parser json_value;
set @json_ft2_index = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftv' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'json_null_cdc')
    limit 1
);
insert into json_null_cdc values
(1,NULL,'{"k":"revived"}'),
(2,NULL,'{"k":"onlyrighttoken"}'),
(3,'{"k":"onlylefttoken"}',NULL),
(4,NULL,NULL),
(5,'null','{"k":"literalcontrol"}'),
(6,'"null"',NULL);
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) >= 0 as json_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
set @capture_json_tail_sql = concat(
    'set @json_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_json_tail from @capture_json_tail_sql;
execute capture_json_tail;
deallocate prepare capture_json_tail;
delete from json_null_cdc where id = 1;
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @json_tail_before,
    ' as json_delete_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
select id from json_null_cdc where match(left_doc, right_doc) against('revived' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('null' in boolean mode) order by id;
drop table json_null_cdc;

-- DELETE followed by reinsert: the final version wins and the old word stays gone.
-- No MATCH runs between the two mutations, so the first search loads the final tail state.
create table json_null_cdc(id bigint primary key, left_doc json, right_doc json);
create fulltext2 index ftv on json_null_cdc(left_doc, right_doc) with parser json_value;
set @json_ft2_index = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftv' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'json_null_cdc')
    limit 1
);
insert into json_null_cdc values
(1,NULL,'{"k":"revived"}'),
(2,NULL,'{"k":"onlyrighttoken"}'),
(3,'{"k":"onlylefttoken"}',NULL),
(4,NULL,NULL),
(5,'null','{"k":"literalcontrol"}'),
(6,'"null"',NULL);
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) >= 0 as json_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
set @capture_json_tail_sql = concat(
    'set @json_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_json_tail from @capture_json_tail_sql;
execute capture_json_tail;
deallocate prepare capture_json_tail;
delete from json_null_cdc where id = 1;
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @json_tail_before,
    ' as json_delete_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
set @capture_json_tail_sql = concat(
    'set @json_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_json_tail from @capture_json_tail_sql;
execute capture_json_tail;
deallocate prepare capture_json_tail;
insert into json_null_cdc values (1,NULL,'{"k":"reinserted"}');
set @wait_json_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @json_tail_before,
    ' as json_reinsert_ready from `', database(), '`.`', @json_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_json from @wait_json_sql;
-- @wait_expect(2, 120)
execute wait_json;
deallocate prepare wait_json;
select id from json_null_cdc where match(left_doc, right_doc) against('reinserted' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('revived' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from json_null_cdc where match(left_doc, right_doc) against('null' in boolean mode) order by id;

-- src's initial-sync state is verified via src2 below (a never-re-mutated table).
-- src itself is deliberately NOT searched here: fulltext2's per-CN index cache is
-- not cross-invalidated by the CDC consumer (which evicts only its own CN), so a
-- pre-update search on the mo-tester CN would pin the pre-update snapshot and the
-- post-update queries below would then read it stale on multi-CN. src is first
-- searched only after its final mutation has settled, so its cache loads fresh.
show create table src;

-- select src2 (composite pk): id0 (red), id3 (blue red), id4 (body with NULL title)
select id1, id2 from src2 where match(body, title) against('red') order by id1;
show create table src2;

-- post-create UPDATE + DELETE flow through CDC too
set @capture_src_tail_sql = concat(
    'set @src_tail_before_mutation = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @src_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_src_tail from @capture_src_tail_sql;
execute capture_src_tail;
deallocate prepare capture_src_tail;
update src set body = 'color is green' where id = 0;
set @wait_src_mutation_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @src_tail_before_mutation,
    ' as src_update_ready from `', database(), '`.`', @src_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_src_mutation from @wait_src_mutation_sql;
-- @wait_expect(2, 120)
execute wait_src_mutation;
deallocate prepare wait_src_mutation;
set @capture_src_tail_sql = concat(
    'set @src_tail_before_mutation = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @src_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1)'
);
prepare capture_src_tail from @capture_src_tail_sql;
execute capture_src_tail;
deallocate prepare capture_src_tail;
delete from src where id = 3;
set @wait_src_mutation_sql = concat(
    'select coalesce(max(chunk_id), -1) > ', @src_tail_before_mutation,
    ' as src_delete_ready from `', database(), '`.`', @src_ft2_index,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_src_mutation from @wait_src_mutation_sql;
-- @wait_expect(2, 120)
execute wait_src_mutation;
deallocate prepare wait_src_mutation;

-- doc 0's old text (red) is superseded, doc 3 is deleted -> 'red' now empty.
-- This is src's FIRST MATCH, so its per-CN cache loads the fresh post-update index.
select id from src where match(body, title) against('red') order by id;
-- doc 0's new text
select id from src where match(body, title) against('green') order by id;

-- rename keeps the index + CDC
alter table src rename to src1;
select id from src1 where match(body, title) against('green') order by id;

-- #36846: CDC UPDATE/DELETE after MERGE must receive a tail chunk_id strictly greater
-- than the merged base recency and survive a subsequent MERGE without lost updates or ghosts.
drop table if exists ft2_merge_cdc;
create table ft2_merge_cdc(id bigint primary key, body text);
create fulltext2 index ftm on ft2_merge_cdc(body);
set @ftm_store = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftm' and algo = 'fulltext2' and algo_table_type = 'ftv2_index'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ft2_merge_cdc')
    limit 1
);
set @ftm_meta = (
    select index_table_name from mo_catalog.mo_indexes
    where name = 'ftm' and algo = 'fulltext2' and algo_table_type = 'ftv2_meta'
      and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ft2_merge_cdc')
    limit 1
);
insert into ft2_merge_cdc values (1, 'alpha stale'), (2, 'beta ghost'), (3, 'gamma stay');
set @wait_ftm_sql = concat(
    'select coalesce(max(chunk_id), 0) > 0 as ftm_seed_ready from `', database(), '`.`', @ftm_store,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_ftm from @wait_ftm_sql;
-- @wait_expect(2, 120)
execute wait_ftm;
deallocate prepare wait_ftm;
alter table ft2_merge_cdc alter reindex ftm fulltext2 merge force_sync;
set @capture_ftm_rec_sql = concat(
    'set @ftm_base_rec = (select coalesce(max(recency), 0) from `', database(), '`.`', @ftm_meta, '`)'
);
prepare capture_ftm_rec from @capture_ftm_rec_sql;
execute capture_ftm_rec;
deallocate prepare capture_ftm_rec;
begin;
update ft2_merge_cdc set body = 'alpha fresh' where id = 1;
delete from ft2_merge_cdc where id = 2;
commit;
set @wait_ftm_sql = concat(
    'select coalesce(min(chunk_id), 0) > ', @ftm_base_rec, ' and ', @ftm_base_rec, ' > 0',
    ' as ftm_tail_newer from `', database(), '`.`', @ftm_store,
    '` where index_id = ''cdc_tail'' and tag = 1'
);
prepare wait_ftm from @wait_ftm_sql;
-- @wait_expect(2, 120)
execute wait_ftm;
deallocate prepare wait_ftm;
select id from ft2_merge_cdc where match(body) against('stale') order by id;
select id from ft2_merge_cdc where match(body) against('fresh') order by id;
select id from ft2_merge_cdc where match(body) against('ghost') order by id;
select id from ft2_merge_cdc where match(body) against('stay') order by id;
alter table ft2_merge_cdc alter reindex ftm fulltext2 merge force_sync;
select id from ft2_merge_cdc where match(body) against('stale') order by id;
select id from ft2_merge_cdc where match(body) against('fresh') order by id;
select id from ft2_merge_cdc where match(body) against('ghost') order by id;
select id from ft2_merge_cdc where match(body) against('stay') order by id;
drop table ft2_merge_cdc;

drop table src1;
drop table src2;
drop table json_null_cdc;
