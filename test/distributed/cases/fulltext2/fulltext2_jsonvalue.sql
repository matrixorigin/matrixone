-- fulltext2 json_value parser: each json leaf value is ONE whole atomic token,
-- matched EXACTLY (no ngram, no bag-of-words) — parity with classic fulltext's
-- json_value (a whole value is indexed; a query matches `word = value`). A value's
-- substring never matches; punctuation and CJK values are single tokens.

drop database if exists fulltext2_jsonvalue;
create database fulltext2_jsonvalue;
use fulltext2_jsonvalue;

set experimental_fulltext2_index = 1;

-- ============ JSON-typed column ============
drop table if exists js;
create table js(id bigint primary key, doc json);
insert into js values
 (0,'{"a":"redbluebrownyelloworange","b":"winter"}'),
 (1,'{"a":"red","b":"winter"}'),
 (2,'{"a":"中文學習教材"}'),
 (3,'{"a":"happybirthday.happy-birthday_happybirthday"}');
create fulltext2 index ft on js(doc) with parser json_value;

-- whole-value exact match (punctuation / CJK kept as one token)
select id from js where match(doc) against('redbluebrownyelloworange' in boolean mode) order by id;
select id from js where match(doc) against('中文學習教材' in boolean mode) order by id;
select id from js where match(doc) against('happybirthday.happy-birthday_happybirthday' in boolean mode) order by id;

-- "red" is a WHOLE value only in row 1 — NOT a substring hit on row 0
select id from js where match(doc) against('red' in boolean mode) order by id;

-- distinct values OR / multi-operand MUST
select id from js where match(doc) against('winter' in boolean mode) order by id;
select id from js where match(doc) against('+red +winter' in boolean mode) order by id;

-- no bag-of-words: a substring of a value never matches
select id from js where match(doc) against('bluebrown' in boolean mode) order by id;
select id from js where match(doc) against('中文學習' in boolean mode) order by id;

-- ============ multi-column json_value ============
drop table if exists js2;
create table js2(id bigint primary key, j1 json, j2 json);
insert into js2 values
 (0,'{"x":"red"}','{"y":"winter"}'),
 (1,'{"x":"blue"}','{"y":"summer"}');
create fulltext2 index ft on js2(j1, j2) with parser json_value;
select id from js2 where match(j1, j2) against('+red +winter' in boolean mode) order by id;
select id from js2 where match(j1, j2) against('summer' in boolean mode) order by id;

-- ============ text/varchar column holding json ============
drop table if exists jt;
create table jt(id bigint primary key, doc text);
insert into jt values
 (0,'{"a":"red..blue--brown@@yellow::orange"}'),
 (1,'{"a":"兒童中文"}');
create fulltext2 index ft on jt(doc) with parser json_value;
select id from jt where match(doc) against('red..blue--brown@@yellow::orange' in boolean mode) order by id;
select id from jt where match(doc) against('兒童中文' in boolean mode) order by id;
select id from jt where match(doc) against('red' in boolean mode) order by id;

-- ============ multi-column SQL NULL boundary ==========
-- SQL NULL contributes no terms; a non-NULL sibling remains searchable. JSON
-- literal null is also distinct from SQL NULL: it contributes no value term,
-- while the JSON string "null" is indexed as a whole value.
drop table if exists js_null;
create table js_null(id bigint primary key, left_doc json, right_doc json);
insert into js_null values
 (1,'{"k":"leftboth"}','{"k":"rightboth"}'),
 (2,NULL,'{"k":"onlyrighttoken"}'),
 (3,'{"k":"onlylefttoken"}',NULL),
 (4,NULL,NULL),
 (5,'null','{"k":"literalcontrol"}'),
 (6,'"null"',NULL);
create fulltext2 index ft_null on js_null(left_doc, right_doc) with parser json_value;
select id from js_null where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('+leftboth +rightboth' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('null' in boolean mode) order by id;

-- FORCE_SYNC MERGE and REBUILD must preserve the same complete PK sets.
alter table js_null alter reindex ft_null fulltext2 merge force_sync;
select id from js_null where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('+leftboth +rightboth' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('null' in boolean mode) order by id;
alter table js_null alter reindex ft_null fulltext2 force_sync;
select id from js_null where match(left_doc, right_doc) against('onlyrighttoken' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('onlylefttoken' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('+leftboth +rightboth' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('literalcontrol' in boolean mode) order by id;
select id from js_null where match(left_doc, right_doc) against('null' in boolean mode) order by id;

-- Write one row after the search assertions and wait for its durable CDC tail before cleanup.
set @ft_null_index = (select index_table_name from mo_catalog.mo_indexes where name = 'ft_null' and algo_table_type = 'ftv2_index' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'js_null') limit 1);
set @capture_ft_null_tail_sql = concat('set @ft_null_tail_before = (select coalesce(max(chunk_id), -1) from `', database(), '`.`', @ft_null_index, '` where index_id = ''cdc_tail'' and tag = 1)');
prepare capture_ft_null_tail from @capture_ft_null_tail_sql;
execute capture_ft_null_tail;
deallocate prepare capture_ft_null_tail;
insert into js_null values (7,NULL,'{"k":"cdcready"}');
set @wait_ft_null_tail_sql = concat('select coalesce(max(chunk_id), -1) > ', @ft_null_tail_before, ' as cdc_ready from `', database(), '`.`', @ft_null_index, '` where index_id = ''cdc_tail'' and tag = 1');
prepare wait_ft_null_tail from @wait_ft_null_tail_sql;
-- @wait_expect(2, 120)
execute wait_ft_null_tail;
deallocate prepare wait_ft_null_tail;
drop database fulltext2_jsonvalue;
