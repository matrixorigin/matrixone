-- FULLTEXT2 bounds, schema/DDL guards, slot-bound INCLUDE outputs, and deep pagination (issue #36819):
-- 1. Intra-statement duplicate FULLTEXT2 on the same column(s) rejected atomically.
-- 2. User INCLUDE columns named __mo_ft_score / __mo_ft_doc_id bind by slot without colliding with internal outputs.
-- 3. Shared INCLUDE column cap: 65 rejected, 64 accepted and queryable.
-- 4. Deep pagination (LIMIT + OFFSET > MaxInt32, literal and prepared) stays unbounded at the search scan.
set experimental_fulltext2_index = 1;
drop database if exists fulltext2_bounds_guard;
create database fulltext2_bounds_guard;
use fulltext2_bounds_guard;

-- 1. Intra-statement duplicate FULLTEXT2 on the same column -> rejected atomically
create table dup_tbl (id bigint primary key, body text, fulltext2 f2a(body), fulltext2 f2b(body));
create table dup_alter (id bigint primary key, body text);
alter table dup_alter add fulltext2 f2a(body), add fulltext2 f2b(body);
show tables;
drop table dup_alter;

-- 2. Covered INCLUDE columns named __mo_ft_score and __mo_ft_doc_id bind by slot without collision
create table slot_tbl (
  id bigint primary key,
  body text not null,
  __mo_ft_score int not null,
  __mo_ft_doc_id varchar(20) not null
);
insert into slot_tbl values
(1, 'slotcheck filler filler', 101, 'tag_one'),
(2, 'slotcheck slotcheck filler', 202, 'tag_two'),
(3, 'background filler filler', 303, 'tag_three');
create fulltext2 index slot_idx on slot_tbl (body) include (__mo_ft_score, __mo_ft_doc_id);
-- @regex("Fulltext Index Scan",true)
-- @regex("JOIN",false)
explain select id, __mo_ft_score, __mo_ft_doc_id from slot_tbl where match(body) against('slotcheck');
select id, __mo_ft_score, __mo_ft_doc_id from slot_tbl where match(body) against('slotcheck') order by id;
select __mo_ft_score, __mo_ft_doc_id from slot_tbl where match(body) against('slotcheck') and __mo_ft_score = 202;
select id, __mo_ft_score, match(body) against('slotcheck') > 0 as has_score from slot_tbl where match(body) against('slotcheck') order by match(body) against('slotcheck') desc, id;
drop table slot_tbl;

-- 3. Shared INCLUDE column cap: 65 rejected, 64 accepted and queryable
create table cap_tbl (
  id bigint primary key, body text not null,
  c01 int, c02 int, c03 int, c04 int, c05 int, c06 int, c07 int, c08 int,
  c09 int, c10 int, c11 int, c12 int, c13 int, c14 int, c15 int, c16 int,
  c17 int, c18 int, c19 int, c20 int, c21 int, c22 int, c23 int, c24 int,
  c25 int, c26 int, c27 int, c28 int, c29 int, c30 int, c31 int, c32 int,
  c33 int, c34 int, c35 int, c36 int, c37 int, c38 int, c39 int, c40 int,
  c41 int, c42 int, c43 int, c44 int, c45 int, c46 int, c47 int, c48 int,
  c49 int, c50 int, c51 int, c52 int, c53 int, c54 int, c55 int, c56 int,
  c57 int, c58 int, c59 int, c60 int, c61 int, c62 int, c63 int, c64 int,
  c65 int
);
insert into cap_tbl values (1, 'captest learning', 1,2,3,4,5,6,7,8, 9,10,11,12,13,14,15,16, 17,18,19,20,21,22,23,24, 25,26,27,28,29,30,31,32, 33,34,35,36,37,38,39,40, 41,42,43,44,45,46,47,48, 49,50,51,52,53,54,55,56, 57,58,59,60,61,62,63,64, 65);
create fulltext2 index gc65 on cap_tbl (body) include (c01,c02,c03,c04,c05,c06,c07,c08,c09,c10,c11,c12,c13,c14,c15,c16,c17,c18,c19,c20,c21,c22,c23,c24,c25,c26,c27,c28,c29,c30,c31,c32,c33,c34,c35,c36,c37,c38,c39,c40,c41,c42,c43,c44,c45,c46,c47,c48,c49,c50,c51,c52,c53,c54,c55,c56,c57,c58,c59,c60,c61,c62,c63,c64,c65);
create fulltext2 index gc64 on cap_tbl (body) include (c01,c02,c03,c04,c05,c06,c07,c08,c09,c10,c11,c12,c13,c14,c15,c16,c17,c18,c19,c20,c21,c22,c23,c24,c25,c26,c27,c28,c29,c30,c31,c32,c33,c34,c35,c36,c37,c38,c39,c40,c41,c42,c43,c44,c45,c46,c47,c48,c49,c50,c51,c52,c53,c54,c55,c56,c57,c58,c59,c60,c61,c62,c63,c64);
select id, c01, c64 from cap_tbl where match(body) against('captest') and c64 = 64;
drop table cap_tbl;

-- 4. Deep pagination (LIMIT + OFFSET > MaxInt32) must stay unbounded at the search scan
create table deep_page (
  id bigint primary key,
  body text not null,
  category int not null,
  payload varchar(10) not null
);
insert into deep_page values
(1, 'needle filler filler', 1, 'p1'),
(2, 'needle needle filler', 1, 'p2'),
(3, 'needle needle needle', 1, 'p3'),
(4, 'other filler filler',  0, 'p4');
create fulltext2 index dp_idx on deep_page (body) include (category);

-- @regex("Candidate Limit",false)
explain select id, payload from deep_page where match(body) against('needle') order by match(body) against('needle') desc limit 10 offset 2147483647;
-- @regex("Candidate Limit",false)
explain select id, payload from deep_page where match(body) against('needle') order by match(body) against('needle') desc limit 2147483648;
-- @regex("Candidate Limit",false)
explain select id, match(body) against('needle' in natural language mode) as sc from deep_page where match(body) against('needle' in natural language mode) and category = 1 order by sc desc limit 10 offset 2147483647;

select id, payload from deep_page where match(body) against('needle') order by id limit 2147483648;
select id, payload from deep_page where match(body) against('needle') order by id limit 10 offset 2147483647;
select id from deep_page where match(body) against('needle' in natural language mode) and category = 1 order by id limit 2147483648;

prepare ft_deep_lim from 'select id from deep_page where match(body) against(''needle'') order by id limit ?';
set @deep_lim = 2147483648;
execute ft_deep_lim using @deep_lim;
deallocate prepare ft_deep_lim;

drop table deep_page;
drop database fulltext2_bounds_guard;
