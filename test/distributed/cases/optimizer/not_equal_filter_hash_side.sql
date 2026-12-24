-- A "<>" filter that stays above a join keeps most of its input. The anti join
-- above it must hash the smaller input. Only plans are checked, so the tables
-- hold a few rows and get their statistics by hand.
drop database if exists not_equal_hash_side;
create database not_equal_hash_side;
use not_equal_hash_side;
create table tag(id bigint not null primary key, name varchar(20) not null);
create table msg(id bigint not null primary key, created int not null, forum bigint not null, author bigint not null, parent bigint not null);
create table msg_tag(msg bigint not null, tag bigint not null, primary key(msg, tag));
create table post_tag(msg bigint not null, tag bigint not null, primary key(msg, tag));
create table member(forum bigint not null, person bigint not null, primary key(forum, person));
insert into tag values (1, 'x'), (2, 'y'), (3, 'z'), (4, 'w');
insert into msg values (1, 1, 1, 1, 0), (2, 2, 2, 2, 1), (3, 3, 2, 3, 2), (4, 4, 2, 1, 2);
insert into msg_tag values (1, 1), (1, 2), (2, 1), (2, 3), (3, 1), (3, 2), (4, 4);
insert into post_tag values (1, 4), (2, 5);
insert into member values (1, 1), (1, 2), (1, 3), (2, 3);
-- @separator:table
select mo_ctl('dn', 'flush', 'not_equal_hash_side.tag');
-- @separator:table
select mo_ctl('dn', 'flush', 'not_equal_hash_side.msg');
-- @separator:table
select mo_ctl('dn', 'flush', 'not_equal_hash_side.post_tag');
-- @separator:table
select mo_ctl('dn', 'flush', 'not_equal_hash_side.msg_tag');
-- @separator:table
select mo_ctl('dn', 'flush', 'not_equal_hash_side.member');
select table_cnt from table_stats("not_equal_hash_side.tag", 'patch', '{"table_cnt": 16000, "block_number": 2, "accurate_object_number": 1, "approx_object_number": 1, "ndv_map": {"id": 16000, "name": 16000}}') g;
select table_cnt from table_stats("not_equal_hash_side.msg", 'patch', '{"table_cnt": 26000000, "block_number": 3200, "accurate_object_number": 60, "approx_object_number": 60, "ndv_map": {"id": 26000000, "forum": 284000, "author": 64000, "parent": 4400000}}') g;
select table_cnt from table_stats("not_equal_hash_side.msg_tag", 'patch', '{"table_cnt": 31000000, "block_number": 3800, "accurate_object_number": 60, "approx_object_number": 60, "ndv_map": {"msg": 8500000, "tag": 13000}}') g;
select table_cnt from table_stats("not_equal_hash_side.post_tag", 'patch', '{"table_cnt": 8000000, "block_number": 1000, "accurate_object_number": 20, "approx_object_number": 20, "ndv_map": {"msg": 4000000, "tag": 13000}}') g;
select table_cnt from table_stats("not_equal_hash_side.member", 'patch', '{"table_cnt": 30000000, "block_number": 3700, "accurate_object_number": 60, "approx_object_number": 60, "ndv_map": {"forum": 620000, "person": 64000}}') g;

-- The filter keeps most rows of a join that repeats rows, which the statistics
-- don't show below UNION ALL: build on msg_tag (ANTI).
-- @separator:table
explain select count(*) from (select msg, tag from msg_tag union all select msg, tag from post_tag) t
join msg m on t.msg = m.parent join msg_tag a on m.id = a.msg
left join msg_tag b on t.tag = b.tag and m.id = b.msg where t.tag != a.tag and b.tag is null;

-- The messages of one tag read member by its whole primary key, so a few rows
-- reach the filter: build on them (RIGHT ANTI), not on member.
-- @separator:table
explain with tagged as (select * from msg where id in (select msg from msg_tag where tag in (select id from tag where name = 'x')))
select count(*) from tagged a join tagged b on a.created < b.created join tagged c on c.parent = b.id
join member m1 on m1.forum = a.forum and m1.person = c.author
join member m2 on m2.forum = a.forum and m2.person = b.author
where a.forum <> b.forum and m1.person <> m2.person
and not exists (select 1 from member m3 where m3.forum = b.forum and m3.person = a.author);

select count(*) from (select msg, tag from msg_tag union all select msg, tag from post_tag) t
join msg m on t.msg = m.parent join msg_tag a on m.id = a.msg
left join msg_tag b on t.tag = b.tag and m.id = b.msg where t.tag != a.tag and b.tag is null;
with tagged as (select * from msg where id in (select msg from msg_tag where tag in (select id from tag where name = 'x')))
select count(*) from tagged a join tagged b on a.created < b.created join tagged c on c.parent = b.id
join member m1 on m1.forum = a.forum and m1.person = c.author
join member m2 on m2.forum = a.forum and m2.person = b.author
where a.forum <> b.forum and m1.person <> m2.person
and not exists (select 1 from member m3 where m3.forum = b.forum and m3.person = a.author);
drop database not_equal_hash_side;
