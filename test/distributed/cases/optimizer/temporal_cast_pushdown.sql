-- A temporal CAST of a literal that raises no warning is a constant, so a
-- predicate that compares with it is evaluated in the scan below a join. A CAST
-- that warns stays above the join. Neither may change the rows or the warnings.
-- Messages 1, 2 and 3, 4 lie on both sides of the two bounds used below, message
-- 5 has no time, and message 6 is early enough but its person does not exist.
drop database if exists temporal_cast_pushdown_bvt;
create database temporal_cast_pushdown_bvt;
use temporal_cast_pushdown_bvt;
set @temporal_cast_pushdown_saved_mode = @@session.sql_mode;
create table person (id int primary key, name varchar(10));
create table message (id int primary key, person_id int, created datetime(6), day date);
insert into person values (1, 'ann'), (2, 'bob'), (3, 'cyd');
insert into message values
(1, 1, '2012-05-31 23:59:59.999999', '2012-05-31'),
(2, 1, '2012-06-01 00:00:00', '2012-06-01'),
(3, 2, '2012-06-01 03:59:59.999999', '2012-06-01'),
(4, 2, '2012-06-01 04:00:00', '2012-06-02'),
(5, 2, null, null),
(6, 9, '2010-01-01 00:00:00', '2010-01-01'),
(7, 1, '2010-01-01 00:00:00', '2010-01-01');

-- Case 1: DATETIME bound, and its complement
-- @regex("Table Scan on temporal_cast_pushdown_bvt.message[^\n]*\n\s*Filter Cond: [^\n]*created < ", true)
explain select m.id, p.name from message m join person p on m.person_id = p.id where m.created < cast('2012-06-01' as datetime);
select m.id, p.name from message m join person p on m.person_id = p.id where m.created < cast('2012-06-01' as datetime) order by m.id;
show count(*) warnings;
select m.id, p.name from message m join person p on m.person_id = p.id where m.created >= cast('2012-06-01' as datetime) order by m.id;
show count(*) warnings;

-- Case 2: DATE bound
-- @regex("Table Scan on temporal_cast_pushdown_bvt.message[^\n]*\n\s*Filter Cond: [^\n]*day <= ", true)
explain select m.id, p.name from message m join person p on m.person_id = p.id where m.day <= cast('2012-06-01' as date);
select m.id, p.name from message m join person p on m.person_id = p.id where m.day <= cast('2012-06-01' as date) order by m.id;
show count(*) warnings;

-- Case 3: nested CAST and interval arithmetic
-- @regex("Table Scan on temporal_cast_pushdown_bvt.message[^\n]*\n\s*Filter Cond: [^\n]*created < ", true)
explain select m.id, p.name from message m join person p on m.person_id = p.id where m.created < cast(cast('2012-06-01' as date) as datetime) + interval 4 hour;
select m.id, p.name from message m join person p on m.person_id = p.id where m.created < cast(cast('2012-06-01' as date) as datetime) + interval 4 hour order by m.id;
show count(*) warnings;

-- Case 4: in the ON clause of an outer join the predicate reaches the scan, but
-- persons without an early message keep their row
-- @regex("Table Scan on temporal_cast_pushdown_bvt.message[^\n]*\n\s*Filter Cond: [^\n]*created < ", true)
explain select p.name, m.id from person p left join message m on m.person_id = p.id and m.created < cast('2012-06-01' as datetime);
select p.name, m.id from person p left join message m on m.person_id = p.id and m.created < cast('2012-06-01' as datetime) order by p.name, m.id;
show count(*) warnings;

-- Case 5: a prepared statement keeps the CAST and returns the rows of case 1
prepare early_messages from 'select m.id, p.name from message m join person p on m.person_id = p.id where m.created < cast(''2012-06-01'' as datetime) order by m.id';
execute early_messages;
show count(*) warnings;
deallocate prepare early_messages;

-- Case 6: a CAST that warns stays above the join. Message 3 qualifies by its id,
-- and the warning is reported once
set sql_mode = '';
-- @regex("Filter Cond: [^\n]*cast\('bad' AS DATETIME\)[^\n]*\n\s*->  Join", true)
-- @regex("Table Scan on temporal_cast_pushdown_bvt.message[^\n]*\n\s*Filter Cond: ", false)
explain select m.id, p.name from message m join person p on m.person_id = p.id where m.id = 3 or m.created < cast('bad' as datetime);
select m.id, p.name from message m join person p on m.person_id = p.id where m.id = 3 or m.created < cast('bad' as datetime) order by m.id;
show warnings;
set sql_mode = @temporal_cast_pushdown_saved_mode;

-- Case 7: the table between a few UNION keys and the filtered posts joins the
-- keys first, not every early post. The last query selects the same rows by key
create table member (id int primary key, name varchar(10));
create table friend (a int, b int, primary key (a, b));
create table post (id int primary key, member_id int, created datetime);
insert into member select result, concat('m', result) from generate_series(1, 1000) g;
insert into friend values (1, 10), (1, 20), (10, 30), (20, 10), (40, 50);
insert into post select result, result % 1000 + 1, date_add('2010-01-01', interval result % 7 day) from generate_series(1, 3000) g;
-- Keep the row counts independent of flush timing.
-- @ignore:7,8,10
analyze table member(id, name) fullscan;
-- @ignore:7,8,10
analyze table friend(a, b) fullscan;
-- @ignore:7,8,10
analyze table post(id, member_id, created) fullscan;
-- @regex("Table Scan on temporal_cast_pushdown_bvt.post[^\n]*\n\s*Filter Cond: [^\n]*created < ", true)
-- @regex("\n( *)->  Table Scan on temporal_cast_pushdown_bvt.member[^\n]*\n( *Runtime Filter[^\n]*\n)?\1->  Union", true)
explain select m.name, p.id from (select b as id from friend where a = 1 union select f2.b from friend f1 join friend f2 on f1.b = f2.a where f1.a = 1) f join member m on m.id = f.id join post p on p.member_id = m.id where p.created < cast('2010-01-04' as datetime);
select m.name, p.id from (select b as id from friend where a = 1 union select f2.b from friend f1 join friend f2 on f1.b = f2.a where f1.a = 1) f join member m on m.id = f.id join post p on p.member_id = m.id where p.created < cast('2010-01-04' as datetime) order by p.id;
select concat('m', member_id) as name, id from post where member_id in (10, 20, 30) and id % 7 < 3 order by id;

drop database temporal_cast_pushdown_bvt;
