-- A filter that cannot be evaluated for a row, such as abs() of the smallest
-- BIGINT, must not fail the query when another filter of the same scan or filter
-- step drops the row, whichever of the two runs first.
drop database if exists filter_error_on_dropped_rows_bvt;
create database filter_error_on_dropped_rows_bvt;
use filter_error_on_dropped_rows_bvt;

create table small (k bigint not null);
insert into small values (-9223372036854775808), (1);
create table many (k bigint not null);
insert into many select k from small;
insert into many select 2 * result from generate_series(1, 20000) g;
-- @ignore:6,7,8
analyze table many(k);
create table many_pk (k bigint primary key);
insert into many_pk select k from many;
-- @ignore:6,7,8
analyze table many_pk(k);

-- Case 1: the inner filter drops the row on which the outer filter fails
select k from (select k from small where cast(k as char) like '1%') g where abs(g.k) > 0;
show count(*) warnings;
with g as (select k from small where cast(k as char) like '1%') select k from g where abs(g.k) > 0;
select k from small where abs(k) > 0 and cast(k as char) like '1%';
select k from small where cast(k as char) like '1%' and abs(k) > 0;
select k from (select k from many where k % 2 = 1) g where abs(g.k) > 0;
show count(*) warnings;
select k from (select k from many_pk where k % 2 = 1) g where abs(g.k) > 0;
show count(*) warnings;

-- Case 2: string to number
create table codes (id int, s varchar(20));
insert into codes values (1, '12'), (2, 'abc'), (3, '7');
insert into codes select 100 + result, '7' from generate_series(1, 20000) g;
-- @ignore:6,7,8
analyze table codes(id, s);
select count(*) from (select s from codes where id <> 2) g where g.s > 8;
select count(*) from (select s from codes where id <> 2) g where cast(g.s as bigint) > 8;
select count(*) from (select s from codes where id <> 2) g where g.s + 0 > 8;
show count(*) warnings;

-- Case 3: DISTINCT and GROUP BY between the two filters
create table pairs (a int, s varchar(10));
insert into pairs values (1, '10'), (1, '20'), (2, 'x');
select * from (select distinct a, s from pairs where s like '%0') d where regexp_instr('x', if(s = 'x', '[', 'x')) > 0 order by a, s;
select * from (select a, s from pairs where s like '%0' group by a, s) d where regexp_instr('x', if(s = 'x', '[', 'x')) > 0 order by a, s;
select * from (select distinct a, s from pairs where s like '%0') d where json_extract(if(s = 'x', 'X', '1'), '$') = 1 order by a, s;
select * from (select a, s from pairs where s like '%0' group by a, s) d where json_extract(if(s = 'x', 'X', '1'), '$') = 1 order by a, s;
show count(*) warnings;

-- Case 4: above a LEFT JOIN
create table lft (k bigint);
insert into lft values (-9223372036854775808), (1), (5);
select l.k, r.k from lft l left join small r on l.k = r.k where cast(r.k as char) like '1%' and abs(r.k) > 0;
select count(*) from lft l left join many r on l.k = r.k where r.k % 2 = 1 and abs(r.k) > 0;
show count(*) warnings;

-- Case 5: several filters fail, in several blocks
create table blocks (id bigint, k bigint, s varchar(10));
insert into blocks select result, if(result % 9000 = 0, -9223372036854775808, result), if(result % 9000 = 0, 'abc', '7') from generate_series(1, 40000) g;
-- @ignore:6,7,8
analyze table blocks(id, k, s);
select count(*), sum(id) from blocks where abs(k) > 0 and id % 9000 <> 0;
select count(*), sum(id) from blocks where s + 0 > 0 and abs(k) > 0 and id % 9000 <> 0;
select id from blocks where abs(k) > 0 and s + 0 > 0 and id % 9000 <> 0 order by id desc limit 2;
show count(*) warnings;

-- Case 6: ENUM and SET
create table labels (id int primary key, e enum('x', 'y', 'z'), st set('a', 'b', 'c'), n bigint);
insert into labels values (1, 'x', 'a', 1), (2, 'y', 'a,c', 2), (3, 'z', 'b', 1000), (4, 'x', 'c', 3);
select id, e from labels where regexp_instr('x', if(e = 'z', '[', 'x')) > 0 and e <> 'z' order by id;
select id, e from labels where 'x' regexp if(e = 'z', '[', 'x') and e <> 'z' order by id;
select id, e from labels where regexp_like('x', if(e = 'z', '[', 'x')) and e <> 'z' order by id;
select id, e from labels where regexp_instr('x', if(e + 0 = 3, '[', 'x')) > 0 and id + 0 <> 3 order by id;
select id, st from labels where regexp_instr('x', if(st = 'b', '[', 'x')) > 0 and st <> 'b' order by id;
select id from labels where cast(n as tinyint) > 0 and id + 0 <> 3 order by id;
show count(*) warnings;

-- Case 7: a prepared statement, the second execution keeps the failing row
prepare s1 from 'select k from small where abs(k) > ? and cast(k as char) like ?';
set @low = 0, @one = '1%', @all = '%';
execute s1 using @low, @one;
execute s1 using @low, @all;
execute s1 using @low, @one;
deallocate prepare s1;

-- Case 8: DELETE and UPDATE
create table changed (k bigint not null);
insert into changed select k from small;
update changed set k = 11 where cast(k as char) like '1%' and abs(k) > 0;
select k from changed order by k;
delete from changed where cast(k as char) like '1%' and abs(k) > 0;
select k from changed order by k;

-- Case 9: the row passes all other filters, so the query still fails
select k from small where abs(k) > 0;
select k from small where abs(k) > 0 and k < 5;
select count(*) from blocks where abs(k) > 0 and id % 18000 <> 0;
select id from labels where cast(n as tinyint) > 0 and e = 'z';

-- Case 10: a fixed part of the filter fails, whatever the rows are
create table one (k bigint not null, s varchar(10));
insert into one values (2, 'a');
select k from one where k > abs(-9223372036854775808) and cast(k as char) like '1%';
select k from one where s regexp '[' and cast(k as char) like '1%';
select k from one where regexp_instr(s, '[') > 0 and cast(k as char) like '1%';

-- Case 11: a failing filter must not let one with an effect run
select get_lock('filter_error_on_dropped_rows_bvt', 0);
select k from small where abs(k) = 1 and release_lock('filter_error_on_dropped_rows_bvt') > 0;
select release_lock('filter_error_on_dropped_rows_bvt');

drop database filter_error_on_dropped_rows_bvt;
