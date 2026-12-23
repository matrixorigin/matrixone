-- A SEMI or ANTI join over a FULL OUTER or RIGHT join must not move to the
-- join's left input: right rows whose match it removes would come back
-- null-padded. The statistics below make each of them selective enough to move.
drop database if exists semi_anti_over_outer_join;
create database semi_anti_over_outer_join;
use semi_anti_over_outer_join;

create table a(id int, v int);
create table b(id int, v int);
create table k1(id int);
create table k2(id int);
create table k3(id int, f int);
insert into a select result, result from generate_series(1, 100) g;
insert into b values (1, 1), (2, 2), (101, 101);
insert into k1 values (1);
insert into k2 values (1);
insert into k3 select result, result from generate_series(1, 100) g;
analyze table a(id, v);
analyze table b(id, v);
analyze table k1(id);
analyze table k2(id);
analyze table k3(id, f);

-- FULL OUTER: only (1, 1); b's rows 2 and 101 must not appear
select a.id, b.id from a full outer join b on a.id = b.id
where a.id in (select id from k1 union all select id from k2) order by a.id, b.id;
select a.id, b.id from a full outer join b on a.id = b.id
where exists (select 1 from k1 join k2 on k1.id = k2.id where k1.id = a.id) order by a.id, b.id;
select a.id, b.id from a full outer join b on a.id = b.id
where a.id in (select id from k3 where f = 1) order by a.id, b.id;

-- ANTI over FULL OUTER: a's rows 3..100 and b's unmatched 101
select count(*), count(a.id), count(b.id) from a full outer join b on a.id = b.id
where not exists (select 1 from k3 where k3.id = a.id and k3.f <= 2);

-- a FULL OUTER join below an INNER join
select a.id, b.id, c.id from a full outer join b on a.id = b.id join k3 c on c.id = b.id
where a.id in (select id from k1 union all select id from k2) order by a.id, b.id;

-- duplicates and NULLs in the preserved right input
insert into b values (2, 20), (null, 0);
select a.id, b.id, b.v from a full outer join b on a.id = b.id
where a.id in (select id from k1 union all select id from k2) order by a.id, b.id, b.v;

-- controls: RIGHT and LEFT
select a.id, b.id from a right join b on a.id = b.id
where a.id in (select id from k1 union all select id from k2) order by a.id, b.id;
select a.id, b.id from a left join b on a.id = b.id
where a.id in (select id from k1 union all select id from k2) order by a.id, b.id;

drop database semi_anti_over_outer_join;
