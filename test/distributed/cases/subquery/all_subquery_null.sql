-- Issue #35946: x <op> ALL (subquery) must drop a row whose comparison is NULL
-- on NOT NULL columns. The NULL comes from MAX() of an empty set or from the
-- NULL-extended side of a LEFT JOIN, inside the subquery or outside it.
-- Wanted values are MySQL 8.4's.
drop database if exists all_subquery_null;
create database all_subquery_null;
use all_subquery_null;
create table a (id int not null);
create table b (id int not null, k int not null);
insert into a values (1),(2),(3);
insert into b values (1,1),(5,5);

-- An empty MAX() makes every comparison UNKNOWN: no row is TRUE.
select count(*) from a where a.id <> all (select max(k) from b where k < 0);
select count(*) from a where a.id > all (select max(k) from b where k < 0);
select count(*) from a where a.id = all (select max(k) from b where k < 0);
-- An empty list: ALL is TRUE for every row.
select count(*) from a where a.id > all (select k from b where k < 0);
-- The list holds 1, NULL, NULL.
select count(*) from a where a.id > all (select b.k from a x left join b on x.id = b.id);
select count(*) from a where a.id < all (select b.k from a x left join b on x.id = b.id);
select count(*) from a where a.id <= all (select b.k from a x left join b on x.id = b.id);
select count(*) from a where a.id >= all (select k from b where k = 1);
select count(*) from a where a.id = all (select k from b where k = 1);
select count(*) from a where a.id <> all (select k from b);
-- The outer value is NULL for rows 2 and 3.
select count(*) from a left join b on a.id = b.id where b.k > all (select id from a where id < 0);
select count(*) from a left join b on a.id = b.id where b.k >= all (select id from a where id = 1);
select count(*) from a left join b on a.id = b.id where b.k <> all (select id from a where id = 3);
-- The list comes from a set operation: a branch can yield NULL.
select count(*) from a where a.id > all (select k from b where k = 1 union all select max(k) from b where k < 0);
select count(*) from a where a.id > all (select k from b where k = 1 union select max(k) from b where k < 0);
select count(*) from a where a.id > all (select k from b where k = 1 union all select b.k from a x left join b on x.id = b.id);
select count(*) from a where a.id > all (select max(k) from b where k < 0 except select k from b);
select count(*) from a where a.id > all (select k from b where k = 1 union all select max(k) from b where k < 2);
select count(*) from a where a.id > all (select k from b where k = 1 union all (select k from b where k > 5 union all select max(k) from b where k < 0));
-- The list holds the result of an inner ANY or IN, which is UNKNOWN when its
-- own list is MAX() of an empty set.
create table t (v bool not null);
insert into t values (true);
select count(*) from t where v > all (select v > any (select max(v) from t where false) from t);
select count(*) from t where v > all (select v in (select max(v) from t where false) from t);
select count(*) from t where v > all (select v > any (select max(v) from t) from t);
-- The outer side is a set operation that yields 2 and NULL.
select x.v from (select id v from a where id = 2 union all select max(id) from a where id < 0) x where x.v > all (select k from b where k = 1) order by x.v;
select x.v from (select id v from a where id = 2 union all select max(id) from a where id < 0) x where x.v > all (select k from b where k < 0) order by x.v;
-- Forms that stay MARK joins.
select count(*) from a where (a.id not in (select max(k) from b where k < 0)) is not true;
select count(*) from a where a.id not in (select max(k) from b where k < 0) or a.id = 1;
-- The rows themselves.
select a.id from a where a.id <= all (select b.k from a x left join b on x.id = b.id where x.id <> 1) order by a.id;
select a.id, b.k from a left join b on a.id = b.id where b.k >= all (select id from a where id = 1) order by a.id;

-- NOT EXISTS reads its mark through IS TRUE: UNKNOWN stays "no match".
select count(*) from a left join b on a.id = b.id where not exists (select 1 from a i where i.id = b.k);
select count(*) from a where not exists (select 1 from (select b.k from a x left join b on x.id = b.id) l where l.k = a.id);
select count(*) from a where not exists (select 1 from (select max(k) mk from b where k < 0) l where l.mk = a.id);

-- A prepared statement, executed with values that do and do not reach a NULL.
prepare s from 'select count(*) from a where a.id > all (select b.k from a x left join b on x.id = b.id where x.id <= ?)';
set @n = 1;
execute s using @n;
set @n = 3;
execute s using @n;
set @n = 0;
execute s using @n;
deallocate prepare s;

-- Enough rows for parallel loop joins: one NULL in the list removes every row.
create table big (id int not null);
insert into big select result from generate_series(1, 20000) g;
create table lst (id int not null, k int not null);
insert into lst select result, result from generate_series(1, 100) g;
select count(*) from big where big.id > all (select lst.k from lst where lst.k > 50);
select count(*) from big where big.id > all (select l.k from big x left join lst l on x.id = l.id where x.id <= 200);
select count(*) from big left join lst on big.id = lst.id where lst.k <= all (select k from lst where k >= 60);

drop database all_subquery_null;
