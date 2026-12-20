-- FULL OUTER JOIN without equality, with several workers on the probe side: an
-- unmatched build row appears once, and one that any worker matched does not.
drop database if exists fullouterjoin_parallel;
create database fullouterjoin_parallel;
use fullouterjoin_parallel;
create table t (id int primary key, v int);
insert into t select result, result % 10 from generate_series(1, 1200000) g;
create table r (lo int, hi int, name varchar(10));
insert into r values (1, 1, 'first'), (1199999, 1200000, 'last'), (-5, -1, 'below'), (1500000, 1600000, 'above'), (null, null, 'null');
select count(*), count(t.id), count(r.name) from t full outer join (select -1 m, 'none' name) r on t.id < r.m;
select count(*), count(t.id), count(r.name) from t full outer join r on t.id between r.lo and r.hi;
select t.id, r.name from t full outer join r on t.id between r.lo and r.hi where r.name is not null order by t.id, r.name;
select count(*), count(t.id), count(r.name) from r full outer join t on t.id between r.lo and r.hi;
select count(*), count(t.id), count(r.name) from t full outer join r on t.id >= r.lo or r.lo is null;
select count(*) from (select t.id from t full outer join r on t.id between r.lo and r.hi limit 10) x;
-- The table is large enough for several workers in a prepared statement, too.
prepare p from 'select count(*), count(t.id), count(r.name) from t full outer join r on t.id between r.lo and r.hi + ?';
set @n = 0;
execute p using @n;
execute p using @n;
set @n = 2;
execute p using @n;
deallocate prepare p;
drop database fullouterjoin_parallel;
