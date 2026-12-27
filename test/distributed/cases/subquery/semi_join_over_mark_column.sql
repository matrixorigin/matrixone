-- Issue #35909: a row IN or NOT IN over a derived table whose column is the
-- result of IN or EXISTS. The SEMI or ANTI join must stay above the join that
-- produces that column.
drop database if exists semi_mark_35909;
create database semi_mark_35909;
use semi_mark_35909;
create table o (id bigint primary key, k bigint);
insert into o values (1, 1), (2, 2), (3, 3), (4, 4);
create table a (id bigint primary key, n bigint);
insert into a values (2, 1), (4, 1);
create table t (id bigint primary key, flag bool not null, n bigint);
insert into t values (1, false, 5), (2, true, 5), (3, true, 5), (4, true, 6);
analyze table o;
analyze table a;
analyze table t;

select count(*) from (select o.id as k, (o.id in (select a.id from a)) as m from o) d
where (d.k, d.m) in (select t.id, t.flag from t where t.n = 5);
select count(*) from (select o.id as k, exists (select 1 from a where a.id = o.id) as m from o) d
where (d.k, d.m) in (select t.id, t.flag from t where t.n = 5);
select count(*) from (select o.id as k, (o.id in (select a.id from a)) as m from o) d
where (d.k, d.m) not in (select t.id, t.flag from t where t.n = 5);
select d.k, d.m from (select o.id as k, (o.id in (select a.id from a)) as m from o) d
where (d.k, d.m) in (select t.id, t.flag from t where t.n = 5) order by d.k;
-- The same with the rule turned off gives the same rows.
set optimizer_hints = 'pushDownSemiAntiJoins=1';
select count(*) from (select o.id as k, (o.id in (select a.id from a)) as m from o) d
where (d.k, d.m) in (select t.id, t.flag from t where t.n = 5);
select count(*) from (select o.id as k, (o.id in (select a.id from a)) as m from o) d
where (d.k, d.m) not in (select t.id, t.flag from t where t.n = 5);
set optimizer_hints = '';
drop database semi_mark_35909;
