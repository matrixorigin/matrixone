-- Issue #35909: a row IN over a derived table whose column is the result of
-- IN or EXISTS. The SEMI join must stay above the join that produces it.
drop database if exists semi_mark_35909;
create database semi_mark_35909;
use semi_mark_35909;
create table o (id bigint primary key, k bigint);
insert into o select result, result % 100 from generate_series(1, 200000) g;
create table a (id bigint primary key, n bigint);
insert into a select result * 2, result % 1000 from generate_series(1, 100000) g;
create table t (id bigint primary key, flag bool, n bigint);
insert into t select result, result % 2 = 0, result % 50 from generate_series(1, 200000) g;
analyze table o;
analyze table a;
analyze table t;

select count(*) from (select o.id as k, (o.id in (select a.id from a)) as m from o) d
where (d.k, d.m) in (select t.id, t.flag from t where t.n = 5);
select count(*) from (select o.id as k, exists (select 1 from a where a.id = o.id) as m from o) d
where (d.k, d.m) in (select t.id, t.flag from t where t.n = 5);
select count(*) from (select o.id as k, (o.id in (select a.id from a)) as m from o) d
where (d.k, d.m) not in (select t.id, t.flag from t where t.n = 5);
select count(*) from (select o.id as k, (o.id in (select a.id from a)) as m from o) d
where (d.k, d.m) in (select t.id, t.flag from t);
-- The same with the rule turned off gives the same counts.
set optimizer_hints = 'pushDownSemiAntiJoins=1';
select count(*) from (select o.id as k, (o.id in (select a.id from a)) as m from o) d
where (d.k, d.m) in (select t.id, t.flag from t where t.n = 5);
select count(*) from (select o.id as k, exists (select 1 from a where a.id = o.id) as m from o) d
where (d.k, d.m) in (select t.id, t.flag from t where t.n = 5);
set optimizer_hints = '';
drop database semi_mark_35909;
