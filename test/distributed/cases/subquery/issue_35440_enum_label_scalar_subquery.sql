-- A correlated scalar subquery that returns an outer ENUM/SET column (#35440).
-- The outer column binds inside the subquery as its label display; the
-- decorrelator must lift it and still return NULL when no inner row matches.
drop database if exists issue_35440_enum_label;
create database issue_35440_enum_label;
use issue_35440_enum_label;

create table t(id int primary key, e enum('1','9'), s set('a','b'));
insert into t values(1,'9','a,b'),(2,'1','b'),(3,null,null);

-- No inner row: NULL for every outer row.
select id, (select t.e where false) as v from t order by id;
select id, (select concat(t.e, '!') where false) as v from t order by id;
select id, (select t.s where false) as v from t order by id;

-- One matching inner row: the outer label, NULL for an outer NULL.
select id, (select t.e from t u where u.id = t.id) as v from t order by id;
select id, (select concat(t.e, '!') from t u where u.id = t.id) as v from t order by id;
select id, (select t.s from t u where u.id = t.id) as v from t order by id;

-- Match only for some outer rows: the label where a row matches, else NULL.
select id, (select t.e from t u where u.id = t.id - 1) as v from t order by id;
select id, (select t.e from t u where u.id < t.id limit 1) as v from t order by id;

-- The label is compared after the lift, not the ordinal.
select id from t where (select t.e from t u where u.id = t.id) = '9' order by id;

-- Ordinal 0, the empty label a non-strict insert stores for an unknown value.
set @issue_35440_saved_sql_mode = @@session.sql_mode;
set session sql_mode = '';
create table z(id int primary key, e enum('1','9'));
insert into z values(1,'x');
set session sql_mode = @issue_35440_saved_sql_mode;
select id, e, e + 0 from z;
select id, (select z.e where false) as v, (select z.e from z u where u.id = z.id) as w from z;

-- Forms that already worked keep their results.
select id, (select t.e) as v from t order by id;
select id from t where exists(select 1 from t u where u.e = t.e and u.id <> t.id) order by id;
select id from t where t.e in (select u.e from t u where u.id = t.id) order by id;

drop database issue_35440_enum_label;
