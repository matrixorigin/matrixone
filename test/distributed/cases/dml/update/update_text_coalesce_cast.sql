-- @label:bvt
drop database if exists update_text_coalesce_cast;
create database update_text_coalesce_cast;
use update_text_coalesce_cast;

create table t1(id int primary key, txt text, vc varchar(255));
insert into t1 values(1, repeat('a', 260), null);

prepare s1 from 'update t1 set txt = concat(coalesce(txt, ''''), ?) where id = ?';
set @suffix = 'b';
set @id = 1;
execute s1 using @suffix, @id;
select length(txt) from t1;

update t1 set txt = null where id = 1;
execute s1 using @suffix, @id;
select txt from t1;

update t1 set txt = repeat('c', 260) where id = 1;
update t1 set txt = case when id = 1 then concat(txt, 'd') else '' end where id = 1;
select length(txt) from t1;

update t1 set txt = repeat('e', 260) where id = 1;
update t1 set txt = if(id = 1, concat(txt, 'f'), '') where id = 1;
select length(txt) from t1;

update t1 set txt = repeat('g', 260), vc = null where id = 1;
update t1 set txt = concat(coalesce(vc, txt, ''), 'h') where id = 1;
select length(txt) from t1;

update t1 set txt = repeat('i', 260) where id = 1;
select length(cast(txt as varchar(255))) from t1;

update t1 set txt = repeat('j', 260), vc = null where id = 1;
insert into t1(id, vc) select 2, txt from t1 where id = 1;

update t1 set txt = repeat('k', 260), vc = null where id = 1;
insert into t1 values(1, 'x', '') on duplicate key update vc = txt;

update t1 set txt = repeat('c', 260) where id = 1;
update t1 set vc = txt where id = 1;

-- multi-row mixed length in one UPDATE: an over-width TEXT row and a short row;
-- the COALESCE/CONCAT result must stay TEXT for every row (no narrowing).
drop table if exists t_multi;
create table t_multi(id int primary key, txt text);
insert into t_multi values(1, repeat('a', 260)), (2, 'short');
update t_multi set txt = concat(coalesce(txt, ''), 'x');
select length(txt) from t_multi order by id;
drop table t_multi;

-- A generated CHAR/VARCHAR column fed by a TEXT expression is materialized as a
-- real column write: an over-width generated value is rejected on INSERT, UPDATE
-- and REPLACE, while a value that fits is stored.
drop table if exists t_gen;
create table t_gen(id int primary key, t text, g varchar(1) generated always as (coalesce(t, '')) stored);
insert into t_gen(id, t) values (1, 'x');
select length(g) from t_gen order by id;
insert into t_gen(id, t) values (2, 'ab');
-- The generated cast can see a constant or a materialized TEXT value.
-- @regex("^Data truncation: Can't cast ('cd' to VARCHAR type|column from TEXT type to VARCHAR type because of one or more values in that column)[.] Src length 2 is larger than Dest length 1$",true)
update t_gen set t = 'cd' where id = 1;
replace into t_gen(id, t) values (1, 'ef');
select id, t, g from t_gen order by id;
drop table t_gen;

-- A non-NULL TEXT fallback must not be parsed as a date in a write predicate.
create table t_fallback (id int primary key, d date, m text);
insert into t_fallback values (1, null, 'N/A'), (2, '2024-02-29', 'x'), (3, null, null);
select id, coalesce(d, m) as v, ifnull(d, m) as v2 from t_fallback order by id;
select id from t_fallback where d is null and m is null order by id;
begin;
delete from t_fallback where coalesce(d, m) is null;
commit;
select id from t_fallback order by id;
drop table t_fallback;

drop table t1;
drop database update_text_coalesce_cast;
