-- @suite
-- @setup
drop database if exists scalar_member_domain;
create database scalar_member_domain;
use scalar_member_domain;
create table members(id int primary key, e enum('20','10','ABC'), s set('3','1','Z'));
insert into members values (1,1,2),(2,2,1),(3,3,4),(4,null,null);
create table picked(id int primary key, mark int);
insert into picked values (1,0),(2,0),(20,0);

-- A scalar with a table returns the label. Numeric coercion reads '20' as 20,
-- and '1' as 1, even when a hidden key was added to implement DISTINCT.
select (select e from members where id=1) as label, (select distinct e from members where id=1) as distinct_label,
       (select e from members where id=1)+0 as enum_num, (select distinct e from members where id=1)+0 as distinct_num,
       (select s from members where id=1)+0 as set_num, (select s from members where id=1 group by s)+0 as grouped_num;
select (select e from members where id=1) + (select s from members where id=1) as label_sum,
       (select e from members where id=3)+0 as nonnumeric,
       (select distinct e from members where id=1) = '20' as text_match;
-- A singleton without a table can expose the original column. A filter
-- that may discard the row must still be evaluated by the scalar join.
select id, e+0 as direct_num, (select e)+0 as singleton_num,
       (select distinct s)+0 as singleton_set, (select e where id=2)+0 as conditional_num
from members group by id,e,s order by id;
select id, (select e from dual)+0 as implicit_num, (select e where true)+0 as true_num,
       (select s limit 1)+0 as limited_num, (select e from (select 1) t)+0 as derived_num
from members group by id,e,s order by id;
-- Quantified comparisons consume a relation and retain the column domain.
select id from picked where id in (select e from members where id=1);
select id from picked where id = any (select distinct e from members where id=1);
select id from picked where id = all (select distinct e from members where id=1);
select id from picked where id = (select distinct e from members where id=1);
select id from picked where id = (select cast(e as char) from members where id=1);
select if((select e from members where id=3),1,0) as truth_value, not (select distinct s from members where id=3) as negated;
select o.id, not (select (select b.e from members b where b.id=a.id) from members a where a.id=o.id) as negated,
       case when (select a.s from members a where a.id=o.id) then 1 else 0 end as truth_value
from members o order by o.id;
select not (select 0) as negated_zero, not exists (select 1 from members where id=99) as empty_result;
select id, if((select e),1,0) as et, not (select s) as sn from members group by id,e,s order by id;
create table saved(n int, v varchar(20));
insert into saved select (select s from members where id=1),(select distinct e from members where id=3);
select * from saved;
begin;
update picked set mark=1 where id=(select e from members where id=1);
select id from picked where mark=1;
delete from picked where id=(select e from members where id=1);
select * from picked order by id;
rollback;
begin;
update picked set mark=1 where id=(select distinct e from members where id=1);
delete from picked where id=(select distinct s from members where id=1);
select * from picked order by id;
rollback;
select * from picked order by id;

-- Both inner and outer column references pass through the scalar match marker.
select o.id, (select i.e from members i where i.id=o.id)+0 as inner_num,
       (select distinct o.e from members i where i.id=o.id) as outer_label,
       (select distinct o.s from members i where i.id=o.id)+0 as outer_num,
       (select o.e where false) as no_match from members o order by o.id;
select o.id, (select distinct o.s from picked i where i.id=o.id limit 1) as limited_label
from members o order by o.id;
select o.id, (select i.e from members i where i.id=o.id) as label,
(select distinct i.s from members i where i.id=o.id) as flags
from members o where o.id in (1,2) order by label,3;
select o.id, (select i.s from members i where i.id=o.id) as flags
from members o where o.id in (1,2) order by 2;
select (select e from members where id=99)+0 as missing, (select distinct s from members where id=4) as null_label;
select (select e from members where id<3)+0 as too_many;
-- Empty members make the mapping non-invertible. Hidden keys used by ORDER BY,
-- GROUP BY and DISTINCT must stay separate from each scalar's visible value.
create table ambiguous(id int primary key, e enum('20','10',''), s set('3','1',''));
insert into ambiguous values (1,1,1),(2,2,2);
select (select e from ambiguous order by id limit 1 offset 1)+0 as ordered_num,
       (select distinct s from ambiguous where id=1)+0 as distinct_set_num,
       (select s from ambiguous where id=1 group by s)+0 as grouped_set_num,
       (select cast(e as char) from ambiguous order by id limit 1)+0 as label_num;
select distinct (select i.e from ambiguous i where i.id=o.id) as e,
       (select i.s from ambiguous i where i.id=o.id) as s from members o order by e,s;
-- A relation still exposes its typed members to a numeric assignment.
create table dml_check(e_n int,s_n int);
insert into dml_check select e,s from (select e,s from ambiguous order by id limit 2) d;
insert into dml_check select e,s from (select distinct e,s from ambiguous) d;
select e_n,s_n from dml_check order by e_n,s_n;
begin;
insert into picked values (3,0);
update picked set mark=1 where id=(select e from ambiguous order by id limit 1);
select * from picked order by id;
delete from picked where id=(select s from ambiguous order by id limit 1);
select * from picked order by id;
rollback;
drop database scalar_member_domain;
