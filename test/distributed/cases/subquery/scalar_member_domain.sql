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
-- SET label '1' has bitmap 2. A text comparison must not delete id 2.
begin;
delete from picked where (cast(id as char),7)=(select distinct s,7 from members where id=1);
select id from picked order by id;
rollback;
select id from picked where (2,cast(id as char)) in (select distinct s,s from members where id=1);
select id from picked where (cast(id as char),7)=(select s,7 from members order by id limit 1);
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
-- The same materialized SET must compare as label '1' and bitmap 2.
select id from ambiguous where (cast(id as char),2)=(select distinct s,s from ambiguous where id=2 limit 1);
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

-- A constant-true filter keeps the implicit row. A parameter can still
-- discard it, so its scalar result must be evaluated at execution time.
create table scalar_outer(id int primary key, e enum('20','10'), mark int);
insert into scalar_outer values (1,1,0),(20,1,0);
begin;
update scalar_outer set mark=1 where id=(select e where 1=1);
select id from scalar_outer where mark=1;
delete from scalar_outer where id=(select e where 2>1);
select id from scalar_outer;
rollback;
select id, (select e where 2=3) as no_row, (select e order by 1 limit 1 offset 0)+0 as single_num
from scalar_outer order by id;
prepare filtered from 'select id,(select e where ?)+0 as n from scalar_outer order by id';
set @f=1;
execute filtered using @f;
set @f=0;
execute filtered using @f;
deallocate prepare filtered;

-- These adjacent primary keys round to the same DOUBLE. Check both
-- operand orders, including the case where the target no longer exists.
create table exact_src(id int primary key, e enum('9007199254740993','x','1.5','18446744073709551615','9007199254740993.125'), s set('9007199254740993','x'));
insert into exact_src values (1,1,1),(2,2,2),(3,3,3),(4,4,0),(5,5,null);
create table exact_dst(id bigint primary key, mark int);
insert into exact_dst values (9007199254740992,0),(9007199254740993,0);
prepare change_one from 'update exact_dst set mark=1 where id=(select e from exact_src where id=?)';
set @f=1;
begin;
execute change_one using @f;
select id,mark from exact_dst order by id;
delete from exact_dst where (select distinct s from exact_src where id=1)=id;
update exact_dst set mark=2 where id=(select e from exact_src where id=1);
select id,mark from exact_dst order by id;
rollback;
deallocate prepare change_one;
-- Identical endpoints must match the same single key as equality.
select id from exact_dst where id between (select e from exact_src where id=1) and (select e from exact_src where id=1);
create table precise(u bigint unsigned primary key, d decimal(38,3) unique key);
insert into precise values (18446744073709551614,9007199254740993.124),(18446744073709551615,9007199254740993.125);
select u from precise where u=(select e from exact_src where id=4);
select d from precise where d>=(select e from exact_src where id=5);
select 0=(select e from exact_src where id=2) as nonnumeric, 1=(select e from exact_src where id=3) as fractional,
9007199254740993=(select s from exact_src where id=3) as prefix_match, null <=> (select s from exact_src where id=5) as both_null;

-- A SET empty member and an empty set have identical labels. Direct
-- membership uses the bitmap. A materialized row is read back by name.
create table empty_member(id int primary key, s set('','x'));
insert into empty_member values (1,1);
insert into dml_check select 3,s from (select distinct s from empty_member) t;
insert into dml_check select 4,s from (select s from empty_member group by s) t;
insert into empty_member values (2,0);
insert into dml_check select 5,s from (select distinct s from empty_member) t;
insert into dml_check select 6,s from (select s from empty_member group by s) t;
select e_n,s_n from dml_check where e_n>=3 order by e_n,s_n;
select id, (select s where 1=1)+0 as member_num from empty_member group by id,s order by id;
select id from picked where id in (select distinct s from empty_member) order by id;
select id from picked where id=any (select s from empty_member group by s) order by id;
select id from picked where id in (select s from empty_member group by s having count(*)>0) order by id;
select id from picked where id in (select s from (select distinct s from empty_member) d) order by id;
select s+0 as materialized_num, cast(s as unsigned) as bitmap from (select s from empty_member order by id limit 1) d;
-- A limited table is materialized, while the input of an ordered write
-- still needs the original bitmap to identify its secondary-index row.
select s+0 as raw_num, cast(s as unsigned) as bitmap from (select s from empty_member where id=1) d;
with d as (select s from empty_member order by id limit 1) select s+0 as cte_num from d;
alter table empty_member add index bitmap_key(s,id);
begin;
delete from empty_member where id in (1,2) order by id limit 1;
select row_count();
select id,s+0 as remaining_num from empty_member order by id;
rollback;
truncate table empty_member;
insert into empty_member values (1,0),(2,1);
select s+0 as materialized_num, cast(s as unsigned) as bitmap from (select distinct s from empty_member) d;
insert into ambiguous values (3,3,4),(4,3,0);
select s,count(*) as n from ambiguous group by s order by s;
drop database scalar_member_domain;
