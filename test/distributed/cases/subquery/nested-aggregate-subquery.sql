-- @case
-- @desc: aggregate functions over correlated scalar aggregate subqueries, issues #23073 and #23076
-- @label:bvt
drop table if exists nested_agg_outer;
drop table if exists nested_agg_inner;
create table nested_agg_outer (id int, grp int, name varchar(10));
create table nested_agg_inner (outer_id int);
insert into nested_agg_outer values (1, 1, 'c'), (2, 1, 'a'), (3, 2, 'b');
insert into nested_agg_inner values (1), (1), (2);

select o.grp, cast(avg((select count(*) from nested_agg_inner i where i.outer_id = o.id)) as decimal(10, 2)) as avg_matches from nested_agg_outer o group by o.grp order by o.grp;

select o.grp, group_concat(o.name order by o.name) as names, cast(avg((select count(*) from nested_agg_inner i where i.outer_id = o.id)) as decimal(10, 2)) as avg_matches from nested_agg_outer o group by o.grp order by o.grp;

with stats as (select o.grp, cast(sum((select count(*) from nested_agg_inner i where i.outer_id = o.id)) as decimal(10, 0)) as total_matches from nested_agg_outer o group by o.grp) select * from stats order by grp;

drop table nested_agg_inner;
drop table nested_agg_outer;

-- @case
-- @desc: issue #34401 grouped-key scalar correlations in aggregate inputs and group outputs
-- @label:bvt
drop database if exists nested_agg_grouped_key;
create database nested_agg_grouped_key;
use nested_agg_grouped_key;
create table o(k int);
create table s(k int, v int);
insert into o values (1),(1);
insert into s values (1,10),(1,20);
select o.k, sum((select max(s.v) from s where s.k=o.k)) as total from o group by o.k;
select d.k, sum(d.x) as total from (select o.k, (select max(s.v) from s where s.k=o.k) as x from o) d group by d.k;
drop table o;
truncate table s;
create table o(k int, g int);
insert into o values (1,0),(1,0),(1,1),(2,0),(null,0),(3,0);
insert into s values (1,10),(1,20),(null,99),(3,30);
select o.k, o.g, count(*) as occurrences, sum((select max(s.v) from s where s.k=o.k)) as total, (select min(s.v) from s where s.k=o.k) as per_group from o group by o.k,o.g having coalesce(max((select min(s.v) from s where s.k=o.k)),0)<=10 order by o.k,o.g;
drop database nested_agg_grouped_key;
