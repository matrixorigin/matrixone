-- @suite
-- @setup
drop database if exists scalar_member_domain;
create database scalar_member_domain;
use scalar_member_domain;
create table members(id int primary key, e enum('20','10','ABC'), s set('3','1','Z'));
insert into members values (1,1,2),(2,2,1),(3,3,4),(4,null,null);
create table picked(id int primary key, mark int);
insert into picked values (1,0),(2,0),(20,0);

-- The consumer chooses the representation. DISTINCT and grouping must not choose it.
select (select e from members where id=1) as label, (select distinct e from members where id=1) as distinct_label,
       (select e from members where id=1)+0 as ordinal_value, (select distinct e from members where id=1)+0 as distinct_ordinal,
       (select s from members where id=1)+0 as mask_value, (select s from members where id=1 group by s)+0 as grouped_mask;
select id from picked where id in (select e from members where id=1);
select id from picked where id = any (select distinct e from members where id=1);
select id from picked where id = (select cast(e as char) from members where id=1);
select if((select e from members where id=3),1,0) as truth_value, not (select distinct s from members where id=3) as negated;
select id, if((select e),1,0) as et, not (select s) as sn from members group by id,e,s order by id;
create table saved(n int, v varchar(20));
insert into saved select (select s from members where id=1),(select distinct e from members where id=3);
select * from saved;
begin;
update picked set mark=1 where id=(select e from members where id=1);
delete from picked where id=(select distinct s from members where id=1);
select * from picked order by id;
rollback;
select * from picked order by id;

-- Both inner and outer column references pass through the scalar match marker.
select o.id, (select i.e from members i where i.id=o.id)+0 as inner_num,
       (select distinct o.e from members i where i.id=o.id) as outer_label,
       (select distinct o.s from members i where i.id=o.id)+0 as outer_mask,
       (select o.e where false) as no_match from members o order by o.id;
select o.id, (select i.e from members i where i.id=o.id) as label,
(select distinct i.s from members i where i.id=o.id) as flags
from members o where o.id in (1,2) order by label,3;
select o.id, (select i.s from members i where i.id=o.id) as flags
from members o where o.id in (1,2) order by 2;
select (select e from members where id=99)+0 as missing, (select distinct s from members where id=4) as null_label;
select (select e from members where id<3)+0 as too_many;
-- Empty members make the display mapping non-invertible. ORDER BY, GROUP BY
-- and DISTINCT must carry the original value even for a non-empty label.
create table ambiguous(id int primary key, e enum('20','10',''), s set('3','1',''));
insert into ambiguous values (1,1,1),(2,2,2);
select (select e from ambiguous order by id limit 1 offset 1)+0 as pos,
       (select distinct s from ambiguous where id=1)+0 as mask_value,
       (select s from ambiguous where id=1 group by s)+0 as grouped_mask,
       (select cast(e as char) from ambiguous order by id limit 1)+0 as label_num;
begin;
update picked set mark=1 where id=(select e from ambiguous order by id limit 1);
select * from picked order by id;
delete from picked where id=(select s from ambiguous order by id limit 1);
select * from picked order by id;
rollback;
drop database scalar_member_domain;
