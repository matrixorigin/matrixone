-- @suite
-- @case
-- @desc: Group by an integer key below a lookup, then combine equal and NULL labels
-- @label:bvt

-- The unmatched fact keys keep the fixture small. The cross join has a
-- large estimate but repeats only the six matches. One copy supplies x.
drop database if exists group_key_label;
create database group_key_label;
use group_key_label;
create table d (id int primary key, label char(25), padded char(10), ci varchar(25) collate utf8mb4_general_ci);
create table f (fk int, x decimal(38,4), big_x decimal(38,4));
create table t (n int);
insert into d values (7,'same','A','Blue'),(9,'same','A ','blue'),(10,null,'B',null),(11,null,'B',null),(12,'empty','C','red');
insert into f values (7,2,9000000000000000000000000000000000),(7,null,9000000000000000000000000000000000),(9,5,null),(10,1,null),(11,3,null),(12,null,null),(null,77,null),(99,999,null);
insert into f select 99, null, null from generate_series(1,32768) g;
insert into t select result from generate_series(1,2048) g;
select mo_ctl('dn','flush','group_key_label.d');
select mo_ctl('dn','flush','group_key_label.f');
select mo_ctl('dn','flush','group_key_label.t');
-- @wait_expect(1, 30)
select table_cnt from table_stats('group_key_label.f') g;
-- @wait_expect(1, 30)
select table_cnt from table_stats('group_key_label.t') g;
set optimizer_hints='joinOrdering=1';

-- A grouping on d.id under the grouping on d.label must survive planning.
-- @regex("Group Key: d.id", true)
-- @regex("Group Key: d.label", true)
explain select d.label, sum(case when t.n=1 then f.x end) s, min(f.x) lo, max(f.x) hi from f join d on f.fk=d.id cross join t group by d.label order by d.label;

select d.label, sum(case when t.n=1 then f.x end) s, min(f.x) lo, max(f.x) hi from f join d on f.fk=d.id cross join t group by d.label order by d.label;
select d.label, sum(case when t.n=1 then f.x end) s from f join d on f.fk=d.id cross join t group by d.label having s>6 order by s desc limit 1;
select d.padded, sum(case when t.n=1 then f.x end) s from f join d on f.fk=d.id cross join t group by d.padded order by d.padded limit 2;
-- A collated VARCHAR retains the original grouping plan. Compare both spellings with the hint below.
select lower(d.ci), sum(case when t.n=1 then f.x end) s from f join d on f.fk=d.id cross join t group by d.ci order by s desc;
select d.label, sum(case when t.n=1 then f.big_x end) s from f join d on f.fk=d.id cross join t group by d.label order by d.label;
select d.label, sum(f.x) s from f join d on f.fk=d.id+1000 cross join t group by d.label order by s;
select d.label, d.padded, sum(f.x) s, max(f.fk) m from f join d on f.fk=d.id cross join t group by d.label,d.padded order by 1,2;
select d.label from f join d on f.fk=d.id cross join t group by d.label having sum(f.x)>0 order by sum(f.x) desc limit 1;

-- Only the combination of 2 and 5 passes the first threshold.
prepare s from 'select d.label, sum(case when t.n=1 then f.x end) s from f join d on f.fk=d.id cross join t group by d.label having s>? order by s desc limit 1';
set @p=6;
execute s using @p;
update d set label='moved' where id=9;
set @p=4;
execute s using @p;
deallocate prepare s;
update d set label='same' where id=9;

set optimizer_hints='joinOrdering=1,lateGroupFetch=1';
-- @regex("Group Key: d.id", false)
explain select d.label, sum(case when t.n=1 then f.x end) s, min(f.x) lo, max(f.x) hi from f join d on f.fk=d.id cross join t group by d.label order by d.label;

select d.label, sum(case when t.n=1 then f.x end) s, min(f.x) lo, max(f.x) hi from f join d on f.fk=d.id cross join t group by d.label order by d.label;
select d.label, sum(case when t.n=1 then f.x end) s from f join d on f.fk=d.id cross join t group by d.label having s>6 order by s desc limit 1;
select d.padded, sum(case when t.n=1 then f.x end) s from f join d on f.fk=d.id cross join t group by d.padded order by d.padded limit 2;
select lower(d.ci), sum(case when t.n=1 then f.x end) s from f join d on f.fk=d.id cross join t group by d.ci order by s desc;
select d.label, sum(case when t.n=1 then f.big_x end) s from f join d on f.fk=d.id cross join t group by d.label order by d.label;
select d.label, sum(f.x) s from f join d on f.fk=d.id+1000 cross join t group by d.label order by s;
select d.label, d.padded, sum(f.x) s, max(f.fk) m from f join d on f.fk=d.id cross join t group by d.label,d.padded order by 1,2;
select d.label from f join d on f.fk=d.id cross join t group by d.label having sum(f.x)>0 order by sum(f.x) desc limit 1;

-- Only the combination of 2 and 5 passes the first threshold.
prepare s from 'select d.label, sum(case when t.n=1 then f.x end) s from f join d on f.fk=d.id cross join t group by d.label having s>? order by s desc limit 1';
set @p=6;
execute s using @p;
update d set label='moved' where id=9;
set @p=4;
execute s using @p;
deallocate prepare s;
update d set label='same' where id=9;
set optimizer_hints='';
drop database group_key_label;
