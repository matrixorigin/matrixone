drop database if exists issue_34731_decimal_loopjoin;
create database issue_34731_decimal_loopjoin;
use issue_34731_decimal_loopjoin;
create table a (id int primary key, decv decimal(10,2));
create table b (id int primary key, decv decimal(10,2), v int);
insert into a values (1,10.00),(2,20.00),(3,30.00);
insert into b values (1,10.00,10),(2,11.00,20),(3,20.00,30),(4,21.00,40),(5,30.00,15),(6,31.00,25);

-- Correlated non-equi LoopJoin and same-session result reuse.
select a.id, (select sum(b.v) from b where b.decv >= a.decv - 1.25 and b.decv <= a.decv + 2.50) as s from a order by a.id;
select a.id, (select sum(b.v) from b where b.decv >= a.decv - 1.25 and b.decv <= a.decv + 2.50) as s from a order by a.id;

-- Independent literal controls and all direct join pairs.
select sum(v) as s_30 from b where decv >= 8.75 and decv <= 12.50;
select sum(v) as s_70 from b where decv >= 18.75 and decv <= 22.50;
select sum(v) as s_40 from b where decv >= 28.75 and decv <= 32.50;
select a.id as a_id, b.id as b_id from a join b on b.decv >= a.decv - 1.25 and b.decv <= a.decv + 2.50 order by a.id, b.id;
select count(*) as pairs from a join b on b.decv >= a.decv - 1.25 and b.decv <= a.decv + 2.50;

-- Build-side selection: b.id=1 is filtered out, so later rows must be valid.
select a.id, (select sum(b.v) from b where b.v > 10 and b.decv >= a.decv - 1.25 and b.decv <= a.decv + 2.50) as s from a order by a.id;

-- Same- and mixed-scale add/subtract controls.
select id, decv + 1.25 as plus_same, decv - 1.25 as minus_same from a order by id;
select id, decv + cast(1.2 as decimal(10,1)) as plus_mixed, decv - cast(1.2 as decimal(10,1)) as minus_mixed from a order by id;

-- NULL, empty, and single-row outer inputs.
insert into a values (4,null);
select a.id, (select sum(b.v) from b where b.decv >= a.decv - 1.25 and b.decv <= a.decv + 2.50) as s from a where id = 4;
create table a_single (id int primary key, decv decimal(10,2));
insert into a_single values (1,10.00);
select a_single.id, (select sum(b.v) from b where b.decv >= a_single.decv - 1.25 and b.decv <= a_single.decv + 2.50) as s from a_single;
create table a_empty (id int primary key, decv decimal(10,2));
select a_empty.id, (select sum(b.v) from b where b.decv >= a_empty.decv - 1.25 and b.decv <= a_empty.decv + 2.50) as s from a_empty;
select count(*) as empty_pairs from a_empty join b on b.decv >= a_empty.decv - 1.25 and b.decv <= a_empty.decv + 2.50;

-- Source data remains unchanged after the expression evaluations.
select id, decv from a order by id;
select id, decv, v from b order by id;
drop database issue_34731_decimal_loopjoin;
