-- @suite
-- @case
-- @desc: BIT discards fractional digits before its width check and preserves the source sign
-- @label:bvt

drop database if exists decimal_bit;
create database decimal_bit;
use decimal_bit;
create table src(id int primary key, a decimal(18,3), b decimal(38,18), c decimal(65,30));
insert into src values (1,0.999,0.999,0.999),(2,1.999,1.999,1.999),(3,255.999,255.999,255.999),(4,null,null,null);
create table dst(id int primary key, x bit(8), y bit(8), z bit(8));
insert into dst select id,a,b,c from src;
select id,cast(x as unsigned) as x,cast(y as unsigned) as y,cast(z as unsigned) as z from dst order by id;
-- BIT truncates while the signed integer cast still rounds.
select id,cast(cast(a as bit(1)) as unsigned) as bit_value,cast(b as signed) as rounded from src where id<3 order by id;
insert into src values (5,-0.001,-0.001,-0.001),(6,256.001,256.001,256.001);
select cast(c as bit(8)) from src where id=5;
select cast(b as bit(8)) from src where id=6;
-- The first row is valid and must not survive the error in the second.
insert into dst select id+10,a,b,c from src where id in (1,5) order by id;
select count(*) as n from dst;
begin;
insert ignore into dst select id,a,b,c from src where id>4;
select id,cast(x as unsigned) as x,cast(y as unsigned) as y,cast(z as unsigned) as z from dst where id>4 order by id;
rollback;
select count(*) as n from dst;
create table wide(id int primary key, b decimal(38,18), c decimal(65,30));
insert into wide values (1,18446744073709551615.99,18446744073709551615.99),(2,18446744073709551616.01,18446744073709551616.01);
select cast(cast(b as bit(64)) as unsigned) as y,cast(cast(c as bit(64)) as unsigned) as z from wide where id=1;
select cast(c as bit(64)) from wide where id=2;
drop database decimal_bit;
