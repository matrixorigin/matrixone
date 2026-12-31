-- FLOAT and DOUBLE columns retain their stored values in both operand orders.
drop database if exists mixed_float_division;
create database mixed_float_division;
use mixed_float_division;
create table t (id int primary key, f float, d double, bt bit(64));
insert into t values (1,1.5,3,5), (2,-7.5,2,0), (3,7,0.07,7), (4,0.07,7,7), (5,1,0.09090909090909091,null), (6,16777216,16777217,18446744073709551615), (7,0,2,1), (8,2,0,1), (9,null,2,5), (10,2,null,5);
-- BIT uses its unsigned value in DOUBLE division, including the high bit on row 6.
select id, f / bt, bt / f, d / bt, bt / d from t where id <= 7 order by id;
select id, f / d, d / f from t where id in (1,2,6,7,8,9,10) order by id;
-- Binary truncation would return 99 on row 3 and 11 on row 5. Row 4 stores 0.07 as FLOAT.
select id, f div d, d div f from t order by id;
select id from t where f div d = 100 order by id;
select f div 2.5e0, 2.5e0 div f from t where id = 2;
select cast(7 as float) div cast(0.07 as double), cast(7 as double) div cast(0.07 as float);
prepare p from 'select id, f div ?, ? div f from t where id in (3,4) order by id';
set @d = 0.07e0;
set @n = 7e0;
execute p using @d, @n;
set @d = 2e0;
execute p using @d, @n;
deallocate prepare p;
drop database mixed_float_division;
