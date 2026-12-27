-- @suite
-- @case
-- @desc: original numeric domains for literal and prepared ROWS/RANGE bounds (#32475)
-- @label:bvt

drop database if exists window_numeric_frame_bound_domains;
create database window_numeric_frame_bound_domains;
use window_numeric_frame_bound_domains;
create table t(id int primary key, d decimal(6,2), f double, at datetime(6));
insert into t values
  (1,1.00,1.0,'2026-01-01 00:00:00'),
  (2,2.00,2.0,'2026-01-01 00:00:01'),
  (3,3.00,3.0,'2026-01-01 00:00:02'),
  (4,4.00,4.0,'2026-01-01 00:00:03'),
  (5,5.00,5.0,'2026-01-01 00:00:04');

-- Literal ROWS bounds retain their original NULL/non-integral domain.
select id,sum(id) over(order by id rows 3.14 preceding) from t order by id;
select id,sum(id) over(order by id rows between current row and 3.4 following) from t order by id;
select id,sum(id) over(order by id rows null preceding) from t order by id;
select id,sum(id) over(order by id rows between current row and null following) from t order by id;
select id,sum(id) over(order by id rows 0 preceding) from t order by id;
select id,sum(id) over(order by id rows 2 preceding) from t order by id;

-- Prepared ROWS start parameters reject fractions and NULL, then reuse the plan.
prepare rows_start from 'select id,sum(id) over(order by id rows ? preceding) from t order by id';
set @x=2.3;
execute rows_start using @x;
set @x=null;
execute rows_start using @x;
set @x=-1;
execute rows_start using @x;
set @x=0;
execute rows_start using @x;
set @x=2;
execute rows_start using @x;
set @x=2.3;
execute rows_start using @x;
set @x=2;
execute rows_start using @x;
deallocate prepare rows_start;

-- The end bound has the same domain and retry behavior.
prepare rows_end from 'select id,sum(id) over(order by id rows between current row and ? following) from t order by id';
set @x=3.4;
execute rows_end using @x;
set @x=null;
execute rows_end using @x;
set @x=-1;
execute rows_end using @x;
set @x=2;
execute rows_end using @x;
set @x=3.4;
execute rows_end using @x;
set @x=2;
execute rows_end using @x;
deallocate prepare rows_end;

-- Integer RANGE keys must validate negative fractions before integer coercion.
prepare range_int from 'select id,count(*) over(order by id range ? preceding) from t order by id';
set @x=-0.1;
execute range_int using @x;
set @x=-0.49;
execute range_int using @x;
set @x=null;
execute range_int using @x;
set @x=0;
execute range_int using @x;
set @x=1;
execute range_int using @x;
set @x=-0.1;
execute range_int using @x;
set @x=1;
execute range_int using @x;
deallocate prepare range_int;

-- DECIMAL and DOUBLE retain legal fractional RANGE offsets and negative rejection.
prepare range_decimal from 'select id,count(*) over(order by d range ? preceding) from t order by id';
set @x=0.5;
execute range_decimal using @x;
set @x=-0.1;
execute range_decimal using @x;
set @x=1;
execute range_decimal using @x;
deallocate prepare range_decimal;
prepare range_double from 'select id,count(*) over(order by f range ? preceding) from t order by id';
set @x=0.5;
execute range_double using @x;
set @x=-0.1;
execute range_double using @x;
set @x=1;
execute range_double using @x;
deallocate prepare range_double;

-- Existing INTERVAL normalization and parameter reuse remain unchanged.
prepare range_interval from 'select id,count(*) over(order by at range between interval ? second preceding and current row) from t order by id';
set @x=1.5;
execute range_interval using @x;
set @x=-1;
execute range_interval using @x;
set @x=null;
execute range_interval using @x;
set @x=1.5;
execute range_interval using @x;
deallocate prepare range_interval;

select id from t order by id;
select 1;
drop database window_numeric_frame_bound_domains;
