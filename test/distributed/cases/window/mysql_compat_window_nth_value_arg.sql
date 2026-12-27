-- @suite

-- @case
-- @desc: MySQL compatibility for NTH_VALUE offset argument validation
-- @label:bvt

drop database if exists mysql_compat_window_nth_value_arg;
create database mysql_compat_window_nth_value_arg;
use mysql_compat_window_nth_value_arg;

create table t (id int primary key, grp varchar(8), txt text);
insert into t values
  (1,'A','alpha'),(2,'A','beta'),(3,'A','gamma'),
  (4,'B','delta'),(5,'B','epsilon');

-- MySQL rejects a row-dependent NTH_VALUE offset.
select nth_value(txt, id - 1) over (
  partition by grp order by id
  rows between unbounded preceding and unbounded following
) nth_txt
from t;

-- MySQL requires the NTH_VALUE offset to be positive.
select nth_value(txt, 0) over (
  partition by grp order by id
  rows between unbounded preceding and unbounded following
) nth_txt
from t;

-- Constant expressions remain valid after binding-time validation.
select id, nth_value(id, 1 + 1) over (
  partition by grp order by id
  rows between unbounded preceding and unbounded following
) nth_id
from t order by grp, id;

-- Warning-free diagnostic-capable constants still fold for literal consumers.
select id, nth_value(id, bit_count('3 ')) over (partition by grp order by id rows between unbounded preceding and unbounded following) nth_id from t order by grp, id;
show count(*) warnings;
select nth_value(1, bit_count('3 ')) over (order by 1) is null as missing_second;
-- Warningful constants retain their runtime evaluation and cannot become an offset literal.
select nth_value(id, bit_count('3x')) over (order by id) from t;
select bit_count('3x') as bits;
show count(*) warnings;

-- Positive integer user variables are dynamic but valid offsets (#32505).
set @nth_offset = 2;
select id, nth_value(id, @nth_offset) over (
  partition by grp order by id
  rows between unbounded preceding and unbounded following
) nth_id from t order by grp, id;
set @nth_offset = 1;
select id, nth_value(id, @nth_offset) over (
  partition by grp order by id
  rows between unbounded preceding and unbounded following
) nth_id from t order by grp, id;
set @nth_offset = 0;
select id, nth_value(id, @nth_offset) over (order by id) from t;
set @nth_offset = -1;
select id, nth_value(id, @nth_offset) over (order by id) from t;
set @nth_offset = 2.5;
select id, nth_value(id, @nth_offset) over (order by id) from t;
set @nth_offset = '2';
select id, nth_value(id, @nth_offset) over (order by id) from t;
set @nth_offset = 2;
select id, nth_value(id, @nth_offset) over (
  partition by grp order by id
  rows between unbounded preceding and unbounded following
) nth_id from t order by grp, id;

-- A positional parameter marker is valid and is evaluated as an integer.
prepare nth_param from 'select id, nth_value(id, ?) over (
  partition by grp order by id
  rows between unbounded preceding and unbounded following
) nth_id from t order by grp, id';
set @nth_offset = 2;
execute nth_param using @nth_offset;
set @nth_offset = 0;
execute nth_param using @nth_offset;
set @nth_offset = -1;
execute nth_param using @nth_offset;
set @nth_offset = null;
execute nth_param using @nth_offset;
set @nth_offset = 2.5;
execute nth_param using @nth_offset;
set @nth_offset = '2';
execute nth_param using @nth_offset;
-- A failed execution must not invalidate the prepared statement.
set @nth_offset = 1;
execute nth_param using @nth_offset;
deallocate prepare nth_param;

-- Reuse both handles through type changes, NULL and retry.
set @nth_offset = '2';
set @pad = 0;
prepare nth_plain from 'select nth_value(id, @nth_offset) over (order by id rows between unbounded preceding and unbounded following) as nth_id from t limit 1';
prepare nth_marked from 'select nth_value(id, @nth_offset) over (order by id rows between unbounded preceding and unbounded following) as nth_id from t where id > ? limit 1';
set @nth_offset = 2;
execute nth_plain;
execute nth_marked using @pad;
set @nth_offset = '2';
execute nth_plain;
execute nth_marked using @pad;
set @nth_offset = null;
execute nth_plain;
execute nth_marked using @pad;
set @nth_offset = 1;
execute nth_plain;
execute nth_marked using @pad;
deallocate prepare nth_plain;
deallocate prepare nth_marked;

drop database mysql_compat_window_nth_value_arg;
