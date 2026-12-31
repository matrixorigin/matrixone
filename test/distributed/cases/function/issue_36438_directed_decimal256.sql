-- The two-argument forms preserve the input when the requested precision is large.
select floor(cast('1.25' as decimal(39,20)),2147483648) as floor39;
select ceil(cast('1.25' as decimal(39,20)),2147483648) as ceil39;
select floor(cast('1.25' as decimal(65,20)),2147483648) as floor65;
select ceil(cast('1.25' as decimal(65,20)),2147483648) as ceil65;
select floor(cast('1.25' as decimal(38,20)),2147483648) as floor128,
       ceil(cast('1.25' as decimal(38,20)),2147483648) as ceil128,
       floor(cast('1.25' as decimal(39,20)),40) as floor40,
       ceil(cast('1.25' as decimal(39,20)),40) as ceil40,
       ceiling(cast('1.25' as decimal(65,20)),2147483648) as ceiling65;

drop table if exists t_directed_d256;
create table t_directed_d256 (id int primary key, x decimal(39,20), y decimal(65,20), d bigint);
insert into t_directed_d256 values
    (1,1.00000000000000000001,1.00000000000000000001,1),
    (2,-1.00000000000000000001,-1.00000000000000000001,2),
    (3,0,0,1),
    (4,null,null,2);
select id, floor(x,2147483648) as floor39, ceil(y,2147483648) as ceil65,
       floor(y,9223372036854775807) as floor_max, ceil(x,9223372036854775807) as ceil_max
from t_directed_d256 order by id;
select id, cast(floor(x,2147483647) as char) as floor_original,
       cast(ceil(y,2147483647) as char) as ceil_original,
       cast(floor(x,19) as char) as floor_rounded, cast(ceil(y,19) as char) as ceil_rounded
from t_directed_d256 order by id;
select floor(x,d) as varying_digits from t_directed_d256;
select ceil(y,null) as null_digits from t_directed_d256;

-- An unquoted literal can carry 76 fractional digits.
select floor(0.0000000000000000000000000000000000000000000000000000000000000000000000000001,2147483648) as floor_large;
select ceil(0.0000000000000000000000000000000000000000000000000000000000000000000000000001,2147483648) as ceil_large;
select floor(0.0000000000000000000000000000000000000000000000000000000000000000000000000001,76) as floor_same, ceil(0.0000000000000000000000000000000000000000000000000000000000000000000000000001,76) as ceil_same;
select floor(0.0000000000000000000000000000000000000000000000000000000000000000000000000001,65) as floor_rounded, ceil(0.0000000000000000000000000000000000000000000000000000000000000000000000000001,65) as ceil_rounded;

-- The existing lower limit uses the source scale and the original precision.
select floor(cast('-1.25' as decimal(39,20)),-44) as last_floor,
       ceil(cast('1.25' as decimal(65,20)),-44) as last_ceil;
select floor(cast('-1.25' as decimal(39,20)),-45) as floor_limit;
select ceil(cast('1.25' as decimal(65,20)),-45) as ceil_limit;
select floor(cast('-1.25' as decimal(39,20)),-2147483649) as floor_below_int32;
select ceil(cast('1.25' as decimal(65,20)),-2147483649) as ceil_below_int32;
select floor(cast('-1.25' as decimal(39,20)),-9223372036854775808) as floor_min;
select ceil(cast('1.25' as decimal(65,20)),-9223372036854775808) as ceil_min;
select floor(cast('1.25' as decimal(39,20)),9223372036854775808) as digits_overflow;

-- Reuse the statement across identity, directed rounding, and identity again.
prepare p_directed_d256 from 'select floor(x, ?), ceil(y, ?) from t_directed_d256 order by id';
set @d256 = 2147483648;
execute p_directed_d256 using @d256, @d256;
set @d256 = 19;
execute p_directed_d256 using @d256, @d256;
set @d256 = 2147483648;
execute p_directed_d256 using @d256, @d256;
deallocate prepare p_directed_d256;
set @d256 = null;
drop table t_directed_d256;
