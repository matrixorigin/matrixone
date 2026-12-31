values row(1,1), row(2,2), row(3,3);
values row(1,1), row(2,2), row(3,3) order by column_0 desc;
select * from (values row(1,1), row(2,2), row(3,3)) a;
select * from (values row(1,1), row(2,2), row(3,3)) a(a, b);
select * from (values row(1,"1",1.0), row(abs(-2),"2",2.0)) a;
select column_1 from (values row(0, 1, cast('[3, 4, 5]' as vecf32(3)))) as v;
select column_2 from (values row(0, 1, cast('[3, 4, 5]' as vecf32(3)))) as v;

-- Both directions share one column type across prepared executions.
prepare values_mixed from 'values row(?,9),row(9,?)';
set @v_first=42, @v_last=-1;
execute values_mixed using @v_first, @v_last;
set @v_first=null, @v_last=1;
execute values_mixed using @v_first, @v_last;
deallocate prepare values_mixed;
values row(1.2, 1), row(2.34, null);
values row('x', cast('longer' as binary(6))), row(null, null), row(cast('2024-02-03' as date), 'x');
values row(cast('2024-02-03' as date), 'x'), row(null, null), row('x', cast('longer' as binary(6)));
values row(cast(2.375 as double), cast(1234.5 as double(5,1)), cast(1.125 as decimal(5,3))), row(cast(1.5 as double(5,1)), cast(1.25 as double(5,2)), cast(1234.5 as double(5,1)));
values row(cast(1.5 as double(5,1)), cast(1.25 as double(5,2)), cast(1234.5 as double(5,1))), row(cast(2.375 as double), cast(1234.5 as double(5,1)), cast(1.125 as decimal(5,3)));
select count(*) as negative_count from (values row(cast('-0.000000000000000001' as decimal(19,18))), row(cast(1.5 as double(5,1)))) as v(x) where x < 0;
select count(*) as negative_count from (values row(-cast(1e-18 as float(20,18))), row(cast(1.5 as double(5,1)))) as v(x) where x < 0;
