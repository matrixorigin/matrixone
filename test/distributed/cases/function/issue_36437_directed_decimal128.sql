-- Exact output and bound metadata on both sides of the old Decimal128 guard.
select floor(cast('1.25' as decimal(38,30)),-9) as floor_zero, ceil(cast('-1.25' as decimal(38,30)),-9) as ceil_zero;
select floor(cast('1.25' as decimal(39,30)),-9) as floor_zero, ceil(cast('-1.25' as decimal(39,30)),-9) as ceil_zero;
select floor(cast('-1.25' as decimal(38,30)),-9) as floor_quantum, ceiling(cast('1.25' as decimal(38,30)),-9) as ceil_quantum;
select floor(cast('-0.01' as decimal(38,38))) as floor_unit, ceil(cast('0.01' as decimal(38,38))) as ceil_unit;
select floor(cast('-1.25' as decimal(38,30)),-37) as last_floor, ceil(cast('1.25' as decimal(38,30)),-37) as last_ceil;
select ceil(cast('1.25' as decimal(38,30)),-38) as ceil_overflow;
select floor(cast(null as decimal(38,30)),-38) as floor_null;
drop table if exists t_issue_36437;
create table t_issue_36437 (id int primary key, v decimal(38,30), d bigint);
insert into t_issue_36437 values (1,1.25,-39),(2,null,0),(3,-1.25,0),(4,0,0);
select floor(v,-9) as f, ceil(v,-9) as c from t_issue_36437 order by id;
select cast(case when id = 3 then 0 else floor(v,-38) end as char) as selected_floor from t_issue_36437 order by id;
select floor(v,-38) as floor_overflow from t_issue_36437;
select floor(v,d) as varying_digits from t_issue_36437;
select ceil(v,null) as null_digits from t_issue_36437;
drop table t_issue_36437;
