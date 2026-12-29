drop database if exists extrema_36541;
create database extrema_36541;
create table extrema_36541.t(id int primary key, d double, dt datetime(6), tm time(3));
insert into extrema_36541.t values (1, 1.00000001, '2024-01-01 12:00:00.000001', '12:00:00.123');
select mo_ctl('dn', 'flush', 'extrema_36541.t');
insert into extrema_36541.t values (2, 1.00000002, '2024-01-01 12:00:00.000002', '12:00:00.124');
select mo_ctl('dn', 'flush', 'extrema_36541.t');
-- The extrema from distinct objects must retain the declared precision.
-- Casting them back to the column types must include both endpoint rows.
select mo_table_col_min('extrema_36541', 't', 'd') as lo, mo_table_col_max('extrema_36541', 't', 'd') as hi;
select count(*) as covered from extrema_36541.t where d between cast(mo_table_col_min('extrema_36541', 't', 'd') as double) and cast(mo_table_col_max('extrema_36541', 't', 'd') as double);
select mo_table_col_min('extrema_36541', 't', 'dt') as lo, mo_table_col_max('extrema_36541', 't', 'dt') as hi;
select count(*) as covered from extrema_36541.t where dt between cast(mo_table_col_min('extrema_36541', 't', 'dt') as datetime(6)) and cast(mo_table_col_max('extrema_36541', 't', 'dt') as datetime(6));
select mo_table_col_min('extrema_36541', 't', 'tm') as lo, mo_table_col_max('extrema_36541', 't', 'tm') as hi;
select count(*) as covered from extrema_36541.t where tm between cast(mo_table_col_min('extrema_36541', 't', 'tm') as time(3)) and cast(mo_table_col_max('extrema_36541', 't', 'tm') as time(3));
drop database extrema_36541;
