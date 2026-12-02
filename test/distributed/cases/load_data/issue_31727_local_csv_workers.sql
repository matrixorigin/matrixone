-- Compare both ingress paths using the existing conversion fixture. Value
-- semantics are independently pinned by issue_25366; this checks the new path.
drop database if exists issue_31727_local_csv_workers;
create database issue_31727_local_csv_workers;
use issue_31727_local_csv_workers;
set @old_sql_mode = @@sql_mode;
set sql_mode = '';
set session local_csv_workers = 0;
create table serial_rows(id int, i int, d decimal(5,2), dt date, vc varchar(4), nullable_i int);
create table parallel_rows like serial_rows;
load data local infile '$resources/load_data/issue_25366_load_data_local_adjusted.csv'
into table serial_rows fields terminated by ',' lines terminated by '\n';
set session local_csv_workers = 4;
load data local infile '$resources/load_data/issue_25366_load_data_local_adjusted.csv'
into table parallel_rows fields terminated by ',' lines terminated by '\n';
select count(*) as serial_count from serial_rows;
select count(*) as parallel_count from parallel_rows;
select count(*) as matched_rows from serial_rows s join parallel_rows p
on s.id = p.id and s.i <=> p.i and s.d <=> p.d and s.dt <=> p.dt
and s.vc <=> p.vc and s.nullable_i <=> p.nullable_i;
-- A fresh session keeps the rollout default.
-- @session:id=2&user=dump&password=111
select @@session.local_csv_workers = 0 as default_serial;
-- @session
-- The new setting does not bypass max_dop or change the serial control.
set max_dop = 1;
truncate table parallel_rows;
load data local infile '$resources/load_data/issue_25366_load_data_local_adjusted.csv'
into table parallel_rows fields terminated by ',' lines terminated by '\n';
select count(*) as dop_one_count from parallel_rows;
set max_dop = 0;
set session local_csv_workers = 0;
set sql_mode = @old_sql_mode;
drop database issue_31727_local_csv_workers;
