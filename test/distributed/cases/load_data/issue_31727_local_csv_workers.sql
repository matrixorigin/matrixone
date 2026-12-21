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
-- Both transports consume a whole stream. Read the zstd header as data.
create table gzip_rows(a int, b int, c int, d int, tail_field varchar(8));
load data local infile '$resources/load_data/parallel_1.txt.gz'
into table gzip_rows fields terminated by '|' lines terminated by '\n';
load data infile '$resources/load_data/parallel_1.txt.gz'
into table gzip_rows fields terminated by '|' lines terminated by '\n' parallel 'true';
select count(*) as gzip_pairs from
(select a,b,c,d from gzip_rows group by a,b,c,d having count(*) = 2) as pairs;
create table zstd_rows(k varchar(8), v varchar(16));
-- A complete frame followed by a truncated second frame header fails the LOAD.
set @zstd_recovery_marker = 'original session';
load data infile '$resources/load_data/issue_31727/rows_zst_truncated_second_frame.csv.zst'
into table zstd_rows fields terminated by ',' lines terminated by '\n' parallel 'true';
select count(*) as rows_after_server_error from zstd_rows;
load data local infile '$resources/load_data/issue_31727/rows_zst_truncated_second_frame.csv.zst'
into table zstd_rows fields terminated by ',' lines terminated by '\n' parallel 'true';
-- @session:id=3&user=dump&password=111
select count(*) as rows_after_local_error from issue_31727_local_csv_workers.zstd_rows;
-- @session
select @zstd_recovery_marker as session_marker;
-- Retry with the complete first frame on the same connection.
load data local infile '$resources/load_data/zipzstd/rows_zst.csv.zst'
into table zstd_rows fields terminated by ',' lines terminated by '\n' parallel 'true';
load data infile '$resources/load_data/zipzstd/rows_zst.csv.zst'
into table zstd_rows fields terminated by ',' lines terminated by '\n';
select count(*) as zstd_pairs from
(select k,v from zstd_rows group by k,v having count(*) = 2) as pairs;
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
