-- LOAD DATA width checks for CHAR/VARCHAR columns.
drop database if exists load_string_width;
create database load_string_width;
use load_string_width;

set @width_saved_sql_mode = @@session.sql_mode;
set session sql_mode = 'STRICT_TRANS_TABLES';

drop table if exists t_width;
create table t_width(c1 varchar(3), c2 char(3));

-- over-width value rejected (serial load)
load data infile '$resources/load_data/test_string_width_over.csv' into table t_width fields terminated by ',';
select count(*) from t_width;

-- over-width value rejected (parallel load)
load data infile '$resources/load_data/test_string_width_over.csv' into table t_width fields terminated by ',' parallel 'true';
select count(*) from t_width;

-- fitting values load successfully
load data infile '$resources/load_data/test_string_width_fit.csv' into table t_width fields terminated by ',';
select * from t_width;

drop table t_width;

-- Strict server LOAD rejects each zero-width type as the first column.
create table t_char_zero(c1 char(0), c2 char(3));
create table t_varchar_zero(c1 varchar(0), c2 char(3));
load data infile '$resources/load_data/test_string_width_fit.csv' into table t_char_zero fields terminated by ',';
select count(*) from t_char_zero;
load data infile '$resources/load_data/test_string_width_fit.csv' into table t_varchar_zero fields terminated by ',';
select count(*) from t_varchar_zero;
drop table t_char_zero, t_varchar_zero;

-- Non-strict server LOAD truncates both fields and warns once per field.
create table t_width_zero(c1 char(0), c2 varchar(0));
set session sql_mode = '';
load data infile '$resources/load_data/test_string_width_fit.csv' into table t_width_zero fields terminated by ',';
show warnings;
show count(*) warnings;
select hex(c1), char_length(c1), c1 is null, hex(c2), char_length(c2), c2 is null from t_width_zero;

-- LOCAL LOAD also truncates and warns in strict SQL mode.
truncate table t_width_zero;
set session sql_mode = 'STRICT_TRANS_TABLES';
load data local infile '$resources/load_data/test_string_width_fit.csv' into table t_width_zero fields terminated by ',';
show warnings;
show count(*) warnings;
select hex(c1), char_length(c1), c1 is null, hex(c2), char_length(c2), c2 is null from t_width_zero;

drop table t_width_zero;
set session sql_mode = @width_saved_sql_mode;
drop database load_string_width;
