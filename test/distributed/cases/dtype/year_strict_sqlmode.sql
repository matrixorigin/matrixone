-- @suite
-- @case
-- @desc: YEAR assignment honors strict SQL mode
-- @label:bvt

drop database if exists year_strict_sqlmode;
create database year_strict_sqlmode;
use year_strict_sqlmode;
set @old_sql_mode = @@session.sql_mode;

create table t (id int primary key, y year);

-- Strict assignments reject invalid four-digit YEAR values even when the
-- destination column is nullable.
set session sql_mode = 'STRICT_TRANS_TABLES';
insert into t values (1, 1901), (2, 1900), (3, 2155), (4, 2156);
insert into t values (2, '2156');
select count(*) from t;

-- Non-strict assignments adjust invalid YEAR values to 0000, not SQL NULL.
set session sql_mode = '';
insert into t values (3, 1900), (4, '2156');
select id, y + 0, y is null from t order by id;

-- IGNORE applies the same 0000 adjustment under strict mode.
truncate table t;
set session sql_mode = 'STRICT_TRANS_TABLES';
insert ignore into t values (5, 1900), (6, '2156');
select id, y + 0, y is null from t order by id;

-- Narrow integer destinations reject out-of-range YEAR values atomically.
truncate table t;
insert into t values (1, '2024'), (2, '0000'), (3, null);
create table dst_tiny (id int primary key, y tinyint);
insert into dst_tiny select * from t;
select count(*) from dst_tiny;
insert into dst_tiny select * from t where id > 1;
select id, y, y is null from dst_tiny order by id;

create table dst_tinyu (id int primary key, y tinyint unsigned);
insert into dst_tinyu select * from t;
select count(*) from dst_tinyu;
insert into dst_tinyu select * from t where id > 1;
select id, y, y is null from dst_tinyu order by id;

create table dst_small (id int primary key, y smallint);
insert into dst_small select * from t;
select id, y, y is null from dst_small order by id;

-- Ordinary integer assignment keeps its existing error and success behavior.
create table int_control (id int primary key, y tinyint);
insert into int_control values (1, 2024);
select count(*) from int_control;
insert into int_control values (1, 127);
select * from int_control;

-- COPY ALTER and UPDATE reject the conversion without partial changes.
create table copy_alter (id int primary key, y year);
insert into copy_alter select * from t;
alter table copy_alter algorithm=copy, modify column y tinyint;
select data_type from information_schema.columns
where table_schema = 'year_strict_sqlmode' and table_name = 'copy_alter' and column_name = 'y';
select id, y + 0, y is null from copy_alter order by id;

create table update_dst (id int primary key, y tinyint);
insert into update_dst values (1, 7), (2, 8), (3, 9);
update update_dst join t on update_dst.id = t.id set update_dst.y = t.y;
select * from update_dst order by id;

-- IGNORE and non-strict assignment use the established clamp and warning.
truncate table dst_tiny;
insert ignore into dst_tiny select * from t;
show warnings;
select id, y, y is null from dst_tiny order by id;
truncate table dst_tinyu;
insert ignore into dst_tinyu select * from t;
show warnings;
select id, y, y is null from dst_tinyu order by id;
set session sql_mode = '';
truncate table dst_tiny;
insert into dst_tiny select * from t;
show warnings;
select id, y, y is null from dst_tiny order by id;

set session sql_mode = @old_sql_mode;
drop database year_strict_sqlmode;
select count(*) from information_schema.schemata where schema_name = 'year_strict_sqlmode';
