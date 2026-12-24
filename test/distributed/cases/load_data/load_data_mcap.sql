-- MCAP independent writer recordings: exact JSON and opaque-byte rows.
drop database if exists mcap_load_34576;
create database mcap_load_34576;
use mcap_load_34576;

create external table direct_speed(speed int,mcap_sequence int unsigned,mcap_log_time bigint unsigned,mcap_publish_time bigint unsigned,pose json,s varchar(10),nullable int,missing int) infile {'filepath'='$resources/load_data/mcap/direct.mcap','format'='mcap','topic'='/speed'};
-- @regex("CREATE EXTERNAL TABLE `direct_speed`",true)
-- @regex("'FILEPATH'='[^']*load_data/mcap/direct[.]mcap'",true)
-- @regex("'COMPRESSION'='none','FORMAT'='mcap','TOPIC'='/speed'",true)
show create table direct_speed;
select mcap_sequence,mcap_log_time,mcap_publish_time,speed,pose,hex(s) as s_hex,nullable,missing from direct_speed order by speed;
create external table speeds(speed int,mcap_sequence int unsigned,mcap_log_time bigint unsigned,mcap_publish_time bigint unsigned,pose json,s varchar(10),nullable int,missing int) infile {'filepath'='$resources/load_data/mcap/*.mcap','format'='mcap','topic'='/speed'};
select mcap_log_time,mcap_publish_time,mcap_sequence,speed,pose,hex(s) as s_hex,nullable,missing from speeds order by mcap_log_time,speed;
select speed,count(*) as rows_per_speed from speeds group by speed order by speed;
create external table camera(mcap_data varbinary(3)) infile {'filepath'='$resources/load_data/mcap/*.mcap','format'='mcap','topic'='/camera'};
select hex(mcap_data) as bytes,length(mcap_data) as n,count(*) as copies from camera group by bytes,n order by n;
create external table empty_stream(speed int) infile {'filepath'='$resources/load_data/mcap/*.mcap','format'='mcap','topic'='/absent'};
select count(*) from empty_stream;

-- Invalid conversion and width, and source-option admission.
create external table invalid_scalar(s int) infile {'filepath'='$resources/load_data/mcap/direct.mcap','format'='mcap','topic'='/speed'};
select s from invalid_scalar;
create external table narrow(mcap_data varbinary(2)) infile {'filepath'='$resources/load_data/mcap/direct.mcap','format'='mcap','topic'='/camera'};
select hex(mcap_data) from narrow;
create external table no_topic(speed int) infile {'filepath'='$resources/load_data/mcap/direct.mcap','format'='mcap'};
create external table dup_topic(speed int) infile {'filepath'='$resources/load_data/mcap/direct.mcap','format'='mcap','topic'='/speed','topic'='/camera'};

-- Multi-target writes with normal defaults, generated columns and indexes.
create table dst_speed(id bigint auto_increment primary key,speed int not null,k int default 7,g int generated always as (speed+1) stored,index idx_g(g));
create table dst_camera(mcap_data blob);
create table dst_empty(speed int);
create table one_speed(speed int);
create table one_camera(mcap_data blob);
load data infile {'filepath'='$resources/load_data/mcap/*.mcap','format'='mcap'} into table dst_speed from '/speed' (speed), into table dst_camera from '/camera' (mcap_data), into table dst_empty from '/empty';
select row_count() as affected_rows;
select speed,k,g,count(*) as copies from dst_speed group by speed,k,g order by speed;
select count(*) from dst_speed where g=18;
select hex(mcap_data) as bytes,length(mcap_data) as n,count(*) as copies from dst_camera group by bytes,n order by n;
select count(*) from dst_empty;
-- Single-file multi-target load equals separate single-topic loads.
load data infile {'filepath'='$resources/load_data/mcap/direct.mcap','format'='mcap'} into table one_speed from '/speed', into table one_camera from '/camera';
select row_count() as affected_rows;
select speed from one_speed order by speed;
select hex(mcap_data) as bytes,length(mcap_data) as n from one_camera order by n;
truncate table one_speed;
truncate table one_camera;
load data infile {'filepath'='$resources/load_data/mcap/direct.mcap','format'='mcap'} into table one_speed from '/speed';
load data infile {'filepath'='$resources/load_data/mcap/direct.mcap','format'='mcap'} into table one_camera from '/camera';
select speed from one_speed order by speed;
select hex(mcap_data) as bytes,length(mcap_data) as n from one_camera order by n;
truncate table one_speed;
truncate table one_camera;

-- Separate single-topic loads of the directory match the multi-target rows.
load data infile {'filepath'='$resources/load_data/mcap/*.mcap','format'='mcap'} into table one_speed from '/speed';
load data infile {'filepath'='$resources/load_data/mcap/*.mcap','format'='mcap'} into table one_camera from '/camera';
select speed,count(*) as copies from one_speed group by speed order by speed;
select hex(mcap_data) as bytes,length(mcap_data) as n,count(*) as copies from one_camera group by bytes,n order by n;

-- Missing topics and late target errors roll back all branches.
-- @regex("^invalid input: MCAP file 4 record [1-9][0-9]*: missing topic \"/absent\"$",true)
load data infile {'filepath'='$resources/load_data/mcap/*.mcap','format'='mcap'} into table dst_speed from '/speed' (speed), into table dst_empty from '/absent';
select count(*) from dst_speed;
select count(*) from dst_empty;
load data infile {'filepath'='$resources/load_data/mcap/*.mcap','format'='mcap','allow_missing'='true'} into table dst_speed from '/speed' (speed), into table dst_empty from '/absent';
select count(*) from dst_speed;
select count(*) from dst_empty;
create table reject_rows(speed int, constraint chk_speed check(speed<17));
load data infile {'filepath'='$resources/load_data/mcap/*.mcap','format'='mcap'} into table dst_camera from '/camera' (mcap_data), into table reject_rows from '/speed';
select count(*) from dst_camera;
select count(*) from reject_rows;
load data infile {'filepath'='$resources/load_data/mcap/absent*.mcap','format'='mcap','allow_missing'='true'} into table dst_empty from '/empty';
begin;
load data infile {'filepath'='$resources/load_data/mcap/direct.mcap','format'='mcap'} into table dst_empty from '/speed';
select count(*) from dst_empty;
rollback;
select count(*) from dst_empty;

-- Disjoint topic declarations, heterogeneous types, final empty recording.
-- The matched-only control has the same selected message without bad JSON.
create table route_a(x decimal(10,2) unsigned);
create table route_b(x varchar(10));
create table route_empty(x int);
create table matched_only(x int);
load data infile {'filepath'='$resources/load_data/mcap/routing/*.mcap','format'='mcap'} into table route_a from '/a', into table route_b from '/b', into table route_empty from '/empty';
select row_count() as affected_rows;
select x from route_a;
select x from route_b;
select count(*) from route_empty;
load data infile {'filepath'='$resources/load_data/mcap/routing/matched/*.mcap','format'='mcap'} into table matched_only from '/a';
select x from matched_only;
-- @regex("^invalid input: MCAP file 3 record [1-9][0-9]*: missing topic \"/absent\"$",true)
load data infile {'filepath'='$resources/load_data/mcap/routing/*.mcap','format'='mcap'} into table route_a from '/a', into table route_b from '/b', into table matched_only from '/absent';
select count(*) from route_a;
select count(*) from route_b;
select count(*) from matched_only;

drop database mcap_load_34576;
select count(*) as residue from information_schema.schemata where schema_name='mcap_load_34576';
