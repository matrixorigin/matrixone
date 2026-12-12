-- #34399. Compare bytes after OUTFILE and LOAD, including a binary backslash-N.
drop database if exists jsonline_bin_34399;
drop stage if exists jsonline_bin_34399_stage;
create database jsonline_bin_34399;
use jsonline_bin_34399;
create stage jsonline_bin_34399_stage url='file://$resources/into_outfile/';
remove files from stage if exists 'stage://jsonline_bin_34399_stage/bin_34399_*.jsonl';
create table src(id int primary key, b varbinary(16), fixed_bin binary(2), payload blob);
insert into src values (1,X'00FF',X'AB00',X'5C4E'),(2,X'AB00',X'00FF',''),(3,NULL,NULL,NULL);
select * from src order by id into outfile 'stage://jsonline_bin_34399_stage/bin_34399_data.jsonl' format 'jsonline';
create table dst like src;
load data infile {'filepath'='stage://jsonline_bin_34399_stage/bin_34399_data.jsonl','format'='jsonline','jsondata'='object'} into table dst;
select id,hex(b),hex(fixed_bin),concat('0x',hex(payload)) as payload_hex from dst order by id;

-- Bare strings retain their text unless the file is explicitly a legacy archive.
select id,cast('AP8=' as varchar(8)) as b from src where id=1 into outfile 'stage://jsonline_bin_34399_stage/bin_34399_text.jsonl';
create table plain_data(id int, b varbinary(16));
load data infile {'filepath'='stage://jsonline_bin_34399_stage/bin_34399_text.jsonl','format'='jsonline','jsondata'='object'} into table plain_data;
select hex(b) from plain_data;
create external table legacy_data(id int, b varbinary(16)) infile {'filepath'='stage://jsonline_bin_34399_stage/bin_34399_text.jsonl','format'='jsonline','jsondata'='object','json_binary'='legacy_base64'};
select hex(b) from legacy_data;
drop database jsonline_bin_34399;
remove files from stage 'stage://jsonline_bin_34399_stage/bin_34399_*.jsonl';
drop stage jsonline_bin_34399_stage;
