drop table if exists hash_partition_growth;
create table hash_partition_growth(id int primary key, amount int, doubled int as (amount * 2) stored)
partition by linear hash(id) partitions 4;
insert into hash_partition_growth(id, amount) values (-6, 8), (5, 2), (16, 3);
alter table hash_partition_growth add partition partitions 2;
select partition_name from information_schema.partitions
where table_schema = database() and table_name = 'hash_partition_growth'
order by partition_ordinal_position;
select id, amount, doubled from hash_partition_growth where id in (-6, 5, 16) order by id;
alter table hash_partition_growth drop partition p0;
alter table hash_partition_growth coalesce partition 2;
select count(*) as parts from information_schema.partitions
where table_schema = database() and table_name = 'hash_partition_growth';
select id, amount, doubled from hash_partition_growth where id in (-6, 5, 16) order by id;
drop table hash_partition_growth;
drop table if exists key_partition_growth;
create table key_partition_growth(id int primary key) partition by key(id) partitions 2;
insert into key_partition_growth values (1), (2), (3);
alter table key_partition_growth add partition partitions 2;
select count(*) as parts from information_schema.partitions
where table_schema = database() and table_name = 'key_partition_growth';
alter table key_partition_growth coalesce partition 3;
select count(*) as parts from information_schema.partitions
where table_schema = database() and table_name = 'key_partition_growth';
alter table key_partition_growth coalesce partition 1;
select id from key_partition_growth order by id;
drop table key_partition_growth;
drop table if exists linear_hash_sum;
create table linear_hash_sum(a bigint) partition by linear hash(a+a) partitions 3;
insert into linear_hash_sum values (7), (9);
select a from linear_hash_sum where a = 7;
alter table linear_hash_sum add partition partitions 1;
select a from linear_hash_sum where a = 7;
alter table linear_hash_sum coalesce partition 1;
select a from linear_hash_sum where a = 7;
drop table linear_hash_sum;
drop table if exists hash_sum;
create table hash_sum(a bigint, v int) comment='keep' partition by hash(a+a) partitions 2 cluster by (v);
insert into hash_sum values (7, 8), (9, 3);
show create table hash_sum;
alter table hash_sum add partition partitions 1;
show create table hash_sum;
select a, v from hash_sum where a = 7;
alter table hash_sum coalesce partition 1;
show create table hash_sum;
select a, v from hash_sum order by a;
drop table hash_sum;
drop table if exists linear_key_cluster;
create table linear_key_cluster(id int, `select` int, v int) partition by linear key(id) partitions 2 cluster by (`select`, v);
insert into linear_key_cluster values (1, 2, 8), (2, 5, 3);
show create table linear_key_cluster;
alter table linear_key_cluster add partition partitions 1;
show create table linear_key_cluster;
select id, `select`, v from linear_key_cluster where id = 2;
alter table linear_key_cluster coalesce partition 1;
show create table linear_key_cluster;
select id, `select`, v from linear_key_cluster order by id;
drop table linear_key_cluster;
drop table if exists hash_nested;
create table hash_nested(a bigint, b bigint) partition by linear hash(a+(b*a)) partitions 3;
insert into hash_nested values (7, 1), (7, 2), (9, 9);
select a, b from hash_nested where a = 7 order by b;
alter table hash_nested add partition partitions 1;
select a, b from hash_nested where a = 7 or a = b order by a, b;
alter table hash_nested coalesce partition 1;
select a, b from hash_nested where a = 7 and b = 2;
drop table hash_nested;
