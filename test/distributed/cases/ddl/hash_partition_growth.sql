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
