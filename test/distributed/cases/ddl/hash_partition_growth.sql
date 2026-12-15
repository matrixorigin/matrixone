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
drop table hash_partition_growth;
create table growth_invalid(id int primary key, qty int, constraint qty_ok check(qty >= 0)) partition by hash(id) partitions 2;
alter table growth_invalid alter check qty_ok not enforced, algorithm=inplace;
insert into growth_invalid values (1, -1);
alter table growth_invalid add partition partitions 2;
select enforced from information_schema.table_constraints
where table_schema = database() and table_name = 'growth_invalid' and constraint_name = 'qty_ok';
insert into growth_invalid values (2, -2);
select id, qty from growth_invalid order by id;
drop table growth_invalid;
create table growth_valid(id int primary key, qty int, constraint qty_ok check(qty >= 0)) partition by hash(id) partitions 2;
alter table growth_valid alter check qty_ok not enforced, algorithm=inplace;
insert into growth_valid values (1, 1);
alter table growth_valid add partition partitions 2;
select enforced from information_schema.table_constraints
where table_schema = database() and table_name = 'growth_valid' and constraint_name = 'qty_ok';
insert into growth_valid values (2, -2);
select id, qty from growth_valid order by id;
drop table growth_valid;
