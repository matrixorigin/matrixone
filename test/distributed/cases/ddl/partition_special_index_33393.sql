-- Issue #33393: special indexes must remain writable and searchable before and after ADD PARTITION.
drop database if exists part_special_index_33393;
create database part_special_index_33393;
use part_special_index_33393;

create table master_t(id int primary key, v varchar(20)) partition by range(id)(partition p0 values less than(10));
insert into master_t values(1,'one');
alter table master_t add index ms using master(v);
select id from master_t force index(ms) where v='one';
insert into master_t values(2,'two');
select id from master_t force index(ms) where v='two';
alter table master_t add partition(partition p1 values less than(20));
insert into master_t values(11,'eleven');
select id from master_t force index(ms) where v='eleven';

-- Keep the indexed value and PK fixed while only the second routing column changes.
create table move_t(id int primary key, a int, b int, v varchar(20)) partition by range(a+b)(partition p0 values less than(10));
insert into move_t values(42,1,2,'moving');
alter table move_t add index ms using master(v);
alter table move_t add partition(partition p1 values less than(20));
insert into move_t values(43,1,12,'stationary');
update move_t set b=12 where id=42;
alter table move_t truncate partition p0;
select id from move_t ignore index(ms) where v='moving' and a+b=13;
select id from move_t force index(ms) where v='moving' and a+b=13;
select id from move_t force index(ms) where v='stationary';
drop table move_t;

set experimental_fulltext_index=1;
create table fulltext_t(id int primary key, a int, b int, body varchar(200)) partition by range(a+b)(partition p0 values less than(10));
insert into fulltext_t values(1,1,2,'hello world');
alter table fulltext_t add fulltext index ft(body);
select id from fulltext_t where match(body) against('hello');
insert into fulltext_t values(2,1,3,'second hello');
select id from fulltext_t where match(body) against('second');
alter table fulltext_t add partition(partition p1 values less than(20));
insert into fulltext_t values(11,1,12,'later hello');
select id from fulltext_t where match(body) against('later');
update fulltext_t set b=13 where id=1;
alter table fulltext_t truncate partition p0;
select id from fulltext_t where match(body) against('world');
drop table fulltext_t;
set experimental_fulltext_index=0;

set experimental_ivf_index=1;
create table ivf_t(id int primary key, a int, b int, v vecf32(3)) partition by range(a+b)(partition p0 values less than(10));
insert into ivf_t values(1,1,2,'[1,0,0]');
alter table ivf_t add index ivf using ivfflat(v) lists=1 op_type 'vector_l2_ops';
select id from ivf_t order by l2_distance(v,'[1,0,0]') limit 1;
insert into ivf_t values(2,1,3,'[0,1,0]');
select id from ivf_t order by l2_distance(v,'[0,1,0]') limit 1;
alter table ivf_t add partition(partition p1 values less than(20));
insert into ivf_t values(11,1,12,'[0,0,1]');
select id from ivf_t order by l2_distance(v,'[0,0,1]') limit 1;
update ivf_t set b=13 where id=1;
alter table ivf_t truncate partition p0;
select id from ivf_t order by l2_distance(v,'[1,0,0]') limit 1;
drop table ivf_t;
set experimental_ivf_index=0;

drop database part_special_index_33393;
