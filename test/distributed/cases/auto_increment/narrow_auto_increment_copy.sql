-- A fresh narrow default allocator must not reserve an out-of-range block
-- merely because an unrelated column is rebuilt.
drop database if exists narrow_auto_increment_copy;
create database narrow_auto_increment_copy;
use narrow_auto_increment_copy;
create table t(id tinyint primary key auto_increment,n int);
insert into t(n) values(1);
alter table t add z int first;
insert into t(n) values(2);
select id,n,z from t order by id;
drop table t;
create table t(id tinyint unsigned primary key auto_increment,n int) auto_increment=250;
insert into t(n) values(1);
alter table t add z int first;
insert into t(n) values(2);
alter table t add w int first;
insert into t(n) values(3),(4);
select id,n from t order by id;
drop table t;
create table t(id smallint primary key auto_increment,n int);
insert into t(n) values(1);
alter table t add z int first;
insert into t(n) values(2);
alter table t add w int first;
insert into t(n) values(3);
select id,n from t order by id;
drop table t;
create table t(id smallint unsigned primary key auto_increment,n int);
insert into t(id,n) values(100,1);
alter table t add z int first;
insert into t(n) values(2),(3);
select id,n from t order by id;
drop table t;
-- Interleaved explicit IDs must preserve row-order generation; the final
-- explicit maximum is legal and COPY must not treat it as an oversized cache.
create table t(id tinyint primary key auto_increment,n int);
insert into t values(null,1),(3,2),(null,3),(6,4),(null,5),(127,6);
alter table t add z int first;
select id,n from t order by id;
insert into t(n) values(7);
alter table t add w int first;
select id,n from t order by id;
drop table t;
drop database narrow_auto_increment_copy;
