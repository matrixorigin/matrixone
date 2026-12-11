drop database if exists replace_last_insert_id;
create database replace_last_insert_id;
use replace_last_insert_id;

create table ai_seed(id bigint auto_increment primary key, v int) auto_increment=700;
insert into ai_seed(v) values (1);
select last_insert_id();

create table ai_target(id bigint auto_increment primary key, u int unique, v int);
replace into ai_target values (9, 10, 1);
replace into ai_target set id=9, u=10, v=2;
replace into ai_target values (3, 10, 3);
select id, u, v from ai_target;
select last_insert_id();

prepare replace_id from 'replace into ai_target(id, u, v) values (?, ?, ?)';
set @id=11, @u=10, @v=4;
execute replace_id using @id, @u, @v;
select id, u, v from ai_target;
select last_insert_id();
deallocate prepare replace_id;

replace into ai_target values (NULL, 20, 5), (2, 30, 6);
select id, u, v from ai_target order by id;
select last_insert_id();

replace into ai_target select id, u, v from ai_target where false;
select last_insert_id();

drop database replace_last_insert_id;
