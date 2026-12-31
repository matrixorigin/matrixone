drop database if exists enum_pair_add;
create database enum_pair_add;
use enum_pair_add;

set @old_mode = @@sql_mode;
set sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION';
create table t (id int primary key, e enum('z','a'), f enum('a','z'), n enum('17','0'));
insert into t values (1,'a','a','0'), (2,'z','z','17'), (3,null,'a',null), (4,'a',null,'0');
select id, e+e as same_enum, e+f as different_enum, f+e as reversed, n+n as numeric_label,
       e+0 as enum_plus_integer, e*2 as enum_times_integer, e=e as enum_equality from t order by id;

set sql_mode = '';
insert into t values (5,'invalid','a','0');
select id, e+f as different_enum, n+n as numeric_label from t where id = 5;
set sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION';

prepare p from 'select id, e+f as s, (e+f)+? as shifted from t where id = ?';
set @delta = cast(0.5 as double);
set @id = 1;
execute p using @delta, @id;
set @delta = cast(-0.25 as double);
set @id = 2;
execute p using @delta, @id;
set @id = 3;
execute p using @delta, @id;
deallocate prepare p;

create table g (id int primary key, e enum('z','a'), f enum('a','z'),
                s double generated always as (e+f) stored, check (e+f <= 3));
insert into g (id,e,f) values (1,'a','a'), (2,'z','z'), (3,null,'a');
insert into g (id,e,f) values (4,'a','z');
update g set e = 'a', f = 'a' where id = 2;
select id, s from g order by id;

set sql_mode = @old_mode;
drop database enum_pair_add;
