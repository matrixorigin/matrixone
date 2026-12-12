drop database if exists mysql_compat_write_diagnostics;
create database mysql_compat_write_diagnostics;
use mysql_compat_write_diagnostics;

create table t (
    id int primary key,
    v int not null,
    twice int generated always as (v * 2) stored,
    constraint ck_positive check (v > 0)
);
create table staged (id int primary key, v int);
insert into t (id,v) values (1,5);
insert into staged values (2,7),(3,null);

-- A rejected NOT NULL assignment must leave both the earlier batch row and the original row intact.
insert into t (id,v) select id,v from staged;
update t set v=null where id=1;
insert into t (id,v) values (1,5) on duplicate key update v=null;

-- CHECK and duplicate-key errors are distinct from NOT NULL.
insert into t (id,v) values (4,-1);
insert into t (id,v) values (1,5);

-- A stored generated column accepts DEFAULT and rejects explicit values.
update t set twice=19 where id=1;
insert into t (id,v,twice) values (4,9,null);
select id,v,twice from t order by id;
insert into t (id,v,twice) values (4,9,default);
update t set v=7,twice=default where id=1;
select id,v,twice from t order by id;

drop database mysql_compat_write_diagnostics;
