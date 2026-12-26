-- @suite
-- @case
-- @desc: strict and non-strict DML round complete decimal/scientific text assigned to integers
-- @label:bvt

drop database if exists issue_33141_integer_text_assignment;
create database issue_33141_integer_text_assignment;
use issue_33141_integer_text_assignment;
set @issue_33141_saved_mode=@@session.sql_mode;

create table int_text_src(id int primary key, s varchar(64));
insert into int_text_src values
(1,'1.5'),(2,'-1.5'),(3,'2.5'),(4,'1e2'),(5,'1.0'),(6,'100e-2'),
(7,null),(8,'1.5tail'),(9,'abc'),(10,'127.5'),(11,'-0.5'),
(12,'0x10'),(13,'0b10'),(14,'9007199254740992.6'),
(15,'9223372036854775807.4'),(16,'-9223372036854775808.4'),
(17,'18446744073709551615.4'),(18,'9223372036854775807.5'),
(19,'18446744073709551615.5');
create table int_text_dst(id int primary key, i bigint, u bigint unsigned);
create table int_text_upd(id int primary key, i bigint default 0, u bigint unsigned default 0);
insert into int_text_upd(id) select id from int_text_src;
create table int_text_tiny(id int primary key, i tinyint, u tinyint unsigned);

-- Explicit CAST keeps its independent expression semantics.
select cast('1.5' as signed) as si,cast('1.5' as unsigned) as ui,cast('1e2' as signed) as se;
show warnings;

-- Strict INSERT SELECT accepts complete numeric text and warns only for adjustments.
set sql_mode='STRICT_TRANS_TABLES';
insert into int_text_dst(id,i) select id,s from int_text_src where id in (1,2,3) order by id;
show warnings;
insert into int_text_dst(id,u) select id+100,s from int_text_src where id in (1,3) order by id;
show warnings;
insert into int_text_dst(id,i,u) select id,s,s from int_text_src where id=4;
show warnings;
insert into int_text_dst(id,i,u) select id,s,s from int_text_src where id in (5,6,7,12,13) order by id;
show warnings;
select id,i,u from int_text_dst order by id;

-- Strict JOIN UPDATE uses the same assignment conversion and diagnostics.
update int_text_upd d join int_text_src s on d.id=s.id set d.i=s.s where s.id in (1,2,3);
show warnings;
update int_text_upd d join int_text_src s on d.id=s.id set d.u=s.s where s.id in (1,3);
show warnings;
update int_text_upd d join int_text_src s on d.id=s.id set d.i=s.s,d.u=s.s where s.id=4;
show warnings;
select id,i,u from int_text_upd where id<=4 order by id;

-- Exact rounding remains precise beyond float64 and at signed/unsigned extrema.
insert into int_text_dst(id,i) select id,s from int_text_src where id in (14,15,16) order by id;
show warnings;
insert into int_text_dst(id,u) select id,s from int_text_src where id=17;
show warnings;
select id,i,u from int_text_dst where id between 14 and 17 order by id;

-- Strict overflow and negative unsigned assignments still fail without partial rows.
insert into int_text_dst(id,i) select id,s from int_text_src where id=18;
show warnings;
insert into int_text_dst(id,u) select id,s from int_text_src where id=19;
show warnings;
insert into int_text_tiny(id,i) select id,s from int_text_src where id=10;
show warnings;
insert into int_text_tiny(id,u) select id,s from int_text_src where id=11;
show warnings;
select count(*) as strict_range_rows from int_text_dst where id in (18,19);
select count(*) as strict_tiny_rows from int_text_tiny;

-- Strict invalid/suffix policy and statement rollback remain intact.
insert into int_text_dst(id,i) select id,s from int_text_src where id=8;
show warnings;
insert into int_text_dst(id,i) select id,s from int_text_src where id=9;
show warnings;
insert into int_text_dst(id,i) select id+200,s from int_text_src where id in (1,8) order by id;
show warnings;
select count(*) as strict_rollback_rows from int_text_dst where id>=200;
update int_text_upd d join int_text_src s on d.id=s.id set d.i=s.s where s.id=8;
show warnings;
update int_text_upd set i=99 where id=1;
update int_text_upd d join int_text_src s on d.id=s.id set d.i=s.s where s.id in (1,8);
select id,i from int_text_upd where id in (1,8) order by id;

-- Non-strict INSERT SELECT and JOIN UPDATE expose the same adjusted values.
set sql_mode='';
truncate table int_text_dst;
update int_text_upd set i=0,u=0;
insert into int_text_dst(id,i) select id,s from int_text_src where id in (1,2,3) order by id;
show warnings;
insert into int_text_dst(id,u) select id+100,s from int_text_src where id in (1,3) order by id;
show warnings;
insert into int_text_dst(id,i,u) select id,s,s from int_text_src where id=4;
show warnings;
select id,i,u from int_text_dst order by id;
update int_text_upd d join int_text_src s on d.id=s.id set d.i=s.s where s.id in (1,2,3);
show warnings;
update int_text_upd d join int_text_src s on d.id=s.id set d.u=s.s where s.id in (1,3);
show warnings;
update int_text_upd d join int_text_src s on d.id=s.id set d.i=s.s,d.u=s.s where s.id=4;
show warnings;
select id,i,u from int_text_upd where id<=4 order by id;

-- Non-strict suffix, invalid, overflow and negative unsigned policies are preserved.
insert into int_text_dst(id,i) select id,s from int_text_src where id=8;
show warnings;
insert into int_text_dst(id,i) select id,s from int_text_src where id=9;
show warnings;
select id,i from int_text_dst where id in (8,9) order by id;
insert into int_text_tiny(id,i) select id,s from int_text_src where id=10;
show warnings;
insert into int_text_tiny(id,u) select id,s from int_text_src where id=11;
show warnings;
insert into int_text_tiny(id,u) select 12,s from int_text_src where id=10;
show warnings;
select id,i,u from int_text_tiny order by id;

-- IGNORE retains its adjustment behavior even in a strict session.
set sql_mode='STRICT_TRANS_TABLES';
insert ignore into int_text_dst(id,i) select 108,s from int_text_src where id=8;
show warnings;
insert ignore into int_text_dst(id,i) select 109,s from int_text_src where id=9;
show warnings;
insert ignore into int_text_tiny(id,i,u) select 13,s,s from int_text_src where id=10;
show warnings;
select id,i from int_text_dst where id in (108,109) order by id;
select id,i,u from int_text_tiny where id=13;

-- Original issue INT/INT UNSIGNED targets, including its separate strict statements.
set sql_mode='STRICT_TRANS_TABLES';
create table int_text_dst_int(id int primary key, i int, u int unsigned);
create table int_text_upd_int(id int primary key, i int default 0, u int unsigned default 0);
insert into int_text_upd_int(id) select id from int_text_src where id<=4;
insert into int_text_dst_int(id,i) select id,s from int_text_src where id=1;
show warnings;
insert into int_text_dst_int(id,i) select id,s from int_text_src where id=2;
show warnings;
insert into int_text_dst_int(id,i) select id,s from int_text_src where id=3;
show warnings;
insert into int_text_dst_int(id,i,u) select id,s,s from int_text_src where id=4;
show warnings;
select id,i,u from int_text_dst_int order by id;
update int_text_upd_int d join int_text_src s on d.id=s.id set d.i=s.s where s.id in (1,2,3);
show warnings;
update int_text_upd_int d join int_text_src s on d.id=s.id set d.u=s.s where s.id in (1,3);
show warnings;
update int_text_upd_int d join int_text_src s on d.id=s.id set d.i=s.s,d.u=s.s where s.id=4;
show warnings;
select id,i,u from int_text_upd_int order by id;

-- Original non-strict INT INSERT SELECT and JOIN UPDATE forms.
set sql_mode='';
insert into int_text_dst_int(id,i) select id+100,s from int_text_src where id in (1,3,4) order by id;
show warnings;
select id,i from int_text_dst_int where id>100 order by id;
update int_text_upd_int set i=0,u=0;
update int_text_upd_int d join int_text_src s on d.id=s.id set d.i=s.s where s.id in (1,2,3);
show warnings;
update int_text_upd_int d join int_text_src s on d.id=s.id set d.u=s.s where s.id in (1,3);
show warnings;
update int_text_upd_int d join int_text_src s on d.id=s.id set d.i=s.s,d.u=s.s where s.id=4;
show warnings;
select id,i,u from int_text_upd_int order by id;

set sql_mode=@issue_33141_saved_mode;
drop database issue_33141_integer_text_assignment;
