-- @suite
-- @case
-- @desc: non-NULL empty text assigned to FLOAT/DOUBLE follows strict/IGNORE diagnostics
-- @label:bvt

drop database if exists issue_33135_empty_float_assignment;
create database issue_33135_empty_float_assignment;
use issue_33135_empty_float_assignment;
set @saved_issue_33135_sql_mode=@@sql_mode;
set sql_mode='STRICT_TRANS_TABLES';

create table empty_text_src(id int primary key, s varchar(16));
insert into empty_text_src values(1,''),(2,null),(3,'1.25'),(4,'12tail');
create table empty_number_dst(id int primary key, f float, d double);

-- SQL expression casts retain their existing zero-without-warning policy.
select cast('' as double) as empty_double,cast('' as float) as empty_float;
show warnings;

-- Real non-NULL VARCHAR values rejected by strict INSERT SELECT leave no row.
insert into empty_number_dst(id,d) select id,s from empty_text_src where id=1;
show warnings;
select count(*) from empty_number_dst;
insert into empty_number_dst(id,f) select id,s from empty_text_src where id=1;
show warnings;
select count(*) from empty_number_dst;

-- IGNORE stores adjusted zero and reports both diagnostics on this connection.
insert ignore into empty_number_dst(id,f,d) select id,s,s from empty_text_src where id=1;
show warnings;
select id,f,d from empty_number_dst;

-- SQL NULL and ordinary numeric text have no conversion diagnostic.
insert into empty_number_dst(id,f,d) select id,s,s from empty_text_src where id in (2,3) order by id;
show warnings;
select id,f,d from empty_number_dst order by id;

-- Nonempty partial input retains its existing strict diagnostic and rollback.
insert into empty_number_dst(id,d) select id,s from empty_text_src where id=4;
show warnings;
select count(*) from empty_number_dst;

-- Literal and UPDATE assignment consumers follow the same empty-text policy.
insert into empty_number_dst(id,d) values(4,'');
show warnings;
select count(*) from empty_number_dst;
update empty_number_dst set d='' where id=3;
show warnings;
select id,f,d from empty_number_dst where id=3;
update ignore empty_number_dst set d='' where id=3;
show warnings;
select id,f,d from empty_number_dst where id=3;

set sql_mode=@saved_issue_33135_sql_mode;
drop database issue_33135_empty_float_assignment;
