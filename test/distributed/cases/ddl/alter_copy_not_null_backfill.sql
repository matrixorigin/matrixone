-- #33354: implicit COPY backfill must use values in the target type's domain.
drop database if exists alter_copy_not_null_backfill;
create database alter_copy_not_null_backfill;
use alter_copy_not_null_backfill;
set @old_mode = @@session.sql_mode;
set @old_zone = @@session.time_zone;
set session sql_mode = '';
set session time_zone = '+00:00';
create table t(id int primary key, payload varchar(8));
insert into t values(1,'one'),(2,'two');
alter table t algorithm=copy, add column b varbinary(8) not null;
alter table t algorithm=copy, add column y year not null;
alter table t algorithm=copy, add column u uuid not null;
alter table t algorithm=copy, add column s timestamp(6) not null;
select id,payload,hex(b),cast(y as char),cast(u as char),cast(s as char) from t order by id;
-- Explicit defaults and nullable copy are independent controls.
alter table t algorithm=copy, add column d varbinary(4) not null default '';
alter table t algorithm=copy, add column n year null;
alter table t algorithm=copy, add column i int not null;
select id,hex(d),n is null,i from t order by id;
set session time_zone = '+08:00';
select id,cast(s as char) from t order by id;
-- Empty table must succeed even when the session forbids zero temporal writes.
set session sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_DATE';
create table e(id int);
alter table e algorithm=copy, add column s timestamp not null;
select count(*) from e;
-- Strict policy remains active for nonempty table; failed ALTER is atomic.
create table strict_t(id int primary key);
insert into strict_t values(1);
alter table strict_t algorithm=copy, add column s timestamp not null;
select * from strict_t;
set session sql_mode = @old_mode;
set session time_zone = @old_zone;
drop database alter_copy_not_null_backfill;
