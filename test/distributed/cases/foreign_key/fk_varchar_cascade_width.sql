drop database if exists fk_varchar_cascade_width;
create database fk_varchar_cascade_width;
use fk_varchar_cascade_width;
set @saved_mode=@@session.sql_mode;
set session sql_mode='STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION';

-- Widening the child column must not disable previously working CASCADE.
create table p(k varchar(8) primary key);
create table c(i int primary key,k varchar(8), key ix(k),
  constraint fk foreign key(k) references p(k) on update cascade on delete cascade);
insert into p values('abc'),('def');
insert into c values(1,'abc'),(2,'abc'),(3,'def');
begin;
update p set k='xyz' where k='abc';
select i,k from c order by i;
rollback;
alter table c modify k varchar(16);
update p set k='你好世界' where k='abc';
select k from p order by k;
select i,k from c order by i;
select i from c force index(ix) where k='你好世界' order by i;
delete from p where k='你好世界';
select i,k from c order by i;
drop table c;
drop table p;

-- Narrower child: exact rune-width values fit, overflow must not truncate.
create table p(k varchar(16) primary key);
create table c(i int primary key,k varchar(4), key ix(k),
  constraint fk foreign key(k) references p(k) on update cascade);
insert into p values('a'),('b'),('free');
insert into c values(1,'a'),(2,'b');
update p set k='你好世界' where k='a';
select i,k from c order by i;
-- Atomic multi-row update: one representable and one over-width target.
update p set k=case when k='b' then 'ok' else 'overwidth' end where k in('你好世界','b');
select k from p order by k;
select i,k from c order by i;
set session sql_mode='NO_ENGINE_SUBSTITUTION';
-- Non-strict session does not authorize loss of referential identity.
update p set k='abcde' where k='b';
select k from p order by k;
select i,k from c order by i;
-- No referencing rows: values within the parent domain remain legal.
update p set k='nochild' where k='free';
select k from p order by k;
select i,k from c order by i;
update p set k='four' where k='b';
select i,k from c order by i;
drop table c;
drop table p;
-- Short VARCHAR declarations may have different RuneX physical storage;
-- the cascade is still an assignment to the declared child width.
set @saved_short_mode=@@session.map_short_char_type;
set session map_short_char_type=1;
create table p(k varchar(2) primary key);
create table c(i int primary key,k varchar(4),key ix(k),constraint fk foreign key(k) references p(k) on update cascade);
insert into p values('ab'),('xy');
insert into c values(1,'ab'),(2,'xy');
update p set k='你好' where k='ab';
select i,k from c order by i;
drop table c;
drop table p;
set session map_short_char_type=0;
create table p(k varchar(8) primary key);
set session map_short_char_type=1;
create table c(i int primary key,k varchar(2),key ix(k),constraint fk foreign key(k) references p(k) on update cascade);
insert into p values('ab'),('abcd');
insert into c values(1,'ab');
update p set k='abcde' where k='abcd';
select i,k from c order by i;
update p set k='你好世界' where k='ab';
select k from p order by k;
select i,k from c order by i;
update p set k='你a' where k='ab';
select i,k from c order by i;
drop table c;
drop table p;
set session map_short_char_type=@saved_short_mode;
set session sql_mode=@saved_mode;
drop database fk_varchar_cascade_width;
