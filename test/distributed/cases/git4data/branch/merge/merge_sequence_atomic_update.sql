-- @suit
-- @case
-- @desc: MERGE reconciles sequence-backed payloads on both atomic and staged mixed UPDATE paths
-- @label:bvt
drop database if exists merge_seq_atomic_src;
drop database if exists merge_seq_atomic_br;
create database merge_seq_atomic_src;
use merge_seq_atomic_src;
create sequence sc as bigint increment by 1 start with 1 no cycle;
create sequence sp as bigint increment by 1 start with 1 no cycle;
create table constrained_t (id int primary key,payload bigint default nextval('sc'),status enum('ready','done'),check(payload < 50 or status is null));
create table plain_t (id int primary key,payload bigint default nextval('sp'),status enum('ready','done'));
insert into constrained_t(id,status) values(1,'ready');
insert into plain_t(id,status) values(1,'ready');
data branch create database merge_seq_atomic_br from merge_seq_atomic_src;
use merge_seq_atomic_br;
update constrained_t set payload=100,status=null where id=1;
update plain_t set payload=100,status=null where id=1;
use merge_seq_atomic_src;
data branch merge merge_seq_atomic_br.constrained_t into merge_seq_atomic_src.constrained_t;
data branch merge merge_seq_atomic_br.plain_t into merge_seq_atomic_src.plain_t;
select id,payload,status from constrained_t order by id;
select id,payload,status from plain_t order by id;
select last_seq_num,is_called from sc;
select last_seq_num,is_called from sp;
select nextval('sc');
select nextval('sp');
drop database merge_seq_atomic_br;

-- Descending non-unit sequence on a mixed UPDATE containing SET.
create sequence sd as bigint increment by -3 start with 100 minvalue 1 maxvalue 100 no cycle;
create table descending_t(id int primary key,payload bigint default nextval('sd'),status set('ready','done'),check(payload>50 or status is null));
insert into descending_t(id,status) values(1,'ready');
data branch create database merge_seq_atomic_br from merge_seq_atomic_src;
use merge_seq_atomic_br;
update descending_t set payload=4,status=null where id=1;
use merge_seq_atomic_src;
data branch merge merge_seq_atomic_br.descending_t into merge_seq_atomic_src.descending_t;
select id,payload,status from descending_t order by id;
select last_seq_num,is_called from sd;
select nextval('sd');
drop database merge_seq_atomic_br;
drop database merge_seq_atomic_src;
