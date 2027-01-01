-- #35051: reject missing sequences before publishing or replacing an object.
drop database if exists seq_dep;
drop database if exists seq_dep_peer;
create database seq_dep;
create database seq_dep_peer;
use seq_dep;
create table bad (id bigint default nextval('missing'));
create view bad_v as select nextval('missing') as n;
create table t (v int);
create view bad_kind as select nextval('t') as n;
alter table t add column id bigint default nextval('missing');
create sequence s start with 10;
alter table t add column id bigint default nextval('S');
create view seq_dep_peer.v as select nextval('s') as n, 's' as tag;
alter table t alter column id set default nextval('missing');
alter sequence s increment by 2;
insert into t(v) values (1);
select v, id from t;

-- #35052: an unsuccessful DROP does not affect the value or the references.
drop sequence if exists s;
select currval('s') as n;
alter table s rename to s_live;
show create table t;
create sequence s start with 90;
insert into t(v) values (2);
select v, id from t order by v;
select * from seq_dep_peer.v;
select last_seq_num, is_called from s;
drop sequence s;
drop sequence s_live;
drop table t;

-- The cross-database view captured seq_dep as its creation database.
use seq_dep_peer;
create sequence s_live;
drop sequence s_live;
drop sequence seq_dep.s_live;
rename table seq_dep.s_live to seq_dep.s2;
show create view v;
create or replace view v as select nextval('missing') as n;
alter view v as select nextval('missing') as n;
select * from v;
drop sequence seq_dep.s2;
alter view v as select 1 as n;
drop sequence seq_dep.s2;

-- Literals and inherited metadata are not calls to the sequence.
use seq_dep;
create sequence unused;
create table txt (s varchar(40) default 'nextval(''unused'')');
create view txt_v as select 'nextval(''unused'')' as s;
create table src (id bigint default nextval('unused'));
create view projected as select id from src;
alter table src alter column id drop default;
drop sequence unused;

-- The pending view has a different catalog row. A waiting DROP must see it
-- after commit. A rollback must release the same reservation without a row.
create sequence pinned start with 40;
begin;
create view pending as select nextval('pinned') as n;
-- @session:id=1{
-- @wait:0:commit
drop sequence seq_dep.pinned;
-- @session}
commit;
select * from pending;
drop view pending;
begin;
create table pending_t (id bigint default nextval('pinned'));
-- @session:id=2{
-- @wait:0:rollback
drop sequence seq_dep.pinned;
-- @session}
rollback;
create sequence pinned start with 50;

-- The internal ownership lookup must preserve temporary table visibility.
create temporary table tmp (v int, id bigint default nextval('pinned'));
drop sequence pinned;
alter table pinned rename to renamed;
insert into tmp(v) values (3);
select v, id from tmp;
drop temporary table tmp;
drop sequence renamed;

-- The outer query consumes the inner projection's implicit name.
-- Compare it with an explicit alias and reuse the old sequence name.
create sequence nested_s start with 60;
create view implicit_v as select d.`nextval(nested_s)` as n from (select nextval('nested_s')) as d;
create view explicit_v as select d.x as n from (select nextval('nested_s') as x) as d;
select * from implicit_v;
select * from explicit_v;
alter table nested_s rename to nested_new;
create sequence nested_s start with 900;
select * from explicit_v;
select * from implicit_v;
select last_seq_num, is_called from nested_s;
drop view implicit_v;
drop view explicit_v;
drop sequence nested_new;
drop sequence nested_s;

-- A multi-column SAMPLE cannot have a projection alias. Its outputs
-- still need stable names, both in the view and in a derived table.
create sequence sample_s start with 70;
create table sample_t (i int);
insert into sample_t values (1);
create view sample_v as select sample(i, nextval('sample_s'), 1 rows) from sample_t;
create view sample_inner_v as select d.`nextval(sample_s)` as n from (select sample(i, nextval('sample_s'), 1 rows) from sample_t) d;
select i, `nextval(sample_s)` from sample_v;
select * from sample_inner_v;
alter table sample_s rename to sample_new;
select i, `nextval(sample_s)` from sample_v;
select * from sample_inner_v;
drop view sample_inner_v;
drop view sample_v;
drop table sample_t;
drop sequence sample_new;

-- The other session drops the selected database. A qualified view still
-- has a valid target schema. Reject a reference to the missing source.
-- @session:id=3{
drop database seq_dep;
-- @session}
create view seq_dep_peer.stale as select nextval('gone') as n;
create or replace view seq_dep_peer.v as select nextval('gone') as n;
alter view seq_dep_peer.v as select nextval('gone') as n;
use seq_dep_peer;
select * from v;
drop database seq_dep_peer;
