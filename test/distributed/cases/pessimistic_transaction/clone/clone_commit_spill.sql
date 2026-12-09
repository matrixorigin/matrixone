-- Public commit boundaries for inline batches and per-table object spilling.
-- 4,999 / 5,000 / 5,001 are the engine's actual insert/delete row budget edges.
drop database if exists clone_commit_spill;
drop database if exists clone_commit_spill_branch;
create database clone_commit_spill;
use clone_commit_spill;
set session transaction_isolation='READ-COMMITTED';
create table src(id int primary key, v int);
insert into src select result,result*10 from generate_series(1,5004)g;
set @flush_result = (select mo_ctl('dn','flush','clone_commit_spill.src'));
create table ordinary like src;
insert into ordinary select * from src;
set @flush_result = (select mo_ctl('dn','flush','clone_commit_spill.ordinary'));

-- Ordinary deletes just below the spill boundary, alongside a clone rewrite.
begin;
delete from ordinary where id<=4999;
create table below_limit clone src;
delete from below_limit where id<=4999;
insert into ordinary values (6000,60000);
insert into below_limit values (6000,60000);
commit;
select id,v from ordinary order by id;
select id,v from below_limit order by id;
select id,v from src where id in (1,2,4999,5000,5001,5002,5003,5004) order by id;

-- Exactly the delete budget; replace one key before commit and verify its value.
truncate table ordinary;
insert into ordinary select * from src;
set @flush_result = (select mo_ctl('dn','flush','clone_commit_spill.ordinary'));
begin;
delete from ordinary where id<=5000;
create table at_limit clone src;
delete from at_limit where id<=5000;
insert into ordinary values (1,-10);
insert into at_limit values (1,-10);
commit;
select id,v from ordinary order by id;
select id,v from at_limit order by id;

-- Over the budget: rollback leaves the original table and removes clone metadata.
truncate table ordinary;
insert into ordinary select * from src;
set @flush_result = (select mo_ctl('dn','flush','clone_commit_spill.ordinary'));
begin;
delete from ordinary where id<=5001;
create table above_limit clone src;
delete from above_limit where id<=5001;
select id,v from ordinary order by id;
select id,v from above_limit order by id;
rollback;
select id,v from ordinary where id in (1,2,4999,5000,5001,5002,5003,5004) order by id;
select relname from mo_catalog.mo_tables where reldatabase='clone_commit_spill' and relname='above_limit';
begin;
delete from ordinary where id<=5001;
create table above_limit clone src;
delete from above_limit where id<=5001;
commit;
select id,v from ordinary order by id;
select id,v from above_limit order by id;

-- Multiple tables: one large delete batch spills, small tables remain inline.
create table large_d(id int primary key, v int);
insert into large_d select result,result*10 from generate_series(1,4097)g;
create table small_d(id int primary key, v int);
insert into small_d select result,result*10 from generate_series(1,902)g;
create table tiny_d(id int primary key, v int);
insert into tiny_d values (1,10),(2,20),(3,30),(4,40),(5,50),(6,60);
set @flush_result = (select mo_ctl('dn','flush','clone_commit_spill.large_d'));
set @flush_result = (select mo_ctl('dn','flush','clone_commit_spill.small_d'));
set @flush_result = (select mo_ctl('dn','flush','clone_commit_spill.tiny_d'));
begin;
delete from large_d where id<=4096;
delete from small_d where id<=900;
delete from tiny_d where id<=4;
commit;
select id,v from large_d order by id;
select id,v from small_d order by id;
select id,v from tiny_d order by id;
begin;
data branch create database clone_commit_spill_branch from clone_commit_spill;
delete from clone_commit_spill_branch.small_d where id=901;
update clone_commit_spill_branch.tiny_d set id=50,v=500 where id=5;
insert into clone_commit_spill_branch.large_d values (1,-1);
commit;
select id,v from clone_commit_spill_branch.large_d order by id;
select id,v from clone_commit_spill_branch.small_d order by id;
select id,v from clone_commit_spill_branch.tiny_d order by id;
select id,v from large_d order by id;
select id,v from small_d order by id;
select id,v from tiny_d order by id;

-- Byte budget, not row budget: wide PK deletes exceed 1 MiB with only 300 rows.
create table wide_src(k varchar(4096) primary key, v int);
insert into wide_src select concat(lpad(cast(result as char),4,'0'),repeat('x',4090)),result from generate_series(1,302)g;
set @flush_result = (select mo_ctl('dn','flush','clone_commit_spill.wide_src'));
create table wide_ordinary like wide_src;
insert into wide_ordinary select * from wide_src;
set @flush_result = (select mo_ctl('dn','flush','clone_commit_spill.wide_ordinary'));
begin;
delete from wide_ordinary where v<=300;
create table wide_copy clone wide_src;
delete from wide_copy where v<=300;
update wide_copy set v=-301 where v=301;
commit;
select left(k,4),length(k),v from wide_ordinary order by k;
select left(k,4),length(k),v from wide_copy order by k;
select left(k,4),length(k),v from wide_src where v in (1,300,301,302) order by k;

-- Several independent INSERT writers at the row threshold, then fresh readers.
create table inserted_a(id int primary key, v int);
create table inserted_b like inserted_a;
begin;
insert into inserted_a select result,result*10 from generate_series(1,5000)g;
insert into inserted_b select result,-result from generate_series(1,5001)g;
update inserted_a set v=-v where id in (1,2500,5000);
delete from inserted_b where id in (1,2500,5001);
commit;
-- Symmetric missing/unexpected row checks compare every row to independent formulae.
select a.id,a.v from inserted_a a where a.v<>case when a.id in (1,2500,5000) then -a.id*10 else a.id*10 end or a.id not between 1 and 5000 order by a.id;
select g.result from generate_series(1,5000)g left join inserted_a a on a.id=g.result where a.id is null order by g.result;
select b.id,b.v from inserted_b b where b.v<>-b.id or b.id not between 2 and 5000 or b.id=2500 order by b.id;
select g.result from generate_series(2,5000)g left join inserted_b b on b.id=g.result where g.result<>2500 and b.id is null order by g.result;
select id,v from inserted_a where id in (1,2,2499,2500,2501,4999,5000) order by id;
select id,v from inserted_b where id in (1,2,2499,2500,2501,4999,5000,5001) order by id;
set session transaction_isolation=default;
drop database clone_commit_spill_branch;
drop database clone_commit_spill;
