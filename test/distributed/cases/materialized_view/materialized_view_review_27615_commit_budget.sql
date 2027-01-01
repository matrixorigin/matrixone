-- A user commit_ts column must remain visible to the incremental decoder.
-- Historical before-images are larger than the tombstone batch that carries
-- their row IDs; a supported delete batch must be applied in bounded chunks.
drop database if exists mv_review_27615_commit_budget;
create database mv_review_27615_commit_budget;
use mv_review_27615_commit_budget;

create table src_commit(id int primary key, k int, commit_ts int);
insert into src_commit values (1, 1, 10);
create materialized view mv_commit refresh fast on change as select k, count(commit_ts) c from src_commit group by k;
-- @wait_expect(2, 60)
select count(*) = 1 and min(k) = 1 and min(c) = 1 as initial_commit from mv_commit;
insert into src_commit values (2, 1, 20);
-- @wait_expect(2, 60)
select count(*) = 1 and min(k) = 1 and min(c) = 2 as tail_commit from mv_commit;

create table src_payload(id int primary key, k int, payload varbinary(32768));
insert into src_payload select result, 1, repeat('x', 32768) from generate_series(1, 256) g;
create materialized view mv_payload_fast refresh fast on change as select k, count(payload) c from src_payload group by k;
create materialized view mv_payload_force refresh force on change as select k, count(payload) c from src_payload group by k;
-- @wait_expect(2, 60)
select (select count(*) = 1 and min(c) = 256 from mv_payload_fast) and (select count(*) = 1 and min(c) = 256 from mv_payload_force) as initial_payload;
delete from src_payload where k = 1;
-- @wait_expect(2, 60)
select (select count(*) = 0 from mv_payload_fast) and (select count(*) = 0 from mv_payload_force) as deleted_payload;

drop database mv_review_27615_commit_budget;
