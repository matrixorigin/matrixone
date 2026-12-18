-- @suite
-- @case
-- @desc: RENAME TABLE preserves quoted catalog names in its metadata transaction (#29864).
-- @label:bvt
drop database if exists rename_transaction;
create database rename_transaction;
use rename_transaction;
-- Legal quoted names must survive the idxcron metadata update even without jobs (#29864).
create table `old\`(id int);
insert into `old\` values(7);
rename table `old\` to `new\`;
select id from `new\`;
drop table `new\`;
drop database rename_transaction;
