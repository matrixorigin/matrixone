-- A group compares CHAR values without their trailing spaces. When the group
-- is hash-shuffled on a CHAR key, the shuffle must route by the same identity,
-- or two spellings of one value reach different owners and form two groups.
-- Every value below is stored twice, bare and with two trailing spaces; with
-- 2.5M values the aggregate is over the hash-shuffle threshold.
drop database if exists char_shuffle_group_bvt;
create database char_shuffle_group_bvt;
use char_shuffle_group_bvt;
create table t (id bigint primary key, ch char(12), v int);
insert into t select result, if(result % 2 = 0, concat('k', result div 2), concat('k', result div 2, '  ')), 1 from generate_series(0, 4999999) g;
-- Keep the row count and NDV independent of flush timing.
-- @ignore:7,8,10
analyze table t(id, ch, v) fullscan;
-- Control: the same count through an expression key, which is never the shuffle key.
select count(*) as distinct_values from (select rtrim(ch) as r from t group by rtrim(ch)) g;
select count(*) as group_count, sum(if(c = 2, 1, 0)) as pairs, sum(c) as total_rows from (select ch, count(*) as c from t group by ch) g;
select count(*) as distinct_rows from (select distinct ch from t) d;
select count(distinct ch) as distinct_count from t;
-- Both spellings of one value fall in one group.
select ch = 'k7' as is_k7, count(*), min(id), max(id) from t where id in (14, 15) group by ch;
drop database char_shuffle_group_bvt;
