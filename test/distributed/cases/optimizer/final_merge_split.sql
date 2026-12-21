-- A local multi-lane aggregate over a count(distinct) stage ends in a final
-- merge of partial groups. When the key NDVs from statistics bound enough
-- partial rows, the partials are routed by key hash to several merge owners.
-- Equal keys must still meet in one owner: CHAR values with and without
-- trailing spaces and NULL keys; utf8mb4_general_ci text that differs only in
-- case keeps the groups of the single merge. Only lanes and owners change, so
-- every result is the single-merge result.
drop database if exists final_merge_split_bvt;
create database final_merge_split_bvt;
use final_merge_split_bvt;
create table t (id bigint primary key, k1 int, k2 char(8), k3 varchar(10), d int);
insert into t select result,
  if(result % 997 = 0, null, result % 1000),
  concat('c', result % 300, if((result div 3000) % 2 = 0, '  ', '')),
  concat(if((result div 6000) % 2 = 0, 'K', 'k'), result % 200),
  result % 5000
from generate_series(0, 599999) g;
-- Keep the row count and NDV independent of flush timing.
-- @ignore:7,8,10
analyze table t(id, k1, k2, k3, d) fullscan;
select count(*) as group_count, sum(cd) as distinct_sum, sum(n) as total_rows, sum(s) as d_sum
from (select k1, k2, k3, count(distinct d) as cd, count(*) as n, sum(d) as s from t group by k1, k2, k3) g;
select count(*) as total_rows, sum(d) as d_sum, count(distinct k1, rtrim(k2), k3) as key_count,
  count(distinct rtrim(k2), k3) as null_key_count from t where k1 is not null or rtrim(k2) is not null;
select count(*) as null_k1_groups from (select distinct rtrim(k2), k3 from t where k1 is null) g;
-- Every group holds both spellings of its CHAR key; NULL keys form one group
-- per remaining key, and K/k spellings of k3 share all other keys.
select k1, rtrim(k2) as k2, k3, count(distinct d) as cd, count(*) as n, min(id), max(id)
from t where k1 is null or k1 in (2, 4) group by k1, k2, k3 order by k1, k2, k3, min(id) limit 12;
select rtrim(k2) as k2, k3, count(distinct d) as cd, count(*) as n, min(id) from t where k1 = 6 group by k1, k2, k3 order by k3, min(id) limit 6;
drop database final_merge_split_bvt;
