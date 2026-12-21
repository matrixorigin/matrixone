-- An empty join build skips the probe side. A partial aggregate on the probe
-- side starts before the build is known, so its error must not fail the query:
-- one worker and several workers return the same empty result (#35388).
drop database if exists empty_build_partial_agg;
create database empty_build_partial_agg;
use empty_build_partial_agg;
create table t(id bigint primary key, s varchar(20));
insert into t select result, if(result = 1, 'bad', cast(result as varchar)) from generate_series(1, 500000) g;
create table d(k int primary key);
insert into d select result from generate_series(1, 25) g;
-- sleep() returns 0: the build is empty, and slower than the error.
set max_dop = 1;
select sum(x) as one_worker from (select id % 1000 g, sum(cast(s as bigint)) x from t group by id % 1000) a join (select k from d where sleep(0.04) = 1) b on a.g = b.k;
select sum(x) as one_worker from (select id % 1000 g, sum(cast(s as bigint)) x from t group by id % 1000) a join (select k from d where sleep(0.04) = 1) b on a.g < b.k;
-- Other column names, or the session reuses its cached one-worker plans.
set max_dop = 4;
select sum(x) as four_workers from (select id % 1000 g, sum(cast(s as bigint)) x from t group by id % 1000) a join (select k from d where sleep(0.04) = 1) b on a.g = b.k;
select sum(x) as four_workers from (select id % 1000 g, sum(cast(s as bigint)) x from t group by id % 1000) a join (select k from d where sleep(0.04) = 1) b on a.g < b.k;
set max_dop = 0;
drop database empty_build_partial_agg;
