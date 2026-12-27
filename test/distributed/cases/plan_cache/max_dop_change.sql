drop database if exists plan_cache_max_dop;
create database plan_cache_max_dop;
use plan_cache_max_dop;
set @saved_max_dop = @@max_dop;
create table t (a bigint, b bigint);
insert into t select result, result % 1000 from generate_series(1, 1000000) g;

-- A prepared statement keeps its plan until a plan dependency changes.
-- SET max_dop must rebuild it, in both directions.
set max_dop = 2;
prepare s1 from 'explain phyplan select sum(a), max(b) from t';
-- @regex("mcpu: 2,", true)
execute s1;
set max_dop = 1;
-- @regex("mcpu: 1,", true)
-- @regex("mcpu: 2,", false)
execute s1;
set max_dop = 2;
-- @regex("mcpu: 2,", true)
execute s1;
deallocate prepare s1;

-- The same query text keeps its results when max_dop changes between runs.
set max_dop = 1;
select sum(a), max(b) from t;
set max_dop = 2;
select sum(a), max(b) from t;
set max_dop = 1;
select sum(a), max(b) from t;

set max_dop = @saved_max_dop;
drop database plan_cache_max_dop;
