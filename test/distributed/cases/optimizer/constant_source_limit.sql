drop database if exists constant_source_limit;
create database constant_source_limit;
use constant_source_limit;
create table distinct_input (k bigint not null primary key, v bigint not null);
create table distinct_empty (k bigint not null primary key);

-- A constant tuple still needs a witness row.
-- @metacmp(true)
select distinct 1 as c, null as n, 'fixed' as s from distinct_empty;
insert into distinct_input select result, result from generate_series(1,8192) as g;
select distinct 1 as c from distinct_input;
-- @regex("Aggregate",false)
-- @regex("Limit: 1",true)
explain verbose select distinct 1 as c from distinct_input;
-- @regex("group CallNum:",false)
-- @regex("limit CallNum:.*OutRows:1 ",true)
explain phyplan analyze select distinct 1 as c from distinct_input;

insert into distinct_input select result, result from generate_series(8193,16384) as g;
select distinct 1 as c from distinct_input;
-- @regex("group CallNum:",false)
-- @regex("limit CallNum:.*OutRows:1 ",true)
explain phyplan analyze select distinct 1 as c from distinct_input;
prepare distinct_literals from 'select distinct 1 as c, null as n, ''fixed'' as s from distinct_input';
-- @metacmp(true)
execute distinct_literals;
-- @metacmp(true)
execute distinct_literals;
deallocate prepare distinct_literals;
select distinct 1 as c from distinct_input limit 5;
select distinct 1 as c from distinct_input limit 0;
select distinct 1 as c from distinct_input limit 1 offset 1;
-- @regex("Aggregate",true)
explain select distinct 1 as c from distinct_input where k > 0;
-- @regex("Aggregate",true)
explain select distinct 1 as c from distinct_input order by c;
-- @regex("Aggregate",true)
explain select distinct 1 as c, v from distinct_input;

-- Check source work and results on both sides of a batch boundary.
select sum(result) as s from (select result from generate_series(1,8192) as g limit 4097) as bounded;
-- @regex("tablefunction CallNum:.*InRows:0 OutRows:4097 ",true)
explain phyplan analyze select sum(result) as s from (select result from generate_series(1,8192) as g limit 4097) as bounded;
select sum(result) as s from (select result from generate_series(1,16384) as g limit 8193) as bounded;
-- @regex("tablefunction CallNum:.*InRows:0 OutRows:8193 ",true)
explain phyplan analyze select sum(result) as s from (select result from generate_series(1,16384) as g limit 8193) as bounded;
-- Parallel producers may deliver different prefixes, but the global limit is shared.
select count(*) as n, count(distinct result) as distinct_n, min(result) >= 1 and max(result) <= 320000 as in_range from (select result from generate_series(1,320000) as g limit 8193) as bounded;
prepare series_limit from 'select sum(result) as s from (select result from generate_series(16384,1) as g limit 8193) as bounded';
execute series_limit;
execute series_limit;
deallocate prepare series_limit;
select result from generate_series(1,2) as g limit 5;
select result from generate_series(9223372036854775805,9223372036854775807) as g limit 2;
select result from generate_series(1,3) as g limit 1 offset 1;
select result from generate_series(1,3) as g order by result desc limit 1;
select result from generate_series(1,3) as g where result > 2 limit 1;
select result from generate_series(3,1,1) as g limit 1;
select result from generate_series(1,3,0) as g limit 1;
select sql_calc_found_rows result from generate_series(1,3) as g limit 1;
select found_rows() as n;

-- Mixed-key Top may elide only a prefix proven equal for the compared rows.
set session max_dop=1;
select result from generate_series(1,8) as g order by repeat('fixed',2),result limit 1;
select result from generate_series(1,8) as g order by result limit 1;
-- @regex("Sort Key: .*INTERNAL, g.result INTERNAL",true)
explain select result from generate_series(1,8) as g order by repeat('fixed',2),result limit 1;
-- Later keys break ties deterministically even when the prefix is constant.
select result from generate_series(1,6) as g order by repeat('fixed',2),result%2,result desc limit 3;
select result from generate_series(1,6) as g order by repeat('fixed',2),result limit 2 offset 1;
-- DESC keeps its default NULLS LAST collation; the final key orders NULL ties.
select result from generate_series(1,6) as g order by repeat('fixed',2) desc,case when result%3=0 then null else cast(result as char) end desc,result limit 5;
select count(*) as n, count(distinct result) as distinct_n, min(result) >= 1 and max(result) <= 3 as in_domain from (select result from generate_series(1,3) as g order by repeat('fixed',2),repeat('same',2) limit 2) as all_constant;
prepare constant_prefix from 'select result from generate_series(1,6) as g order by repeat(?,2),result limit 1';
set @prefix_a='a';
execute constant_prefix using @prefix_a;
set @prefix_b='b';
execute constant_prefix using @prefix_b;
deallocate prepare constant_prefix;
-- Expression evaluation and its errors are not removed with comparator work.
select result from generate_series(1,5) as g order by json_extract(case when result=2 then 'bad' else '{}' end,'$'),result limit 1;
set session max_dop=default;
drop database constant_source_limit;
