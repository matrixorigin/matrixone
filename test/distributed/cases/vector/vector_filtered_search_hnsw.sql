-- HNSW pre-filtering and auto (#28988). mode=pre searches only the keys of the filtered rows
-- (a SEMI join with a membership runtime filter), so a filter that rejects every nearest
-- row still returns the qualifying nearest rows. Each query is compared with mode=force,
-- the exact path on the same table. The l2 table has five sub-indexes.
drop database if exists vector_filtered_search_hnsw;
create database vector_filtered_search_hnsw;
use vector_filtered_search_hnsw;

set experimental_hnsw_index = 1;

-- ids 1..500 have category 0, 501..1000 category 1; tag is NULL on every 3rd row
create table t_l2(id bigint primary key, category int not null, tag int, v vecf32(2));
insert into t_l2 select result, if(result <= 500, 0, 1), if(result % 3 = 0, null, result % 10), cast(concat('[', result, ',0]') as vecf32(2)) from generate_series(1, 1000, 1) g;
create index i_l2 using hnsw on t_l2(v) op_type 'vector_l2_ops' max_index_capacity 200;

create table t_cos(id bigint primary key, category int not null, v vecf32(2));
insert into t_cos select result, if(result <= 500, 0, 1), normalize_l2(cast(concat('[1,', result / 1000, ']') as vecf32(2))) from generate_series(1, 1000, 1) g;
create index i_cos using hnsw on t_cos(v) op_type 'vector_cosine_ops';

-- the issue fixture: every nearest row fails the filter
-- @separator:table
-- @regex("Join Type: SEMI", true)
-- @regex("Vector Index Scan on", true)
explain select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre';
-- without an option the query runs auto, which searches the qualifying keys
select count(*) from (select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10) x;
select group_concat(id order by id) from (select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_cos where category = 1 order by cosine_distance(v, '[1,0]') limit 10 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_cos where category = 1 order by cosine_distance(v, '[1,0]') limit 10 by rank with option 'mode=force') x;

-- qualifying row counts: none, fewer than k, exactly k, more than k
select count(*) from (select id from t_l2 where category = 9 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_l2 where id in (3, 700, 999) order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_l2 where id between 991 and 1000 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_l2 where id % 7 = 0 order by l2_distance(v, '[500,0]') limit 6 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_l2 where id % 7 = 0 order by l2_distance(v, '[500,0]') limit 6 by rank with option 'mode=force') x;

-- combined and NULL predicates
select group_concat(id order by id) from (select id from t_l2 where category = 1 and (tag = 4 or tag is null) order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_l2 where category = 1 and (tag = 4 or tag is null) order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=force') x;

-- LIMIT with OFFSET
select group_concat(id order by id) from (select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 5 offset 5 by rank with option 'mode=pre') x;

-- prepared LIMIT
prepare s from 'select group_concat(id order by id) from (select id from t_l2 where category = 1 order by l2_distance(v, ''[0,0]'') limit ? by rank with option ''mode=pre'') x';
set @k = 3;
execute s using @k;
set @k = 7;
execute s using @k;
deallocate prepare s;

-- mode=iterative widens the search in rounds; mode=include is an alias of mode=iterative
select group_concat(id order by id) from (select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative', 'max_itopk=10') x;
select group_concat(id order by id) from (select id from t_cos where category = 1 order by cosine_distance(v, '[1,0]') limit 10 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t_l2 where id % 7 = 0 order by l2_distance(v, '[500,0]') limit 6 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=include') x;

-- mode=auto: with a filter, iterative PRE (an exact search over at most
-- vector_membership_ratio of the table's rows); the flush gives the planner the table statistics that
-- keep auto from choosing force for a small table
select mo_ctl('dn', 'flush', 'vector_filtered_search_hnsw.t_l2');
-- @separator:table
-- @regex("Adaptive Top", false)
-- @regex("Join Type: SEMI", true)
explain select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=auto';
-- every nearest row fails the filter: auto returns the qualifying nearest rows
select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=auto';
-- most rows pass the filter
select id from t_l2 where category = 0 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=auto';
select id from t_l2 where id % 7 = 0 order by l2_distance(v, '[500,0]') limit 6 by rank with option 'mode=auto';
-- without a filter auto runs one index search
-- @separator:table
-- @regex("Adaptive Top", false)
-- @regex("Join Type: SEMI", false)
explain select id from t_l2 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=auto';
select id from t_l2 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=auto';
-- inside an outer query auto runs iterative PRE
-- @separator:table
-- @regex("Adaptive Top", false)
-- @regex("Vector Index Scan on", true)
explain select group_concat(id order by id) from (select id from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=auto') x;
-- more than one output column: auto runs iterative PRE
-- @separator:table
-- @regex("Adaptive Top", false)
-- @regex("Vector Index Scan on", true)
explain select id, category from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=auto';
select id, category from t_l2 where category = 1 order by l2_distance(v, '[0,0]') limit 3 by rank with option 'mode=auto';
-- prepared LIMIT
prepare s from 'select id from t_l2 where category = 1 order by l2_distance(v, ''[0,0]'') limit ? by rank with option ''mode=auto''';
set @k = 4;
execute s using @k;
deallocate prepare s;

-- A sequence filter in pre and iterative is evaluated once per row: the query runs the
-- exact sort. Each mode uses its own sequence; force is the control.
create table t_seq(id bigint primary key, v vecf32(2));
insert into t_seq values (1, '[1,0]');
create index i_seq using hnsw on t_seq(v) op_type 'vector_l2_ops';
create sequence s_pre start with 1;
select id from t_seq where nextval('s_pre') = '1' order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=pre';
select currval('s_pre');
create sequence s_iterative start with 1;
select id from t_seq where nextval('s_iterative') = '1' order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative';
select currval('s_iterative');
create sequence s_force start with 1;
select id from t_seq where nextval('s_force') = '1' order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=force';
select currval('s_force');

-- a secondary index on the filtered column: the row fetch reads only the candidate rows
-- (candidate-key runtime filter on the base scan), never a join through the index
create table t_sec(id bigint primary key, category int not null, v vecf32(2), key k_cat(category));
insert into t_sec select result, result % 50, cast(concat('[', result, ',0]') as vecf32(2)) from generate_series(1, 5000, 1) g;
create index i_sec using hnsw on t_sec(v) op_type 'vector_l2_ops';
-- @separator:table
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_sec.id", true)
explain select category, id, l2_distance(v, '[0,0]') as d from t_sec where category = 3 order by d limit 5 by rank with option 'mode=post';
-- @separator:table
-- @regex("Join Type: INDEX", false)
explain select category, id, l2_distance(v, '[0,0]') as d from t_sec where category = 3 order by d limit 5 by rank with option 'mode=pre';
select group_concat(id order by id) from (select id from t_sec where category = 3 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select id from t_sec where category = 3 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=force') x;

-- a query vector from a provider row: APPLY searches per row with the membership of the
-- filtered rows (#34376), so every mode but post fills the page from qualifying rows
create table t_prov(id bigint primary key, category int not null, v vecf32(2));
insert into t_prov select result, result % 50, cast(concat('[', result, ',0]') as vecf32(2)) from generate_series(1, 5000, 1) g;
create index i_prov using hnsw on t_prov(v) op_type 'vector_l2_ops';
create table qv(name varchar(10) primary key, v vecf32(2) not null);
insert into qv values ('lo', '[0,0]'), ('hi', '[4001,0]');
-- @separator:table
-- @regex("CROSS APPLY", true)
-- @regex("Join Type: SEMI", true)
-- @regex("Vector Index Scan on", true)
explain select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre';
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre';
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative';
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto';
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5;
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force';
-- post filters the unfiltered candidates after the search: a short page
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post';
-- a provider of several rows keeps the exact sort: only a provider of at most one row
-- runs the search per row (#29702)
-- @separator:table
-- @regex("CROSS APPLY", false)
explain select d.id from t_prov d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre';
select d.id from t_prov d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre';
select d.id from t_prov d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force';
-- no qualifying row
select d.id from t_prov d join qv on qv.name = 'lo' where d.category = 99 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre';

-- Equal distances can leave a graph search short even after it requests every row.
-- The default and explicit auto search must cover every qualifying key (#36281).
create table t_same(id bigint primary key, v vecf32(2));
insert into t_same select result, cast('[1,1]' as vecf32(2)) from generate_series(1,8192,1) g;
create index i_same using hnsw on t_same(v) op_type 'vector_l2_ops';
select count(*), count(distinct id), min(id), max(id) from (select id from t_same where id between 1 and 4096 order by l2_distance(v, '[1,1]') limit 4096 by rank with option 'mode=auto') x;
select count(*), count(distinct id), min(id), max(id) from (select id from t_same where id between 1 and 4096 order by l2_distance(v, '[1,1]') limit 8192) x;

drop database vector_filtered_search_hnsw;
