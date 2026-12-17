-- CAGRA and IVF-PQ take a literal query vector only: a filtered top-k whose query vector
-- comes from a provider row keeps the exact sort in every mode (#34376). A literal query
-- vector uses the index. 1% of the rows have category = 49.
drop database if exists vector_cuvs_provider_query_vector;
create database vector_cuvs_provider_query_vector;
use vector_cuvs_provider_query_vector;
set experimental_cagra_index = 1;
set experimental_ivfpq_index = 1;
create table t_cagra(id bigint primary key, category int not null, v vecf32(8));
insert into t_cagra select result, result % 50, cast(concat('[', result, ',0,0,0,0,0,0,0]') as vecf32(8)) from generate_series(1, 5000, 1) g;
create table t_cagra_inc like t_cagra;
insert into t_cagra_inc select * from t_cagra;
create table t_ivfpq like t_cagra;
insert into t_ivfpq select * from t_cagra;
create table t_ivfpq_inc like t_cagra;
insert into t_ivfpq_inc select * from t_cagra;
create index i_cagra using cagra on t_cagra(v) op_type 'vector_l2_ops' intermediate_graph_degree=16 graph_degree=8;
create index i_cagra_inc using cagra on t_cagra_inc(v) op_type 'vector_l2_ops' intermediate_graph_degree=16 graph_degree=8 include(category);
create index i_ivfpq using ivfpq on t_ivfpq(v) op_type 'vector_l2_ops' lists=8 m=8 bits_per_code=8;
create index i_ivfpq_inc using ivfpq on t_ivfpq_inc(v) op_type 'vector_l2_ops' lists=8 m=8 bits_per_code=8 include(category);
create table qv(name varchar(10) primary key, v vecf32(8) not null);
insert into qv values ('lo', '[0,0,0,0,0,0,0,0]'), ('hi', '[4001,0,0,0,0,0,0,0]');
-- t_cagra: a literal query vector uses the index
-- @separator:table
-- @regex("Vector Index Scan on", true)
explain select id from t_cagra where category = 49 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre';
select group_concat(id order by id) from (select id from t_cagra where category = 49 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre') x;
-- t_cagra: a query vector from a provider row keeps the exact sort
-- @separator:table
-- @regex("CROSS APPLY", false)
-- @regex("Vector Index Scan", false)
-- @regex("Sort Key: l2_distance", true)
explain select d.id from t_cagra d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre';
-- @separator:table
-- @regex("CROSS APPLY", false)
-- @regex("Vector Index Scan", false)
-- @regex("Sort Key: l2_distance", true)
explain select d.id from t_cagra d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto';
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5) x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5) x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
-- t_cagra: a provider of several rows
select group_concat(id order by id) from (select d.id from t_cagra d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_cagra d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
-- t_cagra: no qualifying row
select count(*) from (select d.id from t_cagra d join qv on qv.name = 'lo' where d.category = 99 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
-- t_cagra_inc: a literal query vector uses the index
-- @separator:table
-- @regex("Vector Index Scan on", true)
explain select id from t_cagra_inc where category = 49 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre';
select group_concat(id order by id) from (select id from t_cagra_inc where category = 49 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre') x;
-- t_cagra_inc: a query vector from a provider row keeps the exact sort
-- @separator:table
-- @regex("CROSS APPLY", false)
-- @regex("Vector Index Scan", false)
-- @regex("Sort Key: l2_distance", true)
explain select d.id from t_cagra_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre';
-- @separator:table
-- @regex("CROSS APPLY", false)
-- @regex("Vector Index Scan", false)
-- @regex("Sort Key: l2_distance", true)
explain select d.id from t_cagra_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto';
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5) x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5) x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
-- t_cagra_inc: a provider of several rows
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_cagra_inc d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
-- t_cagra_inc: no qualifying row
select count(*) from (select d.id from t_cagra_inc d join qv on qv.name = 'lo' where d.category = 99 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
-- t_ivfpq: a literal query vector uses the index
-- @separator:table
-- @regex("Vector Index Scan on", true)
explain select id from t_ivfpq where category = 49 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre';
select group_concat(id order by id) from (select id from t_ivfpq where category = 49 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre') x;
-- t_ivfpq: a query vector from a provider row keeps the exact sort
-- @separator:table
-- @regex("CROSS APPLY", false)
-- @regex("Vector Index Scan", false)
-- @regex("Sort Key: l2_distance", true)
explain select d.id from t_ivfpq d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre';
-- @separator:table
-- @regex("CROSS APPLY", false)
-- @regex("Vector Index Scan", false)
-- @regex("Sort Key: l2_distance", true)
explain select d.id from t_ivfpq d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto';
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5) x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5) x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
-- t_ivfpq: a provider of several rows
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_ivfpq d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
-- t_ivfpq: no qualifying row
select count(*) from (select d.id from t_ivfpq d join qv on qv.name = 'lo' where d.category = 99 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
-- t_ivfpq_inc: a literal query vector uses the index
-- @separator:table
-- @regex("Vector Index Scan on", true)
explain select id from t_ivfpq_inc where category = 49 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre';
select group_concat(id order by id) from (select id from t_ivfpq_inc where category = 49 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre') x;
-- t_ivfpq_inc: a query vector from a provider row keeps the exact sort
-- @separator:table
-- @regex("CROSS APPLY", false)
-- @regex("Vector Index Scan", false)
-- @regex("Sort Key: l2_distance", true)
explain select d.id from t_ivfpq_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre';
-- @separator:table
-- @regex("CROSS APPLY", false)
-- @regex("Vector Index Scan", false)
-- @regex("Sort Key: l2_distance", true)
explain select d.id from t_ivfpq_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto';
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5) x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'lo' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=iterative') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=auto') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=post') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5) x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'hi' where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
-- t_ivfpq_inc: a provider of several rows
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
select group_concat(id order by id) from (select d.id from t_ivfpq_inc d join qv where d.category = 49 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=force') x;
-- t_ivfpq_inc: no qualifying row
select count(*) from (select d.id from t_ivfpq_inc d join qv on qv.name = 'lo' where d.category = 99 order by l2_distance(d.v, qv.v) limit 5 by rank with option 'mode=pre') x;
drop database vector_cuvs_provider_query_vector;
