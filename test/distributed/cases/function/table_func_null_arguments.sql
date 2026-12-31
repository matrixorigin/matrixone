-- A NULL argument of a table function gives rows or a clear error, also when
-- it comes from an outer query or a constant NULL column.
drop table if exists null_args;
create table null_args(id bigint primary key, path varchar(100), cmd varchar(20));
insert into null_args values (1, 'table_func_null_arguments.null_args', 'get'), (2, null, null);

-- table_stats: the path is required; a NULL command or argument is the default
select table_name from table_stats(null) g;
select table_name from table_stats(cast(null as varchar)) g;
select table_name from table_stats(cast(null as int)) g;
select g.table_name from (select cast(null as varchar) as k) o cross apply table_stats(o.k) g;
select g.table_name from (select cast(null as varchar) as k) o outer apply table_stats(o.k) g;
select o.id, g.table_name from null_args o cross apply table_stats(o.path) g where o.id = 1;
select o.id, g.table_name from null_args o cross apply table_stats(o.path) g where o.id = 2;
select o.id, g.table_name from null_args o cross apply table_stats('table_func_null_arguments.null_args', o.cmd) g order by o.id;
select g.table_name from (select cast(null as varchar) as k) o cross apply table_stats('table_func_null_arguments.null_args', o.k, o.k) g;
select table_name from table_stats('table_func_null_arguments.null_args', null, null) g;
select table_name from table_stats('table_func_null_arguments.null_args', cast(null as int), cast(null as int)) g;
select table_name from table_stats('table_func_null_arguments.null_args', 'patch', null) g;

-- metadata_scan: both arguments are required
select count(*) as n from metadata_scan(null, '*') g;
select count(*) as n from metadata_scan('table_func_null_arguments.null_args', null) g;
select count(*) as n from metadata_scan('table_func_null_arguments.null_args.#', null) g;
select g.col_name from (select cast(null as varchar) as k) o cross apply metadata_scan(o.k, 'id') g;
select g.col_name from (select cast(null as varchar) as k) o cross apply metadata_scan('table_func_null_arguments.null_args', o.k) g;

-- index builds
select g.* from (select cast(null as bigint) as k) o cross apply fulltext_index_tokenize('{}', 23, o.k, 'abc') g;
select g.* from (select 7 as k) o cross apply fulltext_index_tokenize('{}', 23, o.k, 'abc') g;
select g.* from (select cast(null as varchar) as k) o cross apply fulltext2_create('{}', o.k, 1, 'a') g;
select g.* from (select cast(null as varchar) as k) o cross apply fulltext2_compact(o.k, 'a', 'b', '1') g;
select g.* from (select cast(null as varchar) as k) o cross apply fulltext2_compact('a', 'b', 'c', o.k) g;
select g.* from (select cast(null as varchar) as k) o cross apply fulltext2_compact('a', 'b', 'c', '1', o.k) g;
select g.* from (select cast(null as varchar) as k) o cross apply fulltext2_compact('a', 'b', 'c', '1', 'true', o.k) g;
select g.* from (select cast(null as varchar) as k) o cross apply hnsw_create('{"op_type":"vector_l2_ops","m":"16"}', o.k) g;
select g.* from (select cast(null as varchar) as k) o cross apply ivf_create('{"lists":"1","op_type":"vector_l2_ops"}', o.k) g;
drop table null_args;
