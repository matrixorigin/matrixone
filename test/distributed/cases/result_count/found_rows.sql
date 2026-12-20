drop database if exists found_rows_regression;
create database found_rows_regression;
use found_rows_regression;

create table t(id bigint);
insert into t select result from generate_series(1, 100000, 1) g;

-- Without LIMIT, both the returned and saved counts are the complete result.
select sql_calc_found_rows id from t where id <= 3 order by id;
select found_rows() as calc_without_limit;

-- LIMIT 0 must still scan the complete qualifying input.
select sql_calc_found_rows id from t limit 0;
select found_rows() as after_zero;
select sql_calc_found_rows * from t limit 0;
select found_rows() as after_star_zero;

select sql_calc_found_rows id from t where id <= 2 union all select id from t where id between 3 and 5 order by id limit 1;
select found_rows() as after_union;

-- The final coordinator owns counting across parallel and remote scan scopes.
select sql_calc_found_rows id from t order by id limit 2;
select found_rows() as after_parallel;

-- OFFSET changes the rows returned, not the complete qualifying count.
select sql_calc_found_rows id from t order by id limit 2 offset 10;
select found_rows() as after_offset;

-- An empty qualifying result publishes zero rather than retaining stale state.
select sql_calc_found_rows id from t where id < 0 limit 1;
select found_rows() as after_empty;

-- Nested semantic limits must not own or publish the outer FOUND_ROWS count.
select sql_calc_found_rows *
from (select id from t order by id limit 5) d
where id <= 3
limit 1;
select found_rows() as after_derived_limit;

with d as (select id from t order by id limit 7)
select sql_calc_found_rows * from d where id <= 4 limit 1;
select found_rows() as after_cte_limit;

-- Pagination confined to a derived table or CTE bounds the outer result. It
-- must not be mistaken for final-result pagination when the outer SELECT has
-- no explicit LIMIT/OFFSET.
select sql_calc_found_rows *
from (select id from t order by id limit 5) d;
select found_rows() as after_derived_only_limit;

with d as (select id from t order by id limit 7)
select sql_calc_found_rows * from d;
select found_rows() as after_cte_only_limit;

-- A cached prepared pipeline must initialize FOUND_ROWS state on every execute.
prepare ps_plain from 'select id from t order by id limit 2';
execute ps_plain;
select found_rows() as prepared_after_plain;
deallocate prepare ps_plain;

prepare ps_found_rows from 'select sql_calc_found_rows id from t order by id limit 1';
execute ps_found_rows;
select found_rows() as after_prepared_first;
execute ps_found_rows;
select found_rows() as after_prepared_second;
deallocate prepare ps_found_rows;

prepare ps_nested_found_rows from 'select sql_calc_found_rows * from (select id from t order by id limit 5) d where id <= 3 limit 1';
execute ps_nested_found_rows;
select found_rows() as after_nested_prepared_first;
execute ps_nested_found_rows;
select found_rows() as after_nested_prepared_second;
deallocate prepare ps_nested_found_rows;

-- Ordered regular-index Top-K pushdown must not truncate the stream counted by
-- SQL_CALC_FOUND_ROWS.
create table indexed_t(id bigint primary key, grp int, index idx_grp(grp));
insert into indexed_t values (1, 1), (2, 1), (3, 1), (4, 2);
select sql_calc_found_rows id from indexed_t where grp = 1 order by id limit 1;
select found_rows() as after_ordered_index;

-- FOUND_ROWS() itself must be evaluated on the coordinator when the scan is
-- distributed to remote CNs.
select sql_calc_found_rows id from t where id <= 3 order by id limit 1;
select found_rows(), id from t where id <= 3 order by id;

select id from t order by id limit 2;
select found_rows() as after_plain;

select id from t where id <= 3 order by id;
select found_rows() as plain_without_limit;

-- Status statements and failed queries do not overwrite the last successful
-- result-set count.
select id from t order by id limit 2;
create table status_does_not_replace_found_rows(id int);
select found_rows() as after_status;

-- SET expression evaluation runs an internal derived SELECT. Neither a
-- literal expression nor a scalar-subquery expression may replace the last
-- user-visible result-set count.
select sql_calc_found_rows id from t where id <= 5 order by id limit 1;
set @found_rows_literal = 1;
select found_rows() as after_set_literal;

select sql_calc_found_rows id from t where id <= 5 order by id limit 1;
set @found_rows_subquery = (select 1);
select found_rows() as after_set_subquery;

select id from t order by id limit 2;
-- @regex("does not exist",true)
select * from missing_found_rows_table;
select found_rows() as after_error;


-- Ordinary pagination counts the actual outer prefix and the page.
select id from t where id <= 100 order by id limit 50,10;
select found_rows() as plain_prefix;
select id from t where id <= 3 order by id limit 5 offset 2;
select found_rows() as plain_short;
select id from t where id <= 3 limit 5 offset 10;
select found_rows() as plain_past_end;
select id from t where id <= 3 order by id limit 0 offset 1;
select found_rows() as plain_zero;
select id from (select id from t order by id limit 2 offset 3) d order by id;
select found_rows() as inner_prefix_excluded;
prepare pp from 'select id from t where id <= 100 order by id limit ?,?';
set @skip = 50, @take = 10;
execute pp using @skip, @take;
select found_rows() as prepared_prefix;
deallocate prepare pp;

-- Count the final groups or set before applying the outer page.
select sql_calc_found_rows grp from indexed_t group by grp having count(*) > 1 limit 1;
select found_rows() as group_count;
select sql_calc_found_rows distinct grp from indexed_t order by grp limit 1;
select found_rows() as distinct_count;
select sql_calc_found_rows id from indexed_t where id <= 3 union select id from indexed_t where id >= 2 order by id limit 1;
select found_rows() as union_distinct_count;
select sql_calc_found_rows id from indexed_t where id <= 3 intersect select id from indexed_t where id >= 2 order by id limit 1;
select found_rows() as intersection_count;
select sql_calc_found_rows id from indexed_t where id <= 3 except select id from indexed_t where id >= 2 order by id limit 1;
select found_rows() as difference_count;
(select sql_calc_found_rows id from indexed_t order by id limit 2) union all (select id from indexed_t order by id desc limit 1) order by id limit 1;
select found_rows() as arm_pages;

-- A status response preserves the prior count. RETURNING owns its spool.
select sql_calc_found_rows id from indexed_t order by id limit 1;
set @previous_count = found_rows();
do found_rows();
perform select sql_calc_found_rows id from indexed_t where id <= 3 limit 1;
select @previous_count as saved, found_rows() as still_saved;
insert into indexed_t values (5, 3), (6, 3) returning grp;
select found_rows() as insert_returning;
update indexed_t set grp = 4 where id > 4 returning grp;
select found_rows() as update_returning;
delete from indexed_t where id > 6 returning grp;
select found_rows() as delete_returning;
create procedure count_page() 'begin select sql_calc_found_rows id from indexed_t where id <= 3 order by id limit 1; set @body_total = found_rows(); end';
call count_page();
select @body_total as in_body, found_rows() as after_call;
drop procedure count_page;
create procedure bad_do_page() 'begin select sql_calc_found_rows id from indexed_t where id <= 3 order by id limit 1; do @seen_bad := missing_local; end';
create procedure good_do_page() 'begin declare local_v int default 40; select sql_calc_found_rows id from indexed_t where id <= 3 order by id limit 1; do @seen_local := local_v, @seen_found := found_rows(); end';
select sql_calc_found_rows id from indexed_t order by id limit 1;
set @seen_bad = 'untouched';
-- @regex("does not exist",true)
call bad_do_page();
select @seen_bad as bad_var, found_rows() as after_bad_do;
call good_do_page();
select @seen_local as do_local, @seen_found as do_found, found_rows() as after_good_do;
drop procedure good_do_page;
drop procedure bad_do_page;
-- CTAS must observe the preceding result's FOUND_ROWS() (both top-level and
-- procedure-private) without publishing child counts back to the caller.
select sql_calc_found_rows id from indexed_t order by id limit 1;
create table ctas_found_rows as select found_rows() as n;
select found_rows() as after_ctas;
select n from ctas_found_rows;
select sql_calc_found_rows id from indexed_t order by id limit 1;
create table ctas_found_rows_multi as select found_rows() as n, id from indexed_t where id <= 2 order by id;
select found_rows() as after_ctas_multi;
select n, id from ctas_found_rows_multi order by id;
create procedure proc_ctas_found_rows() 'begin select sql_calc_found_rows id from indexed_t where id <= 3 order by id limit 1; create table proc_ctas_saved as select found_rows() as n; set @after_proc_ctas = found_rows(); end';
call proc_ctas_found_rows();
select @after_proc_ctas as in_proc_after_ctas, found_rows() as caller_after_proc_ctas;
select n from proc_ctas_saved;
drop procedure proc_ctas_found_rows;
drop table proc_ctas_saved;
drop table ctas_found_rows_multi;
drop table ctas_found_rows;
drop database found_rows_regression;
