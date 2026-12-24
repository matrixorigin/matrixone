-- @suite
-- @setup
drop user if exists issue_32869_reader;
drop role if exists issue_32869_role;
drop database if exists test_issue_32869;
create database test_issue_32869;
use test_issue_32869;
create table outer_rows (a int);
create table inner_rows (d int);
create table restricted_wrapper (d int);
insert into outer_rows values (1), (1), (11), (null);
insert into inner_rows values (4), (99);
insert into restricted_wrapper values (4);
create function issue_32869_identity(x int) returns int language sql as '$1';
create function issue_32869_identity_query(x int) returns int language sql as 'select $1';
create function issue_32869_add_twice(x int) returns int language sql as '$1 + $1';

-- @case
-- @desc:issue #32869 correlated scalar root LIMIT 0 returns a typed NULL per outer row
-- @label:bvt
select o.a, (select o.a from inner_rows i where i.d > o.a limit 0) as filtered_zero
from outer_rows o order by o.a;
select o.a, (select o.a from inner_rows i where i.d > o.a + 1 limit 0) as arithmetic_zero
from outer_rows o order by o.a;
select o.a, (select o.a from inner_rows limit 0) as unfiltered_zero
from outer_rows o order by o.a;
select o.a, (select o.a as inner_alias from inner_rows limit 0) as aliased_zero
from outer_rows o order by o.a;
select o.a, (select cast(o.a as signed) from inner_rows i order by i.d limit 0) as sorted_zero
from outer_rows o order by o.a;
select o.a, (select o.a from inner_rows i where i.d > o.a limit 0 offset 1) as offset_zero
from outer_rows o order by o.a;
select o.a, (select cast(concat(o.a, char(120)) as signed) from inner_rows limit 0) as value_zero
from outer_rows o order by o.a;
select o.a, (select o.a as alias_value from inner_rows i where i.d > o.a order by i.d limit 0) as alias_order_zero
from outer_rows o order by o.a;
-- CTE visibility must only exclude a source that actually resolves to a CTE.
with unused as (select 1) select o.a,
  (select o.a from inner_rows i where i.d > o.a limit 0) as cte_zero
from outer_rows o order by o.a;
with inner_rows as (select 0 as d) select o.a,
  (select o.a from test_issue_32869.inner_rows i where i.d > o.a limit 0) as qualified_zero
from outer_rows o order by o.a;
with unused as (select 1) select o.a,
  (select o.a from inner_rows i where i.d > o.a limit 1) as cte_positive
from outer_rows o order by o.a;
select o.a, issue_32869_identity((select (select o.d from inner_rows i limit 0) from inner_rows o limit 1)) as identity_zero
from outer_rows o order by o.a;
select o.a, issue_32869_identity((select o.a from inner_rows i where i.d > o.a limit 0)) as direct_identity_zero
from outer_rows o order by o.a;
select o.a, issue_32869_identity_query((select o.a from inner_rows i where i.d > o.a limit 0)) as query_identity_zero
from outer_rows o order by o.a;
select o.a, issue_32869_add_twice((select o.a from inner_rows i where i.d > o.a limit 0)) as repeated_argument_zero
from outer_rows o order by o.a;

-- Nonzero LIMIT still evaluates the original scalar and preserves one-row behavior.
select o.a, (select o.a from inner_rows i where i.d > o.a limit 1) as positive_limit
from outer_rows o order by o.a;

-- LIMIT 0 still accepts control-function subqueries for administrators.
select (select mo_ctl('cn', 'GetProtocolVersion', '') limit 0) as control_scalar,
       exists(select mo_ctl('cn', 'GetProtocolVersion', '') limit 0) as control_exists;
select (select mo_ctl('cn', 'GetProtocolVersion', '') from outer_rows o
        where (select o.a from inner_rows i where i.d > o.a limit 0) is null limit 0) as control_wrapper;

-- A nested zero boundary does not erase its enclosing aggregate.
select (select count(*) from (select d from inner_rows limit 0) q) as nested_count;

-- A discarded wrapper retains its authorization source, and an untyped NULL
-- remains valid when a dependent plan materializes the output.
select null + (select (select c.d from inner_rows r where r.d > c.d limit 0) from restricted_wrapper c limit 1) from outer_rows;
select null + (select null + (select c.d from inner_rows r where r.d > c.d limit 0) from restricted_wrapper c limit 1) from outer_rows;

-- The discarded SQL-UDF argument must not erase a nested correlated LIMIT 0
-- table dependency before privilege checking.
create table secret_rows (s int);
insert into secret_rows values (5);
-- View inference and named-window validation must retain folded sources.
create view issue_32869_view as
select o.a, cast(null as signed) + (select o.a from inner_rows i where i.d > o.a limit 0) as v from outer_rows o;
select * from issue_32869_view order by a;
-- Issue #33056: exercise the untyped producer through a view and direct sort.
create table issue_33056_rows (a int);
insert into issue_33056_rows values (2), (20);
create view issue_33056_view as
select o.a, null + (select o.a from inner_rows i where i.d > o.a limit 0) as v
from issue_33056_rows o;
select count(*) as rows_seen, count(v) as non_nulls from issue_33056_view;
-- @metacmp(true)
select a, v from issue_33056_view order by a;
select a, v from issue_33056_view order by v, a;
select a, v from issue_33056_view order by v, a limit 1 offset 1;
select a, row_number() over (partition by v order by a) as rn from issue_33056_view order by a;
select o.a, null + (select o.a from inner_rows i where i.d > o.a limit 0) as v
from issue_33056_rows o order by o.a;
select a, cast(v as signed) as v from issue_33056_view order by a;
-- Preserve legacy coercion for comparisons, explicit casts and assignments.
select cast(null + 1 as uuid), cast(null + 1 as vecf32(2)), cast(null + 1 as date);
select coalesce(null + 1, cast('[1,2]' as vecf32(2)));
create table issue_33056_types (u uuid, v vecf32(2));
insert into issue_33056_types values (null + 1, null + 1);
update issue_33056_types set u = null + 1, v = null + 1;
select u, v from issue_33056_types;
select cast(cast(null + 1 as signed) as uuid);
select null + 1 into @issue_33056_null;
select cast(@issue_33056_null as uuid);
alter view issue_32869_view as
select o.a, cast(null as signed) + (select o.a from inner_rows i where i.d > o.a limit 0) as v from outer_rows o;
select * from issue_32869_view order by a;
select o.a from outer_rows o
window unused_w as (order by null + (select o.a from inner_rows i where i.d > o.a limit 0));
-- A folded SQL UDF argument still carries both subquery sources during validation.
create view issue_32869_udf_view as
select o.a, issue_32869_identity(null +
    (select (select i.d from secret_rows s where s.s > i.d limit 0)
     from inner_rows i limit 1)) as v
from outer_rows o;
select v from issue_32869_udf_view;
select o.a from outer_rows o
window unused_w as (order by issue_32869_identity(null +
    (select (select i.d from secret_rows s where s.s > i.d limit 0)
     from inner_rows i limit 1)))
order by o.a;
create table issue_32869_dml (a int);
insert into issue_32869_dml select null + (select o.a from inner_rows i where i.d > o.a limit 0) from outer_rows o;
select count(*) as rows_inserted, count(a) as nonnull from issue_32869_dml;
update issue_32869_dml d set a = null + (select d.a from inner_rows i where i.d > d.a limit 0);
select count(*) as rows_updated, count(a) as nonnull from issue_32869_dml;
create table issue_32869_ctas as select cast(null + (select o.a from inner_rows i where i.d > o.a limit 0) as signed) as a from outer_rows o;
select count(*) as rows_copied, count(a) as nonnull from issue_32869_ctas;
-- NULL arithmetic must not fold away the eligible scalar's table source.
select null + (select o.a from secret_rows s where s.s > o.a limit 0)
from outer_rows o;
create function issue_32869_keep_second(x int, y int) returns int language sql as '$2';
select o.a, issue_32869_identity((select o.a from secret_rows s where s.s > o.a limit 0)) as identity_zero
from outer_rows o order by o.a;
select o.a, issue_32869_identity(
  (select (select i.d from secret_rows s where s.s > i.d limit 0)
   from inner_rows i limit 1)
) as nested_identity_zero from outer_rows o order by o.a;
select o.a,
  (select (select i.d from secret_rows s where s.s > i.d limit 0)
   from inner_rows i limit 1) as nested_direct_zero
from outer_rows o order by o.a;
create role issue_32869_role;
create user issue_32869_reader identified by '111' default role issue_32869_role;
grant connect on account * to issue_32869_role;
grant select on table test_issue_32869.outer_rows to issue_32869_role;
grant select on table test_issue_32869.inner_rows to issue_32869_role;
grant insert on table test_issue_32869.issue_32869_dml to issue_32869_role;
-- Saved-result authorization must survive an enclosing fold.
grant issue_32869_role to dump;
set save_query_result = on;
/* save_result */ select s as a from secret_rows;
set @issue_32869_saved = last_query_id();
select (select (select q.a from inner_rows i where i.d > q.a limit 0)
        from result_scan(@issue_32869_saved) q limit 1) as live_saved;
set role issue_32869_role;
select * from result_scan(@issue_32869_saved) q;
select null + (select (select q.a from test_issue_32869.inner_rows i where i.d > q.a limit 0)
               from result_scan(@issue_32869_saved) q limit 1) as folded_saved;
select * from meta_scan(@issue_32869_saved) q;
select null + (select (select q.account_id from test_issue_32869.inner_rows i where i.d > q.account_id limit 0)
               from meta_scan(@issue_32869_saved) q limit 1) as folded_meta;
select i.d from test_issue_32869.inner_rows i
window unused_w as (order by (select null + (select q.a from test_issue_32869.inner_rows r where r.d > q.a limit 0)
                               from result_scan(@issue_32869_saved) q limit 1));
select i.d from test_issue_32869.inner_rows i
window unused_w as (order by null + (select i.d from test_issue_32869.inner_rows r where r.d > i.d limit 0),
                    (select q.a from result_scan(@issue_32869_saved) q limit 1));
select i.d from test_issue_32869.inner_rows i
window unused_w as (order by issue_32869_identity(null +
    (select (select w.a from test_issue_32869.inner_rows r where r.d > w.a limit 0)
     from test_issue_32869.outer_rows w limit 1)),
    (select q.a from result_scan(@issue_32869_saved) q limit 1));
set role moadmin;
set save_query_result = off;
-- @session:id=1&user=sys:issue_32869_reader:issue_32869_role&password=111
use test_issue_32869;
select a from outer_rows order by a;
select (select mo_ctl('cn', 'GetProtocolVersion', '') limit 0) as control_scalar;
select exists(select mo_ctl('cn', 'GetProtocolVersion', '') limit 0) as control_exists;
select (select mo_ctl('cn', 'GetProtocolVersion', '') from outer_rows o
        where (select o.a from inner_rows i where i.d > o.a limit 0) is null limit 0) as control_wrapper;
insert into test_issue_32869.issue_32869_dml
select null + (select o.a from test_issue_32869.secret_rows s where s.s > o.a limit 0)
from test_issue_32869.outer_rows o;
select o.a from test_issue_32869.outer_rows o
window unused_w as (order by null + (select o.a from test_issue_32869.secret_rows s where s.s > o.a limit 0));
select null + (select o.a from test_issue_32869.secret_rows s where s.s > o.a limit 0)
from test_issue_32869.outer_rows o;
select o.a from test_issue_32869.outer_rows o
window unused_w as (order by issue_32869_identity(null +
    (select (select i.d from test_issue_32869.secret_rows s where s.s > i.d limit 0)
     from test_issue_32869.inner_rows i limit 1)));
select o.a from test_issue_32869.outer_rows o
window unused_w as (order by issue_32869_identity(null +
    (select null + (select i.d from test_issue_32869.inner_rows s where s.d > i.d limit 0)
     from test_issue_32869.restricted_wrapper i limit 1)));
select null + (select null + (select c.d from test_issue_32869.inner_rows r where r.d > c.d limit 0)
               from test_issue_32869.restricted_wrapper c limit 1)
from test_issue_32869.outer_rows;
select (select o.a from test_issue_32869.inner_rows i where i.d > o.a limit 0) as root_zero
from test_issue_32869.outer_rows o
window unused_w as (order by (select s from test_issue_32869.secret_rows limit 1));
select issue_32869_keep_second(
  (select (select o.d from test_issue_32869.secret_rows s where s.s > o.d limit 0)
   from test_issue_32869.inner_rows o limit 1),
  a
) from test_issue_32869.outer_rows;
select (select (select i.d from test_issue_32869.secret_rows s where s.s > i.d limit 0)
        from test_issue_32869.inner_rows i limit 1)
from test_issue_32869.outer_rows;
select (select (select i.d from test_issue_32869.inner_rows s where s.d > i.d limit 0)
        from test_issue_32869.restricted_wrapper i limit 1)
from test_issue_32869.outer_rows;
select issue_32869_keep_second(
  (select (select o.d from test_issue_32869.inner_rows s where s.d > o.d limit 0)
   from test_issue_32869.restricted_wrapper o limit 1),
  a
) from test_issue_32869.outer_rows;
select issue_32869_keep_second(
  (select (select o.d from test_issue_32869.secret_rows s where s.s > o.d limit 0)
   from test_issue_32869.inner_rows o
   union all select 5 limit 1),
  a
) from test_issue_32869.outer_rows;
select cast(null as signed) + (select (select c.d from test_issue_32869.inner_rows r where r.d > c.d limit 0) from test_issue_32869.restricted_wrapper c limit 1) from test_issue_32869.outer_rows;
select issue_32869_identity((select o.a from test_issue_32869.secret_rows s where s.s > o.a limit 0))
from test_issue_32869.outer_rows o;
select issue_32869_identity(
  (select (select o.d from test_issue_32869.secret_rows s where s.s > o.d limit 0)
   from test_issue_32869.inner_rows o limit 1)
) from test_issue_32869.outer_rows;
select issue_32869_identity(cast(null as signed) +
  (select (select i.d from test_issue_32869.secret_rows s where s.s > i.d limit 0)
   from test_issue_32869.inner_rows i limit 1)) as folded_identity;
select issue_32869_identity(cast(null as signed) +
  (select (select i.d from test_issue_32869.inner_rows s where s.d > i.d limit 0)
   from test_issue_32869.restricted_wrapper i limit 1)) as folded_identity;
select issue_32869_keep_second(cast(null as signed) +
  (select (select i.d from inner_rows s where s.d > i.d limit 0)
   from restricted_wrapper i limit 1), 42) as folded_discarded_wrapper;
select issue_32869_keep_second(cast(null as signed) +
  (select (select i.d from test_issue_32869.secret_rows s where s.s > i.d limit 0)
   from test_issue_32869.inner_rows i limit 1), 42) as folded_discarded_wrapper;
select s from test_issue_32869.secret_rows;
-- @session
drop user issue_32869_reader;
drop role issue_32869_role;

-- @case
-- @desc:discarded UDF arguments and prepared SET keep folded scalar sources
-- @label:bvt
use test_issue_32869;
create function issue_32869_constant_expr(x int) returns int language sql as '11';
create function issue_32869_constant_query(x int) returns int language sql as 'select 12';
create function issue_32869_constant_mixed(x int, y int) returns int language sql as 'select $2';
select issue_32869_constant_expr((select o.a from inner_rows i where i.d > o.a limit 0)) as expr_value,
       issue_32869_constant_query((select o.a from inner_rows i where i.d > o.a limit 0)) as query_value,
       issue_32869_constant_mixed((select o.a from inner_rows i where i.d > o.a limit 0), 13) as mixed_value
from outer_rows o where o.a = 11;
create function issue_32869_hex(x int) returns varchar(1) language sql as 'X''31''';
-- The omitted argument guard must preserve literal numeric provenance, even
-- though it evaluates the scalar subquery. An ordinary CASE is computed.
select bin(issue_32869_hex(4)) as direct_bin, bin(issue_32869_hex((select d from inner_rows where d = 4))) as guarded_bin, bin(case when true then X'31' end) as case_bin;
select conv(issue_32869_hex((select d from inner_rows where d = 4)), 10, 16) as guarded_conv, issue_32869_hex((select d from inner_rows where d = 4)) + 0 as guarded_number;
-- @regex("Subquery returns more than 1 row", true)
select bin(issue_32869_hex((select d from inner_rows)));
-- A demanded call must evaluate even an omitted scalar argument (#34196).
prepare issue_32869_set_hex_error from 'set @hex_answer = issue_32869_hex((select d from inner_rows)), @scalar_answer = (select X''31'')';
-- @regex("Subquery returns more than 1 row", true)
execute issue_32869_set_hex_error;
deallocate prepare issue_32869_set_hex_error;
-- Preserve the leaf binary-literal versus computed scalar distinction.
prepare issue_32869_set_hex from 'set @hex_answer = issue_32869_hex(4), @scalar_answer = (select X''31''), @computed_hex = issue_32869_hex((select d from inner_rows where d = 4))';
execute issue_32869_set_hex;
-- @metacmp(true)
select @hex_answer + 0 as hex_value, @scalar_answer + 0 as scalar_value, @computed_hex + 0 as computed_value, hex(@computed_hex) as computed_bytes;
deallocate prepare issue_32869_set_hex;
-- Runtime binary flags must survive the argument guard, including prepared
-- values and the frontend's assignment metadata. Text and regular CASE are
-- computed string values, even when they contain the same bytes.
create function issue_32869_keep_string(x int, y varchar(1)) returns varchar(1) language sql as '$2';
select cast(issue_32869_keep_string(4, @hex_answer) as double) as direct_number,
       cast(issue_32869_keep_string((select d from inner_rows where d = 4), @hex_answer) as double) as guarded_number,
       cast(issue_32869_keep_string((select d from inner_rows where d = 4), @scalar_answer) as double) as text_number,
       cast(case when true then @hex_answer end as double) as case_number;
select if(true, cast(issue_32869_keep_string((select d from inner_rows where d = 4), @hex_answer) as double), 0) as selected_number,
       if(false, cast(issue_32869_keep_string((select d from inner_rows), @hex_answer) as double), 0) as skipped_number;
prepare issue_32869_keep_param from 'select cast(issue_32869_keep_string(4, ?) as double) as direct_param, cast(issue_32869_keep_string((select d from inner_rows where d = 4), ?) as double) as guarded_param';
execute issue_32869_keep_param using @hex_answer, @hex_answer;
execute issue_32869_keep_param using @scalar_answer, @scalar_answer;
execute issue_32869_keep_param using @hex_answer, @hex_answer;
deallocate prepare issue_32869_keep_param;
prepare issue_32869_set_variable from 'set @guarded_variable = issue_32869_keep_string((select d from inner_rows where d = 4), @hex_answer), @guarded_text = issue_32869_keep_string((select d from inner_rows where d = 4), @scalar_answer)';
execute issue_32869_set_variable;
select @guarded_variable + 0 as variable_value, @guarded_text + 0 as text_value;
deallocate prepare issue_32869_set_variable;
select issue_32869_keep_string((select d from inner_rows where d = 4), @hex_answer) into @into_variable;
select @into_variable + 0 as into_value;
-- A HEX seconds value retains integral TIME precision across the guard.
select cast(maketime(1, 1, issue_32869_hex(4)) as varchar) as direct_time,
       cast(maketime(1, 1, issue_32869_hex((select d from inner_rows where d = 4))) as varchar) as guarded_time;
-- DECIMAL assignment must use the magnitude before applying the destination scale.
create table issue_32869_decimal_results(id int primary key, v decimal(8,2));
insert into issue_32869_decimal_results select 1, issue_32869_hex(4);
insert into issue_32869_decimal_results select 2, issue_32869_hex((select d from inner_rows where d = 4));
select * from issue_32869_decimal_results order by id;
-- @regex("Subquery returns more than 1 row", true)
insert into issue_32869_decimal_results select 3, issue_32869_hex((select d from inner_rows));
update issue_32869_decimal_results set v = 0;
update issue_32869_decimal_results set v = issue_32869_hex((select d from inner_rows where d = 4)) where id = 1;
insert into issue_32869_decimal_results values (2, 0) on duplicate key update v = issue_32869_hex((select d from inner_rows where d = 4));
-- @regex("Subquery returns more than 1 row", true)
update issue_32869_decimal_results set v = issue_32869_hex((select d from inner_rows)) where id = 1;
create sequence issue_32869_decimal_seq start with 1;
insert into issue_32869_decimal_results select 3, issue_32869_hex(nextval('issue_32869_decimal_seq'));
select * from issue_32869_decimal_results order by id;
select nextval('issue_32869_decimal_seq') as after_assignment;
drop sequence issue_32869_decimal_seq;
drop table issue_32869_decimal_results;
prepare issue_32869_set_lazy from 'set @answer = case when exists(select 1 from outer_rows) then 7 else (select (select o.a from inner_rows i where i.d > o.a limit 0) from outer_rows o) end';
execute issue_32869_set_lazy;
select @answer;
deallocate prepare issue_32869_set_lazy;
prepare issue_32869_set_replay from 'set @answer = case when not exists(select 1 from outer_rows where a = ?) then ? + (select (select i.d from secret_rows s where s.s > i.d limit 0) from inner_rows i limit 1) else 7 end';
set @condition = 1, @nullable = null;
execute issue_32869_set_replay using @condition, @nullable;
select @answer;
set @condition = 999, @nullable = null;
execute issue_32869_set_replay using @condition, @nullable;
select @answer;
deallocate prepare issue_32869_set_replay;
prepare issue_32869_set_decimal from 'set @decimal_answer = round((select cast(1.23 as decimal(4,2))), ?)';
set @decimal_digits = 1;
execute issue_32869_set_decimal using @decimal_digits;
select @decimal_answer;
deallocate prepare issue_32869_set_decimal;
select issue_32869_identity(cast(null as signed) +
  (select (select i.d from inner_rows s where s.d > i.d limit 0)
   from restricted_wrapper i limit 1)) as folded_identity;
prepare issue_32869_set from 'set @before = ?, @answer = 1 + (select case when o.a = 11 then o.a else cast(null as signed) + (select o.a from inner_rows i where i.d > o.a limit 0) end from outer_rows o where o.a = ? limit 1), @after = ?';
set @v_before = 21, @v_outer = 1, @v_after = 23;
execute issue_32869_set using @v_before, @v_outer, @v_after;
select @before, @answer, @after;
set @v_before = 31, @v_outer = 11, @v_after = 33;
execute issue_32869_set using @v_before, @v_outer, @v_after;
select @before, @answer, @after;
deallocate prepare issue_32869_set;
prepare issue_32869_set_simple_case from 'set @case_answer = case (select (select o.a from inner_rows i where i.d > o.a limit 0) from outer_rows o where o.a = 1 limit 1) when 1 then 11 when 2 then 12 else 13 end';
execute issue_32869_set_simple_case;
select @case_answer;
deallocate prepare issue_32869_set_simple_case;
prepare issue_32869_set_udf_null from 'set @udf_answer = (select issue_32869_identity(cast(null as signed) + (select o.a from inner_rows i where i.d > o.a limit 0)) from outer_rows o where o.a = 1 limit 1)';
execute issue_32869_set_udf_null;
select @udf_answer;
deallocate prepare issue_32869_set_udf_null;

-- @teardown
drop database test_issue_32869;
