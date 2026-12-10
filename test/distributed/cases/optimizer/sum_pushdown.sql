-- @suite
-- @case
-- @desc: SUM over a join preserves result types, DISTINCT, NULL and evaluation boundaries
-- @label:bvt

drop database if exists sum_pushdown;
create database sum_pushdown;
use sum_pushdown;

create table input_rows (
  id int primary key,
  k int,
  phase int,
  exact_value bigint,
  small_decimal decimal(16,0),
  exact_wide decimal(57,0),
  distinct_value decimal(30,0),
  wide_value decimal(38,0),
  float_value double
);
create table keys_once (k int primary key);
create table keys_twice (id int primary key, k int);
create table keys_wide (id bigint primary key, k int);
create table keys_unique (id int primary key, k int, unique key uk_k (k));
create table keys_many (id int primary key, k int);

insert into input_rows
select result,
       floor((result - 1) / 2),
       mod(result, 2) + 1,
       case when result <= 2 then 9223372036854775807
            when result <= 4 then -9223372036854775808 else 1 end,
       case when result <= 2 then 9999999999999999
            when result <= 4 then -9999999999999999
            when mod(result, 8) = 0 then null else 1 end,
       case when result <= 2 then 999999999999999999999999999999999999999999999999999999999
            when result <= 4 then -999999999999999999999999999999999999999999999999999999999 else 1 end,
       case when mod(result, 2) = 1 then 1 when mod(result, 4) = 0 then 3 else 2 end,
       case when result > 7998 then 99999999999999999999999999999999999999 else 1 end,
       1.0
from generate_series(1, 8000, 1) g;
insert into input_rows (id, k, phase, exact_value) values (8001, null, 1, 9223372036854775807);
insert into keys_once select result - 1 from generate_series(1, 3999, 1) g;
insert into keys_twice values (1, 0), (2, 0), (3, 1), (4, 1);
insert into keys_wide values (1, 0), (2, 0), (3, 1), (4, 1);
insert into keys_unique values (1, 0), (2, 1), (3, null), (4, null);
insert into keys_many
select result, case when result <= 500 then 1 when result <= 1000 then 2 else result + 1000 end
from generate_series(1, 2000) g;
-- Supply stats for the plan-shape assertions below.
-- @ignore:0
select mo_ctl('dn', 'flush', 'sum_pushdown.input_rows');
-- @ignore:0
select mo_ctl('dn', 'flush', 'sum_pushdown.keys_many');
-- @regex("approx_count_distinct",true)
analyze table input_rows;
-- @regex("approx_count_distinct",true)
analyze table keys_many;

-- The first SUM(INT) produces INT64; combining partial INT64 sums would
-- otherwise produce DECIMAL128 while the result column is still INT64.
select sum(i.id) from input_rows i join keys_once k on i.k = k.k;
prepare sum_int from 'select sum(i.id) from input_rows i join keys_once k on i.k = k.k where i.k >= ?';
set @min_key = 0;
execute sum_int using @min_key;
set @min_key = 3998;
execute sum_int using @min_key;
deallocate prepare sum_int;
set @min_key = null;

-- Distinctness belongs to the complete joined input, not individual keys.
select sum(distinct i.distinct_value) from input_rows i join keys_once k on i.k = k.k;

-- Unmatched groups must not cause overflow before the join filters them.
select sum(i.wide_value) from input_rows i join keys_once k on i.k = k.k;

-- DOUBLE is not reassociated.
-- @regex("Group Key: i.phase",false)
explain select sum(i.float_value) from input_rows i join keys_once k on i.phase = k.k;

-- Preserve the bounded exact fast path and the ordinary NULL/empty behavior.
select sum(i.exact_value) from input_rows i join keys_once k on i.k = k.k;
select sum(i.small_decimal) from input_rows i join keys_once k on i.k = k.k;
select sum(i.exact_wide) from input_rows i join keys_once k on i.k = k.k;
select sum(i.exact_value) from input_rows i join keys_once k on i.k = k.k where k.k = -1;

-- Equality cannot match the NULLs in a nullable unique secondary key.
select sum(i.exact_value) from input_rows i join keys_unique k on i.k = k.k;

-- Both integer PK domains bound the complete join, including duplicates.
-- @regex("Group Key: i.k",true)
explain select sum(i.exact_value) from input_rows i join keys_twice k on i.k = k.k;
select sum(i.exact_value) from input_rows i join keys_twice k on i.k = k.k;
select sum(i.small_decimal) from input_rows i join keys_twice k on i.k = k.k;
select sum(i.exact_wide) from input_rows i join keys_twice k on i.k = k.k;
select sum(i.exact_value) from input_rows i join keys_twice k on i.k = k.k where i.k = -1;

-- Repeated matches need an exact, correctly typed partial SUM. The positive
-- and negative DECIMAL128 groups each overflow 128 bits but cancel globally.
-- @regex("Group Key: i.phase",true)
explain select sum(i.id) from input_rows i join keys_many k on i.phase = k.k;
select sum(i.id) from input_rows i join keys_many k on i.phase = k.k;
update input_rows set wide_value = 1 where id in (7999, 8000);
update input_rows set wide_value = case when id in (1, 3)
  then 99999999999999999999999999999999999999
  else -99999999999999999999999999999999999999 end where id <= 4;
-- @regex("DECIMAL256",true)
explain select sum(i.wide_value) from input_rows i join keys_many k on i.phase = k.k;
select sum(i.wide_value) from input_rows i join keys_many k on i.phase = k.k;

-- A valid physical DECIMAL128 sum can have 39 digits; values outside the
-- physical range must still fail instead of being truncated or saturated.
update input_rows set wide_value = 110000000000000000000000000000000000 where id in (1, 2);
update input_rows set wide_value = 1 where id in (3, 4);
select sum(i.wide_value) from input_rows i join keys_many k on i.phase = k.k;
update input_rows set wide_value = 99999999999999999999999999999999999999 where id in (1, 2);
select sum(i.wide_value) from input_rows i join keys_many k on i.phase = k.k;
update input_rows set wide_value = 1 where id in (1, 2);

-- DECIMAL64's physical range fits the bounded 128-bit sum.
-- @regex("Group Key: i.k",true)
explain select sum(i.small_decimal) from input_rows i join keys_twice k on i.k = k.k;
select sum(i.small_decimal) from input_rows i join keys_twice k on i.k = k.k;

-- DECIMAL256 values can likewise exceed declared precision. These two rows
-- are unmatched; their sum overflows even though the joined sum does not.
update input_rows set exact_wide = 500000000000000000000000000000000000000000000000000000000 where id in (7999, 8000);
update input_rows set exact_wide = exact_wide * 10000000000 where id in (7999, 8000);
update input_rows set exact_wide = exact_wide * 10000000000 where id in (7999, 8000);
-- @regex("Group Key: i.k",false)
explain select sum(i.exact_wide) from input_rows i join keys_once k on i.k = k.k;
select sum(i.exact_wide) from input_rows i join keys_once k on i.k = k.k;

-- A narrow declaration does not bound a DECIMAL128's physical value either.
alter table input_rows modify column distinct_value decimal(18,0);
update input_rows set distinct_value = 500000000000000000 where id in (7999, 8000);
update input_rows set distinct_value = distinct_value * 10000000000 where id in (7999, 8000);
update input_rows set distinct_value = distinct_value * 20000000000 where id in (7999, 8000);
select sum(i.distinct_value) from input_rows i join keys_once k on i.k = k.k;

-- A wider PK does not establish the same bound for narrow preaggregation.
select sum(i.exact_value) from input_rows i join keys_wide k on i.k = k.k;

-- A mostly unique input may still repeat the key used by the other input.
create table keys_near (id int primary key, k int);
insert into keys_near select result, case when result <= 50 then 1 else result + 1000 end
  from generate_series(1, 10000) g;
-- @ignore:0
select mo_ctl('dn', 'flush', 'sum_pushdown.keys_near');
-- @regex("approx_count_distinct",true)
analyze table keys_near;
-- @regex("Group Key: i.phase",true)
explain select sum(i.id) from input_rows i join keys_near k on i.phase = k.k;
select sum(i.id) from input_rows i join keys_near k on i.phase = k.k;
drop table keys_near;

-- Grouping and join use the same key contract, including NULL, empty strings,
-- case, trailing spaces and multibyte values. COUNT is an independent oracle.
create table input_text (id int primary key, k varchar(32), v int);
create table keys_text (id int primary key, k varchar(32));
insert into input_text select result, case mod(result, 6)
  when 0 then null when 1 then '' when 2 then 'a' when 3 then 'a ' when 4 then 'A' else '界' end, 1
  from generate_series(1, 8000) g;
insert into keys_text select result, case mod(result, 6)
  when 0 then null when 1 then '' when 2 then 'a' when 3 then 'a ' when 4 then 'A' else '界' end
  from generate_series(1, 2000) g;
-- @ignore:0
select mo_ctl('dn', 'flush', 'sum_pushdown.input_text');
-- @ignore:0
select mo_ctl('dn', 'flush', 'sum_pushdown.keys_text');
-- @regex("approx_count_distinct",true)
analyze table input_text;
-- @regex("approx_count_distinct",true)
analyze table keys_text;
-- @regex("Group Key: t.k",true)
explain select sum(t.v) from input_text t join keys_text k on t.k = k.k;
select sum(t.v) from input_text t join keys_text k on t.k = k.k;
select count(*) from input_text t join keys_text k on t.k = k.k;
drop table keys_text;
drop table input_text;

-- A cached plan must be rebound if the SUM input's type is widened.
prepare bounded_sum from 'select sum(i.exact_value) from input_rows i join keys_twice k on i.k = k.k';
execute bounded_sum;
alter table input_rows modify column exact_value decimal(38,0);
update input_rows set exact_value = 99999999999999999999999999999999999999 where id >= 7999;
execute bounded_sum;
deallocate prepare bounded_sum;

drop table keys_unique;
drop table keys_many;
drop table keys_wide;
drop table keys_twice;
drop table keys_once;
drop table input_rows;
select count(*) as remaining_tables from mo_catalog.mo_tables
where reldatabase = 'sum_pushdown' and relname in ('input_rows', 'keys_once', 'keys_twice', 'keys_wide', 'keys_unique', 'keys_many');
drop database sum_pushdown;
