drop database if exists seq_parallel_33895;
create database seq_parallel_33895;
use seq_parallel_33895;

create table a (i int);
create table b (i int);
insert into a values (1), (2);
insert into b values (1), (2);
create sequence s start with 1;

-- Sibling pipelines must allocate distinct values from the same sequence.
select k from (
  select cast(nextval('s') as unsigned) k from a
  union all
  select cast(nextval('s') as unsigned) from b
) d order by k;
select cast(currval('s') as unsigned) as current_value, cast(lastval() as unsigned) as last_value;

-- A failed operation must release the sequence gate for the next statement.
select nextval('missing_sequence');
select cast(nextval('s') as unsigned) as next_value;

-- SET expressions also publish sequence values to the owning session.
set @seq_value = nextval('s');
select cast(@seq_value as unsigned) as v, cast(currval('s') as unsigned) as current_value, cast(lastval() as unsigned) as last_value;

-- Batch consecutive calls, while preserving NULLs and changes of sequence.
create table batch_input (i int, seq varchar(20));
insert into batch_input values (1, 'batch_seq'), (2, 'batch_seq'), (3, null), (4, 'other_seq'), (5, 'batch_seq');
create sequence batch_seq minvalue 1 maxvalue 100;
create sequence other_seq minvalue 10 maxvalue 100;
select i, nextval(seq) as v from batch_input order by i;
select currval('batch_seq') as current_value, lastval() as last_value;

-- Descending unsigned and ascending signed sequences wrap within a batch.
create sequence batch_cycle as smallint minvalue 1 maxvalue 2 cycle;
create sequence batch_desc as smallint unsigned increment by -2 minvalue 1 maxvalue 5 start with 5 cycle;
select nextval('batch_cycle') as v from batch_input;
select nextval('batch_desc') as v from batch_input;
create sequence batch_int as int minvalue 1 maxvalue 2 cycle;
create sequence batch_uint as int unsigned minvalue 1 maxvalue 2 cycle;
create sequence batch_biguint as bigint unsigned minvalue 1 maxvalue 2 cycle;
select nextval('batch_int'), nextval('batch_uint'), nextval('batch_biguint') from batch_input;

-- A later invalid name or exhausted sequence rolls the whole statement back.
select nextval(case when i < 3 then 'batch_seq' else 'missing_sequence' end) from batch_input;
select nextval('batch_seq') as v;
create sequence batch_limit_auto minvalue 1 maxvalue 2 no cycle;
select nextval('batch_limit_auto') from batch_input;
select currval('batch_limit_auto');
select nextval('batch_limit_auto') as v;
create sequence batch_limit_tx minvalue 1 maxvalue 2 no cycle;
begin;
select nextval('batch_limit_tx') from batch_input;
select currval('batch_limit_tx');
select nextval('batch_limit_tx') as v;
commit;
create sequence batch_limit_called minvalue 1 maxvalue 2 no cycle;
select nextval('batch_limit_called') as v;
select nextval('batch_limit_called') from batch_input;
select currval('batch_limit_called') as current_value;
select nextval('batch_limit_called') as v;

-- Batched calls in INSERT use the same transaction as the target rows.
create table batch_sink (v bigint);
create sequence batch_insert;
insert into batch_sink select nextval('batch_insert') from batch_input;
select v from batch_sink order by v;
create sequence batch_insert_limit minvalue 1 maxvalue 2 no cycle;
insert into batch_sink select nextval('batch_insert_limit') from batch_input;
select count(*) from batch_sink;
select nextval('batch_insert_limit') as v;

-- A full-width step must not truncate to zero or a smaller step (#34831).
create sequence wide_up as int increment by 4294967296 minvalue 1 maxvalue 10 start 3 no cycle;
select nextval('wide_up') as v;
select nextval('wide_up') as v;
select currval('wide_up') as v;
create sequence wide_down as int increment by -4294967296 minvalue 1 maxvalue 10 start 8 no cycle;
select nextval('wide_down') as v;
select nextval('wide_down') as v;

create sequence wide_cycle as int increment by -4294967297 minvalue 1 maxvalue 10 start 8 cycle;
select nextval('wide_cycle') as v from a;

-- Both endpoints fit even when their distance exceeds MaxInt16 (#34832).
create sequence cross_up as smallint increment by 40000 minvalue -32768 maxvalue 32767 start -32000 no cycle;
select nextval('cross_up') as v from a;
select nextval('cross_up') as v;
create sequence cross_down as smallint increment by -65535 minvalue -32768 maxvalue 32767 start 32767 cycle;
select nextval('cross_down') as v from batch_input;

drop database seq_parallel_33895;
