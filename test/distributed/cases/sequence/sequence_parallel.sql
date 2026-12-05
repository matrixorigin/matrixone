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

drop database seq_parallel_33895;
