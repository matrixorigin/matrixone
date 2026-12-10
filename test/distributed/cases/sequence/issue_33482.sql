-- #33482: narrowing an issued sequence must reject a position the target
-- type cannot represent, and leave the original row and allocation intact.
drop database if exists issue33482;
create database issue33482;
use issue33482;

create sequence too_wide as bigint increment by 1 start with 70000 no cycle;
select nextval('too_wide');
select last_seq_num,min_value,max_value,start_value,is_called from too_wide;
create sequence fits as bigint increment by 1 start with 100 no cycle;
select nextval('fits');
create sequence large_step as bigint start with 100 increment by 65536 no cycle;
select nextval('large_step');
alter sequence large_step as smallint;
select last_seq_num,increment_value,is_called from large_step;
select nextval('large_step');
create sequence int_step as bigint start with 100 increment by 4294967296 cycle;
select nextval('int_step');
alter sequence int_step as int;
select nextval('int_step');
create sequence int_cross_zero as bigint minvalue -2147483648 maxvalue 2147483647 start with -2147483648 increment by 2147483648 no cycle;
select nextval('int_cross_zero');
alter sequence int_cross_zero as int;
select nextval('int_cross_zero');
select nextval('int_cross_zero');
select last_seq_num,is_called from int_cross_zero;
create sequence smallint_cross_zero as smallint minvalue -32768 maxvalue 32767 start with 32767 increment by -32769 cycle;
select nextval('smallint_cross_zero');
select nextval('smallint_cross_zero');
select nextval('smallint_cross_zero');
create sequence custom_bound as bigint minvalue 1 maxvalue 65545 start with 1 no cycle;
select nextval('custom_bound');
create sequence widens as smallint increment by 1 start with 100 no cycle;
select nextval('widens');

-- @session:id=1
use issue33482;
alter sequence too_wide as smallint;
alter sequence fits as smallint;
alter sequence widens as bigint;
alter sequence custom_bound as smallint;
-- @session

-- @session:id=2
use issue33482;
select last_seq_num,min_value,max_value,start_value,is_called from too_wide;
select nextval('too_wide');
select last_seq_num,min_value,max_value,start_value,is_called from fits;
select nextval('fits');
select nextval('widens');
select last_seq_num,min_value,max_value,start_value,is_called from custom_bound;
select nextval('custom_bound');
-- @session

drop database issue33482;
