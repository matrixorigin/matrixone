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
create sequence widens as smallint increment by 1 start with 100 no cycle;
select nextval('widens');

-- @session:id=1
use issue33482;
alter sequence too_wide as smallint;
alter sequence fits as smallint;
alter sequence widens as bigint;
-- @session

-- @session:id=2
use issue33482;
select last_seq_num,min_value,max_value,start_value,is_called from too_wide;
select nextval('too_wide');
select last_seq_num,min_value,max_value,start_value,is_called from fits;
select nextval('fits');
select nextval('widens');
-- @session

drop database issue33482;
