-- #35085: descending NO CYCLE exhaustion reports the lower bound, without
-- changing stored state, ascending diagnostics, CYCLE wrapping, or arithmetic.
drop database if exists issue35085;
create database issue35085;
use issue35085;

-- Original report: signed INT, ordinary descending exhaustion.
create sequence d as int increment by -1 minvalue 1 maxvalue 3 start with 1 no cycle;
select nextval('d');
select nextval('d');
select last_seq_num,is_called from d;

-- Ascending exhaustion retains its maximum-value diagnostic.
create sequence a as int increment by 1 minvalue 1 maxvalue 3 start with 3 no cycle;
select nextval('a');
select nextval('a');
select last_seq_num,is_called from a;

-- Signed narrow and wide large-step/underflow guards.
create sequence d_smallint_step as smallint increment by -11 minvalue -10 maxvalue 10 start with 0 no cycle;
select nextval('d_smallint_step');
select nextval('d_smallint_step');
select last_seq_num,is_called from d_smallint_step;
create sequence d_bigint_underflow as bigint increment by -2 minvalue -9223372036854775808 maxvalue 10 start with -9223372036854775807 no cycle;
select nextval('d_bigint_underflow');
select nextval('d_bigint_underflow');
select last_seq_num,is_called from d_bigint_underflow;

-- Unsigned narrow oversized-step guards and typed arithmetic underflow.
create sequence d_uint16_step as smallint unsigned increment by -65536 minvalue 1 maxvalue 20 start with 10 no cycle;
select nextval('d_uint16_step');
select nextval('d_uint16_step');
select last_seq_num,is_called from d_uint16_step;
create sequence d_uint32_step as int unsigned increment by -4294967296 minvalue 1 maxvalue 20 start with 10 no cycle;
select nextval('d_uint32_step');
select nextval('d_uint32_step');
select last_seq_num,is_called from d_uint32_step;
create sequence d_uint64_underflow as bigint unsigned increment by -11 minvalue 1 maxvalue 20 start with 10 no cycle;
select nextval('d_uint64_underflow');
select nextval('d_uint64_underflow');
select last_seq_num,is_called from d_uint64_underflow;

-- CYCLE still wraps to the opposite bound, including an oversized step.
create sequence c as int increment by -1 minvalue 1 maxvalue 3 start with 1 cycle;
select nextval('c');
select nextval('c');
select nextval('c');
select last_seq_num,is_called from c;
create sequence c_uint16_step as smallint unsigned increment by -65536 minvalue 1 maxvalue 20 start with 10 cycle;
select nextval('c_uint16_step');
select nextval('c_uint16_step');
select last_seq_num,is_called from c_uint16_step;

-- Changing an existing sequence from ascending to descending uses the new
-- direction for its diagnostic and leaves the failed position untouched.
create sequence alter_direction as bigint increment by 1 minvalue 1 maxvalue 3 start with 1 no cycle;
select nextval('alter_direction');
alter sequence alter_direction increment by -1;
select nextval('alter_direction');
select last_seq_num,is_called from alter_direction;

drop database issue35085;
