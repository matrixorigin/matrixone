-- @case
-- @desc: EXPLAIN ANALYZE publishes the sequence values it consumes; plain EXPLAIN does not consume or publish.
-- @label:bvt

-- @session:id=80
drop database if exists issue35480;
create database issue35480;
use issue35480;
create sequence s as bigint start with 1 no cycle;
create sequence direct_s as bigint start with 1 no cycle;

-- Plain EXPLAIN neither allocates nor initializes session values.
-- @regex("Project", true)
-- @regex("Values Scan", true)
explain select nextval('s');
select last_seq_num,is_called from s;
select currval('s');
select lastval();

-- ANALYZE executes once and publishes both CURRVAL and LASTVAL.
-- @regex("Project", true)
-- @regex("Analyze:", true)
explain analyze select nextval('s');
select last_seq_num,is_called from s;
select currval('s') as curr_s, lastval() as last_val;
select nextval('s') as n;
select currval('s') as curr_s, lastval() as last_val;

-- Plain EXPLAIN also preserves previously published values and consumes nothing.
-- @regex("Project", true)
-- @regex("Values Scan", true)
explain select nextval('s');
select last_seq_num,is_called from s;
select currval('s') as curr_s, lastval() as last_val;

-- Direct execution remains the nearby control.
select nextval('direct_s') as n;
select currval('direct_s') as curr_s, lastval() as last_val;

-- Another connection cannot observe the first connection's published values.
-- @session:id=81
use issue35480;
select currval('s');
select lastval();
-- @session

drop database issue35480;
