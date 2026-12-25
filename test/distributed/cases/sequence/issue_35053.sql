-- #35053 INCREMENT keeps its signed int64 domain, including MinInt64.
drop database if exists issue35053;
create database issue35053;
use issue35053;

-- CREATE persists the exact increment and advances 0 -> MinInt64 -> exhaustion.
create sequence nocycle as bigint increment by -9223372036854775808 minvalue -9223372036854775808 maxvalue 9223372036854775807 start with 0 no cycle;
select last_seq_num,min_value,max_value,start_value,increment_value,cycle,is_called from nocycle;
select nextval('nocycle');
select nextval('nocycle');
select last_seq_num,increment_value,is_called from nocycle;
select nextval('nocycle');
select last_seq_num,increment_value,is_called from nocycle;

-- CYCLE wraps only after the exact minimum has been issued.
create sequence cycled as bigint increment by -9223372036854775808 minvalue -9223372036854775808 maxvalue 9223372036854775807 start with 0 cycle;
select nextval('cycled');
select nextval('cycled');
select nextval('cycled');
select nextval('cycled');

-- ALTER can install MinInt64 and restart an existing sequence without issuing.
create sequence altered as bigint increment by 1 minvalue -9223372036854775808 maxvalue 9223372036854775807 start with 1 no cycle;
select nextval('altered');
alter sequence altered increment by -9223372036854775808 start with 0 no cycle;
select last_seq_num,min_value,max_value,start_value,increment_value,cycle,is_called from altered;
select nextval('altered');
select nextval('altered');
select nextval('altered');

create sequence restart_seq as bigint increment by -2 minvalue -9223372036854775808 maxvalue 9223372036854775807 start with 10 no cycle;
select nextval('restart_seq');
alter sequence restart_seq increment by -9223372036854775808 start with 8;
select last_seq_num,start_value,increment_value,is_called from restart_seq;
select nextval('restart_seq');
select nextval('restart_seq');
select nextval('restart_seq');

-- Rejected CREATE statements leave no sequence behind.
create sequence bad_zero as bigint increment by 0;
select nextval('bad_zero');
create sequence bad_pos as bigint increment by 9223372036854775808;
select nextval('bad_pos');
create sequence bad_neg as bigint increment by -9223372036854775809;
select nextval('bad_neg');

-- Rejected ALTER statements preserve both the definition and issued position.
create sequence guarded as bigint increment by -2 minvalue -9223372036854775808 maxvalue 9223372036854775807 start with 0 no cycle;
select nextval('guarded');
alter sequence guarded increment by 0;
alter sequence guarded increment by 9223372036854775808;
alter sequence guarded increment by -9223372036854775809;
select last_seq_num,start_value,increment_value,is_called from guarded;
select nextval('guarded');

-- Ordinary negatives and narrower/unsigned domains retain their semantics.
create sequence small_neg as smallint increment by -2 minvalue -32768 maxvalue 32767 start with 10 no cycle;
select nextval('small_neg');
select nextval('small_neg');
create sequence small_min as smallint increment by -9223372036854775808 minvalue -32768 maxvalue 32767 start with 0 no cycle;
select nextval('small_min');
select nextval('small_min');
create sequence usmall_min as smallint unsigned increment by -9223372036854775808 minvalue 0 maxvalue 65535 start with 10 no cycle;
select nextval('usmall_min');
select nextval('usmall_min');
create sequence usmall_cycle as smallint unsigned increment by -9223372036854775808 minvalue 0 maxvalue 65535 start with 10 cycle;
select nextval('usmall_cycle');
select nextval('usmall_cycle');
create sequence ubig_min as bigint unsigned increment by -9223372036854775808 minvalue 0 maxvalue 18446744073709551615 start with 9223372036854775808 no cycle;
select nextval('ubig_min');
select nextval('ubig_min');
select nextval('ubig_min');

drop database issue35053;
select count(*) as remaining_issue35053_objects from mo_catalog.mo_tables where reldatabase = 'issue35053';
