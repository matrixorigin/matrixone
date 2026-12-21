-- #34973: ALTER TABLE ... RENAME TO must not roll back a consumed sequence value.
drop database if exists issue34973_seq_rename;
create database issue34973_seq_rename;
use issue34973_seq_rename;
create sequence rn as bigint increment by 1 start with 1 no cycle;

select nextval('rn');

begin;
-- Keep sequence allocation semantics consistent with ALTER SEQUENCE.
-- @regex("^not supported: ALTER TABLE RENAME in an active transaction$", true)
alter table rn rename to rn2;
rollback;
select nextval('rn');

alter table rn rename to rn2;
select nextval('rn2');

drop database issue34973_seq_rename;
