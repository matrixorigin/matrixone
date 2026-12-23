-- #35477: NEXTVAL supplies the LIMIT/OFFSET value once per execution.
drop database if exists issue35477;
create database issue35477;
use issue35477;
create table t(v int primary key);
insert into t values(1),(2),(3);

create sequence s as bigint start with 1 no cycle;
explain select v from t order by v limit cast(nextval('s') as signed);
select v from t order by v limit cast(nextval('s') as signed);
select last_seq_num,is_called from s;
select v from t order by v limit cast(nextval('s') as signed);
select last_seq_num,is_called from s;

create sequence su as bigint start with 1 no cycle;
select count(*) as n from (select v from t limit cast(nextval('su') as signed)) d;
select last_seq_num,is_called from su;
select count(*) as n from (select v from t limit cast(nextval('su') as signed)) d;
select last_seq_num,is_called from su;

create sequence sp as bigint start with 1 no cycle;
prepare stmt_next from 'select v from t order by v limit cast(nextval(''sp'') as signed)';
select last_seq_num,is_called from sp;
execute stmt_next;
select last_seq_num,is_called from sp;
execute stmt_next;
select last_seq_num,is_called from sp;
deallocate prepare stmt_next;

create sequence so as bigint start with 1 no cycle;
select v from t order by v limit 2 offset cast(nextval('so') as signed);
select last_seq_num,is_called from so;
select v from t order by v limit 2 offset cast(nextval('so') as signed);
select last_seq_num,is_called from so;

select v from t order by v limit cast(1 as signed);
select v from t order by v limit 1+0;
-- @regex("no such table", true)
select v from t order by v limit cast(nextval('missing_seq') as signed);

drop database issue35477;
select count(*) as remaining from mo_catalog.mo_tables where reldatabase = 'issue35477';
