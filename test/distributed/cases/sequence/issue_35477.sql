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

create table l(id int primary key);
create table r(id int primary key,v int);
insert into l values(1),(2),(3);
insert into r values(1,10),(3,30);
create sequence slj as bigint start with 1 no cycle;
select l.id,r.v from l left join r on l.id=r.id order by l.id limit cast(nextval('slj') as signed);
select last_seq_num,is_called from slj;
select l.id,r.v from l left join r on l.id=r.id order by l.id limit cast(nextval('slj') as signed);
select last_seq_num,is_called from slj;

create table tm(id int primary key,a varchar(20));
create index idxm using master on tm(a);
insert into tm values(1,'x'),(2,'x'),(3,'x'),(4,'y'),(5,'x');
create sequence sm as bigint start with 1 no cycle;
select count(*) as n from (select id from tm where a='x' limit cast(nextval('sm') as signed)) d;
select last_seq_num,is_called from sm;
select count(*) as n from (select id from tm where a='x' limit cast(nextval('sm') as signed)) d;
select last_seq_num,is_called from sm;
create sequence sm0 as bigint start with 1 no cycle;
select count(*) as n from (select id from tm where a='x' limit cast(nextval('sm0') as signed) offset 0) d;
select last_seq_num,is_called from sm0;
select count(*) as n from (select id from tm where a='x' limit cast(nextval('sm0') as signed) offset 0) d;
select last_seq_num,is_called from sm0;

create sequence sr as bigint start with 1 no cycle;
prepare stmt_recursive from 'with recursive c(n) as (select 1 union all select n + 1 from c where n < 5 limit 2 offset cast(nextval(''sr'') as signed)) select n from c order by n';
select last_seq_num,is_called from sr;
execute stmt_recursive;
select last_seq_num,is_called from sr;
execute stmt_recursive;
select last_seq_num,is_called from sr;
deallocate prepare stmt_recursive;
create sequence srl as bigint start with 2 no cycle;
with recursive c(n) as (select 1 union all select n + 1 from c where n < 5 limit cast(nextval('srl') as signed) offset 1) select n from c order by n;
select last_seq_num,is_called from srl;
create sequence srll as bigint start with 2 no cycle;
create sequence sro as bigint start with 1 no cycle;
with recursive c(n) as (select 1 union all select n + 1 from c where n < 5 limit cast(nextval('srll') as signed) offset cast(nextval('sro') as signed)) select n from c order by n;
select last_seq_num,is_called from srll;
select last_seq_num,is_called from sro;
with recursive c(n) as (select 1 union all select n + 1 from c where n < 5 limit 2 offset 1) select n from c order by n;
-- @regex("no such table", true)
with recursive c(n) as (select 1 union all select n + 1 from c where n < 5 limit 2 offset cast(nextval('missing_recursive_seq') as signed)) select n from c order by n;
with recursive c(n) as (select 1 union all select n + 1 from c where n < 5 limit 2 offset 1) select n from c order by n;

-- @regex("no such table", true)
select v from t order by v limit cast(nextval('missing_seq') as signed);
select v from t order by v limit 1;

drop database issue35477;
select count(*) as remaining from mo_catalog.mo_tables where reldatabase = 'issue35477';
