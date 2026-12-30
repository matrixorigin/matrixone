drop database if exists seq_group_consumer;
create database seq_group_consumer;
use seq_group_consumer;
create table src(k bigint primary key);
-- Flush separately so a streaming projection can expose two one-row batches.
insert into src values (1);
select cast(length(mo_ctl('dn','flush','seq_group_consumer.src')) > 0 as signed) as n;
insert into src values (2);
select cast(length(mo_ctl('dn','flush','seq_group_consumer.src')) > 0 as signed) as n;
create sequence sq start 1;
select cast(count(*) as signed) as cnt, max(cast(nextval('sq') as signed)) as mx
from (select distinct k,nextval('sq') x from src) d
where cast(x as signed) < cast(currval('sq') as signed);
select cast(nextval('sq') as signed) as n;
create sequence read_sq start 1;
select cast(count(*) as signed) as cnt, max(cast(currval('read_sq') as signed)) as mx
from (select distinct k,nextval('read_sq') x from src) d
where cast(x as signed) < cast(currval('read_sq') as signed);
select cast(nextval('read_sq') as signed) as n;
create sequence having_sq start 1;
select cast(count(*) as signed) as cnt
from (select distinct k,nextval('having_sq') x from src) d
having false;
select cast(nextval('having_sq') as signed) as n;
-- A later FALSE must not change whether an earlier sequence call runs.
create sequence ordered_sq start 1;
select cast(count(*) as signed) as cnt from src
having count(*) = 0 and cast(nextval('ordered_sq') as signed) > 0 and false;
select cast(nextval('ordered_sq') as signed) as n;
select cast(count(*) as signed) as cnt from src
having count(*) > 0 and cast(nextval('ordered_sq') as signed) > 0 and false;
select cast(nextval('ordered_sq') as signed) as n;
drop database seq_group_consumer;
